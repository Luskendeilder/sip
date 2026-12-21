package callext

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	msdk "github.com/livekit/media-sdk"
	"github.com/livekit/protocol/logger"

	"github.com/livekit/sip/pkg/config"
)

const (
	// PromptFileAttr and PromptThenAttr are the participant attributes in which
	// the application tells the service what the caller of an inbound call
	// hears: which message file (relative to inbound_prompts.dir), and what
	// follows it ("wait" or "hangup"). The application sets them on the
	// caller's own participant shortly after the call arrives. Both names are
	// byte-identical with the application's (apps/server/src/voice/config/
	// constants.ts in tilbyderen-web-enkel).
	PromptFileAttr = "tilbyderen.prompt_file"
	PromptThenAttr = "tilbyderen.prompt_then"

	// The two things that can follow a message.
	promptThenWait   = "wait"
	promptThenHangup = "hangup"

	// ringCycle is one ring of the ETSI ringing tone: one second of tone and
	// four of quiet. While no instruction has come, the service looks again
	// after every further ring, so that the caller always hears whole rings.
	ringCycle = 5 * time.Second

	// The one format a message file has, exactly as the application writes it
	// (promptWavHeader in apps/server/src/data/inboundLine.ts): a 44-byte
	// header, then 16-bit samples, mono, 16 kHz.
	promptHeaderBytes = 44
	promptRate        = 16000

	// The application counts a message's length in samples (inspectPromptWav
	// in apps/server/src/data/inboundLine.ts) and takes one to sixty seconds
	// of them: 16,000 to 960,000 samples, so a file of at most 1,920,044
	// bytes. The music of a transfer hold may be longer (maxMusicSamples).
	minPromptSamples = promptRate
	maxPromptSamples = 60 * promptRate

	// The resampler is asked only for rates it is known to take (see
	// cutFrames and playHold).
	minPromptRate = 8000
	maxPromptRate = 48000
)

// promptFilePattern is what PromptFileAttr must hold: an organisation id and
// the SHA-256 of the file, in lowercase hex. It leaves no room for a separator
// of its own or for "..", and the reader checks the joined path all the same.
var promptFilePattern = regexp.MustCompile(`^[A-Za-z0-9-]{1,64}/[0-9a-f]{64}\.wav$`)

// instruction is what the application said about one call: the message file,
// relative to the folder, and whether the call ends after it.
type instruction struct {
	file   string
	hangup bool
}

// parseInstruction reads the two attributes. A call has no instruction until
// both are there and valid; why says what is wrong with them, by their shape
// and never by their value, and is empty when neither is set.
func parseInstruction(attrs map[string]string) (in instruction, ok bool, why string) {
	file, hasFile := attrs[PromptFileAttr]
	then, hasThen := attrs[PromptThenAttr]
	var faults []string
	switch {
	case !hasFile && !hasThen:
		return instruction{}, false, ""
	case !hasFile:
		faults = append(faults, PromptFileAttr+" is not set")
	case !promptFilePattern.MatchString(file):
		faults = append(faults, fmt.Sprintf("%s is not <organisation id>/<64 lowercase hex>.wav (%d bytes)", PromptFileAttr, len(file)))
	}
	switch {
	case !hasThen:
		faults = append(faults, PromptThenAttr+" is not set")
	case then != promptThenWait && then != promptThenHangup:
		faults = append(faults, fmt.Sprintf("%s is neither %q nor %q (%d bytes)", PromptThenAttr, promptThenWait, promptThenHangup, len(then)))
	}
	if len(faults) > 0 {
		return instruction{}, false, strings.Join(faults, "; ")
	}
	return instruction{file: file, hangup: then == promptThenHangup}, true, ""
}

// prompts is the inbound_prompts key at work: where the message files are and
// when they are played (see room.playWaiting).
type prompts struct {
	dir          string
	after, every time.Duration
	again        time.Duration // how long the tone plays between two looks for an instruction
	log          logger.Logger

	// read reads a message file. A field so that a test can stand in for a
	// slow disk.
	read func(path string, maxSamples int) (msdk.PCM16Sample, error)
}

// newPrompts returns nil when no folder is named, or when there is no ringing
// tone for the messages to go with: the messages are off.
func newPrompts(conf config.InboundPromptsConfig, ringback bool, log logger.Logger) *prompts {
	if conf.Dir == "" {
		return nil
	}
	if !ringback {
		log.Warnw("inbound prompts: inbound_ringback_until_subscribed is off, so no message is ever played", nil,
			"dir", conf.Dir)
		return nil
	}
	p := &prompts{dir: conf.Dir, after: conf.After, every: conf.Every, again: ringCycle, log: log, read: readPrompt}
	// The folder need not be there yet: the application makes it when it
	// stores the first message. Say so now, so that a mount that is missing
	// is seen at startup and not first in a caller's call.
	if info, err := os.Stat(p.dir); err != nil || !info.IsDir() {
		log.Warnw("inbound prompts: the folder is not there (yet); until it is, every call's message is refused", err,
			"dir", p.dir)
	} else {
		log.Infow("inbound prompts: on", "dir", p.dir, "afterMs", p.after.Milliseconds(), "everyMs", p.every.Milliseconds())
	}
	return p
}

// clipPath is where a sound file named by the application is: rel, inside
// dir. A name that leads outside the folder is refused, whatever the pattern
// of the attribute already excludes.
func clipPath(dir, rel string) (string, error) {
	path := filepath.Join(dir, filepath.FromSlash(rel))
	inside, err := filepath.Rel(dir, path)
	if err != nil || inside == "." || inside == ".." || strings.HasPrefix(inside, ".."+string(filepath.Separator)) {
		return "", errors.New("the file is not inside the folder")
	}
	return path, nil
}

// load returns a message as 20 ms frames at the sample rate of a leg. The
// file is read off the player's goroutine (see loadClip); fitting it to the
// leg is a few milliseconds of the player's own work.
func (p *prompts) load(ctx context.Context, rel string, rate int) ([]msdk.PCM16Sample, error) {
	line, err := loadClip(ctx, p.read, p.dir, rel, maxPromptSamples)
	if err != nil {
		return nil, err
	}
	return cutFrames(line, promptRate, rate)
}

// loadClip reads the sound file rel in dir, of at most maxSamples samples,
// and returns its samples at promptRate.
//
// The file is read on a goroutine of its own, and loadClip gives up, with
// ctx's error, when ctx ends first. Whoever ends a caller's wait or a hold
// holds the call's lock until the player has returned, and must never wait
// for a disk. The goroutine ends on its own: the read is bounded, and its
// result goes to a buffered channel nobody needs to take.
func loadClip(ctx context.Context, read func(path string, maxSamples int) (msdk.PCM16Sample, error), dir, rel string, maxSamples int) (msdk.PCM16Sample, error) {
	type result struct {
		clip msdk.PCM16Sample
		err  error
	}
	done := make(chan result, 1)
	go func() {
		path, err := clipPath(dir, rel)
		if err != nil {
			done <- result{err: err}
			return
		}
		clip, err := read(path, maxSamples)
		done <- result{clip: clip, err: err}
	}()
	select {
	case res := <-done:
		return res.clip, res.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// readPrompt reads a sound file of at most maxSamples samples and returns
// them. It takes exactly the file the application writes, and refuses
// anything else for a reason it names: the service reads the samples straight
// after byte 44, so a file that only resembles one would be played as noise.
//
// The size is looked at before anything is read, and no more than the largest
// file of maxSamples is ever read, whatever the file grows to meanwhile.
func readPrompt(path string, maxSamples int) (msdk.PCM16Sample, error) {
	maxFile := int64(promptHeaderBytes + 2*maxSamples)
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("not a regular file")
	}
	if info.Size() > maxFile {
		return nil, fmt.Errorf("the file is %d bytes, more than the %d of %d seconds of sound", info.Size(), maxFile, maxSamples/promptRate)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxFile+1))
	if err != nil {
		return nil, err
	}
	return decodePrompt(data, maxSamples)
}

// decodePrompt checks a sound file's bytes, of at most maxSamples samples,
// and returns its samples.
func decodePrompt(data []byte, maxSamples int) (msdk.PCM16Sample, error) {
	if maxFile := promptHeaderBytes + 2*maxSamples; len(data) > maxFile {
		return nil, fmt.Errorf("the file is more than %d bytes", maxFile)
	}
	if len(data) < promptHeaderBytes {
		return nil, fmt.Errorf("the file is %d bytes, shorter than the %d-byte header", len(data), promptHeaderBytes)
	}
	le := binary.LittleEndian
	switch {
	case string(data[0:4]) != "RIFF" || string(data[8:12]) != "WAVE":
		return nil, errors.New("not a RIFF/WAVE file")
	case string(data[12:16]) != "fmt " || le.Uint32(data[16:]) != 16:
		return nil, errors.New("the format chunk is not the 16 bytes of plain PCM")
	case le.Uint16(data[20:]) != 1:
		return nil, fmt.Errorf("the format is %d, not PCM (1)", le.Uint16(data[20:]))
	case le.Uint16(data[22:]) != 1:
		return nil, fmt.Errorf("%d channels, a message is mono", le.Uint16(data[22:]))
	case le.Uint32(data[24:]) != promptRate:
		return nil, fmt.Errorf("%d Hz, a message is %d Hz", le.Uint32(data[24:]), promptRate)
	case le.Uint16(data[34:]) != 16:
		return nil, fmt.Errorf("%d bits a sample, a message has 16", le.Uint16(data[34:]))
	case string(data[36:40]) != "data":
		return nil, errors.New("the samples do not follow the 44-byte header")
	}
	dataBytes := len(data) - promptHeaderBytes
	if said := le.Uint32(data[40:]); int64(said) != int64(dataBytes) {
		return nil, fmt.Errorf("the header says %d bytes of samples, the file holds %d", said, dataBytes)
	}
	if dataBytes%2 != 0 {
		return nil, fmt.Errorf("%d bytes of samples is not a whole number of 16-bit samples", dataBytes)
	}
	if !bytes.Equal(data[:promptHeaderBytes], promptHeader(dataBytes)) {
		return nil, errors.New("the header is not the one the application writes (its sizes or byte rate differ)")
	}
	samples := dataBytes / 2
	if samples < minPromptSamples {
		return nil, fmt.Errorf("the sound has %d samples, less than the %d of one second", samples, minPromptSamples)
	}
	if samples > maxSamples {
		return nil, fmt.Errorf("the sound has %d samples, more than the %d of %d seconds", samples, maxSamples, maxSamples/promptRate)
	}
	line := make(msdk.PCM16Sample, samples)
	for i := range line {
		line[i] = int16(le.Uint16(data[promptHeaderBytes+2*i:]))
	}
	return line, nil
}

// promptHeader is the header of a message file that holds dataBytes bytes of
// samples, byte for byte as the application writes it.
func promptHeader(dataBytes int) []byte {
	h := make([]byte, promptHeaderBytes)
	le := binary.LittleEndian
	copy(h[0:], "RIFF")
	le.PutUint32(h[4:], uint32(36+dataBytes))
	copy(h[8:], "WAVE")
	copy(h[12:], "fmt ")
	le.PutUint32(h[16:], 16)           // the fmt chunk's length
	le.PutUint16(h[20:], 1)            // PCM
	le.PutUint16(h[22:], 1)            // mono
	le.PutUint32(h[24:], promptRate)   // samples a second
	le.PutUint32(h[28:], promptRate*2) // bytes a second
	le.PutUint16(h[32:], 2)            // bytes a sample
	le.PutUint16(h[34:], 16)           // bits a sample
	copy(h[36:], "data")
	le.PutUint32(h[40:], uint32(dataBytes))
	return h
}

// cutFrames resamples the line to the rate of a leg and cuts it into 20 ms
// frames, the last one filled up with silence.
//
// The resampler is asked only for rates it is known to take. One that cannot
// be made for a pair of rates does not return an error: it takes the process
// down (media-sdk frees soxr's static error text), and no recover stops that.
// What recover does stop is the panic with which the resampler reports an
// error in the middle of its work.
func cutFrames(line msdk.PCM16Sample, lineRate, rate int) (frames []msdk.PCM16Sample, err error) {
	defer func() {
		if v := recover(); v != nil {
			frames, err = nil, fmt.Errorf("resampling from %d to %d Hz failed: %v", lineRate, rate, v)
		}
	}()
	if min(lineRate, rate) < minPromptRate || max(lineRate, rate) > maxPromptRate {
		return nil, fmt.Errorf("cannot resample from %d to %d Hz: both must be %d to %d Hz", lineRate, rate, minPromptRate, maxPromptRate)
	}
	per := rate / msdk.DefFramesPerSec
	samples := msdk.Resample(nil, rate, line, lineRate)
	for len(samples) > 0 {
		n := min(per, len(samples))
		frame := samples[:n:n] // a writer that appends to a frame must not reach the next one
		samples = samples[n:]
		if len(frame) < per {
			full := make(msdk.PCM16Sample, per)
			copy(full, frame)
			frame = full
		}
		frames = append(frames, frame)
	}
	return frames, nil
}
