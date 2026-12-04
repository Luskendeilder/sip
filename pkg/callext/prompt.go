package callext

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"sync"
	"time"

	"github.com/jfreymuth/oggvorbis"

	msdk "github.com/livekit/media-sdk"
	"github.com/livekit/protocol/logger"

	"github.com/livekit/sip/pkg/config"
)

const (
	// Defaults of inbound_wait_prompt: the first line after the first ring,
	// then one line after every four rings.
	defaultPromptAfter = 2 * time.Second
	defaultPromptEvery = 20 * time.Second

	// What a recording may be. A spoken line of ten seconds is about 60 kB.
	// Its length is bounded as well as its size, because a Vorbis file can
	// hold hours of silence in a few bytes.
	maxPromptFile = 1 << 20
	maxPromptLine = time.Minute
	minPromptRate = 8000
	maxPromptRate = 48000
)

// waitPrompt is the recorded line of inbound_wait_prompt: what a waiting
// caller hears between rings (see room.playWaiting).
//
// The recording is a file, so that it can be replaced, or taken away, while
// the service runs: every call looks at the file and reads it again when it
// has changed. No file means no line. A file that cannot be used is reported
// once and means no line either, until it changes.
type waitPrompt struct {
	file         string
	after, every time.Duration
	log          logger.Logger

	mu     sync.Mutex
	seen   promptFile                 // what the last look at the file found
	line   msdk.PCM16Sample           // the recording, mono; nil when there is none to play
	rate   int                        // the sample rate of line
	frames map[int][]msdk.PCM16Sample // line as 20 ms frames, by the sample rate of the leg that asked
}

// promptFile is what a look at the file found: the file, or why there is none
// to read.
type promptFile struct {
	info os.FileInfo
	why  string
}

// same reports whether two looks found the same file. A file moved into place
// is another file even at the same size and time.
func (f promptFile) same(g promptFile) bool {
	if f.info == nil || g.info == nil {
		return f.info == nil && g.info == nil && f.why == g.why
	}
	return os.SameFile(f.info, g.info) && f.info.Size() == g.info.Size() && f.info.ModTime().Equal(g.info.ModTime())
}

// newWaitPrompt returns nil when no file is named: the prompt is off.
func newWaitPrompt(conf config.InboundWaitPromptConfig, ringback bool, log logger.Logger) *waitPrompt {
	if conf.File == "" {
		return nil
	}
	p := &waitPrompt{file: conf.File, after: conf.After, every: conf.Every, log: log}
	if p.after <= 0 {
		p.after = defaultPromptAfter
	}
	if p.every <= 0 {
		p.every = defaultPromptEvery
	}
	if !ringback {
		log.Warnw("inbound wait prompt: inbound_ringback_until_subscribed is off, so the line is never played", nil,
			"file", p.file)
	}
	// Look at the file now, so that the log says at startup what callers will hear.
	p.look(0)
	return p
}

// framesFor returns the line as 20 ms frames at the sample rate of a leg, or
// nil when there is no line to play. The frames are shared between calls and
// must not be written to.
//
// The file is looked at on a goroutine of its own, and framesFor gives up, with
// no line, when ctx ends first. Whoever ends a caller's wait holds the call's
// lock until the player has returned, and must never wait for a disk or a
// decoder.
func (p *waitPrompt) framesFor(ctx context.Context, rate int) []msdk.PCM16Sample {
	if p == nil {
		return nil
	}
	found := make(chan []msdk.PCM16Sample, 1)
	go func() { found <- p.look(rate) }()
	select {
	case frames := <-found:
		return frames
	case <-ctx.Done():
		return nil
	}
}

// look is framesFor without the way out. A rate of 0 only looks at the file.
func (p *waitPrompt) look(rate int) []msdk.PCM16Sample {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.lookLocked()
	if p.line == nil || rate <= 0 {
		return nil
	}
	if frames, ok := p.frames[rate]; ok {
		return frames
	}
	frames, err := cutFrames(p.line, p.rate, rate)
	if err != nil {
		p.log.Errorw("inbound wait prompt: cannot fit the recording to this call, callers hear the ringing tone only", err,
			"file", p.file, "sampleRate", rate)
	}
	p.frames[rate] = frames // kept also when it failed: one report is enough
	return frames
}

// lookLocked reads the file again if it is not the one last looked at.
func (p *waitPrompt) lookLocked() {
	info, err := os.Stat(p.file)
	now := promptFile{info: info}
	if err != nil {
		now = promptFile{why: err.Error()}
	}
	if now.same(p.seen) {
		return
	}
	p.seen = now
	p.line, p.rate, p.frames = nil, 0, make(map[int][]msdk.PCM16Sample)

	if errors.Is(err, fs.ErrNotExist) {
		p.log.Infow("inbound wait prompt: no file, callers hear the ringing tone only", "file", p.file)
		return
	}
	var (
		line msdk.PCM16Sample
		rate int
	)
	if err == nil {
		line, rate, err = readLine(p.file)
	}
	if err != nil {
		p.log.Errorw("inbound wait prompt: cannot use the file, callers hear the ringing tone only", err, "file", p.file)
		return
	}
	p.line, p.rate = line, rate
	p.log.Infow("inbound wait prompt: loaded", "file", p.file, "sampleRate", rate, "ms", len(line)*1000/rate,
		"afterMs", p.after.Milliseconds(), "everyMs", p.every.Milliseconds())
}

// readLine reads a mono Ogg Vorbis recording as 16-bit samples.
//
// What the decoder may hand back is bounded before it is asked for anything,
// and it is asked a second at a time: a file must not be able to make the
// service allocate without end. A decoder that is handed a damaged file may
// also panic. Either must cost the line, never the service and the calls it
// carries.
func readLine(path string) (line msdk.PCM16Sample, rate int, err error) {
	defer func() {
		if v := recover(); v != nil {
			line, rate, err = nil, 0, fmt.Errorf("reading the recording failed: %v", v)
		}
	}()
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxPromptFile+1))
	if err != nil {
		return nil, 0, err
	}
	if len(data) > maxPromptFile {
		return nil, 0, fmt.Errorf("the file is larger than %d bytes", maxPromptFile)
	}
	dec, err := oggvorbis.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, 0, fmt.Errorf("not a readable Ogg Vorbis recording: %w", err)
	}
	if dec.Channels() != 1 {
		return nil, 0, fmt.Errorf("the recording has %d channels, it must be mono", dec.Channels())
	}
	rate = dec.SampleRate()
	if rate < minPromptRate || rate > maxPromptRate {
		return nil, 0, fmt.Errorf("the recording's sample rate is %d Hz, it must be %d to %d Hz", rate, minPromptRate, maxPromptRate)
	}
	longest := rate * int(maxPromptLine/time.Second)
	tooLong := fmt.Errorf("the recording is longer than %s", maxPromptLine)
	if dec.Length() > int64(longest) {
		return nil, 0, tooLong // by the file's own account: nothing is decoded
	}
	second := make([]float32, rate)
	for {
		n, err := dec.Read(second)
		for _, v := range second[:n] {
			line = append(line, int16(max(-1, min(1, v))*math.MaxInt16))
		}
		if len(line) > longest {
			return nil, 0, tooLong // whatever the file said of itself
		}
		if err == io.EOF {
			break
		}
		if err == nil && n == 0 {
			err = io.ErrNoProgress
		}
		if err != nil {
			return nil, 0, fmt.Errorf("not a readable Ogg Vorbis recording: %w", err)
		}
	}
	if len(line) == 0 {
		return nil, 0, errors.New("the recording is empty")
	}
	return line, rate, nil
}

// cutFrames resamples the line to the rate of a leg and cuts it into 20 ms
// frames, the last one filled up with silence.
//
// The resampler is asked only for rates it is known to take. One that cannot
// be made for a pair of rates does not return an error: it takes the process
// down (media-sdk frees soxr's static error text), and no recover stops that.
// What recover does stop is the panic with which the resampler reports an
// error in the middle of its work; see readLine.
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
