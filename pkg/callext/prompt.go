package callext

import (
	"bytes"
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
	// maxPromptFile bounds the recording. A spoken line of ten seconds is
	// about 60 kB; this is several minutes.
	maxPromptFile = 1 << 20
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
	looked bool
	seen   promptFile                 // the file as it was when last looked at
	line   msdk.PCM16Sample           // the recording, mono; nil when there is none to play
	rate   int                        // the sample rate of line
	frames map[int][]msdk.PCM16Sample // line as 20 ms frames, by the sample rate of the leg that asked
}

// promptFile is what tells one version of the file from the next.
type promptFile struct {
	exists bool
	size   int64
	mod    int64 // modification time, in nanoseconds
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
	p.framesFor(0)
	return p
}

// framesFor returns the line as 20 ms frames at the sample rate of a leg, or
// nil when there is no line to play. The frames are shared between calls and
// must not be written to. A rate of 0 only looks at the file.
func (p *waitPrompt) framesFor(rate int) []msdk.PCM16Sample {
	if p == nil {
		return nil
	}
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
	now := promptFile{}
	info, err := os.Stat(p.file)
	if err == nil {
		now = promptFile{exists: true, size: info.Size(), mod: info.ModTime().UnixNano()}
	}
	if p.looked && now == p.seen {
		return
	}
	p.looked, p.seen = true, now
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
// A decoder that is handed a damaged file may panic. That must cost the line,
// never the service and the calls it carries.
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
	samples, format, err := oggvorbis.ReadAll(bytes.NewReader(data))
	if err != nil {
		return nil, 0, fmt.Errorf("not a readable Ogg Vorbis recording: %w", err)
	}
	if format.Channels != 1 {
		return nil, 0, fmt.Errorf("the recording has %d channels, it must be mono", format.Channels)
	}
	if len(samples) == 0 || format.SampleRate <= 0 {
		return nil, 0, errors.New("the recording is empty")
	}
	line = make(msdk.PCM16Sample, len(samples))
	for i, v := range samples {
		line[i] = int16(max(-1, min(1, v)) * math.MaxInt16)
	}
	return line, format.SampleRate, nil
}

// cutFrames resamples the line to the rate of a leg and cuts it into 20 ms
// frames, the last one filled up with silence. The resampler reports its own
// errors by panicking; see readLine.
func cutFrames(line msdk.PCM16Sample, lineRate, rate int) (frames []msdk.PCM16Sample, err error) {
	defer func() {
		if v := recover(); v != nil {
			frames, err = nil, fmt.Errorf("resampling from %d to %d Hz failed: %v", lineRate, rate, v)
		}
	}()
	per := rate / msdk.DefFramesPerSec
	if per <= 0 {
		return nil, fmt.Errorf("no frame fits a sample rate of %d Hz", rate)
	}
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
