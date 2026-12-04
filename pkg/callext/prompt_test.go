package callext

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jfreymuth/oggvorbis"
	"github.com/stretchr/testify/require"

	msdk "github.com/livekit/media-sdk"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"

	"github.com/livekit/sip/pkg/config"
	"github.com/livekit/sip/pkg/sip"
)

// The recordings of these tests, made with ffmpeg:
//
//	ffmpeg -f lavfi -i "sine=frequency=440:duration=0.3:sample_rate=16000" -af volume=0.8 -ac 1 -c:a libvorbis -q:a 4 line-16k.ogg
//	ffmpeg -f lavfi -i "sine=frequency=440:duration=0.1:sample_rate=16000" -ac 2 -c:a libvorbis stereo.ogg
//	ffmpeg -f lavfi -i "sine=frequency=440:duration=0.1:sample_rate=96000" -ac 1 -c:a libvorbis 96k.ogg
//	ffmpeg -f lavfi -i "anullsrc=r=8000:cl=mono" -t 61 -c:a libvorbis -q:a 0 over-a-minute.ogg
//
// line-16k.ogg is 0.3 s (15 frames) of a tone at a tenth of full scale, far
// quieter than the ringing tone, which is how the leg of these tests tells the
// two apart. over-a-minute.ogg is 61 s of silence in 8 kB.
const (
	lineFile   = "testdata/line-16k.ogg"
	stereoFile = "testdata/stereo.ogg"
	fastFile   = "testdata/96k.ogg"
	longFile   = "testdata/over-a-minute.ogg"
	lineFrames = 15
)

// withPrompt is the production settings plus a wait prompt whose file does not
// exist yet.
func withPrompt(t *testing.T, after, every time.Duration) (*config.Config, string) {
	t.Helper()
	conf := bothOn()
	path := filepath.Join(t.TempDir(), "inbound-wait.ogg")
	conf.InboundWaitPrompt = config.InboundWaitPromptConfig{File: path, After: after, Every: every}
	return conf, path
}

// put replaces the recording the way an operator should: a complete file moved
// into place.
func put(t *testing.T, path string, data []byte) {
	t.Helper()
	tmp := path + ".new"
	require.NoError(t, os.WriteFile(tmp, data, 0o644))
	require.NoError(t, os.Rename(tmp, path))
}

func fixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(name)
	require.NoError(t, err)
	return data
}

// startWait answers one inbound call on ext and leaves its caller waiting.
func startWait(t *testing.T, ext *Extensions, conf *config.Config, id string, rate int) (*room, *leg) {
	t.Helper()
	ext.StateHandler(&recorder{}, info(id, livekit.SIPCallDirection_SCD_INBOUND))
	r := newRoom(ext, newInnerRoom(), logger.GetLogger())
	require.NoError(t, r.Connect(context.Background(), conf, sip.RoomConfig{
		Participant: sip.ParticipantConfig{Attributes: map[string]string{livekit.AttrSIPCallID: id}},
	}))
	require.True(t, ready(r.Subscribed()))
	l := &leg{rate: rate}
	require.Nil(t, r.WriteOutboundAudioTo(l))
	return r, l
}

// waitOnce answers one inbound call on ext, lets its caller wait for d, hangs
// up, and returns what the caller's leg was given.
func waitOnce(t *testing.T, ext *Extensions, conf *config.Config, id string, rate int, d time.Duration) *leg {
	t.Helper()
	r, l := startWait(t, ext, conf, id, rate)
	time.Sleep(d)
	require.NoError(t, r.Close())
	return l
}

func TestWaitingCallerHearsTheLineBetweenRings(t *testing.T) {
	conf, path := withPrompt(t, 100*time.Millisecond, 200*time.Millisecond)
	put(t, path, fixture(t, lineFile))
	_, _, r, inner := setup(t, conf, livekit.SIPCallDirection_SCD_INBOUND)
	require.True(t, ready(r.Subscribed()))
	l := &leg{}
	require.Nil(t, r.WriteOutboundAudioTo(l))

	// Tone for "after", the line, tone for "every", the line, tone again.
	require.Eventually(t, func() bool { return len(l.runs()) >= 5 }, 5*time.Second, 10*time.Millisecond)
	runs := l.runs()
	require.Equal(t, "tltlt", string([]byte{runs[0].kind, runs[1].kind, runs[2].kind, runs[3].kind, runs[4].kind}))
	require.InDelta(t, 5, runs[0].n, 2, "the first line comes after 100 ms of tone")
	require.InDelta(t, lineFrames, runs[1].n, 2, "the whole line is played")
	require.InDelta(t, 10, runs[2].n, 2, "the next line comes after 200 ms of tone")
	require.InDelta(t, lineFrames, runs[3].n, 2)
	require.Nil(t, inner.output(), "the room's mixer must not write to the leg meanwhile")

	r.mu.Lock()
	played := r.ring.lines.Load()
	r.mu.Unlock()
	require.EqualValues(t, 2, played, "two lines were played to their end")
	require.NoError(t, r.Close())
}

func TestTheLineStopsTheMomentSomeoneIsThere(t *testing.T) {
	conf, path := withPrompt(t, 60*time.Millisecond, time.Minute)
	put(t, path, fixture(t, lineFile))
	_, _, r, inner := setup(t, conf, livekit.SIPCallDirection_SCD_INBOUND)
	require.True(t, ready(r.Subscribed()))
	l := &leg{}
	require.Nil(t, r.WriteOutboundAudioTo(l))
	require.Eventually(t, func() bool { return l.count(lineFrame) >= 3 }, 2*time.Second, 2*time.Millisecond, "the line must have begun")

	close(inner.subscribed) // an agent's track is being listened to, in the middle of the line
	require.Eventually(t, func() bool { return inner.output() == msdk.PCM16Writer(l) }, time.Second, 2*time.Millisecond,
		"the leg must go to the room once someone is there")
	after := l.frames.Load()
	time.Sleep(150 * time.Millisecond)
	require.Equal(t, after, l.frames.Load(), "no frame of the line may follow the handover")
	require.Less(t, l.count(lineFrame), lineFrames-2, "the line was cut off, not played out")
	require.Zero(t, l.closes.Load())
}

func TestCloseWhileTheLinePlays(t *testing.T) {
	conf, path := withPrompt(t, 60*time.Millisecond, time.Minute)
	put(t, path, fixture(t, lineFile))
	_, _, r, inner := setup(t, conf, livekit.SIPCallDirection_SCD_INBOUND)
	require.True(t, ready(r.Subscribed()))
	l := &leg{}
	r.WriteOutboundAudioTo(l)
	require.Eventually(t, func() bool { return l.count(lineFrame) >= 3 }, 2*time.Second, 2*time.Millisecond)

	require.NoError(t, r.Close())
	require.Same(t, l, inner.outAtClose, "the room must hold the leg's writer when it closes, so that it closes it")
	after := l.frames.Load()
	time.Sleep(150 * time.Millisecond)
	require.Equal(t, after, l.frames.Load())
}

func TestNoLineWithoutAFile(t *testing.T) {
	conf, _ := withPrompt(t, 60*time.Millisecond, 100*time.Millisecond)
	ext := New(conf, logger.GetLogger(), nil)
	l := waitOnce(t, ext, conf, "SCL_1", 8000, 400*time.Millisecond)
	require.Zero(t, l.count(lineFrame), "no file at the path is the off switch")
	require.Greater(t, l.count(toneFrame), 10, "and the caller hears the ringing tone as before")
}

// The recording is replaced, damaged and taken away while the service runs.
// Each call hears what the file is at that moment, and a file that cannot be
// used costs the line, never the tone.
func TestTheRecordingIsReadAgainWhenItChanges(t *testing.T) {
	conf, path := withPrompt(t, 60*time.Millisecond, time.Minute)
	ext := New(conf, logger.GetLogger(), nil)
	// Each caller waits for 0.3 s of sound, however long the file took to read.
	hears := func(id string) (line, tone int) {
		r, l := startWait(t, ext, conf, id, 8000)
		require.Eventually(t, func() bool { return l.frames.Load() >= 15 }, 5*time.Second, 5*time.Millisecond)
		require.NoError(t, r.Close())
		return l.count(lineFrame), l.count(toneFrame)
	}

	line, tone := hears("SCL_1")
	require.Zero(t, line)
	require.NotZero(t, tone)

	put(t, path, fixture(t, lineFile))
	line, _ = hears("SCL_2")
	require.NotZero(t, line, "a recording put in place is played to the next caller")

	put(t, path, []byte("this is not a recording"))
	line, tone = hears("SCL_3")
	require.Zero(t, line)
	require.Greater(t, tone, 10, "a damaged file costs the line, not the tone")

	put(t, path, fixture(t, stereoFile))
	line, tone = hears("SCL_4")
	require.Zero(t, line, "a recording must be mono")
	require.Greater(t, tone, 10)

	put(t, path, append(fixture(t, lineFile), make([]byte, maxPromptFile)...))
	line, tone = hears("SCL_5")
	require.Zero(t, line, "a file over the size limit is not read")
	require.Greater(t, tone, 10)

	put(t, path, fixture(t, longFile))
	line, tone = hears("SCL_5b")
	require.Zero(t, line, "nor is a recording of more than a minute")
	require.Greater(t, tone, 10)

	put(t, path, fixture(t, lineFile))
	line, _ = hears("SCL_6")
	require.NotZero(t, line, "and a good recording is played again")

	require.NoError(t, os.Remove(path))
	line, tone = hears("SCL_7")
	require.Zero(t, line, "taking the file away switches the line off")
	require.Greater(t, tone, 10)
}

// The recording is 16 kHz. The writer a call hands over takes 48 kHz, the
// room's rate, whatever the phone's codec is; the line is fitted to any rate
// from 8 to 48 kHz all the same. Every frame the leg gets, tone or line, is
// 20 ms at the leg's own rate.
func TestTheLineIsPlayedAtTheLegsSampleRate(t *testing.T) {
	for _, rate := range []int{8000, 16000, sip.RoomSampleRate} {
		conf, path := withPrompt(t, 60*time.Millisecond, time.Minute)
		put(t, path, fixture(t, lineFile))
		ext := New(conf, logger.GetLogger(), nil)
		l := waitOnce(t, ext, conf, "SCL_1", rate, 500*time.Millisecond)
		require.InDelta(t, lineFrames, l.count(lineFrame), 2, "at %d Hz the line still lasts 0.3 s", rate)
		require.Equal(t, []int{rate / 50}, l.frameSizes(), "at %d Hz", rate)
	}
}

func TestWaitPromptSettings(t *testing.T) {
	log := logger.GetLogger()
	require.Nil(t, newWaitPrompt(config.InboundWaitPromptConfig{}, true, log), "no file named: the prompt is off")
	ctx := context.Background()
	require.Nil(t, (*waitPrompt)(nil).framesFor(ctx, 8000))

	path := filepath.Join(t.TempDir(), "inbound-wait.ogg")
	put(t, path, fixture(t, lineFile))
	p := newWaitPrompt(config.InboundWaitPromptConfig{File: path}, true, log)
	require.Equal(t, 2*time.Second, p.after, "by default the first line follows the first ring")
	require.Equal(t, 20*time.Second, p.every, "and the next ones follow every four rings")

	p = newWaitPrompt(config.InboundWaitPromptConfig{File: path, After: 3 * time.Second, Every: 30 * time.Second}, true, log)
	require.Equal(t, 3*time.Second, p.after)
	require.Equal(t, 30*time.Second, p.every)

	frames := p.framesFor(ctx, 8000)
	require.InDelta(t, lineFrames, len(frames), 1)
	again := p.framesFor(ctx, 8000)
	require.Same(t, &frames[0][0], &again[0][0], "an unchanged file is not read twice")

	put(t, path, fixture(t, lineFile))
	moved := p.framesFor(ctx, 8000)
	require.NotSame(t, &frames[0][0], &moved[0][0], "a file moved into place is read, whatever its size and time")
}

// A recording that is refused is refused for its own reason: that reason is
// all the log gives whoever put the file there.
func TestWhyARecordingIsRefused(t *testing.T) {
	// A good recording with a megabyte of nothing after it: only its size is wrong.
	padded := append(fixture(t, lineFile), make([]byte, maxPromptFile)...)
	samples, _, err := oggvorbis.ReadAll(bytes.NewReader(padded))
	require.NoError(t, err)
	require.NotEmpty(t, samples)

	path := filepath.Join(t.TempDir(), "inbound-wait.ogg")
	for _, c := range []struct {
		name string
		data []byte
		why  string
	}{
		{"not a recording", []byte("this is not a recording"), "not a readable Ogg Vorbis recording"},
		{"an empty file", nil, "not a readable Ogg Vorbis recording"},
		{"two channels", fixture(t, stereoFile), "it must be mono"},
		{"96 kHz", fixture(t, fastFile), "sample rate is 96000 Hz"},
		{"over the size limit", padded, "the file is larger than"},
		{"over a minute", fixture(t, longFile), "longer than 1m0s"},
		{"over a minute, and saying it is a second", sayingItIsShort(t, fixture(t, longFile)), "longer than 1m0s"},
	} {
		put(t, path, c.data)
		line, rate, err := readLine(path)
		require.ErrorContains(t, err, c.why, c.name)
		require.Nil(t, line, c.name)
		require.Zero(t, rate, c.name)
	}
	require.NoError(t, os.Remove(path))
	_, _, err = readLine(path)
	require.ErrorIs(t, err, fs.ErrNotExist)

	line, rate, err := readLine(lineFile)
	require.NoError(t, err)
	require.Equal(t, 16000, rate)
	require.InDelta(t, 16000*3/10, len(line), 16000/50, "0.3 s at 16 kHz")
}

// sayingItIsShort rewrites the last page of an Ogg file so that the file says
// it ends after 8000 samples, which is where a decoder reads a file's length
// from. What is in the file stays as long as it was.
func sayingItIsShort(t *testing.T, ogg []byte) []byte {
	t.Helper()
	out := bytes.Clone(ogg)
	last := bytes.LastIndex(out, []byte("OggS"))
	require.Positive(t, last)
	page := out[last:]
	binary.LittleEndian.PutUint64(page[6:], 8000) // the position the stream ends at
	binary.LittleEndian.PutUint32(page[22:], 0)
	var crc uint32 // an Ogg page's checksum: polynomial 0x04c11db7, not reflected
	for _, b := range page {
		crc ^= uint32(b) << 24
		for range 8 {
			if crc&0x80000000 != 0 {
				crc = crc<<1 ^ 0x04c11db7
			} else {
				crc <<= 1
			}
		}
	}
	binary.LittleEndian.PutUint32(page[22:], crc)

	dec, err := oggvorbis.NewReader(bytes.NewReader(out))
	require.NoError(t, err)
	require.EqualValues(t, 8000, dec.Length(), "the decoder must take the file at its word")
	return out
}

// The file is read on the way to the first ring. Whoever ends the wait holds
// the call's lock until the player has returned, so a read that takes long (a
// slow disk, a long recording) must not be what they wait for.
func TestTheWaitEndsWhileTheRecordingIsBeingRead(t *testing.T) {
	conf, path := withPrompt(t, 60*time.Millisecond, time.Minute)
	put(t, path, fixture(t, lineFile))
	ext, _, r, inner := setup(t, conf, livekit.SIPCallDirection_SCD_INBOUND)
	require.True(t, ready(r.Subscribed()))

	ext.prompt.mu.Lock() // this call's look at the file does not come back
	letGo := sync.OnceFunc(ext.prompt.mu.Unlock)
	defer letGo()
	l := &leg{}
	require.Nil(t, r.WriteOutboundAudioTo(l))
	time.Sleep(50 * time.Millisecond)
	require.Zero(t, l.frames.Load(), "the player is still waiting for the file")

	close(inner.subscribed)
	require.Eventually(t, func() bool { return inner.output() == msdk.PCM16Writer(l) }, time.Second, 2*time.Millisecond,
		"the leg must go to the room at once, file or no file")
	letGo()
	time.Sleep(150 * time.Millisecond)
	require.Zero(t, l.frames.Load(), "and the read that came back late plays nothing")
}

// Callers who wait at the same time, on legs of different rates, are played
// the same reading of the recording.
func TestCallersWaitingAtOnceAllHearTheLine(t *testing.T) {
	conf, path := withPrompt(t, 60*time.Millisecond, time.Minute)
	ext := New(conf, logger.GetLogger(), nil)
	put(t, path, fixture(t, lineFile)) // put in place after startup: the first of these calls reads it
	var (
		rooms []*room
		legs  []*leg
	)
	for i, rate := range []int{8000, 8000, 16000, sip.RoomSampleRate, sip.RoomSampleRate, 8000} {
		r, l := startWait(t, ext, conf, fmt.Sprintf("SCL_%d", i), rate)
		rooms, legs = append(rooms, r), append(legs, l)
	}
	time.Sleep(500 * time.Millisecond)
	for i, r := range rooms {
		require.NoError(t, r.Close())
		require.InDelta(t, lineFrames, legs[i].count(lineFrame), 2, "caller %d", i)
		require.Equal(t, []int{legs[i].SampleRate() / 50}, legs[i].frameSizes(), "caller %d", i)
	}
}

// The resampler takes the whole service down when it is asked for a rate it
// cannot work with, so such a rate must be refused before it is asked. That
// this test ends at all is the proof.
func TestRatesTheResamplerCannotTakeNeverReachIt(t *testing.T) {
	line, rate, err := readLine(lineFile)
	require.NoError(t, err)
	for _, c := range [][2]int{{0, 8000}, {-1, 8000}, {rate, 0}, {rate, 49}, {1 << 40, 8000}, {rate, 96000}, {4000, rate}} {
		frames, err := cutFrames(line, c[0], c[1])
		require.ErrorContains(t, err, "both must be 8000 to 48000 Hz", "from %d to %d Hz", c[0], c[1])
		require.Nil(t, frames)
	}
	for _, to := range []int{8000, 16000, 44100, sip.RoomSampleRate} {
		frames, err := cutFrames(line, rate, to)
		require.NoError(t, err)
		require.InDelta(t, lineFrames, len(frames), 1, "to %d Hz", to)
	}

	// A leg of a rate that is refused gets the ringing tone, and no line.
	conf, path := withPrompt(t, 60*time.Millisecond, time.Minute)
	put(t, path, fixture(t, lineFile))
	ext := New(conf, logger.GetLogger(), nil)
	l := waitOnce(t, ext, conf, "SCL_1", 96000, 300*time.Millisecond)
	require.Zero(t, l.count(lineFrame))
	require.Greater(t, l.count(toneFrame), 10)
}

// A file can make the decoder panic: this one is a single Ogg page that says
// it has no segments, which the decoder's page reader does not expect. That
// costs the line. It must not cost the service, nor the tone.
func TestAFileThatCrashesTheDecoderCostsOnlyTheLine(t *testing.T) {
	crasher := make([]byte, 27)
	copy(crasher, "OggS")
	require.Panics(t, func() { oggvorbis.ReadAll(bytes.NewReader(crasher)) }, "the file no longer crashes the decoder: find another")

	conf, path := withPrompt(t, 60*time.Millisecond, time.Minute)
	put(t, path, crasher)
	_, _, err := readLine(path)
	require.ErrorContains(t, err, "reading the recording failed")

	ext := New(conf, logger.GetLogger(), nil)
	l := waitOnce(t, ext, conf, "SCL_1", 8000, 300*time.Millisecond)
	require.Zero(t, l.count(lineFrame))
	require.Greater(t, l.count(toneFrame), 10, "the caller still hears the ringing tone")

	put(t, path, fixture(t, lineFile))
	l = waitOnce(t, ext, conf, "SCL_2", 8000, 300*time.Millisecond)
	require.NotZero(t, l.count(lineFrame), "and a good recording put in its place is played")
}
