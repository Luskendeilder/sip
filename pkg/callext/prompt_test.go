package callext

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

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
//
// line-16k.ogg is 0.3 s (15 frames) of a tone at a tenth of full scale, far
// quieter than the ringing tone, which is how the leg of these tests tells the
// two apart.
const (
	lineFile   = "testdata/line-16k.ogg"
	stereoFile = "testdata/stereo.ogg"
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

// waitOnce answers one inbound call on ext, lets its caller wait for d, hangs
// up, and returns what the caller's leg was given.
func waitOnce(t *testing.T, ext *Extensions, conf *config.Config, id string, rate int, d time.Duration) *leg {
	t.Helper()
	ext.StateHandler(&recorder{}, info(id, livekit.SIPCallDirection_SCD_INBOUND))
	r := newRoom(ext, newInnerRoom(), logger.GetLogger())
	require.NoError(t, r.Connect(context.Background(), conf, sip.RoomConfig{
		Participant: sip.ParticipantConfig{Attributes: map[string]string{livekit.AttrSIPCallID: id}},
	}))
	require.True(t, ready(r.Subscribed()))
	l := &leg{rate: rate}
	require.Nil(t, r.WriteOutboundAudioTo(l))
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
	hears := func(id string) (line, tone int) {
		l := waitOnce(t, ext, conf, id, 8000, 300*time.Millisecond)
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

	put(t, path, make([]byte, maxPromptFile+1))
	line, tone = hears("SCL_5")
	require.Zero(t, line, "a file over the size limit is not read")
	require.Greater(t, tone, 10)

	put(t, path, fixture(t, lineFile))
	line, _ = hears("SCL_6")
	require.NotZero(t, line, "and a good recording is played again")

	require.NoError(t, os.Remove(path))
	line, tone = hears("SCL_7")
	require.Zero(t, line, "taking the file away switches the line off")
	require.Greater(t, tone, 10)
}

// The recording is 16 kHz. A G.711 leg takes 8 kHz, a G.722 leg 16 kHz, and
// LiveKit's own room 48 kHz: every frame the leg gets, tone or line, is 20 ms
// at the leg's own rate.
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
	require.Nil(t, (*waitPrompt)(nil).framesFor(8000))

	path := filepath.Join(t.TempDir(), "inbound-wait.ogg")
	put(t, path, fixture(t, lineFile))
	p := newWaitPrompt(config.InboundWaitPromptConfig{File: path}, true, log)
	require.Equal(t, 2*time.Second, p.after, "by default the first line follows the first ring")
	require.Equal(t, 20*time.Second, p.every, "and the next ones follow every four rings")

	p = newWaitPrompt(config.InboundWaitPromptConfig{File: path, After: 3 * time.Second, Every: 30 * time.Second}, true, log)
	require.Equal(t, 3*time.Second, p.after)
	require.Equal(t, 30*time.Second, p.every)

	frames := p.framesFor(8000)
	require.InDelta(t, lineFrames, len(frames), 1)
	again := p.framesFor(8000)
	require.Same(t, &frames[0][0], &again[0][0], "an unchanged file is not read twice")
}
