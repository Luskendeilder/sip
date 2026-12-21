package callext

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	msdk "github.com/livekit/media-sdk"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"

	"github.com/livekit/sip/pkg/config"
	"github.com/livekit/sip/pkg/sip"
)

// The tests write their message files themselves. A message of these tests is
// one second (50 frames) of 440 Hz at a tenth of full scale, far quieter than
// the ringing tone, which is how the leg of these tests tells the two apart.
const (
	testOrg     = "org-test-1"
	lineFrames  = 50
	lineSeconds = 1.0
)

// wavHeader is the 44-byte header of a message file, field by field, so that
// a test can get any one of them wrong. canonicalHeader fills it in exactly as
// the application does (promptWavHeader in apps/server/src/data/inboundLine.ts
// in tilbyderen-web-enkel).
type wavHeader struct {
	Riff     [4]byte
	RiffSize uint32
	Wave     [4]byte
	Fmt      [4]byte
	FmtSize  uint32
	Format   uint16
	Channels uint16
	Rate     uint32
	ByteRate uint32
	Align    uint16
	Bits     uint16
	Data     [4]byte
	DataSize uint32
}

func canonicalHeader(dataBytes int) wavHeader {
	return wavHeader{
		Riff: [4]byte{'R', 'I', 'F', 'F'}, RiffSize: uint32(36 + dataBytes), Wave: [4]byte{'W', 'A', 'V', 'E'},
		Fmt: [4]byte{'f', 'm', 't', ' '}, FmtSize: 16, Format: 1, Channels: 1, Rate: 16000, ByteRate: 32000,
		Align: 2, Bits: 16, Data: [4]byte{'d', 'a', 't', 'a'}, DataSize: uint32(dataBytes),
	}
}

// file is the header followed by data.
func (h wavHeader) file(data []byte) []byte {
	var buf bytes.Buffer
	if err := binary.Write(&buf, binary.LittleEndian, h); err != nil {
		panic(err)
	}
	buf.Write(data)
	return buf.Bytes()
}

// toneSamples is n samples of 440 Hz at 16 kHz and a tenth of full scale, as
// little-endian 16-bit bytes.
func toneSamples(n int) []byte {
	data := make([]byte, 2*n)
	for i := range n {
		v := int16(math.MaxInt16 / 10 * math.Sin(2*math.Pi*440*float64(i)/16000))
		binary.LittleEndian.PutUint16(data[2*i:], uint16(v))
	}
	return data
}

// toneWav is a good message file of the given length.
func toneWav(seconds float64) []byte {
	data := toneSamples(int(seconds * 16000))
	return canonicalHeader(len(data)).file(data)
}

// store puts a message file where the application would, under the hash of
// its bytes, and returns its name relative to the folder.
func store(t *testing.T, dir string, file []byte) string {
	t.Helper()
	sum := sha256.Sum256(file)
	rel := testOrg + "/" + hex.EncodeToString(sum[:]) + ".wav"
	require.NoError(t, os.MkdirAll(filepath.Join(dir, testOrg), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, filepath.FromSlash(rel)), file, 0o644))
	return rel
}

// says is the instruction the application sets on the caller's participant.
func says(file, then string) map[string]string {
	return map[string]string{PromptFileAttr: file, PromptThenAttr: then}
}

// missing is a well-formed name of a file that is not there.
var missing = testOrg + "/" + strings.Repeat("0", 64) + ".wav"

// withPrompts is the production settings plus a messages folder, empty yet.
func withPrompts(t *testing.T, after, every time.Duration) (*config.Config, string) {
	t.Helper()
	conf := bothOn()
	dir := t.TempDir()
	conf.InboundPrompts = config.InboundPromptsConfig{Dir: dir, After: after, Every: every}
	return conf, dir
}

// newExt is New with the look for an instruction repeated every `again`
// instead of every five-second ring.
func newExt(t *testing.T, conf *config.Config, again time.Duration) *Extensions {
	t.Helper()
	ext := New(conf, logger.GetLogger(), nil)
	require.NotNil(t, ext.prompts)
	ext.prompts.again = again
	return ext
}

// startCall answers one inbound call on ext, with p as the call's own
// participant, and leaves its caller waiting. It asks for Closed right after
// Connect, as LiveKit's inbound call does.
func startCall(t *testing.T, ext *Extensions, conf *config.Config, id string, rate int, p *participant) (*room, *innerRoom, *leg, <-chan struct{}) {
	t.Helper()
	ext.StateHandler(&recorder{}, info(id, livekit.SIPCallDirection_SCD_INBOUND))
	inner := newInnerRoom()
	r := newRoom(ext, inner, logger.GetLogger())
	r.participant = func() attributes { return p }
	require.NoError(t, r.Connect(context.Background(), conf, sip.RoomConfig{
		Participant: sip.ParticipantConfig{Attributes: map[string]string{livekit.AttrSIPCallID: id}},
	}))
	closed := r.Closed()
	require.True(t, ready(r.Subscribed()))
	l := &leg{rate: rate}
	require.Nil(t, r.WriteOutboundAudioTo(l))
	return r, inner, l, closed
}

// linesPlayed is how many times the message was played to its end, while the
// caller still waits.
func linesPlayed(r *room) int32 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.play == nil {
		return -1
	}
	return r.play.lines.Load()
}

// kinds is the leg's runs as a string of their kinds ("tlt").
func kinds(runs []run) string {
	var b strings.Builder
	for _, r := range runs {
		b.WriteByte(r.kind)
	}
	return b.String()
}

// ourGoroutines counts the goroutines that run code of a room or of a sound
// file's read.
func ourGoroutines() int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	count := 0
	for _, g := range strings.Split(string(buf), "\n\n") {
		if strings.Contains(g, "callext.(*room)") || strings.Contains(g, "callext.(*prompts)") || strings.Contains(g, "callext.loadClip") {
			count++
		}
	}
	return count
}

// noGoroutineLeft fails the test if a goroutine it started is still there at
// its end: every way a wait ends must end the player, its watcher and what
// Closed started.
func noGoroutineLeft(t *testing.T) {
	before := ourGoroutines()
	t.Cleanup(func() {
		require.Eventually(t, func() bool { return ourGoroutines() <= before }, 2*time.Second, 10*time.Millisecond,
			"a goroutine of the room was left behind")
	})
}

func TestTheInstruction(t *testing.T) {
	hash := strings.Repeat("ab", 32)
	good := testOrg + "/" + hash + ".wav"
	in, ok, why := parseInstruction(says(good, "wait"))
	require.True(t, ok)
	require.Empty(t, why)
	require.Equal(t, instruction{file: good}, in)

	in, ok, _ = parseInstruction(says("A-z-9/"+hash+".wav", "hangup"))
	require.True(t, ok)
	require.True(t, in.hangup)

	_, ok, why = parseInstruction(map[string]string{"sip.callID": "SCL_1"})
	require.False(t, ok)
	require.Empty(t, why, "no instruction at all is not a fault: it may still come")

	for _, c := range []struct {
		name  string
		attrs map[string]string
		why   string
	}{
		{"the file alone", map[string]string{PromptFileAttr: good}, PromptThenAttr + " is not set"},
		{"what follows alone", map[string]string{PromptThenAttr: "wait"}, PromptFileAttr + " is not set"},
		{"an empty file", says("", "wait"), "(0 bytes)"},
		{"upper-case hex", says(testOrg+"/"+strings.ToUpper(hash)+".wav", "wait"), "64 lowercase hex"},
		{"63 hex digits", says(testOrg+"/"+hash[1:]+".wav", "wait"), "64 lowercase hex"},
		{"65 hex digits", says(testOrg+"/"+hash+"a.wav", "wait"), "64 lowercase hex"},
		{"no organisation", says(hash+".wav", "wait"), "64 lowercase hex"},
		{"an organisation with an underscore", says("org_1/"+hash+".wav", "wait"), "64 lowercase hex"},
		{"an organisation of 65 characters", says(strings.Repeat("a", 65)+"/"+hash+".wav", "wait"), "64 lowercase hex"},
		{"a folder up", says("../"+hash+".wav", "wait"), "64 lowercase hex"},
		{"a subfolder", says(testOrg+"/x/"+hash+".wav", "wait"), "64 lowercase hex"},
		{"an absolute path", says("/"+testOrg+"/"+hash+".wav", "wait"), "64 lowercase hex"},
		{"another extension", says(testOrg+"/"+hash+".WAV", "wait"), "64 lowercase hex"},
		{"a plus sign and a space", says("+org one/"+hash+".wav", "wait"), "64 lowercase hex"},
		{"neither wait nor hangup", says(good, "Hangup"), `neither "wait" nor "hangup" (6 bytes)`},
		{"an empty then", says(good, ""), `neither "wait" nor "hangup" (0 bytes)`},
		{"both wrong", says("x", "stop"), "; "},
	} {
		_, ok, why := parseInstruction(c.attrs)
		require.False(t, ok, c.name)
		require.Contains(t, why, c.why, c.name)
		for _, v := range c.attrs {
			if len(v) > 2 {
				require.NotContains(t, why, v, "%s: the log tells the shape, never the value", c.name)
			}
		}
	}
}

// Each file that is not exactly what the application writes is refused, for
// its own reason: that reason is all the log gives whoever looks into it.
func TestWhyAMessageFileIsRefused(t *testing.T) {
	data := toneSamples(32000) // two seconds
	withHeader := func(change func(*wavHeader)) []byte {
		h := canonicalHeader(len(data))
		change(&h)
		return h.file(data)
	}
	// A fmt chunk of 17 bytes: a 45-byte header, with the samples one byte on.
	longFmt := withHeader(func(h *wavHeader) { h.FmtSize = 17; h.RiffSize++ })
	longFmt = append(longFmt[:36:36], append([]byte{0}, longFmt[36:]...)...)
	odd := append(toneSamples(16000), 0)

	dir := t.TempDir()
	path := filepath.Join(dir, "message.wav")
	for _, c := range []struct {
		name string
		file []byte
		why  string
	}{
		{"not a sound file", []byte("this is not a message"), "shorter than the 44-byte header"},
		{"an empty file", nil, "shorter than the 44-byte header"},
		{"not RIFF", withHeader(func(h *wavHeader) { h.Riff = [4]byte{'R', 'I', 'F', 'X'} }), "not a RIFF/WAVE file"},
		{"a 45-byte header", longFmt, "not the 16 bytes of plain PCM"},
		{"floating point", withHeader(func(h *wavHeader) { h.Format = 3 }), "the format is 3, not PCM"},
		{"stereo", withHeader(func(h *wavHeader) { h.Channels = 2; h.ByteRate = 64000; h.Align = 4 }), "2 channels"},
		{"8 kHz", withHeader(func(h *wavHeader) { h.Rate = 8000; h.ByteRate = 16000 }), "8000 Hz"},
		{"24 bits", withHeader(func(h *wavHeader) { h.Bits = 24; h.ByteRate = 48000; h.Align = 3 }), "24 bits a sample"},
		{"a header that says more samples", withHeader(func(h *wavHeader) { h.DataSize += 2 }), "the header says 64002 bytes of samples, the file holds 64000"},
		{"a file cut short", toneWav(2)[:44+63000], "the header says 64000 bytes of samples, the file holds 63000"},
		{"an odd number of bytes", canonicalHeader(len(odd)).file(odd), "not a whole number of 16-bit samples"},
		{"a wrong RIFF size", withHeader(func(h *wavHeader) { h.RiffSize++ }), "not the one the application writes"},
		{"a wrong byte rate", withHeader(func(h *wavHeader) { h.ByteRate = 16000 }), "not the one the application writes"},
		{"a wrong block align", withHeader(func(h *wavHeader) { h.Align = 4 }), "not the one the application writes"},
		{"half a second", toneWav(0.5), "has 8000 samples, less than the 16000 of one second"},
		{"a second less a sample", canonicalHeader(2 * 15999).file(toneSamples(15999)), "has 15999 samples, less than the 16000"},
		{"a minute and a sample", canonicalHeader(2 * 960001).file(toneSamples(960001)), "more than the 1920044"},
		{"61 seconds", toneWav(61), "more than the 1920044"},
	} {
		require.NoError(t, os.WriteFile(path, c.file, 0o644), c.name)
		line, err := readPrompt(path, maxPromptSamples)
		require.ErrorContains(t, err, c.why, c.name)
		require.Nil(t, line, c.name)
	}

	// The shortest and the longest file the application takes: exactly one
	// and exactly sixty seconds of samples.
	for _, n := range []int{16000, 960000} {
		require.NoError(t, os.WriteFile(path, canonicalHeader(2*n).file(toneSamples(n)), 0o644))
		line, err := readPrompt(path, maxPromptSamples)
		require.NoError(t, err, "%d samples", n)
		require.Len(t, line, n)
	}

	// The good file: its samples, as written.
	require.NoError(t, os.WriteFile(path, toneWav(2), 0o644))
	line, err := readPrompt(path, maxPromptSamples)
	require.NoError(t, err)
	require.Len(t, line, 32000)
	require.Equal(t, int16(binary.LittleEndian.Uint16(data[2*5:])), line[5])

	_, err = readPrompt(filepath.Join(dir, "not-there.wav"), maxPromptSamples)
	require.ErrorIs(t, err, fs.ErrNotExist)
	_, err = readPrompt(dir, maxPromptSamples)
	require.ErrorContains(t, err, "not a regular file")
}

// The length a file may have is the caller's: sixty seconds for a message,
// three minutes for a transfer hold's music.
func TestTheLongestSoundDependsOnItsUse(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sound.wav")
	require.NoError(t, os.WriteFile(path, toneWav(61), 0o644))
	_, err := readPrompt(path, maxPromptSamples)
	require.ErrorContains(t, err, "the file is 1952044 bytes, more than the 1920044 of 60 seconds of sound", "as a message")
	line, err := readPrompt(path, maxMusicSamples)
	require.NoError(t, err, "as music")
	require.Len(t, line, 61*promptRate)

	for _, n := range []int{maxMusicSamples, maxMusicSamples + 1} {
		require.NoError(t, os.WriteFile(path, canonicalHeader(2*n).file(toneSamples(n)), 0o644))
		_, err = readPrompt(path, maxMusicSamples)
		if n == maxMusicSamples {
			require.NoError(t, err, "exactly three minutes")
		} else {
			require.ErrorContains(t, err, "more than the 5760044 of 180 seconds of sound", "three minutes and a sample")
		}
	}
	// Bytes given to decodePrompt directly are held to the same limit.
	_, err = decodePrompt(toneWav(61), maxPromptSamples)
	require.ErrorContains(t, err, "the file is more than 1920044 bytes")
}

// A name that leads out of the folder is refused before anything is read,
// whatever the instruction's pattern already rules out.
func TestAMessageMustLieInsideTheFolder(t *testing.T) {
	conf, dir := withPrompts(t, time.Second, 20*time.Second)
	p := newPrompts(conf.InboundPrompts, true, logger.GetLogger())
	outside := filepath.Join(filepath.Dir(dir), "outside.wav")
	require.NoError(t, os.WriteFile(outside, toneWav(1), 0o644))
	ctx := context.Background()
	for _, rel := range []string{"../outside.wav", testOrg + "/../../outside.wav", testOrg + "/..", "."} {
		frames, err := p.load(ctx, rel, 8000)
		require.ErrorContains(t, err, "not inside the folder", rel)
		require.Nil(t, frames, rel)
	}
	_, err := p.load(ctx, missing, 8000)
	require.ErrorIs(t, err, fs.ErrNotExist)
	require.NoError(t, os.MkdirAll(filepath.Join(dir, missing), 0o755))
	_, err = p.load(ctx, missing, 8000)
	require.ErrorContains(t, err, "not a regular file", "a folder by the name of a message")

	frames, err := p.load(ctx, store(t, dir, toneWav(1)), 8000)
	require.NoError(t, err)
	require.InDelta(t, lineFrames, len(frames), 1)
}

func TestPromptSettings(t *testing.T) {
	log := logger.GetLogger()
	require.Nil(t, newPrompts(config.InboundPromptsConfig{}, true, log), "no folder named: the messages are off")
	require.Nil(t, newPrompts(config.InboundPromptsConfig{Dir: t.TempDir()}, false, log),
		"without the ringing tone there is nothing to play a message with")

	notYet := filepath.Join(t.TempDir(), "not-yet")
	p := newPrompts(config.InboundPromptsConfig{Dir: notYet, After: 2 * time.Second, Every: 20 * time.Second}, true, log)
	require.NotNil(t, p, "a folder that is not there yet does not stop the service")
	require.Equal(t, notYet, p.dir)
	require.Equal(t, 2*time.Second, p.after)
	require.Equal(t, 20*time.Second, p.every)
	require.Equal(t, 5*time.Second, p.again, "the look is repeated after every ring of the ETSI tone")
}

// No instruction ever comes: the caller hears the ringing tone, as without
// the key, and the call goes on.
func TestNoInstructionRingsOnly(t *testing.T) {
	noGoroutineLeft(t)
	conf, _ := withPrompts(t, 60*time.Millisecond, time.Minute)
	ext := newExt(t, conf, 100*time.Millisecond)
	r, inner, l, closed := startCall(t, ext, conf, "SCL_1", 8000, &participant{})
	time.Sleep(500 * time.Millisecond)
	require.Zero(t, l.count(lineFrame), "the caller hears no message")
	require.Greater(t, l.count(toneFrame), 15, "only the ringing tone")
	require.False(t, ready(closed))
	require.Nil(t, inner.output())
	require.NoError(t, r.Close())
	require.Eventually(t, func() bool { return ready(closed) }, time.Second, 2*time.Millisecond,
		"a room the call has left is closed")
}

// A room whose call is joined before it is told anything (LiveKit's real room
// before Connect) has no participant: that is no instruction, and no harm.
func TestNoParticipantIsNoInstruction(t *testing.T) {
	noGoroutineLeft(t)
	conf, _ := withPrompts(t, 60*time.Millisecond, time.Minute)
	ext := newExt(t, conf, 100*time.Millisecond)
	ext.StateHandler(&recorder{}, info("SCL_1", livekit.SIPCallDirection_SCD_INBOUND))
	r := newRoom(ext, newInnerRoom(), logger.GetLogger())
	r.participant = func() attributes { return nil }
	require.NoError(t, r.Connect(context.Background(), conf, sip.RoomConfig{
		Participant: sip.ParticipantConfig{Attributes: map[string]string{livekit.AttrSIPCallID: "SCL_1"}},
	}))
	require.True(t, ready(r.Subscribed()))
	l := &leg{}
	r.WriteOutboundAudioTo(l)
	time.Sleep(300 * time.Millisecond)
	require.Zero(t, l.count(lineFrame))
	require.Greater(t, l.count(toneFrame), 10)
	require.NoError(t, r.Close())
}

func TestWaitMessageBetweenRings(t *testing.T) {
	noGoroutineLeft(t)
	conf, dir := withPrompts(t, 100*time.Millisecond, 200*time.Millisecond)
	ext := newExt(t, conf, 100*time.Millisecond)
	p := &participant{}
	p.serve(says(store(t, dir, toneWav(lineSeconds)), "wait"))
	r, inner, l, closed := startCall(t, ext, conf, "SCL_1", 8000, p)

	// Tone for "after", the message, tone for "every", the message, tone again.
	require.Eventually(t, func() bool { return len(l.runs()) >= 5 }, 5*time.Second, 10*time.Millisecond)
	runs := l.runs()
	require.Equal(t, "tltlt", kinds(runs[:5]))
	require.InDelta(t, 5, runs[0].n, 2, "the first message comes after 100 ms of tone")
	require.InDelta(t, lineFrames, runs[1].n, 2, "the whole message is played")
	require.InDelta(t, 10, runs[2].n, 2, "the next comes after 200 ms of tone")
	require.InDelta(t, lineFrames, runs[3].n, 2)
	require.EqualValues(t, 2, linesPlayed(r), "two messages were played to their end")
	require.Nil(t, inner.output(), "the room's mixer must not write to the leg meanwhile")
	require.False(t, ready(closed), "a waiting caller's call goes on")
	require.NoError(t, r.Close())
}

func TestHangupMessageOnceThenTheCallEnds(t *testing.T) {
	noGoroutineLeft(t)
	conf, dir := withPrompts(t, 100*time.Millisecond, 200*time.Millisecond)
	ext := newExt(t, conf, 100*time.Millisecond)
	p := &participant{}
	p.serve(says(store(t, dir, toneWav(lineSeconds)), "hangup"))
	r, inner, l, closed := startCall(t, ext, conf, "SCL_1", 8000, p)

	// A leg sends the end of what it is given only when more sound comes after
	// it, and the far end plays it a moment later still. The call must outlast
	// the message's last frame, with silence, or the far end loses the
	// message's last word to the BYE.
	require.Eventually(t, func() bool { return l.count(lineFrame) >= lineFrames-2 }, 5*time.Second, 2*time.Millisecond)
	time.Sleep(hangupTail / 3)
	require.False(t, ready(closed), "the call is not ended in the same instant as the last frame")

	require.Eventually(t, func() bool { return ready(closed) }, 5*time.Second, 5*time.Millisecond,
		"after the message the room tells the call it is gone")
	runs := l.runs()
	require.Equal(t, "tls", kinds(runs), "the tone, the message once, then silence to the end")
	require.InDelta(t, 5, runs[0].n, 2)
	require.InDelta(t, lineFrames, runs[1].n, 2)
	require.Equal(t, framesIn(hangupTail), runs[2].n, "the silence that carries the message's last sound out")
	require.Equal(t, livekit.DisconnectReason_CLIENT_INITIATED, r.ClosedReason())
	require.Same(t, l, inner.output(), "the leg went back to the room, which closes it with the call")

	// LiveKit's inbound call then hangs up as for any room that closes.
	require.NoError(t, r.Close())
	require.Len(t, inner.closes, 1)
	require.Same(t, l, inner.outAtClose)
	after := l.frames.Load()
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, after, l.frames.Load())
}

// The instruction comes after the first look, and wrong at first: it is
// picked up at the next look, and the tone goes on as one cadence until then.
func TestAnInstructionThatComesLate(t *testing.T) {
	noGoroutineLeft(t)
	conf, dir := withPrompts(t, 100*time.Millisecond, time.Minute)
	ext := newExt(t, conf, 300*time.Millisecond) // looks at 100, 400, 700 ms
	p := &participant{}
	p.serve(says(missing, "later"))
	rel := store(t, dir, toneWav(lineSeconds))
	r, _, l, closed := startCall(t, ext, conf, "SCL_1", 8000, p)
	time.Sleep(200 * time.Millisecond)
	p.serve(says(rel, "hangup"))

	require.Eventually(t, func() bool { return ready(closed) }, 5*time.Second, 5*time.Millisecond)
	runs := l.runs()
	require.Equal(t, "tls", kinds(runs))
	require.InDelta(t, 20, runs[0].n, 2, "picked up at the second look, 400 ms in")
	require.NoError(t, r.Close())
}

// The first valid instruction holds for the whole call.
func TestTheFirstInstructionWins(t *testing.T) {
	noGoroutineLeft(t)
	conf, dir := withPrompts(t, 60*time.Millisecond, 200*time.Millisecond)
	ext := newExt(t, conf, 100*time.Millisecond)
	p := &participant{}
	p.serve(says(store(t, dir, toneWav(lineSeconds)), "wait"))
	r, _, l, closed := startCall(t, ext, conf, "SCL_1", 8000, p)
	require.Eventually(t, func() bool { return l.count(lineFrame) >= 3 }, 2*time.Second, 2*time.Millisecond)
	p.serve(says(missing, "hangup"))

	require.Eventually(t, func() bool { return len(l.runs()) >= 4 }, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, "tltl", kinds(l.runs()[:4]), "the message is played again, as the first instruction said")
	require.False(t, ready(closed), "and the call is not ended")
	require.NoError(t, r.Close())
}

func TestAMessageFileThatCannotBeUsed(t *testing.T) {
	stereo := canonicalHeader(32000)
	stereo.Channels, stereo.ByteRate, stereo.Align = 2, 64000, 4
	conf, dir := withPrompts(t, 60*time.Millisecond, 200*time.Millisecond)
	bad := store(t, dir, stereo.file(toneSamples(16000)))

	t.Run("wait: the tone alone, for the rest of the call", func(t *testing.T) {
		noGoroutineLeft(t)
		ext := newExt(t, conf, 100*time.Millisecond)
		for i, name := range []string{missing, bad} {
			p := &participant{}
			p.serve(says(name, "wait"))
			r, _, l, closed := startCall(t, ext, conf, "SCL_"+string(rune('a'+i)), 8000, p)
			time.Sleep(600 * time.Millisecond)
			require.Zero(t, l.count(lineFrame), "file %d", i)
			require.Greater(t, l.count(toneFrame), 20, "file %d: the caller still hears the ringing tone", i)
			require.False(t, ready(closed), "file %d", i)
			require.NoError(t, r.Close())
		}
	})
	t.Run("hangup: the call ends at once", func(t *testing.T) {
		noGoroutineLeft(t)
		ext := newExt(t, conf, 100*time.Millisecond)
		for i, name := range []string{missing, bad} {
			p := &participant{}
			p.serve(says(name, "hangup"))
			r, inner, l, closed := startCall(t, ext, conf, "SCL_"+string(rune('a'+i)), 8000, p)
			require.Eventually(t, func() bool { return ready(closed) }, time.Second, 2*time.Millisecond, "file %d", i)
			require.Zero(t, l.count(lineFrame), "file %d", i)
			require.Less(t, l.count(toneFrame), 10, "file %d: right after the first look", i)
			require.Equal(t, livekit.DisconnectReason_CLIENT_INITIATED, r.ClosedReason())
			require.NoError(t, r.Close())
			require.Len(t, inner.closes, 1)
		}
	})
}

// A seller arrives during the first ring: no message, and no hang-up either.
func TestASellerArrivesDuringTheFirstRing(t *testing.T) {
	for _, then := range []string{"wait", "hangup"} {
		t.Run(then, func(t *testing.T) {
			noGoroutineLeft(t)
			conf, dir := withPrompts(t, 300*time.Millisecond, 200*time.Millisecond)
			ext := newExt(t, conf, 100*time.Millisecond)
			p := &participant{}
			p.serve(says(store(t, dir, toneWav(lineSeconds)), then))
			r, inner, l, closed := startCall(t, ext, conf, "SCL_1", 8000, p)
			require.Eventually(t, func() bool { return l.frames.Load() >= 3 }, time.Second, 2*time.Millisecond)

			close(inner.subscribed)
			require.Eventually(t, func() bool { return inner.output() == msdk.PCM16Writer(l) }, time.Second, 2*time.Millisecond)
			after := l.frames.Load()
			time.Sleep(500 * time.Millisecond)
			require.Equal(t, after, l.frames.Load(), "nothing reaches the leg after the handover")
			require.Zero(t, l.count(lineFrame))
			require.False(t, ready(closed), "the seller has the call")
			require.NoError(t, r.Close())
		})
	}
}

// The file is read on the way to the first message. Whoever ends the wait
// holds the call's lock until the player has returned, so a read that takes
// long (a slow disk) must not be what they wait for.
func TestASellerArrivesWhileTheFileIsRead(t *testing.T) {
	for _, then := range []string{"wait", "hangup"} {
		t.Run(then, func(t *testing.T) {
			noGoroutineLeft(t)
			conf, dir := withPrompts(t, 60*time.Millisecond, 200*time.Millisecond)
			ext := newExt(t, conf, 100*time.Millisecond)
			reading, release := make(chan struct{}, 1), make(chan struct{})
			letGo := sync.OnceFunc(func() { close(release) })
			t.Cleanup(letGo)
			ext.prompts.read = func(path string, maxSamples int) (msdk.PCM16Sample, error) {
				reading <- struct{}{}
				<-release // this read does not come back until the test says so
				return readPrompt(path, maxSamples)
			}
			p := &participant{}
			p.serve(says(store(t, dir, toneWav(lineSeconds)), then))
			r, inner, l, closed := startCall(t, ext, conf, "SCL_1", 8000, p)
			select {
			case <-reading:
			case <-time.After(2 * time.Second):
				t.Fatal("the file was never read")
			}

			close(inner.subscribed)
			require.Eventually(t, func() bool { return inner.output() == msdk.PCM16Writer(l) }, time.Second, 2*time.Millisecond,
				"the leg must go to the room at once, file or no file")
			after := l.frames.Load()
			letGo()
			time.Sleep(150 * time.Millisecond)
			require.Equal(t, after, l.frames.Load(), "and the read that came back late plays nothing")
			require.Zero(t, l.count(lineFrame))
			require.False(t, ready(closed))
			require.NoError(t, r.Close())
		})
	}
}

// A seller arrives in the middle of the message: it is cut off there, and a
// "hangup" message does not end the call it did not finish.
func TestASellerArrivesInTheMiddleOfTheMessage(t *testing.T) {
	for _, then := range []string{"wait", "hangup"} {
		t.Run(then, func(t *testing.T) {
			noGoroutineLeft(t)
			conf, dir := withPrompts(t, 60*time.Millisecond, time.Minute)
			ext := newExt(t, conf, 100*time.Millisecond)
			p := &participant{}
			p.serve(says(store(t, dir, toneWav(lineSeconds)), then))
			r, inner, l, closed := startCall(t, ext, conf, "SCL_1", 8000, p)
			require.Eventually(t, func() bool { return l.count(lineFrame) >= 3 }, 2*time.Second, 2*time.Millisecond, "the message must have begun")

			close(inner.subscribed)
			require.Eventually(t, func() bool { return inner.output() == msdk.PCM16Writer(l) }, time.Second, 2*time.Millisecond,
				"the leg must go to the room once someone is there")
			after := l.frames.Load()
			time.Sleep(lineSeconds*time.Second + 200*time.Millisecond) // longer than what was left of the message
			require.Equal(t, after, l.frames.Load(), "no frame of the message may follow the handover")
			require.Less(t, l.count(lineFrame), lineFrames-2, "the message was cut off, not played out")
			require.False(t, ready(closed), "the call goes on with the seller")
			require.Zero(t, l.closes.Load())
			require.NoError(t, r.Close())
		})
	}
}

// A seller arrives in the silence after a "hangup" message, before the call
// has ended: the silence is cut off there, and the call goes on.
func TestASellerArrivesInTheSilenceAfterAHangupMessage(t *testing.T) {
	noGoroutineLeft(t)
	conf, dir := withPrompts(t, 60*time.Millisecond, time.Minute)
	ext := newExt(t, conf, 100*time.Millisecond)
	p := &participant{}
	p.serve(says(store(t, dir, toneWav(lineSeconds)), "hangup"))
	r, inner, l, closed := startCall(t, ext, conf, "SCL_1", 8000, p)
	require.Eventually(t, func() bool { return l.count(quietFrame) >= 2 }, 5*time.Second, 2*time.Millisecond, "the silence must have begun")

	close(inner.subscribed)
	require.Eventually(t, func() bool { return inner.output() == msdk.PCM16Writer(l) }, time.Second, 2*time.Millisecond,
		"the leg must go to the room once someone is there")
	time.Sleep(hangupTail + 200*time.Millisecond) // longer than what was left of the silence
	require.Less(t, l.count(quietFrame), framesIn(hangupTail), "the silence was cut off, not played out")
	require.False(t, ready(closed), "the call goes on with the seller")
	require.Zero(t, l.closes.Load())
	require.NoError(t, r.Close())
}

// The caller hangs up in the middle of the message.
func TestTheCallerHangsUpDuringTheMessage(t *testing.T) {
	for _, then := range []string{"wait", "hangup"} {
		t.Run(then, func(t *testing.T) {
			noGoroutineLeft(t)
			conf, dir := withPrompts(t, 60*time.Millisecond, time.Minute)
			ext := newExt(t, conf, 100*time.Millisecond)
			p := &participant{}
			p.serve(says(store(t, dir, toneWav(lineSeconds)), then))
			r, inner, l, _ := startCall(t, ext, conf, "SCL_1", 8000, p)
			require.Eventually(t, func() bool { return l.count(lineFrame) >= 3 }, 2*time.Second, 2*time.Millisecond)

			require.NoError(t, r.Close())
			require.Same(t, l, inner.outAtClose, "the room must hold the leg's writer when it closes, so that it closes it")
			after := l.frames.Load()
			time.Sleep(150 * time.Millisecond)
			require.Equal(t, after, l.frames.Load())
		})
	}
}

// LiveKit's room goes first (the room was deleted): its reason stands, and
// the call ends as it always has.
func TestTheRoomUnderneathGoesFirst(t *testing.T) {
	noGoroutineLeft(t)
	conf, _ := withPrompts(t, 60*time.Millisecond, time.Minute)
	ext := newExt(t, conf, 100*time.Millisecond)
	r, inner, l, closed := startCall(t, ext, conf, "SCL_1", 8000, &participant{})
	close(inner.gone)
	require.Eventually(t, func() bool { return ready(closed) }, time.Second, 2*time.Millisecond)
	require.Equal(t, livekit.DisconnectReason_ROOM_DELETED, r.ClosedReason())
	require.Eventually(t, func() bool { return inner.output() == msdk.PCM16Writer(l) }, time.Second, 2*time.Millisecond)
	require.NoError(t, r.Close())
}

// Only an inbound room with messages switched on answers Closed with a
// channel of its own; every other room answers with LiveKit's.
func TestClosedIsLiveKitsOwnWhereNoMessageCanEndTheCall(t *testing.T) {
	conf, _ := withPrompts(t, 60*time.Millisecond, time.Minute)
	_, _, out, inner := setup(t, conf, livekit.SIPCallDirection_SCD_OUTBOUND)
	require.True(t, out.Closed() == (<-chan struct{})(inner.gone), "an outbound room")

	_, _, off, inner := setup(t, bothOn(), livekit.SIPCallDirection_SCD_INBOUND)
	require.True(t, off.Closed() == (<-chan struct{})(inner.gone), "an inbound room without inbound_prompts")
	require.Equal(t, livekit.DisconnectReason_ROOM_DELETED, off.ClosedReason())
}

// The file is 16 kHz. The writer a call hands over takes 48 kHz, the room's
// rate, whatever the phone's codec is; the message is fitted to any rate from
// 8 to 48 kHz all the same. Every frame the leg gets, tone or message, is
// 20 ms at the leg's own rate.
func TestTheMessageIsPlayedAtTheLegsSampleRate(t *testing.T) {
	noGoroutineLeft(t)
	conf, dir := withPrompts(t, 60*time.Millisecond, time.Minute)
	rel := store(t, dir, toneWav(lineSeconds))
	ext := newExt(t, conf, 100*time.Millisecond)
	for _, rate := range []int{8000, 16000, sip.RoomSampleRate} {
		p := &participant{}
		p.serve(says(rel, "hangup"))
		r, _, l, closed := startCall(t, ext, conf, "SCL_1", rate, p)
		require.Eventually(t, func() bool { return ready(closed) }, 5*time.Second, 5*time.Millisecond, "at %d Hz", rate)
		require.InDelta(t, lineFrames, l.count(lineFrame), 2, "at %d Hz the message still lasts a second", rate)
		require.Equal(t, []int{rate / 50}, l.frameSizes(), "at %d Hz", rate)
		require.NoError(t, r.Close())
	}
}

// The resampler takes the whole service down when it is asked for a rate it
// cannot work with, so such a rate must be refused before it is asked. That
// this test ends at all is the proof.
func TestRatesTheResamplerCannotTakeNeverReachIt(t *testing.T) {
	line, err := decodePrompt(toneWav(lineSeconds), maxPromptSamples)
	require.NoError(t, err)
	for _, c := range [][2]int{{0, 8000}, {-1, 8000}, {promptRate, 0}, {promptRate, 49}, {1 << 40, 8000}, {promptRate, 96000}, {4000, promptRate}} {
		frames, err := cutFrames(line, c[0], c[1])
		require.ErrorContains(t, err, "both must be 8000 to 48000 Hz", "from %d to %d Hz", c[0], c[1])
		require.Nil(t, frames)
	}
	for _, to := range []int{8000, 16000, 44100, sip.RoomSampleRate} {
		frames, err := cutFrames(line, promptRate, to)
		require.NoError(t, err)
		require.InDelta(t, lineFrames, len(frames), 1, "to %d Hz", to)
	}

	// A leg of a rate that is refused gets the ringing tone, and no message.
	noGoroutineLeft(t)
	conf, dir := withPrompts(t, 60*time.Millisecond, time.Minute)
	ext := newExt(t, conf, 100*time.Millisecond)
	p := &participant{}
	p.serve(says(store(t, dir, toneWav(lineSeconds)), "wait"))
	r, _, l, _ := startCall(t, ext, conf, "SCL_1", 96000, p)
	time.Sleep(300 * time.Millisecond)
	require.Zero(t, l.count(lineFrame))
	require.Greater(t, l.count(toneFrame), 10)
	require.NoError(t, r.Close())
}

// Callers who wait at the same time, on legs of different rates, each read
// their own message.
func TestCallersWaitingAtOnceEachHearTheirOwn(t *testing.T) {
	noGoroutineLeft(t)
	conf, dir := withPrompts(t, 60*time.Millisecond, time.Minute)
	ext := newExt(t, conf, 100*time.Millisecond)
	short, long := store(t, dir, toneWav(1)), store(t, dir, toneWav(1.4))
	type caller struct {
		r      *room
		l      *leg
		frames int
	}
	var callers []caller
	for i, rate := range []int{8000, 8000, 16000, sip.RoomSampleRate, sip.RoomSampleRate, 8000} {
		rel, frames := short, 50
		if i%2 == 1 {
			rel, frames = long, 70
		}
		p := &participant{}
		p.serve(says(rel, "wait"))
		r, _, l, _ := startCall(t, ext, conf, "SCL_"+string(rune('a'+i)), rate, p)
		callers = append(callers, caller{r, l, frames})
	}
	time.Sleep(1700 * time.Millisecond)
	for i, c := range callers {
		require.NoError(t, c.r.Close())
		require.InDelta(t, c.frames, c.l.count(lineFrame), 2, "caller %d", i)
		require.Equal(t, []int{c.l.SampleRate() / 50}, c.l.frameSizes(), "caller %d", i)
	}
}
