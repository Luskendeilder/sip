package callext

import (
	"context"
	"encoding/binary"
	"fmt"
	"slices"
	"strconv"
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

// The sound files of these tests are made of frames of 20 ms that each hold
// one level. Frame i of the music is at musicLevel(i) and every frame of the
// message at messageLevel, so a leg of 16 kHz, which gets the frames exactly
// as they were written, tells which frame of which file it got.
const (
	per16k       = promptRate / 50 // samples in a frame at 16 kHz
	messageLevel = -3000
	testToken    = "xfer-1"
)

func musicLevel(i int) int16 { return int16(100 * (i + 1)) }

// levelsWav is a sound file of one frame for each level.
func levelsWav(levels []int16) []byte {
	data := make([]byte, 2*per16k*len(levels))
	for i, v := range levels {
		for k := range per16k {
			binary.LittleEndian.PutUint16(data[2*(per16k*i+k):], uint16(v))
		}
	}
	return canonicalHeader(len(data)).file(data)
}

// musicWav is music of n frames, frame i at musicLevel(i).
func musicWav(n int) []byte {
	levels := make([]int16, n)
	for i := range levels {
		levels[i] = musicLevel(i)
	}
	return levelsWav(levels)
}

// messageWav is a message of n frames.
func messageWav(n int) []byte {
	levels := make([]int16, n)
	for i := range levels {
		levels[i] = messageLevel
	}
	return levelsWav(levels)
}

// holding is the five attributes as the application sets them; a sound it
// does not have is left out (it sends it as "", which LiveKit deletes).
func holding(token, music, message string, first, every int) map[string]string {
	attrs := map[string]string{HoldAttr: token, HoldFirstAttr: strconv.Itoa(first), HoldEveryAttr: strconv.Itoa(every)}
	if music != "" {
		attrs[HoldMusicAttr] = music
	}
	if message != "" {
		attrs[HoldMessageAttr] = message
	}
	return attrs
}

// hold is the application's hold as the SDK reports it to a leg that was not
// held: every key is new.
func hold(inner *innerRoom, attrs map[string]string) { inner.fire(attrs, attrs) }

// unhold is the application's clear: all five keys removed.
func unhold(inner *innerRoom) {
	inner.fire(map[string]string{HoldAttr: "", HoldMusicAttr: "", HoldMessageAttr: "", HoldFirstAttr: "", HoldEveryAttr: ""},
		map[string]string{livekit.AttrSIPCallID: "SCL_1"})
}

// startHoldNow starts a hold the way onAttributes does, with times below the
// whole seconds of the attributes, which would make slow tests.
func startHoldNow(r *room, in holdInstruction) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.play = r.startHold(r.RoomInterface.WriteOutboundAudioTo(nil), in)
}

// logLines records what a room logs: each line's message and its values.
type logLines struct {
	logger.Logger
	mu    sync.Mutex
	lines []logLine
}

type logLine struct {
	msg    string
	values map[string]any
}

func (l *logLines) record(msg string, err error, keysAndValues []any) {
	values := map[string]any{"error": err}
	for i := 0; i+1 < len(keysAndValues); i += 2 {
		values[fmt.Sprint(keysAndValues[i])] = keysAndValues[i+1]
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, logLine{msg, values})
}

func (l *logLines) Infow(msg string, keysAndValues ...any) {
	l.record(msg, nil, keysAndValues)
	l.Logger.Infow(msg, keysAndValues...)
}

func (l *logLines) Warnw(msg string, err error, keysAndValues ...any) {
	l.record(msg, err, keysAndValues)
	l.Logger.Warnw(msg, err, keysAndValues...)
}

func (l *logLines) Errorw(msg string, err error, keysAndValues ...any) {
	l.record(msg, err, keysAndValues)
	l.Logger.Errorw(msg, err, keysAndValues...)
}

// with is the values of every line with this message, in order.
func (l *logLines) with(msg string) []map[string]any {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []map[string]any
	for _, line := range l.lines {
		if line.msg == msg {
			out = append(out, line.values)
		}
	}
	return out
}

// reasons is the reason of every "transfer hold: stopped" line, in order.
func (l *logLines) reasons() []any {
	var out []any
	for _, v := range l.with("transfer hold: stopped") {
		out = append(out, v["reason"])
	}
	return out
}

// withHold is a service with transfer_hold on, its folder empty yet.
func withHold(t *testing.T) (*Extensions, string) {
	t.Helper()
	conf := &config.Config{}
	conf.TransferHold = config.TransferHoldConfig{Dir: t.TempDir()}
	ext := New(conf, logger.GetLogger(), nil)
	require.NotNil(t, ext.hold)
	return ext, conf.TransferHold.Dir
}

// joined is a dialler call of ext, joined to its room and not answered yet.
func joined(t *testing.T, ext *Extensions) (*room, *innerRoom, *logLines) {
	t.Helper()
	ext.StateHandler(&recorder{}, info("SCL_1", livekit.SIPCallDirection_SCD_OUTBOUND))
	inner := newInnerRoom()
	log := &logLines{Logger: logger.GetLogger()}
	r := newRoom(ext, inner, log)
	require.NoError(t, r.Connect(context.Background(), ext.conf, sip.RoomConfig{
		Participant: sip.ParticipantConfig{Attributes: map[string]string{livekit.AttrSIPCallID: "SCL_1"}},
	}))
	require.NotNil(t, inner.attrsHook, "the room listens for a hold from before the join")
	return r, inner, log
}

// holdCall is a dialler call of ext, answered on a leg of the given rate: the
// leg is the room's, as an outbound call's always is.
func holdCall(t *testing.T, ext *Extensions, rate int) (*room, *innerRoom, *leg, *logLines) {
	t.Helper()
	r, inner, log := joined(t, ext)
	l := &leg{rate: rate}
	require.Nil(t, r.WriteOutboundAudioTo(l))
	require.Same(t, l, inner.output())
	return r, inner, l, log
}

func waitFrames(t *testing.T, l *leg, n int) {
	t.Helper()
	require.Eventually(t, func() bool { return l.frames.Load() >= int64(n) }, 10*time.Second, 5*time.Millisecond,
		"the leg must get %d frames", n)
}

// describe names a frame of a leg of 16 kHz: "0" for silence, "msg" for the
// message, "m7" for frame 7 of the music, "<m7" for it faded in, "m7>" for it
// faded out, and "?" for anything else.
func describe(frame msdk.PCM16Sample) string {
	flat := func(v int16) msdk.PCM16Sample {
		f := make(msdk.PCM16Sample, per16k)
		for k := range f {
			f[k] = v
		}
		return f
	}
	// A linear fade over the frame: the first sample silent and the last at
	// v (in), or the other way round.
	ramp := func(v int16, in bool) msdk.PCM16Sample {
		f := make(msdk.PCM16Sample, per16k)
		for k := range f {
			g := per16k - 1 - k
			if in {
				g = k
			}
			f[k] = int16(int(v) * g / (per16k - 1))
		}
		return f
	}
	music := func(v int16) (int, bool) { return int(v)/100 - 1, v > 0 && v%100 == 0 }
	switch {
	case len(frame) != per16k:
		return "?"
	case slices.Equal(frame, flat(0)):
		return "0"
	case slices.Equal(frame, flat(messageLevel)):
		return "msg"
	}
	if i, ok := music(frame[0]); ok {
		switch {
		case slices.Equal(frame, flat(frame[0])):
			return fmt.Sprintf("m%d", i)
		case slices.Equal(frame, ramp(frame[0], false)):
			return fmt.Sprintf("m%d>", i)
		}
	}
	if v := frame[per16k-1]; slices.Equal(frame, ramp(v, true)) {
		if i, ok := music(v); ok {
			return fmt.Sprintf("<m%d", i)
		}
	}
	return "?"
}

func describeAll(frames []msdk.PCM16Sample) []string {
	out := make([]string, len(frames))
	for i, f := range frames {
		out[i] = describe(f)
	}
	return out
}

func TestTheHoldInstruction(t *testing.T) {
	music := testOrg + "/" + strings.Repeat("ab", 32) + ".wav"
	message := testOrg + "/" + strings.Repeat("cd", 32) + ".wav"
	in, why := parseHold(holding(testToken, music, message, 10, 30))
	require.Empty(t, why)
	require.Equal(t, holdInstruction{token: testToken, music: music, message: message, first: 10 * time.Second, every: 30 * time.Second}, in)

	in, why = parseHold(holding("cmh1x2y3z:A_b.c-9", music, "", 0, 600))
	require.Empty(t, why, "music alone, and the bounds")
	require.Equal(t, holdInstruction{token: "cmh1x2y3z:A_b.c-9", music: music, every: 600 * time.Second}, in)

	in, why = parseHold(holding(strings.Repeat("t", 128), "", message, 600, 5))
	require.Empty(t, why, "a message alone, and the other bounds")
	require.Equal(t, holdInstruction{token: strings.Repeat("t", 128), message: message, first: 600 * time.Second, every: 5 * time.Second}, in)

	for _, attrs := range []map[string]string{
		nil,
		{livekit.AttrSIPCallID: "SCL_1"},
		{HoldAttr: "", HoldMusicAttr: music, HoldFirstAttr: "10", HoldEveryAttr: "30"},
	} {
		in, why := parseHold(attrs)
		require.Zero(t, in)
		require.Empty(t, why, "no token is no hold, and no fault")
	}

	with := func(key, value string) map[string]string {
		attrs := holding(testToken, music, message, 10, 30)
		attrs[key] = value
		return attrs
	}
	without := func(keys ...string) map[string]string {
		attrs := holding(testToken, music, message, 10, 30)
		for _, k := range keys {
			delete(attrs, k)
		}
		return attrs
	}
	for _, c := range []struct {
		name  string
		attrs map[string]string
		why   string
	}{
		{"a token with a space", with(HoldAttr, "xfer 1"), HoldAttr + " is not 1 to 128 of A-Z a-z 0-9 _ . : - (6 bytes)"},
		{"a token of 129 characters", with(HoldAttr, strings.Repeat("t", 129)), HoldAttr + " is not 1 to 128 of A-Z a-z 0-9 _ . : - (129 bytes)"},
		{"a token with a slash", with(HoldAttr, "org/xfer"), HoldAttr + " is not 1 to 128"},
		{"music outside the folder", with(HoldMusicAttr, "../"+strings.Repeat("ab", 32)+".wav"), HoldMusicAttr + " is not <organisation id>/<64 lowercase hex>.wav (71 bytes)"},
		{"a message in upper case", with(HoldMessageAttr, strings.ToUpper(message)), HoldMessageAttr + " is not <organisation id>/<64 lowercase hex>.wav"},
		{"nothing to play", without(HoldMusicAttr, HoldMessageAttr), "neither " + HoldMusicAttr + " nor " + HoldMessageAttr + " is set: there is nothing to play"},
		{"no first", without(HoldFirstAttr), HoldFirstAttr + " is not set"},
		{"no every", without(HoldEveryAttr), HoldEveryAttr + " is not set"},
		{"first below the bounds", with(HoldFirstAttr, "-1"), HoldFirstAttr + " is not a whole number of seconds from 0 to 600 (2 bytes)"},
		{"first above the bounds", with(HoldFirstAttr, "601"), HoldFirstAttr + " is not a whole number of seconds from 0 to 600 (3 bytes)"},
		{"first with a leading zero", with(HoldFirstAttr, "010"), HoldFirstAttr + " is not a whole number"},
		{"first with a plus sign", with(HoldFirstAttr, "+10"), HoldFirstAttr + " is not a whole number"},
		{"first with a unit", with(HoldFirstAttr, "10s"), HoldFirstAttr + " is not a whole number"},
		{"first as a fraction", with(HoldFirstAttr, "1.5"), HoldFirstAttr + " is not a whole number"},
		{"first empty", with(HoldFirstAttr, ""), HoldFirstAttr + " is not a whole number"},
		{"every below the bounds", with(HoldEveryAttr, "4"), HoldEveryAttr + " is not a whole number of seconds from 5 to 600 (1 bytes)"},
		{"every above the bounds", with(HoldEveryAttr, "601"), HoldEveryAttr + " is not a whole number of seconds from 5 to 600"},
		{"two faults", without(HoldFirstAttr, HoldEveryAttr), HoldFirstAttr + " is not set; " + HoldEveryAttr + " is not set"},
	} {
		in, why := parseHold(c.attrs)
		require.Zero(t, in, c.name)
		require.Contains(t, why, c.why, c.name)
		for _, v := range c.attrs {
			if len(v) > 2 {
				require.NotContains(t, why, v, "%s: the log tells the shape, never the value", c.name)
			}
		}
	}
}

// Music alone, on the 48 kHz leg every call hands over: a frame of 960
// samples every 20 ms from the start, and the music starts over at its end.
// The room's mixer is kept from the leg until the hold ends, the hold never
// closes the leg, and nothing reaches the leg once the hold has ended.
func TestHoldMusicOnly(t *testing.T) {
	noGoroutineLeft(t)
	ext, dir := withHold(t)
	levels := make([]int16, 50) // one second: the first half quiet, the second loud
	for i := range levels {
		levels[i] = 1000
		if i >= 25 {
			levels[i] = 3000
		}
	}
	music := store(t, dir, levelsWav(levels))
	r, inner, l, log := holdCall(t, ext, sip.RoomSampleRate)

	start := time.Now()
	hold(inner, holding(testToken, music, "", 10, 30))
	require.Nil(t, inner.output(), "the room's mixer must not write to the leg during the hold")
	require.Equal(t, []map[string]any{{"error": nil, "token": testToken, "music": music, "message": "", "firstS": 10, "everyS": 30}},
		log.with("transfer hold: started"))
	waitFrames(t, l, 1)
	require.Less(t, time.Since(start), 500*time.Millisecond, "the music starts at once")
	before := l.frames.Load()
	time.Sleep(time.Second)
	require.InDelta(t, 50, l.frames.Load()-before, 20, "a frame every 20 ms (wide: a busy machine under -race misses ticks)")
	waitFrames(t, l, 110)

	// Told apart by level: 'q' the quiet half, 'L' the loud one.
	frames := l.written()
	var halves strings.Builder
	var sizes []int
	for _, f := range frames {
		peak := 0
		for _, v := range f {
			peak = max(peak, int(v), -int(v))
		}
		halves.WriteByte("qL"[min(peak/2000, 1)])
		if !slices.Contains(sizes, len(f)) {
			sizes = append(sizes, len(f))
		}
	}
	require.Equal(t, []int{sip.RoomSampleRate / 50}, sizes)
	var runs []run
	for _, k := range []byte(halves.String()) {
		if len(runs) > 0 && runs[len(runs)-1].kind == k {
			runs[len(runs)-1].n++
		} else {
			runs = append(runs, run{kind: k, n: 1})
		}
	}
	require.Equal(t, "qLqL", kinds(runs[:4]), "the music starts over at its end")
	for _, rn := range runs[:4] {
		require.InDelta(t, 25, rn.n, 2, "half a second each")
	}

	unhold(inner)
	require.Same(t, l, inner.output(), "the leg goes back to the room")
	after := l.frames.Load()
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, after, l.frames.Load(), "no frame may follow the end of the hold")
	require.Zero(t, l.closes.Load(), "the leg is the call's: the hold never closes it")
	stopped := log.with("transfer hold: stopped")
	require.Len(t, stopped, 1)
	require.Equal(t, "cleared", stopped[0]["reason"])
	require.Equal(t, testToken, stopped[0]["token"])
	require.EqualValues(t, 0, stopped[0]["messages"])
	require.NoError(t, r.Close())
	require.Zero(t, l.closes.Load())
}

// Music and a message, frame by frame: music for first, the last frame faded
// out; the message; 300 ms of silence; music again from the frame where it
// paused, faded in, for every, and across the end of the music; the message
// again.
func TestHoldMusicAndMessage(t *testing.T) {
	noGoroutineLeft(t)
	ext, dir := withHold(t)
	music, message := store(t, dir, musicWav(50)), store(t, dir, messageWav(50))
	r, inner, l, log := holdCall(t, ext, promptRate)

	startHoldNow(r, holdInstruction{token: testToken, music: music, message: message,
		first: 900 * time.Millisecond, every: 200 * time.Millisecond})
	var want []string
	add := func(what string, n int) {
		for range n {
			want = append(want, what)
		}
	}
	addMusic := func(from, n int, afterMessage bool) {
		for i := range n {
			what := fmt.Sprintf("m%d", (from+i)%50)
			if afterMessage && i == 0 {
				what = "<" + what
			}
			if i == n-1 {
				what += ">"
			}
			want = append(want, what)
		}
	}
	addMusic(0, 45, false)
	add("msg", 50)
	add("0", 15)
	addMusic(45, 10, true) // m45 to m49, then m0 to m4
	add("msg", 50)
	add("0", 15)
	want = append(want, "<m5")
	waitFrames(t, l, len(want))
	require.Equal(t, want, describeAll(l.written())[:len(want)])

	unhold(inner)
	stopped := log.with("transfer hold: stopped")
	require.Len(t, stopped, 1)
	require.Equal(t, "cleared", stopped[0]["reason"])
	require.EqualValues(t, 2, stopped[0]["messages"], "two messages were played to their end")
	require.NoError(t, r.Close())
}

// A message alone: silence for first, the message, and silence until the
// next.
func TestHoldMessageOnly(t *testing.T) {
	noGoroutineLeft(t)
	ext, dir := withHold(t)
	message := store(t, dir, messageWav(50))
	r, inner, l, log := holdCall(t, ext, promptRate)

	startHoldNow(r, holdInstruction{token: testToken, message: message, first: 100 * time.Millisecond, every: 200 * time.Millisecond})
	waitFrames(t, l, 5+50+15+10+1)
	got := describeAll(l.written())
	var gotRuns []string
	for i, what := range got {
		if i == 0 || what != got[i-1] {
			gotRuns = append(gotRuns, what)
		}
	}
	require.Equal(t, []string{"0", "msg", "0", "msg"}, gotRuns[:4])
	require.Equal(t, slices.Repeat([]string{"0"}, 5), got[:5], "silence for first")
	require.Equal(t, slices.Repeat([]string{"msg"}, 50), got[5:55])
	require.Equal(t, slices.Repeat([]string{"0"}, 25), got[55:80], "the gap, then silence for every")
	require.Equal(t, "msg", got[80])

	unhold(inner)
	require.Same(t, l, inner.output())
	require.EqualValues(t, 1, log.with("transfer hold: stopped")[0]["messages"])
	require.NoError(t, r.Close())
}

// The token decides. The same token again, or a change of the other keys
// alone, is the same hold: it is not started over. A new token is a new
// hold, from the beginning of the music. No token ends it.
func TestTheHoldsToken(t *testing.T) {
	noGoroutineLeft(t)
	ext, dir := withHold(t)
	music := store(t, dir, musicWav(50))
	r, inner, l, log := holdCall(t, ext, promptRate)

	first := holding(testToken, music, "", 10, 30)
	hold(inner, first)
	waitFrames(t, l, 10)
	inner.fire(map[string]string{HoldAttr: testToken}, first)
	changed := holding(testToken, music, "", 10, 45)
	inner.fire(map[string]string{HoldEveryAttr: "45"}, changed)
	waitFrames(t, l, 25)
	hold(inner, holding("xfer-2", music, "", 10, 30))
	require.Nil(t, inner.output(), "the leg goes straight from one hold to the next")
	waitFrames(t, l, int(l.frames.Load())+5)
	unhold(inner)
	require.Same(t, l, inner.output())

	got := describeAll(l.written())
	again := slices.Index(got[1:], "m0") + 1
	require.GreaterOrEqual(t, again, 25, "the first hold played on from where it was")
	for i, what := range got[:again] {
		require.Equal(t, fmt.Sprintf("m%d", i), what)
	}
	for i, what := range got[again:] {
		require.Equal(t, fmt.Sprintf("m%d", i), what, "the new hold starts at the beginning of the music")
	}
	require.Len(t, log.with("transfer hold: started"), 2)
	require.Equal(t, []any{"replaced", "cleared"}, log.reasons())
	require.Equal(t, testToken, log.with("transfer hold: stopped")[0]["token"])
	require.Equal(t, "xfer-2", log.with("transfer hold: stopped")[1]["token"])
	require.NoError(t, r.Close())
}

// However a hold ends, the leg goes back to the room, no frame follows, and
// the leg is never closed by the hold.
func TestHowAHoldEnds(t *testing.T) {
	for _, c := range []struct {
		name, reason string
		end          func(t *testing.T, r *room, inner *innerRoom, l *leg)
	}{
		{"the application clears it", "cleared", func(t *testing.T, r *room, inner *innerRoom, l *leg) {
			unhold(inner)
			require.Same(t, l, inner.output())
		}},
		{"the room closes", "room-closed", func(t *testing.T, r *room, inner *innerRoom, l *leg) {
			close(inner.gone)
			require.Eventually(t, func() bool { return inner.output() == msdk.PCM16Writer(l) }, time.Second, 2*time.Millisecond)
		}},
		{"the customer hangs up", "call-ended", func(t *testing.T, r *room, inner *innerRoom, l *leg) {
			require.NoError(t, r.Close())
			require.Same(t, l, inner.outAtClose, "the room must hold the leg's writer when it closes, so that it closes it")
		}},
		{"the call hands over another writer", "output-changed", func(t *testing.T, r *room, inner *innerRoom, l *leg) {
			other := &leg{rate: sip.RoomSampleRate}
			require.Same(t, l, r.WriteOutboundAudioTo(other), "the writer in place is the one the hold held")
			require.Same(t, other, inner.output())
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			noGoroutineLeft(t)
			ext, dir := withHold(t)
			music, message := store(t, dir, musicWav(50)), store(t, dir, messageWav(50))
			r, inner, l, log := holdCall(t, ext, sip.RoomSampleRate)
			hold(inner, holding(testToken, music, message, 0, 5))
			waitFrames(t, l, 5)
			c.end(t, r, inner, l)
			require.Equal(t, []any{c.reason}, log.reasons())
			after := l.frames.Load()
			time.Sleep(100 * time.Millisecond)
			require.Equal(t, after, l.frames.Load(), "no frame may follow the end of the hold")
			require.Zero(t, l.closes.Load())
			require.NoError(t, r.Close())
		})
	}
}

// A hold that comes while the inbound waiting player still holds the leg
// takes the leg from it. The ringing stops for good (reason "hold"): after
// the hold the leg goes to the room, and nothing rings again.
func TestAHoldTakesTheLegFromTheWaitingPlayer(t *testing.T) {
	noGoroutineLeft(t)
	conf := bothOn()
	conf.TransferHold = config.TransferHoldConfig{Dir: t.TempDir()}
	ext := New(conf, logger.GetLogger(), nil)
	music := store(t, conf.TransferHold.Dir, musicWav(50))
	ext.StateHandler(&recorder{}, info("SCL_1", livekit.SIPCallDirection_SCD_INBOUND))
	inner := newInnerRoom()
	log := &logLines{Logger: logger.GetLogger()}
	r := newRoom(ext, inner, log)
	require.NoError(t, r.Connect(context.Background(), conf, sip.RoomConfig{
		Participant: sip.ParticipantConfig{Attributes: map[string]string{livekit.AttrSIPCallID: "SCL_1"}},
	}))
	require.True(t, ready(r.Subscribed()))
	l := &leg{rate: promptRate}
	require.Nil(t, r.WriteOutboundAudioTo(l))
	require.Eventually(t, func() bool { return l.count(toneFrame) >= 3 }, time.Second, 2*time.Millisecond)

	hold(inner, holding(testToken, music, "", 10, 30))
	rang := log.with("inbound ringback: stopped")
	require.Len(t, rang, 1)
	require.Equal(t, "hold", rang[0]["reason"])
	require.Nil(t, inner.output())
	tones := l.count(toneFrame)
	held := l.frames.Load()
	waitFrames(t, l, int(held)+10)
	require.Equal(t, tones, l.count(toneFrame), "no ring once the hold has the leg")
	require.Equal(t, []string{"m0", "m1", "m2"}, describeAll(l.written()[held:held+3]))

	unhold(inner)
	require.Same(t, l, inner.output(), "after the hold the leg goes to the room")
	after := l.frames.Load()
	close(inner.subscribed)
	time.Sleep(150 * time.Millisecond)
	require.Equal(t, after, l.frames.Load(), "and the tone never comes back")
	require.Len(t, log.with("inbound ringback: started (until first subscribed track)"), 1)
	require.Len(t, log.with("inbound ringback: stopped"), 1)
	require.NoError(t, r.Close())
}

// A hold that cannot be played as the application set it is refused whole,
// with the reason in the log, and the customer hears nothing of it: the leg
// stays with the room, or goes back to it.
func TestARefusedHold(t *testing.T) {
	stereo := canonicalHeader(32000)
	stereo.Channels, stereo.ByteRate, stereo.Align = 2, 64000, 4
	for _, c := range []struct {
		name  string
		rate  int
		attrs func(t *testing.T, dir string) map[string]string
		why   string
		taken bool   // the player took the leg, and then found the fault
		error string // what the file's reader said, for a file that cannot be used
	}{
		{"music that is not there", promptRate, func(t *testing.T, dir string) map[string]string {
			return holding(testToken, missing, "", 10, 30)
		}, "the music file cannot be used", true, "no such file"},
		{"music not in the application's format", promptRate, func(t *testing.T, dir string) map[string]string {
			return holding(testToken, store(t, dir, stereo.file(toneSamples(16000))), store(t, dir, messageWav(50)), 10, 30)
		}, "the music file cannot be used", true, "2 channels"},
		{"music of 181 seconds", promptRate, func(t *testing.T, dir string) map[string]string {
			return holding(testToken, store(t, dir, toneWav(181)), "", 10, 30)
		}, "the music file cannot be used", true, "more than the 5760044 of 180 seconds of sound"},
		{"a message of 61 seconds", promptRate, func(t *testing.T, dir string) map[string]string {
			return holding(testToken, store(t, dir, musicWav(50)), store(t, dir, toneWav(61)), 10, 30)
		}, "the message file cannot be used", true, "more than the 1920044 of 60 seconds of sound"},
		{"a leg the resampler cannot take", 96000, func(t *testing.T, dir string) map[string]string {
			return holding(testToken, store(t, dir, musicWav(50)), "", 10, 30)
		}, "the leg takes 96000 Hz, not 8000 to 48000 Hz", true, ""},
		{"a value out of bounds", promptRate, func(t *testing.T, dir string) map[string]string {
			return holding(testToken, store(t, dir, musicWav(50)), "", 10, 1)
		}, HoldEveryAttr + " is not a whole number of seconds from 5 to 600 (1 bytes)", false, ""},
		{"nothing to play", promptRate, func(t *testing.T, dir string) map[string]string {
			return holding(testToken, "", "", 10, 30)
		}, "neither " + HoldMusicAttr + " nor " + HoldMessageAttr + " is set: there is nothing to play", false, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			noGoroutineLeft(t)
			ext, dir := withHold(t)
			r, inner, l, log := holdCall(t, ext, c.rate)
			hold(inner, c.attrs(t, dir))
			require.Eventually(t, func() bool { return len(log.with("transfer hold: refused")) == 1 }, 5*time.Second, 2*time.Millisecond)
			refused := log.with("transfer hold: refused")[0]
			require.Equal(t, c.why, refused["why"])
			require.Eventually(t, func() bool { return inner.output() == msdk.PCM16Writer(l) }, time.Second, 2*time.Millisecond,
				"the leg stays with the room, or goes back to it")
			if c.error != "" {
				require.ErrorContains(t, refused["error"].(error), c.error)
				require.NotEmpty(t, refused["file"], "the file is named")
			}
			if c.taken {
				require.Equal(t, []any{"unplayable"}, log.reasons(), "the player gives the leg straight back")
			} else {
				require.Empty(t, log.with("transfer hold: started"), "a malformed hold never takes the leg")
			}
			time.Sleep(60 * time.Millisecond)
			require.Zero(t, l.frames.Load(), "the customer hears nothing of the hold")
			require.NoError(t, r.Close())
		})
	}
}

// Without transfer_hold every hold is refused, and the leg stays with the
// room: the customer hears the silence of a hold without this key.
func TestAHoldWithTheKeyOff(t *testing.T) {
	noGoroutineLeft(t)
	ext := New(&config.Config{}, logger.GetLogger(), nil)
	require.Nil(t, ext.hold)
	r, inner, l, log := holdCall(t, ext, promptRate)
	hold(inner, holding(testToken, missing, "", 10, 30))
	refused := log.with("transfer hold: refused")
	require.Len(t, refused, 1)
	require.Equal(t, "transfer_hold is off", refused[0]["why"])
	require.Same(t, l, inner.output())
	unhold(inner)
	require.Same(t, l, inner.output())
	require.Empty(t, log.with("transfer hold: started"))
	require.Empty(t, log.with("transfer hold: stopped"))
	require.NoError(t, r.Close())
}

// A customer is answered before anyone can hold them. A hold before the leg
// is there takes nothing, and the leg, when it comes, goes to the room.
func TestAHoldBeforeTheLegIsThere(t *testing.T) {
	noGoroutineLeft(t)
	ext, dir := withHold(t)
	r, inner, log := joined(t, ext)
	hold(inner, holding(testToken, store(t, dir, musicWav(50)), "", 10, 30))
	refused := log.with("transfer hold: refused")
	require.Len(t, refused, 1)
	require.Equal(t, "no leg is attached to the room yet", refused[0]["why"])
	require.Empty(t, log.with("transfer hold: started"))

	l := &leg{rate: promptRate}
	require.Nil(t, r.WriteOutboundAudioTo(l))
	require.Same(t, l, inner.output())
	time.Sleep(60 * time.Millisecond)
	require.Zero(t, l.frames.Load())
	require.NoError(t, r.Close())
}

// A new token that is refused still ends the hold before it: the leg goes
// back to the room.
func TestARefusedHoldEndsTheOneBefore(t *testing.T) {
	noGoroutineLeft(t)
	ext, dir := withHold(t)
	music := store(t, dir, musicWav(50))
	r, inner, l, log := holdCall(t, ext, promptRate)
	hold(inner, holding(testToken, music, "", 10, 30))
	waitFrames(t, l, 3)
	hold(inner, holding("xfer 2", music, "", 10, 30))
	require.Same(t, l, inner.output())
	require.Equal(t, []any{"replaced"}, log.reasons())
	require.Contains(t, log.with("transfer hold: refused")[0]["why"], HoldAttr+" is not 1 to 128")
	require.NoError(t, r.Close())
}

// The files are read on the way to the first frame. Whoever ends the hold
// holds the call's lock until the player has returned, so a read that takes
// long (a slow disk) must not be what they wait for.
func TestAHoldEndsWhileItsFileIsRead(t *testing.T) {
	noGoroutineLeft(t)
	ext, dir := withHold(t)
	reading, release := make(chan struct{}, 1), make(chan struct{})
	letGo := sync.OnceFunc(func() { close(release) })
	t.Cleanup(letGo)
	ext.hold.read = func(path string, maxSamples int) (msdk.PCM16Sample, error) {
		reading <- struct{}{}
		<-release // this read does not come back until the test says so
		return readPrompt(path, maxSamples)
	}
	music := store(t, dir, musicWav(50))
	r, inner, l, log := holdCall(t, ext, promptRate)
	hold(inner, holding(testToken, music, "", 10, 30))
	select {
	case <-reading:
	case <-time.After(2 * time.Second):
		t.Fatal("the file was never read")
	}

	ended := make(chan struct{})
	go func() {
		unhold(inner)
		close(ended)
	}()
	select {
	case <-ended:
	case <-time.After(time.Second):
		t.Fatal("the end of the hold waited for the disk")
	}
	require.Same(t, l, inner.output())
	letGo()
	time.Sleep(100 * time.Millisecond)
	require.Zero(t, l.frames.Load(), "the read that came back late plays nothing")
	require.Equal(t, []any{"cleared"}, log.reasons())
	require.Empty(t, log.with("transfer hold: refused"))
	require.NoError(t, r.Close())
}
