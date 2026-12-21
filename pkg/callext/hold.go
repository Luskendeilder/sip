package callext

import (
	"context"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	msdk "github.com/livekit/media-sdk"
	"github.com/livekit/protocol/logger"

	"github.com/livekit/sip/pkg/config"
)

const (
	// HoldAttr and the four attributes after it are how the application holds
	// a customer on a warm transfer. It sets them on the customer's own
	// participant (the predial-* or inbound-* leg) in the same UpdateParticipant
	// that stops the customer hearing the room, and clears them ("") in the one
	// that lets the customer hear it again. The names are byte-identical with
	// the application's (apps/server/src/voice/config/constants.ts in
	// tilbyderen-web-enkel), and apart from PromptFileAttr and PromptThenAttr.
	//
	// HoldAttr is the hold's token, the transfer's id: the customer is held
	// while it is set. HoldMusicAttr and HoldMessageAttr name the music and the
	// message, relative to transfer_hold.dir and in the form of PromptFileAttr;
	// one of them may be left out. HoldFirstAttr is the whole seconds from the
	// start of the hold to the first message, and HoldEveryAttr the whole
	// seconds of music between the end of one message (and holdMessageGap) and
	// the start of the next.
	HoldAttr        = "tilbyderen.hold"
	HoldMusicAttr   = "tilbyderen.hold_music"
	HoldMessageAttr = "tilbyderen.hold_message"
	HoldFirstAttr   = "tilbyderen.hold_first"
	HoldEveryAttr   = "tilbyderen.hold_every"

	// maxMusicSamples is the longest music the application stores: three
	// minutes. A message is at most maxPromptSamples, as on an inbound call.
	maxMusicSamples = 180 * promptRate

	// holdMessageGap is the silence after each message, so that the music does
	// not run into its last word.
	holdMessageGap = 300 * time.Millisecond

	// The bounds of HoldFirstAttr and HoldEveryAttr, in whole seconds. The
	// application sends 10 and the admin's choice of 15 to 60.
	minHoldFirst = 0
	maxHoldFirst = 600
	minHoldEvery = 5
	maxHoldEvery = 600
)

// holdTokenPattern is what HoldAttr must hold.
var holdTokenPattern = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,128}$`)

// holdInstruction is one hold, as the application set it.
type holdInstruction struct {
	token          string
	music, message string // relative to transfer_hold.dir; "" for none
	first, every   time.Duration
}

// parseHold reads the five attributes, all or nothing: a hold with any fault
// is refused whole, and why says what is wrong, by the shape of the values and
// never by the values. Without a token there is no hold, and neither an
// instruction nor a fault.
func parseHold(attrs map[string]string) (in holdInstruction, why string) {
	token := attrs[HoldAttr]
	if token == "" {
		return holdInstruction{}, ""
	}
	var faults []string
	if !holdTokenPattern.MatchString(token) {
		faults = append(faults, fmt.Sprintf("%s is not 1 to 128 of A-Z a-z 0-9 _ . : - (%d bytes)", HoldAttr, len(token)))
	}
	music, message := attrs[HoldMusicAttr], attrs[HoldMessageAttr]
	for _, f := range [...]struct{ key, value string }{{HoldMusicAttr, music}, {HoldMessageAttr, message}} {
		if f.value != "" && !promptFilePattern.MatchString(f.value) {
			faults = append(faults, fmt.Sprintf("%s is not <organisation id>/<64 lowercase hex>.wav (%d bytes)", f.key, len(f.value)))
		}
	}
	if music == "" && message == "" {
		faults = append(faults, fmt.Sprintf("neither %s nor %s is set: there is nothing to play", HoldMusicAttr, HoldMessageAttr))
	}
	// Whole seconds in plain decimal: "010", "+10" and "10s" are refused.
	seconds := func(key string, lo, hi int) time.Duration {
		v, set := attrs[key]
		n, err := strconv.Atoi(v)
		switch {
		case !set:
			faults = append(faults, key+" is not set")
		case err != nil || strconv.Itoa(n) != v || n < lo || n > hi:
			faults = append(faults, fmt.Sprintf("%s is not a whole number of seconds from %d to %d (%d bytes)", key, lo, hi, len(v)))
		}
		return time.Duration(n) * time.Second
	}
	first := seconds(HoldFirstAttr, minHoldFirst, maxHoldFirst)
	every := seconds(HoldEveryAttr, minHoldEvery, maxHoldEvery)
	if len(faults) > 0 {
		return holdInstruction{}, strings.Join(faults, "; ")
	}
	return holdInstruction{token: token, music: music, message: message, first: first, every: every}, ""
}

// holds is the transfer_hold key at work: where the sound files are.
type holds struct {
	dir string

	// read reads a sound file. A field so that a test can stand in for a slow
	// disk.
	read func(path string, maxSamples int) (msdk.PCM16Sample, error)
}

// newHolds returns nil when no folder is named: every hold is refused.
func newHolds(conf config.TransferHoldConfig, log logger.Logger) *holds {
	if conf.Dir == "" {
		return nil
	}
	h := &holds{dir: conf.Dir, read: readPrompt}
	// The folder need not be there yet: the application makes it when it
	// stores the first sound. Say so now, so that a mount that is missing is
	// seen at startup and not first in a held customer's call.
	if info, err := os.Stat(h.dir); err != nil || !info.IsDir() {
		log.Warnw("transfer hold: the folder is not there (yet); until it is, every hold is refused", err, "dir", h.dir)
	} else {
		log.Infow("transfer hold: on", "dir", h.dir)
	}
	return h
}

// onAttributes is told by LiveKit's room of every change to the attributes of
// the call's own participant (Room.SetAttributesHook in pkg/sip/room.go). It
// acts only when HoldAttr changed, and then reads the hold from current, once:
// the other four are not looked at again while the token stays.
//
// The token decides. The same token is the same hold, and nothing happens. No
// token ends the hold (cleared) and gives the leg back to the room. A new
// token ends the hold that plays (replaced) and starts the new one from its
// beginning.
//
// A hold takes the leg from the room, or from the waiting player if that still
// holds it (it then stops for good, with the reason "hold"). The room's mixer
// never writes to the leg while the hold plays, and LiveKit stops the customer
// hearing the room in the same request, so whichever of the two arrives first,
// the customer hears nothing of the consult.
//
// A hold that cannot be played as the application set it is refused whole,
// and the leg stays with the room: the customer hears the silence of a hold
// without this key.
//
// It runs on the SDK's goroutine, at the join even before LiveKit's room is
// stored, so it asks the SDK for nothing: current is what the SDK handed over.
func (r *room) onAttributes(changed, current map[string]string) {
	if _, ok := changed[HoldAttr]; !ok {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return
	}
	token := current[HoldAttr]
	var leg msdk.PCM16Writer // the leg, when the hold that played gave it up
	if pb := r.play; pb != nil && pb.kind == kindHold {
		if pb.token == token {
			return
		}
		reason := "replaced"
		if token == "" {
			reason = "cleared"
		}
		leg = r.endPlayLocked(reason)
	}
	if token == "" {
		if leg != nil {
			r.RoomInterface.WriteOutboundAudioTo(leg)
		}
		return
	}
	in, why := parseHold(current)
	if r.ext.hold == nil {
		why = "transfer_hold is off"
	}
	if why == "" && leg == nil {
		if r.play != nil {
			leg = r.endPlayLocked("hold")
		} else if leg = r.RoomInterface.WriteOutboundAudioTo(nil); leg == nil {
			why = "no leg is attached to the room yet"
		}
	}
	if why != "" {
		r.log.Warnw("transfer hold: refused", nil, "why", why)
		if leg != nil {
			r.RoomInterface.WriteOutboundAudioTo(leg)
		}
		return
	}
	r.play = r.startHold(leg, in)
}

// startHold plays a hold into the leg, and gives the leg back to the room when
// the room closes or the hold cannot go on. Everything else that ends a hold
// (the token, the call, a change of output) ends it under r.mu. There is no
// time limit: the call's own one applies.
func (r *room) startHold(leg msdk.PCM16Writer, in holdInstruction) *playback {
	ctx, cancel := context.WithCancel(context.Background())
	pb := &playback{kind: kindHold, token: in.token, leg: leg, started: time.Now(), cancel: cancel,
		played: make(chan struct{}), over: make(chan struct{})}
	// Logged before the player starts, so that a refusal of its own (a file it
	// cannot use) always comes after this line.
	r.log.Infow("transfer hold: started", "token", in.token, "music", in.music, "message", in.message,
		"firstS", int(in.first/time.Second), "everyS", int(in.every/time.Second))
	go r.playHold(ctx, pb, in)
	go func() {
		var reason string
		select {
		case <-r.RoomInterface.Closed():
			reason = "room-closed"
		case <-pb.over:
			reason = "unplayable"
		case <-ctx.Done():
			return // ended under r.mu
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.play != pb {
			return
		}
		r.RoomInterface.WriteOutboundAudioTo(r.endPlayLocked(reason))
	}()
	return pb
}

// playHold is what a held customer hears: the music (or silence, without
// music) for first, the message, holdMessageGap of silence, the music again
// from where it paused for every, the message again, and so on. Without a
// message the music plays on its own. The music starts over at its end.
//
// One frame of 20 ms goes to the leg on each tick, and the count of frames is
// the clock, so the message comes after exactly first of music however late a
// tick is. The last frame of music before a message fades out and the first
// one after it fades in, so that the pause does not click.
//
// Both files are read, at 16 kHz, before the first frame: off this goroutine,
// and given up when ctx ends (see loadClip). A file that cannot be used, a
// leg of a rate the resampler cannot take, or a leg that takes no more sound
// ends the hold: pb.over is closed, and the watcher gives the leg back.
//
// It returns when ctx is cancelled. Once it has returned (pb.played), no
// further frame can reach the leg.
func (r *room) playHold(ctx context.Context, pb *playback, in holdInstruction) {
	defer close(pb.played)
	refuse := func(why string, err error, keysAndValues ...any) {
		r.log.Warnw("transfer hold: refused", err, append([]any{"token", in.token, "why", why}, keysAndValues...)...)
		close(pb.over)
	}
	// Asked of the resampler for a rate it cannot take, LiveKit's media code
	// takes the whole service down (see cutFrames).
	if rate := pb.leg.SampleRate(); rate < minPromptRate || rate > maxPromptRate {
		refuse(fmt.Sprintf("the leg takes %d Hz, not %d to %d Hz", rate, minPromptRate, maxPromptRate), nil)
		return
	}
	h := r.ext.hold
	load := func(what, rel string, maxSamples int) (msdk.PCM16Sample, bool) {
		if rel == "" {
			return nil, true
		}
		clip, err := loadClip(ctx, h.read, h.dir, rel, maxSamples)
		if err != nil && ctx.Err() == nil {
			refuse("the "+what+" file cannot be used", err, "file", rel)
		}
		return clip, err == nil
	}
	music, ok := load("music", in.music, maxMusicSamples)
	if !ok {
		return
	}
	message, ok := load("message", in.message, maxPromptSamples)
	if !ok {
		return
	}

	// The leg is the call's own: the resampler's Close sends its last samples
	// on, before pb.played is closed, and must not close the leg.
	out := msdk.ResampleWriter(msdk.NopCloser[msdk.PCM16Sample](pb.leg), promptRate)
	defer out.Close()
	tick := time.NewTicker(msdk.DefFrameDur)
	defer tick.Stop()
	write := func(frame msdk.PCM16Sample) bool {
		select {
		case <-ctx.Done():
			return false
		case <-tick.C:
		}
		if err := out.WriteSample(frame); err != nil {
			if ctx.Err() == nil {
				r.log.Warnw("transfer hold: the leg takes no more sound", err, "token", in.token)
				close(pb.over)
			}
			return false
		}
		return true
	}

	per := promptRate / msdk.DefFramesPerSec // samples in a frame
	musicFrames := (len(music) + per - 1) / per
	pos := 0 // the music's next frame
	// playMusic plays n frames of the music from where it paused (silence
	// without music); n < 0 plays on for good. The first frame fades in after
	// a message, and the last fades out before one.
	playMusic := func(n int, afterMessage bool) bool {
		for i := 0; n < 0 || i < n; i++ {
			var frame msdk.PCM16Sample
			if musicFrames == 0 {
				frame = make(msdk.PCM16Sample, per)
			} else {
				frame = frameOf(music, pos, per)
				pos = (pos + 1) % musicFrames
				switch {
				case afterMessage && i == 0:
					frame = faded(frame, true)
				case i == n-1:
					frame = faded(frame, false)
				}
			}
			if !write(frame) {
				return false
			}
		}
		return true
	}
	if len(message) == 0 {
		playMusic(-1, false)
		return
	}
	if !playMusic(framesIn(in.first), false) {
		return
	}
	for {
		for i := range (len(message) + per - 1) / per {
			if !write(frameOf(message, i, per)) {
				return
			}
		}
		pb.lines.Add(1)
		for range framesIn(holdMessageGap) {
			if !write(make(msdk.PCM16Sample, per)) {
				return
			}
		}
		if !playMusic(framesIn(in.every), true) {
			return
		}
	}
}

// frameOf is frame i of a clip, per samples long: a view of the clip, or for
// a last frame that the clip does not fill, a copy filled up with silence.
func frameOf(clip msdk.PCM16Sample, i, per int) msdk.PCM16Sample {
	start := i * per
	end := min(start+per, len(clip))
	if end-start == per {
		return clip[start:end:end] // a writer that appends to a frame must not reach the next one
	}
	frame := make(msdk.PCM16Sample, per)
	copy(frame, clip[start:end])
	return frame
}

// faded is a copy of a frame whose level rises across it from nothing to full
// (in), or falls from full to nothing: a straight line, one frame long. The
// clip itself is never written.
func faded(frame msdk.PCM16Sample, in bool) msdk.PCM16Sample {
	last := len(frame) - 1
	out := make(msdk.PCM16Sample, len(frame))
	for k, v := range frame {
		gain := last - k
		if in {
			gain = k
		}
		out[k] = int16(int(v) * gain / last)
	}
	return out
}
