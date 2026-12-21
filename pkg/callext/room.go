package callext

import (
	"context"
	"errors"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	msdk "github.com/livekit/media-sdk"
	"github.com/livekit/media-sdk/tones"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"

	"github.com/livekit/sip/pkg/config"
	"github.com/livekit/sip/pkg/sip"
)

const (
	// maxRingback bounds the ringing tone. Nothing should ring for longer than
	// the application keeps a caller queued (90 s today); this is a safety net.
	maxRingback = 10 * time.Minute
	// hangupTail is the silence that follows a "hangup" message before the
	// service ends the call. The leg does not send the end of what it is given
	// until more sound comes after it (it resamples, and it sends whole
	// frames), and the far end plays what it gets a moment later (the network,
	// and its own buffer): a BYE sent right after the message's last frame
	// cuts the last word off in the caller's ear.
	hangupTail = 300 * time.Millisecond
	// ringVolume is the amplitude of the ringing tone, as LiveKit's own
	// transfer tone uses.
	ringVolume = math.MaxInt16 / 2
	// statusEchoWait is how long a leaving leg waits for the server to confirm
	// its final SIP status attributes.
	statusEchoWait = 300 * time.Millisecond
	statusEchoPoll = 10 * time.Millisecond
)

// subscribedAlready is what Subscribed returns for a call that is answered at
// once: a channel that is always ready.
var subscribedAlready = func() <-chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}()

// attributes is the part of the room's local participant the final SIP status
// needs. *lksdk.LocalParticipant implements it.
type attributes interface {
	SetAttributes(attrs map[string]string)
	Attributes() map[string]string
}

// room is LiveKit's room with the fork's per-call behaviour around it. Every
// method not defined here is LiveKit's.
type room struct {
	sip.RoomInterface
	ext *Extensions
	log logger.Logger

	// participant returns the room's local participant, or nil before the room
	// is joined. A field so that a test can stand in for it.
	participant func() attributes

	mu             sync.Mutex
	call           *call     // set at Connect; nil when the call is not known
	answeredAtOnce bool      // LiveKit asked whether to wait for a subscriber, and was told not to
	attached       bool      // the leg's writer was handed over once; the tone is decided then
	play           *playback // the waiting player or a transfer hold, while it holds the leg
	closed         bool
	statusOnce     sync.Once

	hangup     chan struct{} // closed when a "hangup" message has been played: the call is to end
	leaving    chan struct{} // closed when the call leaves the room (CloseWithReason)
	closedOnce sync.Once
	closedCh   <-chan struct{} // what Closed returns; made the first time it is asked for
}

func newRoom(ext *Extensions, inner sip.RoomInterface, log logger.Logger) *room {
	r := &room{RoomInterface: inner, ext: ext, log: log, hangup: make(chan struct{}), leaving: make(chan struct{})}
	r.participant = func() attributes {
		if lk := inner.Room(); lk != nil && lk.LocalParticipant != nil {
			return lk.LocalParticipant
		}
		return nil
	}
	return r
}

// ConsultMuteAttr is a participant attribute the application sets on the
// consult leg of a warm transfer: a comma-separated list of identities that
// leg must not hear. The leg never subscribes to their audio, so the customer
// stays inaudible to the transfer target until the agent completes the
// transfer and the application subscribes the target itself.
const ConsultMuteAttr = "tilbyderen.consult_mute"

// roomHooks is LiveKit's room as far as the fork's hooks in pkg/sip/room.go
// go: the warm-transfer guard and the transfer hold. LiveKit's SDK takes its
// callbacks only when the room is made, so both are set before the join.
type roomHooks interface {
	SetSubscribeFilter(allow func(identity string) bool)
	SetAttributesHook(fn func(changed, current map[string]string))
}

// guardConsult applies ConsultMuteAttr. It runs before the room is joined, so
// no track can be subscribed to before the guard is in place.
func (r *room) guardConsult(inner roomHooks, attrs map[string]string) {
	list := attrs[ConsultMuteAttr]
	if list == "" {
		return
	}
	muted := make(map[string]struct{})
	for _, id := range strings.Split(list, ",") {
		if id = strings.TrimSpace(id); id != "" {
			muted[id] = struct{}{}
		}
	}
	inner.SetSubscribeFilter(func(identity string) bool {
		_, no := muted[identity]
		return !no
	})
}

// Connect joins the room. First it finds the call this room belongs to, puts
// the warm-transfer guard in place and starts listening for a transfer hold.
func (r *room) Connect(ctx context.Context, conf *config.Config, rconf sip.RoomConfig) error {
	if inner, ok := r.RoomInterface.(roomHooks); ok {
		r.guardConsult(inner, rconf.Participant.Attributes)
		inner.SetAttributesHook(r.onAttributes)
	} else {
		r.log.Errorw("call extensions: this room has none of the fork's hooks; the warm-transfer guard and the transfer hold are off for it", nil,
			"attribute", ConsultMuteAttr, "value", rconf.Participant.Attributes[ConsultMuteAttr])
	}
	id := rconf.Participant.Attributes[livekit.AttrSIPCallID]
	c := r.ext.lookup(id)
	if c == nil {
		// Every call gets a state handler before it gets a room, and LiveKit
		// puts the call id in the participant's attributes. If either stops
		// being true, an outbound leg can no longer leave its final SIP status,
		// and that must be loud. Answering at once and the ringing tone do not
		// depend on it (see Subscribed).
		r.log.Errorw("call extensions: no call is known for this room participant; "+
			"the final SIP status cannot be left for it", nil,
			"attribute", livekit.AttrSIPCallID, "value", id)
	}
	r.mu.Lock()
	r.call = c
	r.mu.Unlock()
	return r.RoomInterface.Connect(ctx, conf, rconf)
}

// Subscribed is what LiveKit's inbound call waits on before it answers: it
// keeps the caller ringing until someone in the room listens to the call's
// track, and gives up when the dispatch rule's ring time runs out.
//
// With skip_inbound_subscribe_wait an inbound call does not wait. Telavox
// cancels an INVITE after 30 seconds, and a cancelled INVITE makes it send the
// next callers to voicemail for hours, which is far worse than a caller who
// waits on an answered line: the application routes the call, and the ringing
// tone below covers the wait. So the answer here is "ready".
//
// Only LiveKit's inbound call asks, and waiting is the one answer that must
// never be given by mistake. So a room whose call is not known is answered
// "ready" as well; only a call known to be outbound gets the room's own
// answer. The ringing tone reads the real channel, from the room underneath.
func (r *room) Subscribed() <-chan struct{} {
	if !r.ext.conf.SkipInboundSubscribeWait {
		return r.RoomInterface.Subscribed()
	}
	r.mu.Lock()
	outbound := r.call != nil && !r.call.inbound
	first := !outbound && !r.answeredAtOnce
	if !outbound {
		r.answeredAtOnce = true
	}
	r.mu.Unlock()
	if outbound {
		return r.RoomInterface.Subscribed()
	}
	if first {
		r.log.Infow("waitSubscribe: skipped (skip_inbound_subscribe_wait=true)")
	}
	return subscribedAlready
}

// WriteOutboundAudioTo is how a call connects the room's audio to its SIP leg:
// LiveKit's inbound call does it right after the call is answered.
//
// With inbound_ringback_until_subscribed, a call that was answered without
// waiting gets the ETSI ringing tone (425 Hz, one second on, four off) if
// nobody in the room is being listened to yet: the leg's writer is kept from
// the room and the tone is played into it instead. The moment the room has
// someone to listen to, the tone stops and the writer goes to the room. A
// caller on an answered line otherwise sits in silence while the application
// finds an agent, and hangs up. With inbound_prompts the caller also hears the
// message the application names for the call (see playWaiting).
//
// The tone is decided once, the first time a leg is handed over. A call that
// is answered before it is asked to wait (a PIN prompt), and a leg handed
// back later (LiveKit's own transfer), never ring.
//
// The room's mixer never writes to the leg while the tone plays, so its
// silence frames and the tone do not interleave. Neither the tone nor the
// message is published to the room: recordings and the agent hear nothing of
// them.
//
// A transfer hold holds the leg the same way (see onAttributes). A writer
// handed over while the tone or a hold plays stops it: the new writer goes to
// the room.
func (r *room) WriteOutboundAudioTo(w msdk.PCM16Writer) msdk.PCM16Writer {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.play != nil {
		// The output changes hands while a player holds the leg. To the
		// caller of this method the writer in place is the one the player
		// holds.
		leg := r.endPlayLocked("output-changed")
		r.RoomInterface.WriteOutboundAudioTo(w)
		return leg
	}
	first := w != nil && !r.attached
	if w != nil {
		r.attached = true
	}
	if !first || !r.shouldRingLocked() {
		return r.RoomInterface.WriteOutboundAudioTo(w)
	}
	old := r.RoomInterface.WriteOutboundAudioTo(nil)
	r.play = r.startRingback(w)
	return old
}

func (r *room) shouldRingLocked() bool {
	if !r.ext.conf.InboundRingbackUntilSubscribed || !r.answeredAtOnce || r.closed {
		return false
	}
	select {
	case <-r.RoomInterface.Subscribed():
		return false // someone is already there; nothing to ring for
	default:
		return true
	}
}

// The two players that can hold a call's leg, named as their log lines are.
const (
	kindRingback = "inbound ringback" // the ringing tone, and the message between rings
	kindHold     = "transfer hold"    // the waiting music and message of a transfer hold
)

// playback is one player at work in a call's SIP leg: the ringing tone of an
// inbound call that waits, or a transfer hold. While it plays it holds the
// leg, and the room's mixer does not write to it. A call has one at a time
// (room.play).
type playback struct {
	kind    string
	token   string           // the hold's token; "" for the ringing tone
	leg     msdk.PCM16Writer // the leg's writer, kept from the room while the player plays
	started time.Time
	cancel  context.CancelFunc
	played  chan struct{} // closed when the player has written its last frame
	over    chan struct{} // closed by the player when it ends by itself: a "hangup" message is done, or a hold cannot go on
	lines   atomic.Int32  // how many times the message was played to its end
}

// endPlayLocked stops the player that holds the leg, logs why, and returns
// the leg for the caller to hand on. It returns once no further frame can
// reach the leg, so that a late frame never lands on top of the first words
// from the room. The caller holds r.mu, and a player plays.
func (r *room) endPlayLocked(reason string) msdk.PCM16Writer {
	pb := r.play
	r.play = nil
	pb.cancel()
	<-pb.played
	afterMs := time.Since(pb.started).Milliseconds()
	switch pb.kind {
	case kindHold:
		r.log.Infow("transfer hold: stopped", "token", pb.token, "reason", reason, "afterMs", afterMs, "messages", pb.lines.Load())
	default:
		r.log.Infow("inbound ringback: stopped", "reason", reason, "afterMs", afterMs, "lines", pb.lines.Load())
	}
	return pb.leg
}

// playWaiting is what the caller hears until someone is in the room: the
// ringing tone, and with inbound_prompts the message the application names
// for the call.
//
// The tone plays for "after", and then the player looks for the application's
// instruction (PromptFileAttr, PromptThenAttr); while there is none it looks
// again after every further ring, and the tone goes on as one unbroken
// cadence. It never stops looking: an instruction that comes late, or never,
// costs the caller nothing but the message.
//
// With "wait" the caller hears the message, the tone for "every", the message
// again, and so on. Each of those rings starts over with the tone, so the
// message never follows straight on a cut-off tone as long as "every" ends in
// the quiet part of a ring. With "hangup" the caller hears the message once
// and hangupTail of silence after it, and then the player closes rb.over: the
// call is to end (see Closed).
//
// A message file that cannot be used is reported once. With "wait" the caller
// hears the tone alone for the rest of the wait. With "hangup" the call ends
// at once: the line is closed, and ringing on would only keep the caller.
//
// It returns when ctx is cancelled, which is how the tone has always stopped,
// whatever it is doing then: ringing, reading the file, or in the middle of
// the message.
func (r *room) playWaiting(ctx context.Context, rb *playback) error {
	p := r.ext.prompts
	if p == nil {
		return tones.Play(ctx, rb.leg, ringVolume, tones.ETSIRinging)
	}
	in, err := r.awaitInstruction(ctx, rb.leg, p)
	if err != nil {
		return err
	}
	r.log.Infow("inbound prompt: instruction", "file", in.file, "then", in.then(),
		"afterMs", time.Since(rb.started).Milliseconds())
	line, err := p.load(ctx, in.file, rb.leg.SampleRate())
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		r.log.Warnw("inbound prompt: cannot use the message file", err, "file", in.file, "then", in.then())
		if in.hangup {
			close(rb.over)
			return nil
		}
		return tones.Play(ctx, rb.leg, ringVolume, tones.ETSIRinging)
	}
	for {
		if err := msdk.PlayAudio(ctx, rb.leg, msdk.DefFrameDur, line); err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err() // cut off, whatever the player says
		}
		rb.lines.Add(1)
		if in.hangup {
			// The caller hears the last of the message first: see hangupTail.
			if err := msdk.PlayAudio(ctx, rb.leg, msdk.DefFrameDur, quiet(rb.leg.SampleRate(), hangupTail)); err != nil {
				return err
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			close(rb.over)
			return nil
		}
		if err := ringFor(ctx, rb.leg, p.every); err != nil {
			return err
		}
	}
}

// awaitInstruction plays the ringing tone until the application's instruction
// is there, and returns it. It looks after "after" and then after every ring.
// It returns ctx's error when ctx ends first, and the leg's when the leg takes
// no more audio.
func (r *room) awaitInstruction(ctx context.Context, leg msdk.PCM16Writer, p *prompts) (instruction, error) {
	ringing, stop := context.WithCancel(ctx)
	defer stop()
	look := &lookout{PCM16Writer: leg, room: r, stop: stop, due: framesIn(p.after), again: max(1, framesIn(p.again))}
	err := tones.Play(ringing, look, ringVolume, tones.ETSIRinging)
	if ctx.Err() != nil {
		return instruction{}, ctx.Err()
	}
	if look.found {
		return look.in, nil
	}
	if err == nil || errors.Is(err, context.Canceled) {
		err = errors.New("the ringing tone ended by itself")
	}
	return instruction{}, err
}

// framesIn is how many 20 ms frames of the tone last d.
func framesIn(d time.Duration) int {
	return int(d / msdk.DefFrameDur)
}

// quiet is d of silence, in 20 ms frames at a leg's rate.
func quiet(rate int, d time.Duration) []msdk.PCM16Sample {
	frames := make([]msdk.PCM16Sample, framesIn(d))
	for i := range frames {
		frames[i] = make(msdk.PCM16Sample, rate/msdk.DefFramesPerSec)
	}
	return frames
}

// lookout is the caller's leg while the ringing tone waits for an instruction.
// It counts the tone's frames, which is the tone's own clock, and looks for
// the instruction when one is due. Once it has one it stops the tone and lets
// no further frame through. Only the player's goroutine uses it.
type lookout struct {
	msdk.PCM16Writer
	room *room
	stop context.CancelFunc

	frames   int // frames written so far
	due      int // the frame count at which to look next
	again    int // frames between two looks
	found    bool
	in       instruction
	reported bool // an unusable instruction was logged; once a call is enough
}

func (w *lookout) WriteSample(s msdk.PCM16Sample) error {
	if w.found {
		return nil // the tone is being stopped; the message comes next
	}
	if w.frames == w.due {
		if w.look() {
			w.stop()
			return nil
		}
		w.due += w.again
	}
	w.frames++
	return w.PCM16Writer.WriteSample(s)
}

// look reads the instruction from the attributes of the call's own
// participant. The server's copy of them reaches the SDK's local participant
// whenever it changes, which is how the application's UpdateParticipant gets
// here.
func (w *lookout) look() bool {
	p := w.room.participant()
	if p == nil {
		return false // the room is not joined (yet)
	}
	in, ok, why := parseInstruction(p.Attributes())
	if ok {
		w.in, w.found = in, true
		return true
	}
	if why != "" && !w.reported {
		w.reported = true
		w.room.log.Warnw("inbound prompt: no usable instruction yet", nil, "why", why)
	}
	return false
}

func (in instruction) then() string {
	if in.hangup {
		return promptThenHangup
	}
	return promptThenWait
}

// ringFor plays the ringing tone for d, from the start of a ring.
func ringFor(ctx context.Context, leg msdk.PCM16Writer, d time.Duration) error {
	timed, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	err := tones.Play(timed, leg, ringVolume, tones.ETSIRinging)
	if ctx.Err() != nil {
		return ctx.Err() // stopped, whatever the tone's own clock says
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return nil // the time is up
	}
	return err
}

func (r *room) startRingback(leg msdk.PCM16Writer) *playback {
	ctx, cancel := context.WithCancel(context.Background())
	rb := &playback{kind: kindRingback, leg: leg, started: time.Now(), cancel: cancel, played: make(chan struct{}), over: make(chan struct{})}
	go func() {
		defer close(rb.played)
		err := r.playWaiting(ctx, rb)
		if err != nil && !errors.Is(err, context.Canceled) {
			r.log.Infow("inbound ringback: cannot play tone", "error", err)
		}
	}()
	r.log.Infow("inbound ringback: started (until first subscribed track)")
	go func() {
		reason := "subscribed"
		select {
		case <-r.RoomInterface.Subscribed():
		case <-r.RoomInterface.Closed():
			reason = "room-closed"
		case <-rb.over:
			reason = "hangup"
		case <-time.After(maxRingback):
			reason = "max-duration"
		case <-ctx.Done():
			return // stopped by a change of output, by a transfer hold, or by the call closing
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.play != rb {
			return
		}
		r.RoomInterface.WriteOutboundAudioTo(r.endPlayLocked(reason))
		if reason == "hangup" {
			// Only here, and only once: someone who arrived first has taken
			// the leg, and then the call goes on.
			close(r.hangup)
		}
	}()
	return rb
}

// Closed is what a call waits on to learn that its room is gone, and it ends
// the call when it fires: LiveKit's inbound call sends the caller a BYE then.
//
// With inbound_prompts the room of an inbound call is also "gone" when a
// "hangup" message has been played (see playWaiting): that is how the service
// ends such a call, by the same path as any call whose room closes. Every
// other room answers with LiveKit's own channel.
//
// The channel is made the first time it is asked for, after Connect, and the
// goroutine behind it ends when the call leaves the room at the latest.
func (r *room) Closed() <-chan struct{} {
	r.closedOnce.Do(func() {
		inner := r.RoomInterface.Closed()
		r.mu.Lock()
		outbound := r.call != nil && !r.call.inbound
		r.mu.Unlock()
		if r.ext.prompts == nil || outbound {
			r.closedCh = inner
			return
		}
		ch := make(chan struct{})
		r.closedCh = ch
		go func() {
			defer close(ch)
			select {
			case <-inner:
			case <-r.hangup:
			case <-r.leaving:
			}
		}()
	})
	return r.closedCh
}

// ClosedReason is why the room is gone. For a call that a "hangup" message
// ended it is CLIENT_INITIATED: the participant itself chose to leave. LiveKit
// counts that as a call that ended as it should ("removed") and reports it as
// the same disconnect reason as a caller who hangs up.
func (r *room) ClosedReason() livekit.DisconnectReason {
	select {
	case <-r.RoomInterface.Closed():
		return r.RoomInterface.ClosedReason() // LiveKit's room went first; its reason stands
	default:
	}
	select {
	case <-r.hangup:
		return livekit.DisconnectReason_CLIENT_INITIATED
	default:
		return r.RoomInterface.ClosedReason()
	}
}

func (r *room) Close() error {
	return r.CloseWithReason(livekit.DisconnectReason_UNKNOWN_REASON)
}

// CloseWithReason is how a call leaves its room.
//
// A ringing tone or a transfer hold still playing is stopped, and the leg's
// writer goes back to the room, which closes it as it closes every writer it
// holds.
//
// An outbound leg that ended on a SIP final response first leaves that
// response behind as participant attributes (see leaveFinalStatus).
func (r *room) CloseWithReason(reason livekit.DisconnectReason) error {
	r.mu.Lock()
	if !r.closed {
		close(r.leaving)
	}
	r.closed = true
	if r.play != nil {
		r.RoomInterface.WriteOutboundAudioTo(r.endPlayLocked("call-ended"))
	}
	r.mu.Unlock()
	r.statusOnce.Do(r.leaveFinalStatus)
	return r.RoomInterface.CloseWithReason(reason)
}

// leaveFinalStatus publishes the SIP final response that ended an outbound leg
// as the participant attributes sip.statusCode and sip.status, and waits
// (bounded) for the server to confirm them.
//
// Why: LiveKit folds 486, 603 and 600 into one disconnect reason and 480 and
// 408 into another, and a dial that does not wait for the answer has returned
// long before the final response arrives. Without the attributes the code
// dies with the leg.
//
// Why the wait: setting attributes is fire-and-forget, and the leave that
// follows usually overtakes it. Measured in production on 18 August 2026, an
// attribute written right before the leave reached the participant_left
// webhook 5 times out of 199. The SDK updates its own copy of the attributes
// only when the server confirms them, so polling that copy tells us when it is
// safe to leave.
//
// Which calls: those LiveKit recorded a failed INVITE's response for, and
// those our own ring timeout ended (408). An answered call, however it ended,
// leaves nothing.
func (r *room) leaveFinalStatus() {
	r.mu.Lock()
	c := r.call
	r.mu.Unlock()
	if c == nil {
		return
	}
	st, ok := c.finalStatus()
	if !ok {
		return
	}
	p := r.participant()
	if p == nil {
		return // the room was never joined
	}
	code := strconv.Itoa(st.code)
	p.SetAttributes(map[string]string{
		AttrSIPStatusCode: code,
		AttrSIPStatus:     st.text,
	})
	deadline := time.Now().Add(statusEchoWait)
	for time.Now().Before(deadline) {
		if p.Attributes()[AttrSIPStatusCode] == code {
			return
		}
		time.Sleep(statusEchoPoll)
	}
	r.log.Debugw("final SIP status attribute not echoed before close", "code", code)
}
