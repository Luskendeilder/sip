// Tilbyderen fork: every configuration key that upstream livekit/sip does not
// have lives in this file. Config embeds TilbyderenConfig inline, so the keys
// stay top-level in the YAML file and are read as conf.<Field>, while
// upstream's own field block in config.go is left exactly as upstream wrote
// it (no merge conflicts there when upstream adds or realigns a field).
//
// The config file is parsed non-strictly, so a stock upstream image ignores
// all of these keys.

package config

import "time"

// TilbyderenConfig holds the fork-only keys. All default to upstream
// behaviour when absent.
type TilbyderenConfig struct {
	// OutboundRegistrations are SIP REGISTER bindings kept alive from startup,
	// one per entry. See OutboundRegistration and pkg/sip/registrar.go.
	OutboundRegistrations []OutboundRegistration `yaml:"outbound_registrations,omitempty"`

	// SIPContactUser overrides the user part of the Contact URI we send in
	// replies to inbound INVITEs and in outbound INVITEs. Upstream sends a
	// Contact with no user part; Telavox's SBC silently drops in-dialog
	// messages (the ACK for our 200 OK) for such a Contact. When this is
	// empty the user part is the To user of the INVITE (inbound) or our From
	// user (outbound). See pkg/sip/contact_user.go.
	// Example: sip_contact_user: u004753218926
	SIPContactUser string `yaml:"sip_contact_user"`

	// SkipInboundSubscribeWait makes inbound calls accept (send 200 OK to
	// the carrier) immediately on dispatch instead of waiting for a LK
	// participant to subscribe to the SIP track first. Default false keeps
	// upstream behaviour. Set true when your downstream flow has a
	// subscriber that may arrive AFTER the carrier's INVITE-cancel window
	// (Telavox cancels at 30 s): without it the inbound call gets
	// 487-cancelled, the carrier de-prioritises the contact, and subsequent
	// calls go to voicemail for hours. Trade-off: if no subscriber EVER
	// attaches, the caller hears silence until they hang up rather than
	// failing fast at 30 s. That is strictly better for us because a 487 also
	// breaks future inbound routing. See pkg/callext (room.Subscribed).
	SkipInboundSubscribeWait bool `yaml:"skip_inbound_subscribe_wait"`

	// InboundRingbackUntilSubscribed plays the ETSI ringback tone (425 Hz,
	// 1 s on / 4 s off, what a Norwegian caller expects to hear while a
	// phone rings) INTO the caller's leg from the moment the call is accepted
	// until the leg subscribes to its first remote audio track (an agent
	// joined) or the call ends. Only meaningful together with
	// SkipInboundSubscribeWait: that gate answers the call immediately, so a
	// queued caller otherwise sits on an answered leg in dead silence while
	// routing runs, and hangs up. Playing the tone locally is deliberate:
	// holding the INVITE open (180 Ringing) past the carrier's cancel window
	// is exactly what SkipInboundSubscribeWait exists to avoid. The tone is
	// written to the SIP writer only (not published to the room), so
	// recordings never contain it. Default false keeps upstream behaviour.
	// See pkg/callext (room.WriteOutboundAudioTo).
	InboundRingbackUntilSubscribed bool `yaml:"inbound_ringback_until_subscribed"`

	// InboundWaitPrompt adds a recorded line to that ringing tone: the waiting
	// caller hears who they have reached, between rings. Off when no file is
	// named. See InboundWaitPromptConfig and pkg/callext (room.playWaiting).
	InboundWaitPrompt InboundWaitPromptConfig `yaml:"inbound_wait_prompt"`

	// EventStream writes every signaling event and every call record update
	// of this node to a Redis stream. See pkg/eventsink. Off by default.
	EventStream EventStreamConfig `yaml:"event_stream"`
}

// InboundWaitPromptConfig is a recorded line for the caller of an inbound call
// that is waiting for someone to join its room. It belongs to the ringing tone
// of InboundRingbackUntilSubscribed and is played only with it: the caller
// hears the tone for After, the line, the tone for Every, the line again, and
// so on, until someone is in the room or the call ends. Whoever joins cuts the
// line off at once, as they cut the tone off.
//
// Like the tone, the line is written to the caller's SIP leg only. It is not
// published to the room, so the agent and the recordings never get it.
type InboundWaitPromptConfig struct {
	// File is the path of the recording: Ogg Vorbis, mono, 8 to 48 kHz (16 kHz
	// is all a phone line carries), at most one minute and 1 MiB.
	//
	// The file is looked at for every call and read again when it has
	// changed, so the recording is replaced by replacing the file, with no
	// restart. Mount the FOLDER it is in, not the file: a container does not
	// see a single mounted file being replaced.
	//
	// No file at the path means no line: callers hear the tone alone. That is
	// the off switch. A file that cannot be used (not Ogg Vorbis, not mono,
	// too long, too large) is reported as an error in the log, once, and
	// callers hear the tone alone until it is replaced.
	File string `yaml:"file"`

	// After is how long the tone plays before the first line. Default 2s: the
	// first ring (one second of tone) and one second of quiet.
	//
	// After and Every are written with a unit (2s, 20s). A bare number is
	// refused when the config file is read, and the service does not start.
	After time.Duration `yaml:"after"`

	// Every is how long the tone plays between two lines. Default 20s: four
	// rings. The tone starts over after each line, so a multiple of five
	// seconds always ends in the quiet part of a ring.
	Every time.Duration `yaml:"every"`
}

// OutboundRegistration tells LK-SIP to keep an active SIP REGISTER
// with a remote registrar so the registrar (carrier-side SBC) knows
// where to deliver inbound INVITEs for this account.
//
// Without this, providers that route inbound calls to the registered
// Contact URI (Telavox and most Nordic ITSPs do) have no idea where to
// send the INVITE and the call silently dies. Historically you'd run a
// sidecar like FreeSWITCH (sofia `register=true`) or Asterisk
// (`type=registration`) just to keep this REGISTER alive — this config
// folds that role into LK-SIP itself.
//
// Each entry runs as its own goroutine: REGISTER on startup, handle
// 401 digest challenge, re-register 30 s before the server-honored
// expiry, retry with backoff on failure.
type OutboundRegistration struct {
	// Name is a short label used in logs and metrics. Should be unique
	// across the list. Example: "telavox-prod".
	Name string `yaml:"name"`

	// RegistrarHost is the SIP registrar to send REGISTER to, without
	// scheme. May include a port (`sip.example.com:5060`). Example:
	// sip.telavox.se.
	RegistrarHost string `yaml:"registrar_host"`

	// RegistrarPort is the UDP port to send REGISTER to. Defaults to
	// 5060 (or 5061 for TLS). Ignored if RegistrarHost contains an
	// explicit port.
	RegistrarPort int `yaml:"registrar_port"`

	// Transport: "udp" (default), "tcp", or "tls". Most carriers
	// require UDP for REGISTER. Falls back to UDP if unset.
	Transport string `yaml:"transport"`

	// AuthUsername and AuthPassword: digest auth credentials. Realm
	// defaults to the host portion of RegistrarHost; override with
	// AuthRealm if the carrier returns a different realm in the 401
	// challenge.
	AuthUsername string `yaml:"auth_username"`
	AuthPassword string `yaml:"auth_password"`
	AuthRealm    string `yaml:"auth_realm,omitempty"`

	// ContactUser overrides the user-part of the Contact URI we
	// advertise in REGISTER (and in subsequent in-dialog Contact
	// headers for calls on this trunk). Defaults to AuthUsername.
	// Carriers like Telavox use the Contact to route inbound INVITEs
	// AND validate it against the registered account on in-dialog
	// traffic — keep this matching the AuthUsername unless your
	// provider documents otherwise.
	ContactUser string `yaml:"contact_user,omitempty"`

	// ExpiresSec is the registration lifetime we request. The server
	// may downgrade this in the 200 OK; we honor whatever it returns
	// and re-register 30 s before it expires. Defaults to 3600.
	ExpiresSec int `yaml:"expires_sec,omitempty"`

	// From overrides the From URI user-part if set. Defaults to
	// AuthUsername. Useful if the carrier expects a From distinct
	// from the auth account (rare).
	From string `yaml:"from,omitempty"`
}

// EventStreamConfig switches on the call event stream (pkg/eventsink): one
// Redis stream that receives every SIP signaling event and every update of
// the per-call record of this node.
type EventStreamConfig struct {
	// Enabled turns the stream on. Default false keeps upstream behaviour.
	Enabled bool `yaml:"enabled"`
	// Key is the Redis stream key. Default "sip:events".
	Key string `yaml:"key"`
	// MaxLen is the approximate number of entries kept (XADD MAXLEN ~).
	// Default 200000; one call produces roughly 15 entries.
	MaxLen int64 `yaml:"max_len"`
	// AttributePrefix selects participant attributes to copy into every
	// entry: those whose key starts with it (for example "tb."). Empty
	// copies none.
	AttributePrefix string `yaml:"attribute_prefix"`
}
