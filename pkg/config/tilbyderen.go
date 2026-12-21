// Tilbyderen fork: every configuration key that upstream livekit/sip does not
// have lives in this file. Config embeds TilbyderenConfig inline, so the keys
// stay top-level in the YAML file and are read as conf.<Field>, while
// upstream's own field block in config.go is left exactly as upstream wrote
// it (no merge conflicts there when upstream adds or realigns a field).
//
// The config file is parsed non-strictly, so a stock upstream image ignores
// all of these keys.

package config

import (
	"fmt"
	"path/filepath"
	"time"

	"gopkg.in/yaml.v3"
)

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

	// InboundPrompts adds spoken messages to that ringing tone: the application
	// names, for each call, a message file and what follows it. Off when no
	// folder is named. See InboundPromptsConfig and pkg/callext (room.playWaiting).
	InboundPrompts InboundPromptsConfig `yaml:"inbound_prompts"`

	// TransferHold plays the organisation's waiting music and recorded message
	// to a customer whom a warm transfer holds. Off when no folder is named.
	// See TransferHoldConfig and pkg/callext (hold.go).
	TransferHold TransferHoldConfig `yaml:"transfer_hold"`

	// EventStream writes every signaling event and every call record update
	// of this node to a Redis stream. See pkg/eventsink. Off by default.
	EventStream EventStreamConfig `yaml:"event_stream"`
}

// InboundPromptsConfig is where the spoken messages for the caller of an
// inbound call are, and when they are played. They belong to the ringing tone
// of InboundRingbackUntilSubscribed and are played only with it.
//
// The application names the message of each call, and what follows it, in two
// attributes of the caller's participant (pkg/callext, PromptFileAttr and
// PromptThenAttr). The caller hears the tone for After and then the service
// looks for them; while they are not there it looks again after every further
// ring. With "wait" the caller hears the message, the tone for Every, the
// message again, and so on, until someone is in the room or the call ends;
// whoever joins cuts the message off at once, as they cut the tone off. With
// "hangup" the caller hears the message once, and the call ends.
//
// Like the tone, a message is written to the caller's SIP leg only. It is not
// published to the room, so the agent and the recordings never get it.
type InboundPromptsConfig struct {
	// Dir is the folder the application writes message files into, one
	// subfolder per organisation, mounted read-only. It must be an absolute
	// path. It need not exist when the service starts: a call whose message
	// cannot be read gets the ringing tone alone (or, with "hangup", ends at
	// once), and the log says why.
	//
	// Empty or absent means no messages: callers hear the ringing tone alone,
	// as without this key.
	Dir string `yaml:"dir"`

	// After is how long the tone plays before the service first looks for
	// the application's instruction. Default 2s: the first ring (one second
	// of tone) and one second of quiet.
	//
	// After and Every are written with a unit (2s, 20s). A bare number, or a
	// time outside its bounds, is refused when the config file is read, and
	// the service does not start.
	After time.Duration `yaml:"after"`

	// Every is how long the tone plays between two plays of a "wait" message.
	// Default 20s: four rings. The tone starts over after each message, so a
	// multiple of five seconds always ends in the quiet part of a ring.
	Every time.Duration `yaml:"every"`
}

const (
	// DefaultInboundPromptAfter and DefaultInboundPromptEvery are what After
	// and Every are when the key leaves them out.
	DefaultInboundPromptAfter = 2 * time.Second
	DefaultInboundPromptEvery = 20 * time.Second

	// The bounds of After and Every. After must leave the application time to
	// name the message, and a caller must not wait a minute for a first word.
	// Every shorter than one ring would play the message back to back.
	minInboundPromptAfter = 500 * time.Millisecond
	maxInboundPromptAfter = time.Minute
	minInboundPromptEvery = 5 * time.Second
	maxInboundPromptEvery = 10 * time.Minute
)

// UnmarshalYAML reads the key, fills in the times it leaves out, and refuses
// what the service could not work with, so that a mistake stops the service
// at startup instead of showing up in a caller's ear.
func (c *InboundPromptsConfig) UnmarshalYAML(node *yaml.Node) error {
	var raw struct {
		Dir   string         `yaml:"dir"`
		After *time.Duration `yaml:"after"`
		Every *time.Duration `yaml:"every"`
	}
	if err := node.Decode(&raw); err != nil {
		return fmt.Errorf("inbound_prompts: %w", err)
	}
	out := InboundPromptsConfig{Dir: raw.Dir, After: DefaultInboundPromptAfter, Every: DefaultInboundPromptEvery}
	if out.Dir != "" {
		if !filepath.IsAbs(out.Dir) {
			return fmt.Errorf("inbound_prompts: dir %q is not an absolute path", out.Dir)
		}
		out.Dir = filepath.Clean(out.Dir)
	}
	if raw.After != nil {
		if *raw.After < minInboundPromptAfter || *raw.After > maxInboundPromptAfter {
			return fmt.Errorf("inbound_prompts: after is %s, it must be %s to %s", *raw.After, minInboundPromptAfter, maxInboundPromptAfter)
		}
		out.After = *raw.After
	}
	if raw.Every != nil {
		if *raw.Every < minInboundPromptEvery || *raw.Every > maxInboundPromptEvery {
			return fmt.Errorf("inbound_prompts: every is %s, it must be %s to %s", *raw.Every, minInboundPromptEvery, maxInboundPromptEvery)
		}
		out.Every = *raw.Every
	}
	*c = out
	return nil
}

// TransferHoldConfig is where the sound files of a warm transfer's hold are:
// the waiting music and the recorded message that a customer hears while the
// seller talks to the transfer target.
//
// The application starts and ends a hold in five attributes of the customer's
// own participant (pkg/callext, HoldAttr and the four after it), in the same
// request that stops the customer hearing the room. The sound is written to
// the customer's SIP leg only. It is not published to the room, so the seller,
// the target and the recordings never get it.
type TransferHoldConfig struct {
	// Dir is the folder the application writes the sound files into, one
	// subfolder per organisation, mounted read-only. It must be an absolute
	// path. It need not exist when the service starts: a hold whose file
	// cannot be read is refused, and the log says why.
	//
	// Empty or absent means no hold sound: every hold is refused, and the
	// customer hears silence, as without this key. The key does not depend on
	// the inbound keys, and inbound_prompts.dir is never used in its place.
	Dir string `yaml:"dir"`
}

// UnmarshalYAML reads the key and refuses a folder that is not an absolute
// path, so that a mistake stops the service at startup instead of showing up
// as silence in a held customer's ear.
func (c *TransferHoldConfig) UnmarshalYAML(node *yaml.Node) error {
	var raw struct {
		Dir string `yaml:"dir"`
	}
	if err := node.Decode(&raw); err != nil {
		return fmt.Errorf("transfer_hold: %w", err)
	}
	out := TransferHoldConfig{Dir: raw.Dir}
	if out.Dir != "" {
		if !filepath.IsAbs(out.Dir) {
			return fmt.Errorf("transfer_hold: dir %q is not an absolute path", out.Dir)
		}
		out.Dir = filepath.Clean(out.Dir)
	}
	*c = out
	return nil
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
