package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

// The fork's keys sit at the top level of the YAML file, next to upstream's.
func TestInboundPromptsKeys(t *testing.T) {
	var conf Config
	require.NoError(t, yaml.Unmarshal([]byte(`
skip_inbound_subscribe_wait: true
inbound_ringback_until_subscribed: true
inbound_prompts:
  dir: /prompts
  after: 3s
  every: 30s
`), &conf))
	require.True(t, conf.InboundRingbackUntilSubscribed)
	require.Equal(t, InboundPromptsConfig{
		Dir:   "/prompts",
		After: 3 * time.Second,
		Every: 30 * time.Second,
	}, conf.InboundPrompts)

	var off Config
	require.NoError(t, yaml.Unmarshal([]byte("inbound_ringback_until_subscribed: true\n"), &off))
	require.Zero(t, off.InboundPrompts.Dir, "without the key there are no messages")

	var dirOnly Config
	require.NoError(t, yaml.Unmarshal([]byte("inbound_prompts:\n  dir: /var/prompts/\n"), &dirOnly))
	require.Equal(t, InboundPromptsConfig{Dir: "/var/prompts", After: 2 * time.Second, Every: 20 * time.Second},
		dirOnly.InboundPrompts, "the folder alone is enough: the times have defaults")

	var noDir Config
	require.NoError(t, yaml.Unmarshal([]byte("inbound_prompts:\n  dir: \"\"\n  after: 2s\n"), &noDir))
	require.Zero(t, noDir.InboundPrompts.Dir, "an empty folder switches the messages off")

	var bounds Config
	require.NoError(t, yaml.Unmarshal([]byte("inbound_prompts:\n  dir: /prompts\n  after: 500ms\n  every: 10m\n"), &bounds))
	require.Equal(t, 500*time.Millisecond, bounds.InboundPrompts.After)
	require.Equal(t, 10*time.Minute, bounds.InboundPrompts.Every)
}

// Each mistake is refused when the file is read, for its own reason.
func TestInboundPromptsRefusals(t *testing.T) {
	for _, c := range []struct {
		name, yaml, why string
	}{
		{"a relative folder", "dir: prompts", "not an absolute path"},
		{"a time without a unit", "dir: /prompts\n  after: 2", "inbound_prompts"},
		{"after of nothing", "dir: /prompts\n  after: 0s", "after is 0s"},
		{"a negative after", "dir: /prompts\n  after: -2s", "after is -2s"},
		{"after too short", "dir: /prompts\n  after: 100ms", "after is 100ms"},
		{"after too long", "dir: /prompts\n  after: 2m", "after is 2m0s"},
		{"every without a unit", "dir: /prompts\n  every: 20", "inbound_prompts"},
		{"every too short", "dir: /prompts\n  every: 1s", "every is 1s"},
		{"every too long", "dir: /prompts\n  every: 1h", "every is 1h0m0s"},
		{"not a map", "", "inbound_prompts"},
	} {
		var conf Config
		doc := "inbound_prompts:\n  " + c.yaml + "\n"
		if c.yaml == "" {
			doc = "inbound_prompts: /prompts\n"
		}
		require.ErrorContains(t, yaml.Unmarshal([]byte(doc), &conf), c.why, c.name)
	}
}

// The transfer hold has a key of its own, read and cleaned like the inbound
// folder, and off when it is absent.
func TestTransferHoldKey(t *testing.T) {
	var conf Config
	require.NoError(t, yaml.Unmarshal([]byte("transfer_hold:\n  dir: /prompts/./orgs/\n"), &conf))
	require.Equal(t, TransferHoldConfig{Dir: "/prompts/orgs"}, conf.TransferHold)
	require.Zero(t, conf.InboundPrompts.Dir, "the inbound messages stay off: the two keys do not depend on each other")

	var off Config
	require.NoError(t, yaml.Unmarshal([]byte("inbound_prompts:\n  dir: /prompts\n"), &off))
	require.Zero(t, off.TransferHold.Dir, "without the key the hold is off, whatever inbound_prompts names")

	var empty Config
	require.NoError(t, yaml.Unmarshal([]byte("transfer_hold:\n  dir: \"\"\n"), &empty))
	require.Zero(t, empty.TransferHold.Dir, "an empty folder switches the hold off")

	for _, c := range []struct {
		name, doc, why string
	}{
		{"a relative folder", "transfer_hold:\n  dir: prompts\n", `transfer_hold: dir "prompts" is not an absolute path`},
		{"not a map", "transfer_hold: /prompts\n", "transfer_hold"},
	} {
		var bad Config
		require.ErrorContains(t, yaml.Unmarshal([]byte(c.doc), &bad), c.why, c.name)
	}
}
