package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

// The fork's keys sit at the top level of the YAML file, next to upstream's.
func TestInboundWaitPromptKeys(t *testing.T) {
	var conf Config
	require.NoError(t, yaml.Unmarshal([]byte(`
skip_inbound_subscribe_wait: true
inbound_ringback_until_subscribed: true
inbound_wait_prompt:
  file: /prompts/inbound-wait.ogg
  after: 2s
  every: 20s
`), &conf))
	require.True(t, conf.InboundRingbackUntilSubscribed)
	require.Equal(t, InboundWaitPromptConfig{
		File:  "/prompts/inbound-wait.ogg",
		After: 2 * time.Second,
		Every: 20 * time.Second,
	}, conf.InboundWaitPrompt)

	var off Config
	require.NoError(t, yaml.Unmarshal([]byte("inbound_ringback_until_subscribed: true\n"), &off))
	require.Zero(t, off.InboundWaitPrompt, "without the key there is no prompt")

	var fileOnly Config
	require.NoError(t, yaml.Unmarshal([]byte("inbound_wait_prompt:\n  file: /prompts/inbound-wait.ogg\n"), &fileOnly))
	require.Equal(t, InboundWaitPromptConfig{File: "/prompts/inbound-wait.ogg"}, fileOnly.InboundWaitPrompt,
		"the file alone is enough: the times have defaults")

	var noUnit Config
	require.Error(t, yaml.Unmarshal([]byte("inbound_wait_prompt:\n  file: /prompts/inbound-wait.ogg\n  after: 2\n"), &noUnit),
		"a time without a unit is refused, it is not read as nanoseconds")
}
