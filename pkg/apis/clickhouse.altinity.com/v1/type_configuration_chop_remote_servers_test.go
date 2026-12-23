package v1

import (
	"testing"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestRemoteServersOptions(t *testing.T) {
	tests := []struct {
		name         string
		yaml         string
		compact      bool
		autoClusters bool
	}{
		{"absent", "clickhouse: {}\n", false, true},
		{"unrecognized values keep the defaults", "clickhouse: {configuration: {remoteServers: {compact: maybe, autoClusters: maybe}}}\n", false, true},
		{"defaults", "clickhouse: {configuration: {remoteServers: {compact: \"no\", autoClusters: \"yes\"}}}\n", false, true},
		{"smallest output", "clickhouse: {configuration: {remoteServers: {compact: \"yes\", autoClusters: \"no\"}}}\n", true, false},
		{"native bools", "clickhouse: {configuration: {remoteServers: {compact: true, autoClusters: false}}}\n", true, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := &OperatorConfig{}
			require.NoError(t, yaml.Unmarshal([]byte(tc.yaml), c))
			require.Equal(t, tc.compact, c.IsRemoteServersCompact())
			require.Equal(t, tc.autoClusters, c.IsRemoteServersAutoClustersEnabled())
		})
	}

	var absent *OperatorConfig
	require.False(t, absent.IsRemoteServersCompact())
	require.True(t, absent.IsRemoteServersAutoClustersEnabled())
}
