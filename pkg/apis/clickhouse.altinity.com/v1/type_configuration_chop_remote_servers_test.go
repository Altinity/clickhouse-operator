package v1

import (
	"testing"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestRemoteServersAutoClustersOption(t *testing.T) {
	tests := []struct {
		name     string
		yaml     string
		expected bool
	}{
		{"absent", "clickhouse: {}\n", true},
		{"unrecognized value keeps the default", "clickhouse: {configuration: {remoteServers: {autoClusters: maybe}}}\n", true},
		{"yes", "clickhouse: {configuration: {remoteServers: {autoClusters: \"yes\"}}}\n", true},
		{"no", "clickhouse: {configuration: {remoteServers: {autoClusters: \"no\"}}}\n", false},
		{"native bool", "clickhouse: {configuration: {remoteServers: {autoClusters: false}}}\n", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := &OperatorConfig{}
			require.NoError(t, yaml.Unmarshal([]byte(tc.yaml), c))
			require.Equal(t, tc.expected, c.IsRemoteServersAutoClustersEnabled())
		})
	}

	var absent *OperatorConfig
	require.True(t, absent.IsRemoteServersAutoClustersEnabled())
}
