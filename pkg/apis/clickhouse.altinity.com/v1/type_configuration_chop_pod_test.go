// Copyright 2019 Altinity Ltd and/or its affiliates. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package v1

import (
	"testing"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

// TestLocalhostHostAlias checks that pod.localhostHostAlias keeps the alias unless it is explicitly false,
// as written in config.yaml and after normalization.
func TestLocalhostHostAlias(t *testing.T) {
	tests := []struct {
		name         string
		yaml         string
		enabled      bool
		unrecognized bool
	}{
		{"absent", "pod:\n  terminationGracePeriod: 30\n", true, false},
		{"empty string", "pod:\n  localhostHostAlias: \"\"\n", true, false},
		{"yes", "pod:\n  localhostHostAlias: \"yes\"\n", true, false},
		{"native true", "pod:\n  localhostHostAlias: true\n", true, false},
		{"unrecognized value", "pod:\n  localhostHostAlias: \"maybe\"\n", true, true},
		{"none", "pod:\n  localhostHostAlias: \"none\"\n", true, true},
		{"no with trailing space", "pod:\n  localhostHostAlias: \"no \"\n", true, true},
		{"no", "pod:\n  localhostHostAlias: \"no\"\n", false, false},
		{"false", "pod:\n  localhostHostAlias: \"false\"\n", false, false},
		{"native false", "pod:\n  localhostHostAlias: false\n", false, false},
		{"0", "pod:\n  localhostHostAlias: \"0\"\n", false, false},
		{"Disabled", "pod:\n  localhostHostAlias: \"Disabled\"\n", false, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := &OperatorConfig{}
			require.NoError(t, yaml.Unmarshal([]byte(tc.yaml), c))
			require.Equal(t, tc.enabled, c.IsLocalhostHostAliasEnabled(), "as parsed")
			require.Equal(t, tc.unrecognized, c.IsLocalhostHostAliasValueUnrecognized(), "as parsed")
			c.normalizeSectionPod()
			require.Equal(t, tc.enabled, c.IsLocalhostHostAliasEnabled(), "after normalization")
			require.Equal(t, tc.unrecognized, c.IsLocalhostHostAliasValueUnrecognized(), "after normalization, the value is kept for the warning")
		})
	}
}

func TestLocalhostHostAliasNilConfig(t *testing.T) {
	var c *OperatorConfig
	require.True(t, c.IsLocalhostHostAliasEnabled())
	require.False(t, c.IsLocalhostHostAliasValueUnrecognized())
}

// TestLocalhostHostAliasIPv6 checks that pod.localhostHostAliasIPv6 adds ::1 only when explicitly true and
// only with the localhost alias on.
func TestLocalhostHostAliasIPv6(t *testing.T) {
	tests := []struct {
		name         string
		yaml         string
		enabled      bool
		unrecognized bool
	}{
		{"absent", "pod:\n  localhostHostAlias: \"yes\"\n", false, false},
		{"yes", "pod:\n  localhostHostAliasIPv6: \"yes\"\n", true, false},
		{"native true", "pod:\n  localhostHostAliasIPv6: true\n", true, false},
		{"no", "pod:\n  localhostHostAliasIPv6: \"no\"\n", false, false},
		{"unrecognized value", "pod:\n  localhostHostAliasIPv6: \"maybe\"\n", false, true},
		{"yes with the localhost alias off", "pod:\n  localhostHostAlias: \"no\"\n  localhostHostAliasIPv6: \"yes\"\n", false, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := &OperatorConfig{}
			require.NoError(t, yaml.Unmarshal([]byte(tc.yaml), c))
			c.normalizeSectionPod()
			require.Equal(t, tc.enabled, c.IsLocalhostHostAliasIPv6Enabled())
			require.Equal(t, tc.unrecognized, c.IsLocalhostHostAliasIPv6ValueUnrecognized())
		})
	}
	var c *OperatorConfig
	require.False(t, c.IsLocalhostHostAliasIPv6Enabled())
	require.False(t, c.IsLocalhostHostAliasIPv6ValueUnrecognized())
}
