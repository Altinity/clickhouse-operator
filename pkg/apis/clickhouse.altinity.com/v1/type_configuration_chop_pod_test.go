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
		name    string
		yaml    string
		enabled bool
	}{
		{"absent", "pod:\n  terminationGracePeriod: 30\n", true},
		{"empty string", "pod:\n  localhostHostAlias: \"\"\n", true},
		{"yes", "pod:\n  localhostHostAlias: \"yes\"\n", true},
		{"native true", "pod:\n  localhostHostAlias: true\n", true},
		{"unrecognized value", "pod:\n  localhostHostAlias: \"maybe\"\n", true},
		{"no", "pod:\n  localhostHostAlias: \"no\"\n", false},
		{"false", "pod:\n  localhostHostAlias: \"false\"\n", false},
		{"native false", "pod:\n  localhostHostAlias: false\n", false},
		{"0", "pod:\n  localhostHostAlias: \"0\"\n", false},
		{"Disabled", "pod:\n  localhostHostAlias: \"Disabled\"\n", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := &OperatorConfig{}
			require.NoError(t, yaml.Unmarshal([]byte(tc.yaml), c))
			require.Equal(t, tc.enabled, c.IsLocalhostHostAliasEnabled(), "as parsed")
			c.normalizeSectionPod()
			require.Equal(t, tc.enabled, c.IsLocalhostHostAliasEnabled(), "after normalization")
		})
	}
}

func TestLocalhostHostAliasNilConfig(t *testing.T) {
	var c *OperatorConfig
	require.True(t, c.IsLocalhostHostAliasEnabled())
}
