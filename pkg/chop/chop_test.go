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

package chop

import (
	"testing"

	"github.com/stretchr/testify/require"

	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/apis/common/types"
)

func TestWarnIfLocalhostHostAliasDisabled(t *testing.T) {
	tests := []struct {
		value types.StringBool
		warn  bool
	}{
		{"", false},
		{"yes", false},
		{"no", true},
		{"false", true},
		{"none", true},
	}
	for _, tc := range tests {
		t.Run(string(tc.value), func(t *testing.T) {
			config := &api.OperatorConfig{}
			config.Pod.LocalhostHostAlias = tc.value
			require.Equal(t, tc.warn, WarnIfLocalhostHostAliasDisabled(config))
		})
	}
}

func TestWarnIfLocalhostHostAliasIPv6Unrecognized(t *testing.T) {
	config := &api.OperatorConfig{}
	config.Pod.LocalhostHostAliasIPv6 = "yes"
	require.False(t, WarnIfLocalhostHostAliasDisabled(config))
	config.Pod.LocalhostHostAliasIPv6 = "maybe"
	require.True(t, WarnIfLocalhostHostAliasDisabled(config))
}
