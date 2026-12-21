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

package creator_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"

	"github.com/altinity/clickhouse-operator/pkg/apis/common/types"
	"github.com/altinity/clickhouse-operator/pkg/chop"
)

// withLocalhostHostAlias sets pod.localhostHostAlias and pod.localhostHostAliasIPv6 of the operator config for the test
func withLocalhostHostAlias(t *testing.T, value, ipv6 types.StringBool) {
	t.Helper()
	saved := chop.Config().Pod.LocalhostHostAlias
	savedIPv6 := chop.Config().Pod.LocalhostHostAliasIPv6
	chop.Config().Pod.LocalhostHostAlias = value
	chop.Config().Pod.LocalhostHostAliasIPv6 = ipv6
	t.Cleanup(func() {
		chop.Config().Pod.LocalhostHostAlias = saved
		chop.Config().Pod.LocalhostHostAliasIPv6 = savedIPv6
	})
}

// TestStatefulSetHostAliases builds the StatefulSet of a host the way the controller does and checks
// that pod.localhostHostAlias and pod.localhostHostAliasIPv6 of the operator config decide the localhost
// aliases of the pod.
func TestStatefulSetHostAliases(t *testing.T) {
	custom := core.HostAlias{IP: "10.0.0.1", Hostnames: []string{"backup-target"}}
	tests := []struct {
		name             string
		value            types.StringBool
		ipv6             types.StringBool
		podTemplateAlias bool
		expectedIPs      []string
	}{
		{"default", "", "", false, []string{"127.0.0.1"}},
		{"yes", "yes", "", false, []string{"127.0.0.1"}},
		{"default with pod template alias", "", "", true, []string{"127.0.0.1", "10.0.0.1"}},
		{"IPv6 yes", "", "yes", false, []string{"127.0.0.1", "::1"}},
		{"IPv6 yes with pod template alias", "", "yes", true, []string{"127.0.0.1", "::1", "10.0.0.1"}},
		{"IPv6 no", "", "no", false, []string{"127.0.0.1"}},
		{"IPv6 unrecognized", "", "maybe", false, []string{"127.0.0.1"}},
		{"no", "no", "", false, nil},
		{"no ignores IPv6 yes", "no", "yes", false, nil},
		{"no with pod template alias", "no", "", true, []string{"10.0.0.1"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			withLocalhostHostAlias(t, tc.value, tc.ipv6)
			cr := newCR(newCluster("c1", nil))
			if tc.podTemplateAlias {
				cr.Spec.Templates.PodTemplates[0].Spec.HostAliases = []core.HostAlias{custom}
			}
			sts, _ := createStatefulSet(t, normalize(t, cr), "c1")

			aliases := sts.Spec.Template.Spec.HostAliases
			if tc.expectedIPs == nil {
				require.Nil(t, aliases, "hostAliases must stay unset, an empty list is still denied by Gatekeeper")
				return
			}
			var ips []string
			for _, alias := range aliases {
				ips = append(ips, alias.IP)
				if alias.IP == "127.0.0.1" || alias.IP == "::1" {
					require.Equal(t, []string{sts.Spec.ServiceName}, alias.Hostnames)
				} else {
					require.Equal(t, custom, alias)
				}
			}
			require.Equal(t, tc.expectedIPs, ips)
		})
	}
}
