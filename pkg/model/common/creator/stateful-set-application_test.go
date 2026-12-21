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

package creator

import (
	"testing"

	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"

	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
)

func TestBuildHostAliases(t *testing.T) {
	localhost := core.HostAlias{IP: "127.0.0.1", Hostnames: []string{"chi-a-b-0-0"}}
	custom := core.HostAlias{IP: "10.0.0.1", Hostnames: []string{"backup-target"}}
	tests := []struct {
		name               string
		addLocalhostAlias  bool
		podTemplateAliases []core.HostAlias
		expected           []core.HostAlias
	}{
		{"default: localhost alias only", true, nil, []core.HostAlias{localhost}},
		{"default: localhost alias first, then pod template", true, []core.HostAlias{custom}, []core.HostAlias{localhost, custom}},
		{"off: no aliases at all stays nil", false, nil, nil},
		{"off: empty pod template list stays nil", false, []core.HostAlias{}, nil},
		{"off: pod template aliases kept", false, []core.HostAlias{custom}, []core.HostAlias{custom}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			aliases := buildHostAliases("chi-a-b-0-0", tc.addLocalhostAlias, tc.podTemplateAliases)
			require.Equal(t, tc.expected, aliases)
			if tc.expected == nil {
				// Gatekeeper podsecurity denies a pod whose hostAliases is set, even to an empty list
				require.Nil(t, aliases)
			}
		})
	}
}

func TestHostServiceBreaksSelfResolution(t *testing.T) {
	serviceTemplate := func(clusterIP string, publishNotReady bool) *api.ServiceTemplate {
		return &api.ServiceTemplate{
			Name: "replica-svc",
			Spec: core.ServiceSpec{ClusterIP: clusterIP, PublishNotReadyAddresses: publishNotReady},
		}
	}
	tests := []struct {
		name            string
		serviceTemplate *api.ServiceTemplate
		problem         string
	}{
		{"no template: default headless Service", nil, ""},
		{"headless, publishes not-ready", serviceTemplate("None", true), ""},
		{"ClusterIP Service", serviceTemplate("", true), "not headless"},
		{"explicit ClusterIP", serviceTemplate("10.96.0.10", true), "not headless"},
		{"headless, no not-ready addresses", serviceTemplate("None", false), "does not publish not-ready addresses"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			problem := hostServiceBreaksSelfResolution(tc.serviceTemplate)
			if tc.problem == "" {
				require.Empty(t, problem)
				return
			}
			require.Contains(t, problem, tc.problem)
			require.Contains(t, problem, "replica-svc")
		})
	}
}
