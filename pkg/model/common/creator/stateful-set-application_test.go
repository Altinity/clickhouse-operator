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
	localhostIPv6 := core.HostAlias{IP: "::1", Hostnames: []string{"chi-a-b-0-0"}}
	custom := core.HostAlias{IP: "10.0.0.1", Hostnames: []string{"backup-target"}}
	tests := []struct {
		name                  string
		addLocalhostAlias     bool
		addLocalhostAliasIPv6 bool
		podTemplateAliases    []core.HostAlias
		expected              []core.HostAlias
	}{
		{"default: localhost alias only", true, false, nil, []core.HostAlias{localhost}},
		{"default: localhost alias first, then pod template", true, false, []core.HostAlias{custom}, []core.HostAlias{localhost, custom}},
		{"IPv6: ::1 right after 127.0.0.1", true, true, nil, []core.HostAlias{localhost, localhostIPv6}},
		{"IPv6: pod template last", true, true, []core.HostAlias{custom}, []core.HostAlias{localhost, localhostIPv6, custom}},
		{"off: no aliases at all stays nil", false, false, nil, nil},
		{"off: IPv6 alone adds nothing", false, true, nil, nil},
		{"off: empty pod template list stays nil", false, false, []core.HostAlias{}, nil},
		{"off: pod template aliases kept", false, false, []core.HostAlias{custom}, []core.HostAlias{custom}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			aliases := buildHostAliases("chi-a-b-0-0", tc.addLocalhostAlias, tc.addLocalhostAliasIPv6, tc.podTemplateAliases)
			require.Equal(t, tc.expected, aliases)
			if tc.expected == nil {
				// Gatekeeper podsecurity denies a pod whose hostAliases is set, even to an empty list
				require.Nil(t, aliases)
			}
		})
	}
}

func TestSelfResolutionProblems(t *testing.T) {
	serviceTemplate := func(clusterIP string, publishNotReady bool) *api.ServiceTemplate {
		return &api.ServiceTemplate{
			Name: "replica-svc",
			Spec: core.ServiceSpec{ClusterIP: clusterIP, PublishNotReadyAddresses: publishNotReady},
		}
	}
	generated := serviceTemplate("", true)
	generated.Name = ""
	generated.GenerateName = "replica-svc-"
	tests := []struct {
		name               string
		serviceTemplate    *api.ServiceTemplate
		podTemplateAliases []core.HostAlias
		problems           []string
	}{
		{"no template: default headless Service", nil, nil, nil},
		{"headless, publishes not-ready", serviceTemplate("None", true), nil, nil},
		{"ClusterIP Service", serviceTemplate("", true), nil, []string{"replica-svc is not headless"}},
		{"explicit ClusterIP", serviceTemplate("10.96.0.10", true), nil, []string{"replica-svc is not headless"}},
		{"generateName template", generated, nil, []string{"replica-svc- is not headless"}},
		{"headless, no not-ready addresses", serviceTemplate("None", false), nil, []string{"does not publish not-ready addresses"}},
		{"pod template maps the host elsewhere", nil,
			[]core.HostAlias{{IP: "10.0.0.1", Hostnames: []string{"other", "chi-a-b-0-0"}}},
			[]string{"map chi-a-b-0-0 to 10.0.0.1"}},
		{"pod template maps the host to loopback", nil,
			[]core.HostAlias{{IP: "127.0.0.1", Hostnames: []string{"chi-a-b-0-0"}}, {IP: "::1", Hostnames: []string{"chi-a-b-0-0"}}},
			nil},
		{"pod template maps other names", nil, []core.HostAlias{{IP: "10.0.0.1", Hostnames: []string{"other"}}}, nil},
		{"both Service and pod template", serviceTemplate("", true),
			[]core.HostAlias{{IP: "10.0.0.1", Hostnames: []string{"chi-a-b-0-0"}}},
			[]string{"is not headless", "map chi-a-b-0-0 to 10.0.0.1"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			problems := selfResolutionProblems("chi-a-b-0-0", tc.serviceTemplate, tc.podTemplateAliases)
			require.Len(t, problems, len(tc.problems), problems)
			for i := range tc.problems {
				require.Contains(t, problems[i], tc.problems[i])
			}
		})
	}
}

func TestIsFirstSelfResolutionWarning(t *testing.T) {
	require.True(t, isFirstSelfResolutionWarning("ns1", "chi-a-b-0-0", "problem 1"))
	require.False(t, isFirstSelfResolutionWarning("ns1", "chi-a-b-0-0", "problem 1"), "same host and problem")
	require.True(t, isFirstSelfResolutionWarning("ns1", "chi-a-b-0-0", "problem 2"), "another problem")
	require.True(t, isFirstSelfResolutionWarning("ns1", "chi-a-b-0-1", "problem 1"), "another host")
	require.True(t, isFirstSelfResolutionWarning("ns2", "chi-a-b-0-0", "problem 1"), "another namespace")
}
