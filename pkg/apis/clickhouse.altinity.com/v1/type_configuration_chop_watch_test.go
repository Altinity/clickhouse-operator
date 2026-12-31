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
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/altinity/clickhouse-operator/pkg/apis/common/types"
	"github.com/altinity/clickhouse-operator/pkg/apis/deployment"
)

// TestApplyEnvVarParamsWatchNamespaces verifies that WATCH_NAMESPACES (wired by the OLM CSV
// to the OperatorGroup's olm.targetNamespaces annotation) maps every advertised OLM install
// mode to the right watch set. The decisive case is AllNamespaces: OLM sets the var to an
// empty string, which must mean "watch all namespaces", not "watch own namespace".
func TestApplyEnvVarParamsWatchNamespaces(t *testing.T) {
	tests := []struct {
		name     string // OLM install mode under test
		value    string // WATCH_NAMESPACES as OLM sets it from olm.targetNamespaces
		expected []string
	}{
		{"OwnNamespace", "openshift-operators", []string{"openshift-operators"}},
		{"SingleNamespace", "team-a", []string{"team-a"}},
		{"MultiNamespace comma", "team-a,team-b", []string{"team-a", "team-b"}},
		{"MultiNamespace colon", "team-a:team-b", []string{"team-a", "team-b"}},
		{"AllNamespaces empty -> watch all", "", []string{".*"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(deployment.WATCH_NAMESPACES, tt.value)

			c := &OperatorConfig{}
			c.applyEnvVarParams()

			// ElementsMatch, not Equal: the include set is order-insensitive (NewStrings
			// dedups via a map), and watch.namespaces is consumed as a set downstream.
			require.ElementsMatch(t, tt.expected, c.Watch.Namespaces.Include.Value(),
				"WATCH_NAMESPACES=%q", tt.value)
		})
	}
}

func newWatchConfig(include, exclude []string) *OperatorConfig {
	c := &OperatorConfig{}
	if include != nil {
		c.Watch.Namespaces.Include = types.NewStrings(include)
	}
	if exclude != nil {
		c.Watch.Namespaces.Exclude = types.NewStrings(exclude)
	}
	return c
}

// TestGetInformerNamespaces pins when the operator watches namespaces one by one - so that a Role in each of them
// is all the access it needs - and when it falls back to watching the whole cluster.
func TestGetInformerNamespaces(t *testing.T) {
	tests := []struct {
		name     string
		include  []string
		exclude  []string
		expected []string
	}{
		{"no include -> cluster", nil, nil, []string{meta.NamespaceAll}},
		{"empty include -> cluster", []string{}, nil, []string{meta.NamespaceAll}},
		{"one name", []string{"team-a"}, nil, []string{"team-a"}},
		{"names", []string{"team-a", "team-b"}, nil, []string{"team-a", "team-b"}},
		{"watch-all regexp -> cluster", []string{".*"}, nil, []string{meta.NamespaceAll}},
		{"one regexp among names -> cluster", []string{"team-a", "team-.*"}, nil, []string{meta.NamespaceAll}},
		{"uppercase is no name -> cluster", []string{"Team-A"}, nil, []string{meta.NamespaceAll}},
		{"exclude wins", []string{"team-a", "team-b"}, []string{"team-b"}, []string{"team-a"}},
		{"exclude regexp wins", []string{"team-a", "team-b"}, []string{"team-[b-z]"}, []string{"team-a"}},
		{"all excluded -> nothing", []string{"team-a"}, []string{"team-a"}, []string{}},
		{"exclude leaves cluster mode alone", []string{"team-.*"}, []string{"team-b"}, []string{meta.NamespaceAll}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := newWatchConfig(tt.include, tt.exclude).GetInformerNamespaces()
			require.ElementsMatch(t, tt.expected, got)
			require.NotNil(t, got)
		})
	}
}

// TestIsNamespaceWatched pins the matching: names match exactly, while regexps keep matching anywhere in the
// name, as they always did. Exclude wins either way.
func TestIsNamespaceWatched(t *testing.T) {
	tests := []struct {
		name      string
		include   []string
		exclude   []string
		namespace string
		expected  bool
	}{
		{"no include watches all", nil, nil, "anything", true},
		{"name matches itself", []string{"team-a", "team-b"}, nil, "team-a", true},
		{"name no longer matches a longer one", []string{"team-a", "team-b"}, nil, "team-ab", false},
		{"name no longer matches a shorter one", []string{"team-ab"}, nil, "team-a", false},
		{"name not listed", []string{"team-a", "team-b"}, nil, "team-c", false},
		{"regexp still unanchored", []string{"team-.", "other"}, nil, "my-team-ab", true},
		{"names along a regexp still unanchored", []string{"team-a", "x.*"}, nil, "team-ab", true},
		{"exclude wins over a name", []string{"team-a", "team-b"}, []string{"team-b"}, "team-b", false},
		{"exclude wins over a regexp", []string{".*"}, []string{"kube-system"}, "kube-system", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.expected, newWatchConfig(tt.include, tt.exclude).IsNamespaceWatched(tt.namespace))
		})
	}
}

// TestInformerNamespacesAreWatched ties the two together: every namespace an informer is started for is
// watched, so no informer feeds events that are then all dropped.
func TestInformerNamespacesAreWatched(t *testing.T) {
	c := newWatchConfig([]string{"team-a", "team-b", "team-c"}, []string{"team-c"})
	for _, namespace := range c.GetInformerNamespaces() {
		require.True(t, c.IsNamespaceWatched(namespace), namespace)
	}
	require.False(t, c.IsNamespaceWatched("team-c"))
}

// TestGetCacheNamespaces pins the namespaces the CHK and backup controller-runtime caches LIST and WATCH: the same
// ones as the informers, so that an excluded namespace is never cached and a Role-only deployment gets no 403.
// An empty list would make the cache watch the whole cluster, so with every namespace excluded it falls back to the
// namespace of the operator, where the reconcilers drop every object of an unwatched namespace.
func TestGetCacheNamespaces(t *testing.T) {
	tests := []struct {
		name     string
		include  []string
		exclude  []string
		expected []string
	}{
		{"no include -> cluster", nil, nil, []string{meta.NamespaceAll}},
		{"regexp -> cluster", []string{"team-a", "team-.*"}, nil, []string{meta.NamespaceAll}},
		{"names", []string{"team-a", "team-b"}, nil, []string{"team-a", "team-b"}},
		{"excluded name is not cached", []string{"team-a", "team-b"}, []string{"team-b"}, []string{"team-a"}},
		{"excluded by a regexp is not cached", []string{"team-a", "team-b"}, []string{"team-[b-z]"}, []string{"team-a"}},
		{"duplicates are cached once", []string{"team-a", "team-a"}, nil, []string{"team-a"}},
		{"all excluded -> operator namespace", []string{"team-a"}, []string{"team-a"}, []string{"op"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := newWatchConfig(tt.include, tt.exclude)
			c.Runtime.Namespace = "op"
			require.ElementsMatch(t, tt.expected, c.GetCacheNamespaces())
		})
	}
}
