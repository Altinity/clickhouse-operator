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

package controller

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8sTesting "k8s.io/client-go/testing"

	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	chopFake "github.com/altinity/clickhouse-operator/pkg/client/clientset/versioned/fake"
)

func newCHI(namespace, name string) *api.ClickHouseInstallation {
	return &api.ClickHouseInstallation{ObjectMeta: meta.ObjectMeta{Namespace: namespace, Name: name}}
}

// newRoleOnlyClient returns a client holding CHIs in three namespaces that, like an API server granting the
// operator Roles only, forbids any List outside of the namespaces allowed.
func newRoleOnlyClient(allowed ...string) *chopFake.Clientset {
	client := chopFake.NewSimpleClientset(newCHI("team-a", "a"), newCHI("team-b", "b"), newCHI("team-c", "c"))
	client.PrependReactor("list", "clickhouseinstallations", func(action k8sTesting.Action) (bool, runtime.Object, error) {
		for _, namespace := range allowed {
			if action.GetNamespace() == namespace {
				return false, nil, nil
			}
		}
		gr := schema.GroupResource{Group: "clickhouse.altinity.com", Resource: "clickhouseinstallations"}
		return true, nil, apiErrors.NewForbidden(gr, "", nil)
	})
	return client
}

func names(items []api.ClickHouseInstallation) (result []string) {
	for i := range items {
		result = append(result, items[i].Namespace+"/"+items[i].Name)
	}
	return result
}

// Listed namespace by namespace, the CHIs of the watched namespaces need no access to any other namespace.
func TestListCHIsPerNamespace(t *testing.T) {
	client := newRoleOnlyClient("team-a", "team-b")
	items, err := ListCHIs(context.Background(), client, []string{"team-a", "team-b"}, meta.ListOptions{})
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"team-a/a", "team-b/b"}, names(items))
}

func TestListCHIsClusterWide(t *testing.T) {
	client := newRoleOnlyClient(meta.NamespaceAll)
	items, err := ListCHIs(context.Background(), client, []string{meta.NamespaceAll}, meta.ListOptions{})
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"team-a/a", "team-b/b", "team-c/c"}, names(items))
}

// A failing namespace fails the whole list, so that no caller acts on CHIs missing from it.
func TestListCHIsFailsOnAnyNamespace(t *testing.T) {
	client := newRoleOnlyClient("team-a")
	items, err := ListCHIs(context.Background(), client, []string{"team-a", "team-b"}, meta.ListOptions{})
	require.True(t, apiErrors.IsForbidden(err), "got %v", err)
	require.Nil(t, items)
}

func TestListCHIsNoNamespaces(t *testing.T) {
	client := newRoleOnlyClient()
	items, err := ListCHIs(context.Background(), client, []string{}, meta.ListOptions{})
	require.NoError(t, err)
	require.Empty(t, items)
}
