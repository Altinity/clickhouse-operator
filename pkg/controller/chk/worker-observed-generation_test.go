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

package chk

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	apiChk "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse-keeper.altinity.com/v1"
	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
)

// An operator upgraded from a version without observedGeneration finds completed CHKs that need no reconcile.
// Recording their generation must not copy a CHK that normalization has linked to itself: that copy never ends.
// https://github.com/Altinity/clickhouse-operator/issues/2248
func TestReconcileCRRecordsGenerationOfCompletedCHK(t *testing.T) {
	ctx := context.Background()
	_, _, newCHK := newReadsWorker(&liveReads{})

	scheme := runtime.NewScheme()
	require.NoError(t, core.AddToScheme(scheme))
	require.NoError(t, apps.AddToScheme(scheme))
	require.NoError(t, apiChk.AddToScheme(scheme))
	store := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&apiChk.ClickHouseKeeperInstallation{}).Build()
	w := NewController(store, store, scheme, nil).newWorker()

	// The cluster as the previous operator left it: StatefulSets in place, CHK completed, no observedGeneration
	createStatefulSets(t, store, w.buildCR(ctx, newCHK()), -1)
	completed := newCHK()
	completed.Generation = 2
	completed.EnsureStatus().Status = api.StatusCompleted
	// Through JSON, as the API server stores it: a normalized CHK in memory is linked to itself
	normalized, err := json.Marshal(w.createTemplated(newCHK()))
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(normalized, &completed.EnsureStatus().NormalizedCRCompleted))
	require.NoError(t, store.Create(ctx, completed))

	live := &apiChk.ClickHouseKeeperInstallation{}
	require.NoError(t, store.Get(ctx, client.ObjectKeyFromObject(completed), live))
	require.Zero(t, live.EnsureStatus().GetObservedGeneration())
	require.NoError(t, w.reconcileCR(ctx, nil, live))

	got := &apiChk.ClickHouseKeeperInstallation{}
	require.NoError(t, store.Get(ctx, client.ObjectKeyFromObject(completed), got))
	require.Equal(t, api.StatusCompleted, got.EnsureStatus().GetStatus())
	require.EqualValues(t, 2, got.EnsureStatus().GetObservedGeneration())
	require.True(t, got.HasAncestor(), "only observedGeneration is written, the completed spec stays")
}
