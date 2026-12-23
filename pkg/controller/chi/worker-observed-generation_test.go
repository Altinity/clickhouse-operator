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

package chi

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubeFake "k8s.io/client-go/kubernetes/fake"

	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	chopFake "github.com/altinity/clickhouse-operator/pkg/client/clientset/versioned/fake"
	chiKube "github.com/altinity/clickhouse-operator/pkg/controller/chi/kube"
	ctrlLabeler "github.com/altinity/clickhouse-operator/pkg/controller/chi/labeler"
	"github.com/altinity/clickhouse-operator/pkg/model/managers"
)

// A spec refused when the reconcile is finalized is a finished verdict for its generation: tools that
// wait for status.observedGeneration to reach metadata.generation must not wait on it
func TestFinalizeCRStampsObservedGenerationOnAbort(t *testing.T) {
	// The retry the abort schedules must not fire during the test
	setKeeperReadyTimeout(t, 3600)

	// Completed for generation 2, then edited to generation 3 with a keeper that does not exist
	cr := newKeeperCHI(api.StatusCompleted)
	cr.Generation = 3
	cr.EnsureStatus().SetObservedGeneration(2)

	kubeClient, chopClient := kubeFake.NewSimpleClientset(), chopFake.NewSimpleClientset(cr)
	namer := managers.NewNameManager(managers.NameManagerTypeClickHouse)
	kube := chiKube.NewAdapter(kubeClient, chopClient, namer)
	c := &Controller{kubeClient: kubeClient, namer: namer, kube: kube, ctrlLabeler: ctrlLabeler.New(kube)}
	w := c.newWorker(nil, true)

	w.finalizeReconcileAndMarkCompleted(context.Background(), cr)

	got, err := chopClient.ClickhouseV1().ClickHouseInstallations(cr.Namespace).Get(context.Background(), cr.Name, meta.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, api.StatusAborted, got.EnsureStatus().GetStatus())
	require.EqualValues(t, 3, got.EnsureStatus().GetObservedGeneration())
}

// The abort found by finalizeCR's re-read is the verdict for the re-read generation, not for the one the
// reconcile started from
func TestFinalizeCRStampsReReadGenerationOnAbort(t *testing.T) {
	setKeeperReadyTimeout(t, 3600)

	live := newKeeperCHI(api.StatusCompleted)
	live.Generation = 4
	live.EnsureStatus().SetObservedGeneration(2)
	reconciled := live.DeepCopy()
	reconciled.Generation = 3

	kubeClient, chopClient := kubeFake.NewSimpleClientset(), chopFake.NewSimpleClientset(live)
	namer := managers.NewNameManager(managers.NameManagerTypeClickHouse)
	kube := chiKube.NewAdapter(kubeClient, chopClient, namer)
	c := &Controller{kubeClient: kubeClient, namer: namer, kube: kube, ctrlLabeler: ctrlLabeler.New(kube)}
	w := c.newWorker(nil, true)

	w.finalizeReconcileAndMarkCompleted(context.Background(), reconciled)

	got, err := chopClient.ClickhouseV1().ClickHouseInstallations(live.Namespace).Get(context.Background(), live.Name, meta.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, api.StatusAborted, got.EnsureStatus().GetStatus())
	require.EqualValues(t, 4, got.EnsureStatus().GetObservedGeneration())
}

// When the spec moved on during the reconcile, the completed spec is the one rolled out. With the newer
// spec as ancestor, the reconcile of that spec would find nothing to do and never apply it.
func TestCompletedAncestorKeepsRolledOutSpec(t *testing.T) {
	rolledOut := &api.ClickHouseInstallation{ObjectMeta: meta.ObjectMeta{Name: "rolled-out"}}
	newer := &api.ClickHouseInstallation{ObjectMeta: meta.ObjectMeta{Name: "newer"}}

	reconciled := &api.ClickHouseInstallation{ObjectMeta: meta.ObjectMeta{Generation: 3}}
	reconciled.SetTarget(rolledOut)
	reread := &api.ClickHouseInstallation{ObjectMeta: meta.ObjectMeta{Generation: 4}}
	reread.SetTarget(newer)
	require.Same(t, rolledOut, completedAncestor(reconciled, reread))

	reread.Generation = 3
	require.Same(t, newer, completedAncestor(reconciled, reread))
}
