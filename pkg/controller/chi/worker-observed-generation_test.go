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
