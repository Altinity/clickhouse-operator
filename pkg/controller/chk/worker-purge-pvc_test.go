// Copyright 2019 Altinity Ltd and/or its affiliates.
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
	"testing"

	"github.com/stretchr/testify/require"
	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"

	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/model"
)

// A PVC the StatefulSet controller creates during a reconcile is neither registered nor labeled with a reclaim policy
func TestPurgeKeepsPVCOfHost(t *testing.T) {
	ctx := context.Background()
	w, store, newCHK := newReadsWorker(&liveReads{})
	chk := newCHK()
	chk.Spec.Defaults = &api.Defaults{Templates: &api.TemplatesList{DataVolumeClaimTemplate: "data"}}
	chk.Spec.Templates = &api.Templates{VolumeClaimTemplates: []api.VolumeClaimTemplate{{Name: "data"}}}
	cr := w.createTemplatedCR(chk)
	cr.WalkHosts(func(host *api.Host) error {
		mounts := []core.VolumeMount{{Name: "data", MountPath: "/data"}}
		host.Runtime.DesiredStatefulSet = &apps.StatefulSet{Spec: apps.StatefulSetSpec{Template: core.PodTemplateSpec{
			Spec: core.PodSpec{Containers: []core.Container{{VolumeMounts: mounts}}},
		}}}
		return nil
	})
	w.c.kube = NewController(store, store, nil, nil).kube

	unregistered := model.NewRegistry()
	for _, name := range []string{"data-chk-reads-c-0-2-0", "data-chk-reads-c-0-3-0"} {
		pvc := &core.PersistentVolumeClaim{ObjectMeta: meta.ObjectMeta{Namespace: "ns", Name: name}}
		require.NoError(t, store.Create(ctx, pvc))
		unregistered.RegisterPVC(pvc.GetObjectMeta())
	}

	w.purge(ctx, cr, unregistered, model.NewRegistry())

	left := &core.PersistentVolumeClaimList{}
	require.NoError(t, store.List(ctx, left))
	require.Len(t, left.Items, 1)
	require.Equal(t, "data-chk-reads-c-0-2-0", left.Items[0].Name, "replica 3 is not part of the CHK, replica 2 is")
}
