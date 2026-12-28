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

	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/apis/common/types"
	"github.com/altinity/clickhouse-operator/pkg/chop"
	"github.com/altinity/clickhouse-operator/pkg/interfaces"
)

// withWaitReplicas sets reconcile.host.wait.replicas for the duration of a test case.
func withWaitReplicas(t *testing.T, waitAll, waitNew bool) {
	t.Helper()
	cfg := chop.Config()
	prev := cfg.Reconcile.Host.Wait.Replicas
	t.Cleanup(func() { cfg.Reconcile.Host.Wait.Replicas = prev })

	cfg.Reconcile.Host.Wait.Replicas = &api.ReconcileHostWaitReplicas{
		All:   types.NewStringBool(waitAll),
		New:   types.NewStringBool(waitNew),
		Delay: types.NewInt32(10),
	}
}

// A replica that lost its volume has to fetch the data again, so it waits for catch-up like a new one.
// https://github.com/Altinity/clickhouse-operator/issues/2140
func TestShouldWaitReplicationHostAfterLostVolume(t *testing.T) {
	const first, second = 0, 1 // replicas of shard 0. The CHI has 3 shards x 2 replicas

	tests := []struct {
		name       string
		host       int
		lost       bool
		withTables []int
		all, new   bool
		want       bool
	}{
		{name: "replica lost its volume", host: second, lost: true, withTables: []int{0, 1, 2, 3}, new: true, want: true},
		{name: "replica kept its volume", host: second, withTables: []int{0, 1, 2, 3}, new: true, want: false},
		{name: "first host lost its volume", host: first, lost: true, withTables: []int{0, 1, 2, 3}, new: true, want: true},
		{name: "first host lost its volume, wait for all", host: first, lost: true, withTables: []int{0, 1, 2, 3}, all: true, want: true},
		{name: "first host lost its volume, no wait requested", host: first, lost: true, withTables: []int{0, 1, 2, 3}, want: false},
		{name: "first host kept its volume", host: first, withTables: []int{0, 1, 2, 3}, new: true, want: false},
		// The default provisioner reports the volume of a host being created as missed
		{name: "first host of a new CHI", host: first, lost: true, new: true, want: false},
		{name: "first host, only another shard has tables", host: first, lost: true, withTables: []int{2, 3}, new: true, want: false},
	}
	// Canceled, so the SQL steps return at once and no ClickHouse is needed
	canceled, cancel := context.WithCancel(context.Background())
	cancel()

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			withWaitReplicas(t, tc.all, tc.new)
			w, _, chi := newReadsWorker()
			cr, _ := w.buildCR(context.Background(), chi())
			hosts := hostsOf(cr)
			for _, i := range tc.withTables {
				fqdn := w.c.namer.Name(interfaces.NameFQDN, hosts[i])
				cr.EnsureStatus().PushHostTablesCreated(fqdn)
				cr.EnsureStatus().PushHostReplicaCaughtUp(fqdn)
			}
			host := hosts[tc.host]
			host.GetReconcileAttributes().SetStatus(types.ObjectStatusModified)
			w.setHasData(host)

			if tc.lost {
				_, opts := w.hostPVCsDataLossDetectedOptions(host)
				require.NoError(t, w.migrateTables(canceled, host, opts))
			}

			require.Equal(t, tc.want, w.shouldWaitReplicationHost(host))
		})
	}
}

func hostsOf(cr *api.ClickHouseInstallation) (hosts []*api.Host) {
	cr.WalkHosts(func(host *api.Host) error {
		hosts = append(hosts, host)
		return nil
	})
	return hosts
}
