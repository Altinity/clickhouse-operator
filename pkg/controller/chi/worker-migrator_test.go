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
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/apis/common/types"
	"github.com/altinity/clickhouse-operator/pkg/chop"
	"github.com/altinity/clickhouse-operator/pkg/controller/common"
)

// migrateTables wraps a failed HostCreateTables in common.ErrCRUDDeferred. That wrap is
// load-bearing, not decoration: reconcileHostMain propagates only the two CRUD sentinels and logs
// anything else as a Warning before continuing, so a bare error would leave the reconcile marching
// on to a Completed CR with the host's low-priority demotion cleared - exactly the bug.
//
// It must be Deferred and NOT Abort: Abort unwinds the shard walk, so one host with one
// un-creatable object would halt every remaining shard mid-upgrade. Deferred lets the siblings
// reconcile and still ends the CR non-Completed.
func TestMigrateTablesFailureIsDeferredSentinel(t *testing.T) {
	underlying := errors.New("clickhouse: upstream connect error or disconnect/reset before headers")

	// Call the production wrapper, not a hand-rolled copy of it. An earlier version of this test
	// rebuilt the fmt.Errorf itself and so asserted on stdlib %w rather than on our code - it stayed
	// green with the sentinel removed from migrateTables.
	host := &api.Host{Name: "0-0"}
	err := migrateTablesFailure(host, underlying)

	require.Error(t, err)
	require.ErrorIs(t, err, common.ErrCRUDDeferred,
		"reconcileHostMain only propagates the CRUD sentinels - an unwrapped error is silently tolerated")
	require.False(t, errors.Is(err, common.ErrCRUDAbort),
		"must NOT be Abort: that would unwind the shard walk and starve the sibling shards")
	require.Contains(t, err.Error(), "0-0", "the host must be identifiable from the message")
	require.Contains(t, err.Error(), "upstream connect error", "the underlying cause must survive")
	// Both the sentinel and the cause are %w-wrapped, so a caller can match either. Folding the
	// cause in with %v would still satisfy the Contains check above while breaking this one, which
	// is what any transient-vs-permanent retry decision would need to inspect.
	require.ErrorIs(t, err, underlying, "the underlying error must stay reachable via errors.Is")
}

// A host recorded in hostsWithTablesCreated is skipped by shouldMigrateTables forever after
// (HasData() -> "no need to migrate again"). That is why a FAILED migration must not record the
// host: doing so does not merely hide the failure, it makes it permanent by preventing any retry.
func TestShouldMigrateTablesSkipsHostThatHasData(t *testing.T) {
	w := &worker{}

	// shouldMigrateTables consults IsStopped/IsTroubleshoot, both of which reach
	// through GetCR(), so the host needs a CR attached.
	hostWithData := newTestHost()
	hostWithData.SetHasData(true)
	require.False(t, w.shouldMigrateTables(hostWithData),
		"a host marked tables-created is never migrated again - so never mark one whose migration failed")

	hostWithoutData := newTestHost()
	hostWithoutData.SetHasData(false)
	require.True(t, w.shouldMigrateTables(hostWithoutData),
		"a host with no tables recorded must remain eligible for migration retry")
}

// ForceMigrate outranks HasData, which is what lets the data-loss recovery path replay the schema
// onto a host that is already listed as tables-created.
func TestShouldMigrateTablesForceOutranksHasData(t *testing.T) {
	w := &worker{}
	host := newTestHost()
	host.SetHasData(true)

	require.True(t, w.shouldMigrateTables(host, NewMigrateTableOptions().SetForceMigrate()),
		"forceMigrate must override the tables-created short-circuit")
}

// Every host of a new CHI is migrated, the last one created included. For that host HostsAddedCount
// has caught up with HostsCount, so IsInNewCluster() is true; skipping on it left the host out of
// hostsWithTablesCreated, and the next reconcile then migrated it against peers that might reject
// the operator while the hosts created before it were migrated at once.
func TestShouldMigrateTablesDoesNotSkipLastHostOfNewCluster(t *testing.T) {
	cr := &api.ClickHouseInstallation{}
	cr.EnsureStatus().HostsCount = 2
	cr.EnsureStatus().HostsAddedCount = 2
	host := &api.Host{}
	host.SetCR(cr)
	require.True(t, host.IsInNewCluster(), "the scenario is the last host created in a new CHI")

	require.True(t, (&worker{}).shouldMigrateTables(host),
		"the last host of a new CHI must be migrated and recorded like the ones created before it")
}

// newTestHost builds a Host wired to a CR, which shouldMigrateTables needs in order to evaluate its
// stopped/troubleshoot guards.
func newTestHost() *api.Host {
	host := &api.Host{}
	host.SetCR(&api.ClickHouseInstallation{})
	return host
}

// A deferred host must not be left outside the Services. reconcileHostPrepare drains the host by
// deleting the ready mark, and includeHost is the only writer that restores it - so an early return
// on the deferral strands an already-serving replica outside the CR-, cluster- and shard-scope
// Services for as long as the underlying object stays un-creatable, while the pod still reads Ready.
//
// The exemptions are a host that never reached ObjectStatusCreated and a host whose storage loss was
// detected in this pass: admitting a replica that has no schema is precisely what the deferral is
// defending against.
func TestShouldRestoreHostToServiceOnDeferral(t *testing.T) {
	deferred := migrateTablesFailure(&api.Host{Name: "0-0"}, errors.New("boom"))

	hostWithStatus := func(s types.ObjectStatus) *api.Host {
		host := &api.Host{Name: "0-0"}
		host.GetReconcileAttributes().SetStatus(s)
		return host
	}

	t.Run("an existing host is restored to service", func(t *testing.T) {
		require.True(t, shouldRestoreHostToServiceOnDeferral(hostWithStatus(types.ObjectStatusCreated), deferred))
	})

	t.Run("an existing host that lost its storage stays out", func(t *testing.T) {
		lost := withStorageLost(deferred, true)
		require.ErrorIs(t, lost, common.ErrCRUDDeferred, "the deferral must stay recognisable")
		require.False(t, shouldRestoreHostToServiceOnDeferral(hostWithStatus(types.ObjectStatusFound), lost),
			"an empty replica must not be admitted to the Services")
	})

	t.Run("a host with unknown data state is restored", func(t *testing.T) {
		require.True(t, shouldRestoreHostToServiceOnDeferral(hostWithStatus(types.ObjectStatusFound), withStorageLost(deferred, false)))
	})

	t.Run("a never-created host stays out", func(t *testing.T) {
		require.False(t, shouldRestoreHostToServiceOnDeferral(hostWithStatus(types.ObjectStatusRequested), deferred),
			"a host with no schema must not be admitted to the Services")
	})

	t.Run("a hard error does not restore anything", func(t *testing.T) {
		require.False(t, shouldRestoreHostToServiceOnDeferral(hostWithStatus(types.ObjectStatusCreated), common.ErrCRUDAbort),
			"only a deferral leaves the host recoverable - an abort must not re-admit it")
	})

	t.Run("no error means the caller never reaches this path", func(t *testing.T) {
		require.False(t, shouldRestoreHostToServiceOnDeferral(hostWithStatus(types.ObjectStatusCreated), nil))
	})
}

// hostForSchemer builds a host whose cluster lookup and HTTP port survive ensureClusterSchemer.
func hostForSchemer(clusterName string, port int32) *api.Host {
	host := &api.Host{Name: clusterName}
	host.HTTPPort = types.NewInt32(port)
	host.Runtime.Address.ClusterName = clusterName
	chi := &api.ClickHouseInstallation{
		Spec: api.ChiSpec{
			Configuration: &api.Configuration{
				Clusters: []*api.Cluster{{
					Name: clusterName,
				}},
			},
		},
	}
	host.SetCR(chi)
	return host
}

// TestEnsureClusterSchemerParallelShards checks that concurrent shard reconcile gets a schemer
// for the host it asked about. Run with -race: the schemer used to live on the shared worker.
func TestEnsureClusterSchemerParallelShards(t *testing.T) {
	cfg := chop.Config()
	prev := cfg.ClickHouse.Access.Scheme
	cfg.ClickHouse.Access.Scheme = api.ChSchemeAuto
	t.Cleanup(func() { cfg.ClickHouse.Access.Scheme = prev })

	w := &worker{}
	const n = 32
	hosts := make([]*api.Host, n)
	for i := 0; i < n; i++ {
		hosts[i] = hostForSchemer(fmt.Sprintf("shard-%d", i), int32(10000+i))
	}

	var wg sync.WaitGroup
	wg.Add(n)
	errCh := make(chan error, n)
	for _, host := range hosts {
		go func(host *api.Host) {
			defer wg.Done()
			got := w.ensureClusterSchemer(host)
			if got == nil {
				errCh <- fmt.Errorf("%s: nil schemer", host.GetName())
				return
			}
			if got.Port != host.HTTPPort.IntValue() {
				errCh <- fmt.Errorf("%s: schemer port %d, host port %d", host.GetName(), got.Port, host.HTTPPort.IntValue())
			}
		}(host)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
}
