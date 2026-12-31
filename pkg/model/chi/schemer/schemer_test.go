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

package schemer

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/apis/common/types"
	"github.com/altinity/clickhouse-operator/pkg/apis/swversion"
	"github.com/altinity/clickhouse-operator/pkg/interfaces"
	"github.com/altinity/clickhouse-operator/pkg/model/clickhouse"
)

// closedPort returns a local TCP port with nothing listening on it, so every
// connection to it is refused.
func closedPort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	if err := l.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	return port
}

// fixedPeers stands in for the namer of a cluster of two replicas: the host being
// migrated is "0-0", and its peer is reached at fqdn.
type fixedPeers struct {
	interfaces.INameManager
	fqdn string
}

// Names only feeds the replica and host counts, so it lists two hosts.
func (f fixedPeers) Names(interfaces.NameType, ...any) []string {
	return []string{"self.invalid", f.fqdn}
}

func (f fixedPeers) Name(what interfaces.NameType, params ...any) string {
	if what == interfaces.NameFQDN {
		if params[0].(*api.Host).Runtime.Address.HostName == "0-0" {
			return "self.invalid"
		}
		return f.fqdn
	}
	return f.INameManager.Name(what, params...)
}

// newCHI returns a CHI with one shard of two replicas, and its first host.
func newCHI() (*api.ClickHouseInstallation, *api.Host) {
	self, peer := &api.Host{}, &api.Host{}
	for name, h := range map[string]*api.Host{"0-0": self, "0-1": peer} {
		h.Runtime.Address.ClusterName = "cluster"
		h.Runtime.Address.ShardName = "0"
		h.Runtime.Address.HostName = name
	}
	chi := &api.ClickHouseInstallation{}
	chi.Spec.Configuration = &api.Configuration{
		Clusters: []*api.Cluster{{
			Name:         "cluster",
			SchemaPolicy: &api.SchemaPolicy{Replica: SchemaPolicyReplicaAll, Shard: SchemaPolicyShardAll},
			Layout:       &api.ChiClusterLayout{Shards: []*api.ChiShard{{Name: "0", Hosts: []*api.Host{self, peer}}}},
		}},
	}
	self.SetCR(chi)
	peer.SetCR(chi)
	return chi, self
}

// newSchemer returns a schemer that reaches the peer on the given local port, and the
// host to migrate. peerExisted says whether the peer existed when the reconcile started.
// The peer's status is set to what this reconcile has since made of it.
func newSchemer(t *testing.T, port int, peerExisted bool, peerStatus types.ObjectStatus) (*ClusterSchemer, *api.Host) {
	t.Helper()
	s := NewClusterSchemer(clickhouse.NewClusterConnectionParams("http", "default", "", "", port), swversion.MinVersion())
	s.INameManager = fixedPeers{INameManager: s.INameManager, fqdn: "127.0.0.1"}

	chi, host := newCHI()
	chi.WalkHosts(func(h *api.Host) error {
		if h != host {
			h.SetExistedBeforeReconcile(peerExisted)
			h.GetReconcileAttributes().SetStatus(peerStatus)
		}
		return nil
	})
	return s, host
}

func TestQueryUnzipColumnsReturnsErrorWhenNoHostAnswers(t *testing.T) {
	s, _ := newSchemer(t, closedPort(t), true, types.ObjectStatusSame)

	var names []string
	err := s.queryUnzipColumns(context.Background(), []string{"127.0.0.1", "localhost"}, "SELECT 1", &names)
	if err == nil {
		t.Fatal("queryUnzipColumns returned nil although no host answered")
	}
}

func TestHostCreateTablesFailsWhenPeersAreUnreachable(t *testing.T) {
	s, host := newSchemer(t, closedPort(t), true, types.ObjectStatusSame)

	err := s.HostCreateTables(context.Background(), host)
	if err == nil || !strings.Contains(err.Error(), "read schema from peers") {
		t.Fatalf("HostCreateTables error = %v, want a schema read error", err)
	}
}

// TestHostCreateTablesContinuesWhenFunctionsQueryFails covers peers that answer the
// database and table queries but reject the system.functions one, as older
// ClickHouse versions without SQL user-defined functions do. Functions are
// optional, so this must not block creating databases and tables.
func TestHostCreateTablesContinuesWhenFunctionsQueryFails(t *testing.T) {
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		query := r.URL.RawQuery + string(body)
		if strings.TrimSpace(string(body)) == "select 1" {
			// The driver pings before the first query.
			_, _ = io.WriteString(w, "1\n")
			return
		}
		if strings.Contains(query, "system.functions") {
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, "Code: 47. DB::Exception: Missing columns: 'create_query' while processing query. (UNKNOWN_IDENTIFIER) (version 21.3.1.1)\n")
			return
		}
		// No rows: just the column names and types lines.
		_, _ = io.WriteString(w, "a\tb\tc\td\nString\tString\tString\tString\n")
	}))
	t.Cleanup(peer.Close)

	s, host := newSchemer(t, peer.Listener.Addr().(*net.TCPAddr).Port, true, types.ObjectStatusSame)
	if err := s.HostCreateTables(context.Background(), host); err != nil {
		t.Fatalf("HostCreateTables error = %v, want nil when only the functions query fails", err)
	}
}

// TestHostCreateTablesSkipsPeersAddedInThisReconcile covers a new multi-replica cluster:
// the first host is migrated while its peers are still being created, so there is no
// schema to copy and nothing to wait for.
func TestHostCreateTablesSkipsPeersAddedInThisReconcile(t *testing.T) {
	s, host := newSchemer(t, closedPort(t), false, types.ObjectStatusRequested)

	if err := s.HostCreateTables(context.Background(), host); err != nil {
		t.Fatalf("HostCreateTables error = %v, want nil when no peer existed before this reconcile", err)
	}
}

// TestHostCreateTablesReturnsNilWhenCanceledDuringRead covers a reconcile that is
// canceled while the schema is being read: that is not a failed migration.
func TestHostCreateTablesReturnsNilWhenCanceledDuringRead(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if strings.TrimSpace(string(body)) == "select 1" {
			_, _ = io.WriteString(w, "1\n")
			return
		}
		cancel()
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, "Code: 394. DB::Exception: Query was cancelled. (QUERY_WAS_CANCELLED)\n")
	}))
	t.Cleanup(peer.Close)

	s, host := newSchemer(t, peer.Listener.Addr().(*net.TCPAddr).Port, true, types.ObjectStatusSame)
	if err := s.HostCreateTables(ctx, host); err != nil {
		t.Fatalf("HostCreateTables error = %v, want nil when the reconcile is canceled", err)
	}
}

func TestExistingPeers(t *testing.T) {
	for _, tc := range []struct {
		name    string
		existed bool
		status  types.ObjectStatus
		want    []string
	}{
		// A peer reconciled earlier in this pass has its status rewritten; it still counts.
		{name: "existed, now same", existed: true, status: types.ObjectStatusSame, want: []string{"127.0.0.1"}},
		{name: "existed, now modified", existed: true, status: types.ObjectStatusModified, want: []string{"127.0.0.1"}},
		{name: "existed, now unknown", existed: true, status: types.ObjectStatusUnknown, want: []string{"127.0.0.1"}},
		{name: "existed, not reconciled yet", existed: true, status: types.ObjectStatusFound, want: []string{"127.0.0.1"}},
		// New in this reconcile, before and after its StatefulSet is created.
		{name: "new, requested", existed: false, status: types.ObjectStatusRequested, want: nil},
		{name: "new, created", existed: false, status: types.ObjectStatusCreated, want: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, host := newSchemer(t, closedPort(t), tc.existed, tc.status)
			if got := s.existingPeers(host); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("existingPeers() = %v, want %v", got, tc.want)
			}
		})
	}
}
