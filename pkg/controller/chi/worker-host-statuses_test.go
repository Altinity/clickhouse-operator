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
	"testing"

	"github.com/stretchr/testify/require"

	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/apis/common/types"
)

func TestMarkHostsExistedBeforeReconcile(t *testing.T) {
	tests := []struct {
		name    string
		status  types.ObjectStatus
		existed bool
	}{
		{name: "0-0", status: types.ObjectStatusFound, existed: true},
		{name: "0-1", status: types.ObjectStatusModified, existed: true},
		{name: "0-2", status: types.ObjectStatusRequested, existed: false},
	}
	shard := &api.ChiShard{Name: "0"}
	for _, tc := range tests {
		host := &api.Host{}
		host.Runtime.Address.HostName = tc.name
		host.GetReconcileAttributes().SetStatus(tc.status)
		shard.Hosts = append(shard.Hosts, host)
	}
	cr := &api.ClickHouseInstallation{}
	cr.Spec.Configuration = &api.Configuration{
		Clusters: []*api.Cluster{{Name: "cluster", Layout: &api.ChiClusterLayout{Shards: []*api.ChiShard{shard}}}},
	}

	markHostsExistedBeforeReconcile(cr)

	for i, tc := range tests {
		require.Equal(t, tc.existed, shard.Hosts[i].ExistedBeforeReconcile(), "host %s", tc.name)
	}
}
