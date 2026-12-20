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

package config

import (
	"testing"

	"github.com/stretchr/testify/require"

	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/apis/common/types"
	commonConfig "github.com/altinity/clickhouse-operator/pkg/model/common/config"
)

func hostWithStatus(status types.ObjectStatus) *api.Host {
	h := &api.Host{}
	h.GetReconcileAttributes().SetStatus(status)
	return h
}

func clusterOf(shards ...[]*api.Host) *api.Cluster {
	c := &api.Cluster{Layout: &api.ChiClusterLayout{}}
	for _, hosts := range shards {
		c.Layout.Shards = append(c.Layout.Shards, &api.ChiShard{Hosts: hosts})
	}
	return c
}

// RemoteServersHosts must list exactly the hosts the generator counts and renders for the selector.
func TestRemoteServersHosts(t *testing.T) {
	found1, found2 := hostWithStatus(types.ObjectStatusFound), hostWithStatus(types.ObjectStatusFound)
	created := hostWithStatus(types.ObjectStatusCreated)
	requested := hostWithStatus(types.ObjectStatusRequested)
	cluster := clusterOf([]*api.Host{found1, created}, []*api.Host{found2, requested})

	// The base selector of the preliminary phase: not-yet-created (Requested) hosts are excluded.
	filtered := commonConfig.NewHostSelector().ExcludeReconcileAttributes(
		types.NewReconcileAttributes().SetStatus(types.ObjectStatusRequested).SetExclude(),
	)

	t.Run("nil selector lists every host", func(t *testing.T) {
		require.Equal(t, []*api.Host{found1, created, found2, requested}, RemoteServersHosts(cluster, nil))
	})

	t.Run("selector leaves out the excluded hosts", func(t *testing.T) {
		require.Equal(t, []*api.Host{found1, created, found2}, RemoteServersHosts(cluster, filtered))
	})

	t.Run("explicitly excluded host", func(t *testing.T) {
		sel := commonConfig.NewHostSelector().ExcludeHost(found2)
		require.Equal(t, []*api.Host{found1, created, requested}, RemoteServersHosts(cluster, sel))
	})

	t.Run("same count as the generator uses", func(t *testing.T) {
		g := &Generator{}
		require.Equal(t, len(RemoteServersHosts(cluster, filtered)), g.clusterHostsNum(cluster, filtered))
	})
}
