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
	"encoding/xml"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	chi "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/apis/common/types"
	"github.com/altinity/clickhouse-operator/pkg/chop"
	"github.com/altinity/clickhouse-operator/pkg/model/chi/namer"
)

const configMapSizeLimit = 1024 * 1024

// newManyShardsTestCR builds a CR with one cluster of single-replica shards.
func newManyShardsTestCR(name string, shards int) *chi.ClickHouseInstallation {
	cluster := &chi.Cluster{
		Name:   "main",
		Secret: &chi.ClusterSecret{Value: " a>\n  <b & c "},
		Layout: &chi.ChiClusterLayout{Replicas: []*chi.ChiReplica{{Name: "0"}}},
	}
	for i := 0; i < shards; i++ {
		host := &chi.Host{Name: strconv.Itoa(i) + "-0", TCPPort: types.NewInt32(9000)}
		cluster.Layout.Shards = append(cluster.Layout.Shards, &chi.ChiShard{Name: strconv.Itoa(i), InternalReplication: types.NewStringBool(true), Hosts: []*chi.Host{host}})
		cluster.Layout.Replicas[0].Hosts = append(cluster.Layout.Replicas[0].Hosts, host)
	}
	cr := &chi.ClickHouseInstallation{}
	cr.Name = name
	cr.Namespace = "test"
	cr.Spec.Defaults = chi.NewDefaults()
	cr.Spec.Configuration = &chi.Configuration{Clusters: []*chi.Cluster{cluster}}
	cr.Fill()
	return cr
}

func renderRemoteServers(t *testing.T, cr *chi.ClickHouseInstallation, compact, autoClusters types.StringBool) string {
	t.Helper()
	if chop.Get() == nil {
		chop.New(nil, nil, "")
	}
	options := &chop.Config().ClickHouse.Config.RemoteServers
	saved := *options
	defer func() { *options = saved }()
	options.Compact, options.AutoClusters = compact, autoClusters
	return NewGenerator(cr, namer.New(), &GeneratorOptions{}).getRemoteServers(nil)
}

type parsedRemoteServers struct {
	Clusters []struct {
		XMLName xml.Name
		Secret  string `xml:"secret"`
		Shards  []struct {
			InternalReplication string `xml:"internal_replication"`
			Replicas            []struct {
				Host   string `xml:"host"`
				Port   int    `xml:"port"`
				Secure int    `xml:"secure"`
			} `xml:"replica"`
		} `xml:"shard"`
	} `xml:",any"`
}

func parseRemoteServers(t *testing.T, content string) parsedRemoteServers {
	t.Helper()
	var doc struct {
		RemoteServers parsedRemoteServers `xml:"remote_servers"`
	}
	require.NoError(t, xml.Unmarshal([]byte(content), &doc))
	return doc.RemoteServers
}

func clusterNames(servers parsedRemoteServers) (names []string) {
	for _, cluster := range servers.Clusters {
		names = append(names, cluster.XMLName.Local)
	}
	return names
}

// TestRemoteServersCompact checks that compact changes the size of remote_servers and not its meaning.
func TestRemoteServersCompact(t *testing.T) {
	cr := newManyShardsTestCR("test", 3)
	cr.Spec.Configuration.Clusters[0].Layout.Shards[1].Hosts[0].Secure = types.NewStringBool(true)
	cr.Spec.Configuration.Clusters[0].Layout.Shards[1].Hosts[0].TLSPort = types.NewInt32(9440)

	plain := renderRemoteServers(t, cr, "", "")
	compact := renderRemoteServers(t, cr, "yes", "")

	require.Contains(t, plain, "\n        <main>\n", "the default output stays indented")
	require.Contains(t, plain, "<secure>0</secure>")
	require.NotContains(t, compact, "<secure>0</secure>")
	require.Contains(t, compact, "<secure>1</secure>")
	require.NotContains(t, strings.TrimSpace(compact), "\n")
	require.Equal(t, parseRemoteServers(t, plain), parseRemoteServers(t, compact))
	require.Equal(t, " a>\n  <b & c ", parseRemoteServers(t, compact).Clusters[0].Secret)
}

func TestRemoteServersAutoClusters(t *testing.T) {
	cr := newManyShardsTestCR("test", 3)
	withAuto := parseRemoteServers(t, renderRemoteServers(t, cr, "", ""))
	withoutAuto := parseRemoteServers(t, renderRemoteServers(t, cr, "", "no"))

	require.Equal(t, []string{"main", "all-replicated", "all-sharded", "all-clusters"}, clusterNames(withAuto))
	require.Equal(t, []string{"main"}, clusterNames(withoutAuto))
	require.Equal(t, withAuto.Clusters[0], withoutAuto.Clusters[0])
}

// TestRemoteServersThousandShardsFitConfigMap is the case of issue #1874: with a CHI name that takes the default
// output over 1 MiB at about 800 shards, 1000 shards fit with compact on.
func TestRemoteServersThousandShardsFitConfigMap(t *testing.T) {
	const shards = 1000
	for _, name := range []string{"prod", "clickhouse-prod", "a-long-clickhouse-installation-name-for-1874-with-many-shards"} {
		cr := newManyShardsTestCR(name, shards)
		for _, autoClusters := range []types.StringBool{"yes", "no"} {
			for _, compact := range []types.StringBool{"no", "yes"} {
				size := len(renderRemoteServers(t, cr, compact, autoClusters))
				t.Logf("CHI name of %d chars, autoClusters=%s compact=%s: %d bytes, about %d hosts in 1 MiB",
					len(name), autoClusters, compact, size, configMapSizeLimit*shards/size)
				if compact == "yes" {
					require.Less(t, size, configMapSizeLimit)
				}
			}
		}
	}
}
