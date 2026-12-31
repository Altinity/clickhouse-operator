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
	"sync"

	log "github.com/altinity/clickhouse-operator/pkg/announcer"
	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/controller/common/poller/domain"
	"github.com/altinity/clickhouse-operator/pkg/model/chi/config"
	commonConfig "github.com/altinity/clickhouse-operator/pkg/model/common/config"
)

// waitClusterTopologyParallelism bounds how many hosts are polled at once.
const waitClusterTopologyParallelism = 16

// hostToWait is a host and the number of hosts of its cluster it must see.
type hostToWait struct {
	host     *api.Host
	expected int
}

// finalRemoteServersSelector returns the selector the final remote_servers was rendered with
// (nil - unfiltered), taken from the same options the ConfigMap was written with.
func finalRemoteServersSelector(finalOptions []*config.FilesGeneratorOptions) *commonConfig.HostSelector {
	if len(finalOptions) == 0 {
		return nil
	}
	return finalOptions[0].GetRemoteServersOptions()
}

// clusterTopologyIsVisible tells whether the host's view of its cluster is complete.
// seen >= expected, so a stale config still listing a host being scaled down does not block.
// A failed read counts as done (best-effort, as IsHostInCluster).
func clusterTopologyIsVisible(seen int, err error, expected int) bool {
	if err != nil {
		return true
	}
	return seen >= expected
}

// doesHostSeeWholeCluster reports whether the host sees at least `expected` hosts of its cluster.
func (w *worker) doesHostSeeWholeCluster(ctx context.Context, host *api.Host, expected int) bool {
	seen, err := w.ensureClusterSchemer(host).HostClusterHostsNum(ctx, host)
	done := clusterTopologyIsVisible(seen, err, expected)
	switch {
	case err != nil:
		w.a.V(1).M(host).F().Warning("Cannot read cluster topology on host %s, not waiting for it. err: %v", host.GetName(), err)
	case done:
		w.a.V(1).M(host).F().Info("Host %s sees the whole cluster %s: %d of %d hosts", host.GetName(), host.Runtime.Address.ClusterName, seen, expected)
	default:
		w.a.V(1).M(host).F().Info("Host %s does not see the whole cluster %s yet: %d of %d hosts", host.GetName(), host.Runtime.Address.ClusterName, seen, expected)
	}
	return done
}

// waitHostSeesWholeCluster polls the host with the operator-wide timeout and interval.
func (w *worker) waitHostSeesWholeCluster(ctx context.Context, host *api.Host, expected int) error {
	return domain.PollHost(ctx, host, func(ctx context.Context, host *api.Host) bool {
		return w.doesHostSeeWholeCluster(ctx, host, expected)
	})
}

// waitHostsSeeWholeCluster waits, in parallel, until each host has loaded a remote_servers listing its
// whole cluster. The ConfigMap reaches pods with a delay, and ON CLUSTER DDL sent before that skips hosts.
func (w *worker) waitHostsSeeWholeCluster(ctx context.Context, hosts []hostToWait) {
	sem := make(chan struct{}, waitClusterTopologyParallelism)
	wg := sync.WaitGroup{}
	for _, h := range hosts {
		wg.Add(1)
		sem <- struct{}{}
		go func(host *api.Host, expected int) {
			defer wg.Done()
			defer func() { <-sem }()
			if err := w.waitHostSeesWholeCluster(ctx, host, expected); err != nil {
				// Best-effort: the reconcile has already succeeded.
				log.V(1).M(host).F().Warning("Host %s still does not see the whole cluster %s (expected %d hosts), ON CLUSTER DDL may skip hosts. err: %v",
					host.GetName(), host.Runtime.Address.ClusterName, expected, err)
			}
		}(h.host, h.expected)
	}
	wg.Wait()
}
