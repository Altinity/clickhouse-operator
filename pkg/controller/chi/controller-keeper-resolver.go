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

// Controller-level CHK/keeper-ref resolution.
//
// This file holds methods on *Controller that resolve a KeeperRef to the list of ZooKeeper
// endpoints the CHI should use. These are pure lookups against the kube API — no waiting,
// no mutation of CHI spec — so they can be invoked from both the reconcile worker (via the
// *worker wrapper in worker-keeper-resolver.go) and the CHK watcher gateway.

package chi

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"maps"
	"slices"
	"sort"

	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	log "github.com/altinity/clickhouse-operator/pkg/announcer"
	chkApi "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse-keeper.altinity.com/v1"
	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/apis/common/types"
	"github.com/altinity/clickhouse-operator/pkg/controller"
	"github.com/altinity/clickhouse-operator/pkg/interfaces"
	chkNamer "github.com/altinity/clickhouse-operator/pkg/model/chk/namer"
	chkLabeler "github.com/altinity/clickhouse-operator/pkg/model/chk/tags/labeler"
	commonLabeler "github.com/altinity/clickhouse-operator/pkg/model/common/tags/labeler"
)

var (
	// ErrKeeperRefResolve indicates a failure to resolve a keeper reference (e.g., service not found).
	ErrKeeperRefResolve = errors.New("failed to resolve keeper ref")
	// ErrKeeperRefNoNodes indicates a keeper reference resolved successfully but produced zero nodes.
	ErrKeeperRefNoNodes = errors.New("keeper ref resolved to 0 nodes")
	// ErrKeeperNotFound indicates the referenced CHK does not exist: it is deleted, or the reference has a wrong name.
	ErrKeeperNotFound = errors.New("no such ClickHouseKeeperInstallation")
)

// resolveKeeperNodes is the pure resolver: given a KeeperRef, returns the list of
// ZookeeperNodes that a CHI would see for that keeper in the CHK's current state.
// Does NOT mutate anything and does NOT wait for CHK readiness — callers decide whether
// to wait (the reconcile path does; the watcher gateway does not need to).
// Returns ErrKeeperRefResolve for lookup failures and ErrKeeperRefNoNodes when the lookup
// succeeds but yields zero nodes.
func (c *Controller) resolveKeeperNodes(
	ctx context.Context,
	keeper *api.KeeperRef,
	chiNamespace string,
	domainPattern *types.String,
) (api.ZookeeperNodes, error) {
	if keeper == nil || !keeper.HasName() {
		return nil, nil
	}

	ns := keeper.GetNamespace(chiNamespace)
	name := keeper.Name

	var nodes api.ZookeeperNodes
	var err error

	// Resolve keeper to either per-host services or CR-level service nodes based on service type
	switch keeper.GetServiceType() {
	case api.KeeperServiceTypeService:
		nodes, err = c.resolveKeeperByService(ctx, ns, name, domainPattern)
	case api.KeeperServiceTypeReplicas:
		nodes, err = c.resolveKeeperByReplicas(ctx, ns, name, domainPattern)
		if errors.Is(err, ErrKeeperRefNoNodes) {
			// Fallback to CR-level service if there are no replica services. Not for any other error: a failed
			// request would replace the working per-replica endpoints with the single CR-level one
			log.V(1).Info("Keeper replica discovery returned 0 nodes, falling back to CR service: %v", err)
			nodes, err = c.resolveKeeperByService(ctx, ns, name, domainPattern)
		}
	default:
		return nil, fmt.Errorf("%w: invalid keeper serviceType %q for %s/%s", ErrKeeperRefResolve, keeper.GetServiceType(), ns, name)
	}

	switch {
	case err != nil:
		return nil, fmt.Errorf("%w %s/%s: %w", ErrKeeperRefResolve, ns, name, err)
	case len(nodes) == 0:
		return nil, fmt.Errorf("%w %s/%s", ErrKeeperRefNoNodes, ns, name)
	}

	return nodes, nil
}

// resolveKeeperByService resolves using the CR-level service (single endpoint).
func (c *Controller) resolveKeeperByService(ctx context.Context, namespace, name string, domainPattern *types.String) (api.ZookeeperNodes, error) {
	// Find the CHK CR-level service in k8s
	chk := chkApi.NewClickHouseKeeperInstallation(name, namespace)
	namer := chkNamer.New()
	serviceName := namer.Name(interfaces.NameCRService, chk)
	svc, err := c.kube.Service().Get(ctx, namespace, serviceName)
	if err != nil {
		return nil, fmt.Errorf("%w: CR service %s/%s: %w", ErrKeeperRefResolve, namespace, serviceName, err)
	}

	// CHK service found, extract ZK port (with TLS auto-detection) and FQDN
	portInfo := api.ExtractZKPortInfo(svc.Spec.Ports)
	fqdn := namer.Name(interfaces.NameCRServiceFQDN, chk, domainPattern)

	return api.NewZookeeperNodes(api.NewZookeeperNodeFromPortInfo(fqdn, portInfo)), nil
}

// resolveKeeperByReplicas resolves using per-host services (one node per replica).
//
// A CHK host exposes a ready-only client Service (LabelServiceValueHostClient,
// publishNotReadyAddresses=false) alongside the peer/Raft Service (LabelServiceValueHost,
// publishNotReadyAddresses=true). ClickHouse clients must resolve only Ready Keeper nodes, so
// the client tier is selected first. The peer tier is the fallback for CHK clusters that predate
// the split (single host Service) or use a user-supplied replicaServiceTemplate.
func (c *Controller) resolveKeeperByReplicas(ctx context.Context, namespace, name string, domainPattern *types.String) (api.ZookeeperNodes, error) {
	// Prefer the ready-only client services
	services, err := c.kubeClient.CoreV1().Services(namespace).List(ctx, chkClientServiceListOptions(name, namespace))
	if (err == nil) && (len(services.Items) == 0) {
		// No client-tier services - fall back to the peer/host services (pre-split / templated CRs)
		services, err = c.kubeClient.CoreV1().Services(namespace).List(ctx, chkHostServiceListOptions(name, namespace))
	}

	// Handle errors and empty list
	switch {
	case err != nil:
		return nil, fmt.Errorf("%w: host services %s/%s: %w", ErrKeeperRefResolve, namespace, name, err)
	case len(services.Items) == 0:
		return nil, fmt.Errorf("%w: host services %s/%s", ErrKeeperRefNoNodes, namespace, name)
	}

	// We have list of host services, now build ZookeeperNodes

	// Sort for deterministic order
	sort.Slice(services.Items, func(i, j int) bool {
		return services.Items[i].Name < services.Items[j].Name
	})

	namer := chkNamer.New()
	nodes := make(api.ZookeeperNodes, 0, len(services.Items))
	for _, svc := range services.Items {
		portInfo := api.ExtractZKPortInfo(svc.Spec.Ports)
		fqdn := namer.ServiceFQDN(svc.Name, namespace, domainPattern)
		nodes = nodes.Append(api.NewZookeeperNodeFromPortInfo(fqdn, portInfo))
	}

	return nodes, nil
}

// keeperConfigs yields the ZooKeeper configs of the CR that refer to a keeper: the installation-level one under the
// empty cluster name, then the one of each cluster under the name of the cluster.
func keeperConfigs(cr *api.ClickHouseInstallation) iter.Seq2[string, *api.ZookeeperConfig] {
	return func(yield func(string, *api.ZookeeperConfig) bool) {
		if zkc := cr.Spec.GetConfiguration().GetZookeeper(); zkc.HasKeeper() && !yield("", zkc) {
			return
		}
		for _, cluster := range cr.Spec.GetConfiguration().GetClusters() {
			if zkc := cluster.GetZookeeper(); zkc.HasKeeper() && !yield(cluster.GetName(), zkc) {
				return
			}
		}
	}
}

// keeperRefs lists the distinct keeper references of the CR, installation-level and per cluster. Clusters of a
// normalized CR repeat the reference they inherit, and each one listed costs its own API requests.
func keeperRefs(cr *api.ClickHouseInstallation) (refs []*api.KeeperRef) {
	for _, zkc := range keeperConfigs(cr) {
		if !slices.ContainsFunc(refs, func(ref *api.KeeperRef) bool { return *ref == *zkc.Keeper }) {
			refs = append(refs, zkc.Keeper)
		}
	}
	return refs
}

// sameKeeperNodes reports whether two builds of a CR have the same nodes for each of its keeper references.
func sameKeeperNodes(a, b *api.ClickHouseInstallation) bool {
	nodes := func(cr *api.ClickHouseInstallation) map[string]api.ZookeeperNodes {
		res := map[string]api.ZookeeperNodes{}
		for cluster, zkc := range keeperConfigs(cr) {
			res[cluster] = zkc.Nodes
		}
		return res
	}
	return maps.EqualFunc(nodes(a), nodes(b), api.ZookeeperNodes.Equals)
}

// keeperHasMissingHosts reports whether a keeper the CR refers to by replicas resolves to fewer nodes than it has
// hosts: the CHK creates the Services of its hosts one by one, so a new keeper is resolved partially for a while.
// A failed read counts as missing hosts, the caller checks again later.
func (c *Controller) keeperHasMissingHosts(ctx context.Context, cr *api.ClickHouseInstallation) bool {
	for _, keeper := range keeperRefs(cr) {
		if keeper.GetServiceType() != api.KeeperServiceTypeReplicas {
			continue
		}
		hosts, _, err := c.getKeeperHosts(ctx, keeper.GetNamespace(cr.GetNamespace()), keeper.Name)
		if err != nil {
			return true
		}
		nodes, err := c.resolveKeeperNodes(ctx, keeper, cr.GetNamespace(), cr.Spec.GetNamespaceDomainPattern())
		if err != nil || len(nodes) < hosts {
			return true
		}
	}
	return false
}

// getKeeperHosts reads the CHK. exists is false when there is no such CHK, hosts is the number of hosts it has
// reported in its status, 0 when it is not known.
func (c *Controller) getKeeperHosts(ctx context.Context, namespace, name string) (hosts int, exists bool, err error) {
	if c.dynamicClient == nil {
		return 0, true, nil
	}
	chk, err := c.dynamicClient.Resource(chkGVR).Namespace(namespace).Get(ctx, name, controller.NewGetOptions())
	switch {
	case apiErrors.IsNotFound(err):
		return 0, false, nil
	case err != nil:
		return 0, true, err
	}
	n, _, err := unstructured.NestedInt64(chk.Object, "status", "hosts")
	return int(n), true, err
}

// chkListOptions builds meta.ListOptions to select all resources belonging to a CHK by name.
func chkListOptions(name, namespace string) meta.ListOptions {
	chk := chkApi.NewClickHouseKeeperInstallation(name, namespace)
	l := chkLabeler.New(chk)
	return controller.NewListOptions(map[string]string{
		l.Get(commonLabeler.LabelCRName): name,
	})
}

// chkHostServiceListOptions builds meta.ListOptions to select CHK per-host peer/Raft services.
func chkHostServiceListOptions(name, namespace string) meta.ListOptions {
	chk := chkApi.NewClickHouseKeeperInstallation(name, namespace)
	l := chkLabeler.New(chk)
	return controller.NewListOptions(map[string]string{
		l.Get(commonLabeler.LabelCRName):  name,
		l.Get(commonLabeler.LabelService): l.Get(commonLabeler.LabelServiceValueHost),
	})
}

// chkClientServiceListOptions builds meta.ListOptions to select CHK per-host client-facing
// services (publishNotReadyAddresses=false), the tier ClickHouse clients should resolve.
func chkClientServiceListOptions(name, namespace string) meta.ListOptions {
	chk := chkApi.NewClickHouseKeeperInstallation(name, namespace)
	l := chkLabeler.New(chk)
	return controller.NewListOptions(map[string]string{
		l.Get(commonLabeler.LabelCRName):  name,
		l.Get(commonLabeler.LabelService): l.Get(commonLabeler.LabelServiceValueHostClient),
	})
}
