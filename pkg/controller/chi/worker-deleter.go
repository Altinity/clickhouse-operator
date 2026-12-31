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
	"strings"
	"sync"
	"time"

	core "k8s.io/api/core/v1"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"

	log "github.com/altinity/clickhouse-operator/pkg/announcer"
	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/apis/common/types"
	"github.com/altinity/clickhouse-operator/pkg/controller"
	"github.com/altinity/clickhouse-operator/pkg/controller/chi/metrics"
	a "github.com/altinity/clickhouse-operator/pkg/controller/common/announcer"
	"github.com/altinity/clickhouse-operator/pkg/controller/common/storage"
	"github.com/altinity/clickhouse-operator/pkg/interfaces"
	"github.com/altinity/clickhouse-operator/pkg/model"
	"github.com/altinity/clickhouse-operator/pkg/model/chi/schemer"
	chiLabeler "github.com/altinity/clickhouse-operator/pkg/model/chi/tags/labeler"
	"github.com/altinity/clickhouse-operator/pkg/model/common/normalizer"
	"github.com/altinity/clickhouse-operator/pkg/util"
)

func (w *worker) clean(ctx context.Context, cr api.ICustomResource) {
	if util.IsContextDone(ctx) {
		log.V(1).Info("Reconcile clean is aborted. CR: %s ", cr.GetName())
		return
	}

	w.a.V(1).
		WithEvent(cr, a.EventActionReconcile, a.EventReasonReconcileInProgress).
		WithAction(cr).
		M(cr).F().
		Info("remove items scheduled for deletion")

	// Remove deleted items
	w.a.V(1).M(cr).F().Info("List of objects which have failed to reconcile:\n%s", w.task.RegistryFailed())
	w.a.V(1).M(cr).F().Info("List of successfully reconciled objects:\n%s", w.task.RegistryReconciled())
	objs := w.c.discovery(ctx, cr)
	need := w.task.RegistryReconciled()
	w.a.V(1).M(cr).F().Info("List of existing objects:\n%s", objs)
	objs.Subtract(need)
	w.a.V(1).M(cr).F().Info("List of non-reconciled objects:\n%s", objs)
	if w.purge(ctx, cr, objs, w.task.RegistryFailed()) > 0 {
		util.WaitContextDoneOrTimeout(ctx, 1*time.Minute)
	}

	st := cr.(*api.ClickHouseInstallation).EnsureStatus()
	st.SyncHostTablesCreated()
	st.SyncHostsWithReplicaCaughtUp()
}

// removedReplicas holds (Zoo)Keeper replicas of the hosts removed by the Action Plan, keyed by removedHostKey
type removedReplicas map[string][]schemer.ZKReplica

// removedHostKey identifies a removed host. Host name is short ("0-0") and is unique within a cluster only
func removedHostKey(host *api.Host) string {
	return host.Runtime.Address.ClusterName + "/" + host.GetName()
}

// collectRemovedReplicas lists (Zoo)Keeper replicas of the hosts removed by the Action Plan.
// It has to be called while the removed hosts are alive - before clean() purges them.
// A replica of a removed shard can be dropped by its (Zoo)Keeper path only, since no surviving host has the table.
func (w *worker) collectRemovedReplicas(ctx context.Context, cr *api.ClickHouseInstallation) removedReplicas {
	res := removedReplicas{}
	for _, host := range removedHosts(cr) {
		if util.IsContextDone(ctx) {
			break
		}
		replicas, err := w.ensureClusterSchemer(host).HostZKReplicas(ctx, host)
		if err != nil {
			w.a.V(1).M(host).F().Warning("Unable to list (Zoo)Keeper replicas of the removed host %s: %v", host.GetName(), err)
			continue
		}
		w.a.V(1).M(host).F().Info("(Zoo)Keeper replicas of the removed host %s: %v", host.GetName(), replicas)
		res[removedHostKey(host)] = replicas
	}
	return res
}

// dropZKReplicas cleans Zookeeper for replicas that are properly deleted - via Action Plan
func (w *worker) dropZKReplicas(ctx context.Context, cr *api.ClickHouseInstallation, replicas removedReplicas) {
	// Iterate over Action Plan and drop all replicas that are properly removed as removed hosts
	w.a.V(1).M(cr).F().S().Info("drop replicas based on AP")
	cnt := 0
	for _, host := range removedHosts(cr) {
		_ = w.dropZKReplicaOn(ctx, survivingHost(cr, host), host, NewDropReplicaOptions().SetRegularDrop(), replicas[removedHostKey(host)])
		cnt++
	}
	w.a.V(1).M(cr).F().E().Info("processed replicas: %d", cnt)
}

// survivingHost finds a host to run DROP REPLICA for the removed hostToDrop on.
// Removed hosts come from the old CR and are already purged at this point, so look for a host in the new CR.
// A host of the same shard is preferred, since it has the tables of the removed replica. When the whole shard
// is removed, a host of another shard of the same cluster is used - it shares Replicated databases
// and drops replicas of the tables by (Zoo)Keeper path. Returns nil when the cluster has no hosts left.
func survivingHost(cr *api.ClickHouseInstallation, hostToDrop *api.Host) (res *api.Host) {
	var sameCluster *api.Host
	cr.WalkHosts(func(host *api.Host) error {
		if (host.Runtime.Address.ClusterName != hostToDrop.Runtime.Address.ClusterName) ||
			(host.GetName() == hostToDrop.GetName()) {
			return nil
		}
		if (res == nil) && (host.Runtime.Address.ShardName == hostToDrop.Runtime.Address.ShardName) {
			res = host
		}
		if sameCluster == nil {
			sameCluster = host
		}
		return nil
	})
	if res == nil {
		res = sameCluster
	}
	return res
}

// removedHosts enumerates the hosts this pass planned to remove.
//
// WalkRemoved reports the most specific removed item, so a removed cluster or shard arrives as ONE
// entry rather than as its constituent hosts - both are expanded back into hosts here, the same
// way runHostPreDeleteHooksOnRemovedHosts does.
func removedHosts(cr *api.ClickHouseInstallation) (hosts []*api.Host) {
	if cr == nil {
		return nil
	}
	collect := func(host *api.Host) error {
		if host != nil {
			hosts = append(hosts, host)
		}
		return nil
	}
	cr.EnsureRuntime().ActionPlan.WalkRemoved(
		func(cluster api.ICluster) { cluster.WalkHosts(collect) },
		func(shard api.IShard) { shard.WalkHosts(collect) },
		func(host *api.Host) { _ = collect(host) },
	)
	return hosts
}

// purge
func (w *worker) purge(
	ctx context.Context,
	cr api.ICustomResource,
	reg *model.Registry,
	reconcileFailedObjs *model.Registry,
) (cnt int) {
	if util.IsContextDone(ctx) {
		log.V(1).Info("Purge is aborted. CR: %s ", cr.GetName())
		return cnt
	}

	reg.Walk(func(entityType model.EntityType, m meta.Object) {
		switch entityType {
		case model.StatefulSet:
			cnt += w.purgeStatefulSet(ctx, cr, reconcileFailedObjs, m)
		case model.PVC:
			w.purgePVC(ctx, cr, reconcileFailedObjs, m)
		case model.ConfigMap:
			w.purgeConfigMap(ctx, cr, reconcileFailedObjs, m)
		case model.Service:
			w.purgeService(ctx, cr, reconcileFailedObjs, m)
		case model.Secret:
			w.purgeSecret(ctx, cr, reconcileFailedObjs, m)
		case model.PDB:
			w.purgePDB(ctx, cr, reconcileFailedObjs, m)
		}
	})
	return cnt
}

func (w *worker) purgeStatefulSet(
	ctx context.Context,
	cr api.ICustomResource,
	reconcileFailedObjs *model.Registry,
	m meta.Object,
) int {
	if shouldPurgeStatefulSet(cr, reconcileFailedObjs, m) {
		w.a.V(1).M(m).F().Info("Delete StatefulSet: %s", util.NamespaceNameString(m))
		if err := w.c.kube.STS().Delete(ctx, m.GetNamespace(), m.GetName()); err != nil {
			w.a.V(1).M(m).F().Error("FAILED to delete StatefulSet: %s, err: %v", util.NamespaceNameString(m), err)
		}
		return 1
	}
	return 0
}

func (w *worker) purgePVC(
	ctx context.Context,
	cr api.ICustomResource,
	reconcileFailedObjs *model.Registry,
	m meta.Object,
) {
	if shouldPurgePVC(cr, reconcileFailedObjs, m) {
		if chiLabeler.New(nil).GetReclaimPolicy(m) == api.PVCReclaimPolicyDelete {
			w.a.V(1).M(m).F().Info("Delete PVC: %s", util.NamespaceNameString(m))
			if err := w.c.kube.Storage().Delete(ctx, m.GetNamespace(), m.GetName()); err != nil {
				w.a.V(1).M(m).F().Error("FAILED to delete PVC: %s, err: %v", util.NamespaceNameString(m), err)
			}
		}
	}
}

func (w *worker) purgeConfigMap(
	ctx context.Context,
	cr api.ICustomResource,
	reconcileFailedObjs *model.Registry,
	m meta.Object,
) {
	if shouldPurgeConfigMap(cr, reconcileFailedObjs, m) {
		w.a.V(1).M(m).F().Info("Delete ConfigMap: %s", util.NamespaceNameString(m))
		if err := w.c.kube.ConfigMap().Delete(ctx, m.GetNamespace(), m.GetName()); err != nil {
			w.a.V(1).M(m).F().Error("FAILED to delete ConfigMap: %s, err: %v", util.NamespaceNameString(m), err)
		}
	}
}

func (w *worker) purgeService(
	ctx context.Context,
	cr api.ICustomResource,
	reconcileFailedObjs *model.Registry,
	m meta.Object,
) {
	if shouldPurgeService(cr, reconcileFailedObjs, m) {
		w.a.V(1).M(m).F().Info("Delete Service: %s", util.NamespaceNameString(m))
		if err := w.c.kube.Service().Delete(ctx, m.GetNamespace(), m.GetName()); err != nil {
			w.a.V(1).M(m).F().Error("FAILED to delete Service: %s, err: %v", util.NamespaceNameString(m), err)
		}
	}
}

func (w *worker) purgeSecret(
	ctx context.Context,
	cr api.ICustomResource,
	reconcileFailedObjs *model.Registry,
	m meta.Object,
) {
	if shouldPurgeSecret(cr, reconcileFailedObjs, m) {
		w.a.V(1).M(m).F().Info("Delete Secret: %s", util.NamespaceNameString(m))
		if err := w.c.kube.Secret().Delete(ctx, m.GetNamespace(), m.GetName()); err != nil {
			w.a.V(1).M(m).F().Error("FAILED to delete Secret: %s, err: %v", util.NamespaceNameString(m), err)
		}
	}
}

func (w *worker) purgePDB(
	ctx context.Context,
	cr api.ICustomResource,
	reconcileFailedObjs *model.Registry,
	m meta.Object,
) {
	if shouldPurgePDB(cr, reconcileFailedObjs, m) {
		w.a.V(1).M(m).F().Info("Delete PDB: %s", util.NamespaceNameString(m))
		if err := w.c.kube.PDB().Delete(ctx, m.GetNamespace(), m.GetName()); err != nil {
			w.a.V(1).M(m).F().Error("FAILED to delete PDB: %s, err: %v", util.NamespaceNameString(m), err)
		}
	}
}

func shouldPurgeStatefulSet(cr api.ICustomResource, reconcileFailedObjs *model.Registry, m meta.Object) bool {
	if reconcileFailedObjs.HasStatefulSet(m) {
		return cr.GetReconcile().GetCleanup().GetReconcileFailedObjects().GetStatefulSet() == api.ObjectsCleanupDelete
	}
	return cr.GetReconcile().GetCleanup().GetUnknownObjects().GetStatefulSet() == api.ObjectsCleanupDelete
}

func shouldPurgePVC(cr api.ICustomResource, reconcileFailedObjs *model.Registry, m meta.Object) bool {
	if reconcileFailedObjs.HasPVC(m) {
		return cr.GetReconcile().GetCleanup().GetReconcileFailedObjects().GetPVC() == api.ObjectsCleanupDelete
	}
	return cr.GetReconcile().GetCleanup().GetUnknownObjects().GetPVC() == api.ObjectsCleanupDelete
}

func shouldPurgeConfigMap(cr api.ICustomResource, reconcileFailedObjs *model.Registry, m meta.Object) bool {
	if reconcileFailedObjs.HasConfigMap(m) {
		return cr.GetReconcile().GetCleanup().GetReconcileFailedObjects().GetConfigMap() == api.ObjectsCleanupDelete
	}
	return cr.GetReconcile().GetCleanup().GetUnknownObjects().GetConfigMap() == api.ObjectsCleanupDelete
}

func shouldPurgeService(cr api.ICustomResource, reconcileFailedObjs *model.Registry, m meta.Object) bool {
	if reconcileFailedObjs.HasService(m) {
		return cr.GetReconcile().GetCleanup().GetReconcileFailedObjects().GetService() == api.ObjectsCleanupDelete
	}
	return cr.GetReconcile().GetCleanup().GetUnknownObjects().GetService() == api.ObjectsCleanupDelete
}

func shouldPurgeSecret(cr api.ICustomResource, reconcileFailedObjs *model.Registry, m meta.Object) bool {
	if reconcileFailedObjs.HasSecret(m) {
		return cr.GetReconcile().GetCleanup().GetReconcileFailedObjects().GetSecret() == api.ObjectsCleanupDelete
	}
	return cr.GetReconcile().GetCleanup().GetUnknownObjects().GetSecret() == api.ObjectsCleanupDelete
}

func shouldPurgePDB(cr api.ICustomResource, reconcileFailedObjs *model.Registry, m meta.Object) bool {
	return true
}

// discoveryAndDeleteCR deletes all kubernetes resources related to chi *chop.ClickHouseInstallation
func (w *worker) discoveryAndDeleteCR(ctx context.Context, cr api.ICustomResource) error {
	if util.IsContextDone(ctx) {
		log.V(1).Info("Discovery and delete is aborted. CR: %s ", cr.GetName())
		return nil
	}

	metrics.CRUnregister(ctx, cr)

	objs := w.c.discovery(ctx, cr)
	if objs.NumStatefulSet() > 0 {
		cr.WalkHosts(func(host *api.Host) error {
			_ = w.ensureClusterSchemer(host).HostSyncTables(ctx, host)
			return nil
		})
	}
	w.purge(ctx, cr, objs, nil)
	return nil
}

// deleteCRProtocol purges all child resources owned by the CR.
func (w *worker) deleteCRProtocol(ctx context.Context, chi *api.ClickHouseInstallation) error {
	if util.IsContextDone(ctx) {
		log.V(1).Info("Delete CR protocol is aborted")
		return nil
	}

	w.a.V(2).M(chi).S().P()
	defer w.a.V(2).M(chi).E().P()

	var err error
	chi, err = w.normalizer.CreateTemplated(chi, normalizer.NewOptions[api.ClickHouseInstallation]())
	if err != nil {
		w.a.WithEvent(chi, a.EventActionDelete, a.EventReasonDeleteFailed).
			WithError(chi).
			M(chi).F().
			Error("Delete CHI failed - unable to normalize: %q", err)
		return err
	}

	// Announce delete procedure
	w.a.V(1).
		WithEvent(chi, a.EventActionDelete, a.EventReasonDeleteStarted).
		WithAction(chi).
		M(chi).F().
		Info("Delete CHI started")

	chi.EnsureStatus().DeleteStart()
	if err := w.c.updateCRObjectStatus(ctx, chi, types.UpdateStatusOptions{
		TolerateAbsence: true,
		CopyStatusOptions: types.CopyStatusOptions{
			CopyStatusFieldGroup: types.CopyStatusFieldGroup{
				FieldGroupMain: true,
			},
		},
	}); err != nil {
		w.a.V(1).M(chi).F().Error("UNABLE to write normalized CHI. err: %q", err)
		return nil
	}

	// Start delete protocol

	// Exclude this CHI from monitoring
	w.c.deleteWatch(chi)

	// Delete Service
	_ = w.c.deleteServiceCR(ctx, chi)

	chi.WalkHosts(func(host *api.Host) error {
		_ = w.ensureClusterSchemer(host).HostSyncTables(ctx, host)
		return nil
	})

	// Delete all clusters
	var wg sync.WaitGroup
	chi.WalkClusters(func(cluster api.ICluster) error {
		return w.deleteCluster(ctx, chi, cluster.(*api.Cluster), &wg)
	})
	wg.Wait()

	if util.IsContextDone(ctx) {
		log.V(1).Info("Delete is aborted")
		return nil
	}

	// Delete ConfigMap(s)
	_ = w.c.deleteConfigMapsCHI(ctx, chi)

	// Delete backup Secret
	_ = w.c.deleteSecretBackup(ctx, chi)

	w.a.V(1).
		WithEvent(chi, a.EventActionDelete, a.EventReasonDeleteCompleted).
		WithAction(chi).
		M(chi).F().
		Info("Delete CHI completed")

	return nil
}

// canDropReplica
func (w *worker) canDropReplica(ctx context.Context, hostToRunOn, hostToDrop *api.Host, opt *dropReplicaOptions) (can bool) {

	switch {
	case opt.RegularDrop():
		w.a.V(1).F().Info("Regular drop replica. hostToDrop: %s", hostToDrop.GetName())
		// Check whether drop replicas is allowed to the operator
		if hostToDrop.GetCluster().GetReconcile().Host.Drop.Replicas.OnDelete.IsFalse() {
			w.a.V(1).F().Info("Regular drop replicas are prohibited to drop. hostToDrop: %s", hostToDrop.GetName())
			return false
		}

		// In case host has volumes to retain - unable to drop replica
		if w.hasHostVolumesToRetain(ctx, hostToDrop) {
			w.a.V(1).F().Info("Retained volume(s) replicas are prohibited to drop. hostToDrop: %s", hostToDrop.GetName())
			return false
		}

		w.a.V(1).F().Info("Allowed to drop replica. hostToDrop: %s", hostToDrop.GetName())
		return true

	case opt.ForceDropUponStorageLoss():
		w.a.V(1).F().Info("Force drop replica upon storage loss. hostToDrop: %s", hostToDrop.GetName())
		// Check whether drop replicas on lost volume is allowed to the operator
		if hostToDrop.GetCluster().GetReconcile().Host.Drop.Replicas.OnLostVolume.IsFalse() {
			w.a.V(1).F().Info("Drop replicas on lost volume are prohibited. hostToDrop: %s", hostToDrop.GetName())
			return false
		}

		// Active replica may have restriction to be deleted
		if w.ensureClusterSchemer(hostToRunOn).IsHostActiveReplica(ctx, hostToRunOn, hostToDrop) {
			w.a.V(1).F().Info("Replica is an active one. Need ti check whether it can be dropped. hostToDrop: %s", hostToDrop.GetName())
			// Check whether drop active replicas is allowed to the operator
			if hostToDrop.GetCluster().GetReconcile().Host.Drop.Replicas.Active.IsFalse() {
				w.a.V(1).F().Info("Active replicas are prohibited to drop. hostToDrop: %s", hostToDrop.GetName())
				return false
			}
		}
		w.a.V(1).F().Info("Accepted force drop replica upon storage loss. hostToDrop: %s", hostToDrop.GetName())
		return true

	default:
		panic("unknown replica drop")
	}
}

// hasHostVolumesToRetain check whether host has PVCs to be retained
// Replica's state has to be kept in Zookeeper for retained volumes.
// ClickHouse expects to have state of the non-empty replica in-place when replica rejoins.
func (w *worker) hasHostVolumesToRetain(ctx context.Context, host *api.Host) (has bool) {
	// Check whether among all PVCs host has reclaim policy "retain" specified
	storage.NewStoragePVC(w.c.kube.Storage()).WalkDiscoveredPVCs(ctx, host, func(pvc *core.PersistentVolumeClaim) {
		if chiLabeler.New(nil).GetReclaimPolicy(pvc.GetObjectMeta()) == api.PVCReclaimPolicyRetain {
			w.a.V(1).F().Info("PVC: %s/%s blocks drop replica. Reclaim policy: %s", pvc.Namespace, pvc.Name, api.PVCReclaimPolicyRetain.String())
			has = true
		}
	})

	return has
}

type dropReplicaOptions struct {
	regularDrop              bool
	forceDropUponStorageLoss bool
}

func NewDropReplicaOptions() *dropReplicaOptions {
	return &dropReplicaOptions{}
}

func (o *dropReplicaOptions) SetRegularDrop() *dropReplicaOptions {
	if o == nil {
		return o
	}
	o.regularDrop = true

	return o
}

func (o *dropReplicaOptions) RegularDrop() bool {
	if o == nil {
		return false
	}

	return o.regularDrop
}

func (o *dropReplicaOptions) SetForceDropUponStorageLoss() *dropReplicaOptions {
	if o == nil {
		return o
	}
	o.forceDropUponStorageLoss = true

	return o
}

func (o *dropReplicaOptions) ForceDropUponStorageLoss() bool {
	if o == nil {
		return false
	}

	return o.forceDropUponStorageLoss
}

type dropReplicaOptionsArr []*dropReplicaOptions

// NewDropReplicaOptionsArr creates new dropReplicaOptions array
func NewDropReplicaOptionsArr(opts ...*dropReplicaOptions) (res dropReplicaOptionsArr) {
	return append(res, opts...)
}

// First gets first option
func (a dropReplicaOptionsArr) First() *dropReplicaOptions {
	if len(a) > 0 {
		return a[0]
	}
	return nil
}

// getHostToRunDropZKReplica determines which host should execute the SYSTEM DROP REPLICA statement.
// When dropping a replica, running the statement on a peer replica in the same shard is preferred
// because the host being dropped may be unavailable or newly created with an empty volume.
// If the first host in the shard is the host being dropped, picking a peer host ensures the drop
// statement finds the table definitions and cleans up ZooKeeper metadata.
func (w *worker) getHostToRunDropZKReplica(hostToDrop *api.Host) *api.Host {
	if hostToDrop == nil || !hostToDrop.HasCR() {
		return nil
	}

	shard := hostToDrop.GetShard()
	if shard == nil {
		return nil
	}

	var hostToRunOn *api.Host
	shard.WalkHosts(func(h *api.Host) error {
		if hostToRunOn == nil && h != hostToDrop && h.GetName() != hostToDrop.GetName() {
			hostToRunOn = h
		}
		return nil
	})

	if hostToRunOn == nil {
		hostToRunOn = shard.FirstHost()
	}

	return hostToRunOn
}

// dropZKReplica drops replica's info from Zookeeper
func (w *worker) dropZKReplica(ctx context.Context, hostToDrop *api.Host, opts *dropReplicaOptions) error {
	if hostToDrop == nil {
		w.a.V(1).F().Error("FAILED to drop replica. Need to have host to drop. hostToDrop: %s", hostToDrop.GetName())
		return nil
	}

	hostToRunOn := w.getHostToRunDropZKReplica(hostToDrop)

	return w.dropZKReplicaOn(ctx, hostToRunOn, hostToDrop, opts, nil)
}

// dropZKReplicaOn drops replica hostToDrop running SQL statement on hostToRunOn.
// zkReplicas are (Zoo)Keeper replicas of hostToDrop collected while it was alive, may be empty.
func (w *worker) dropZKReplicaOn(ctx context.Context, hostToRunOn, hostToDrop *api.Host, opts *dropReplicaOptions, zkReplicas []schemer.ZKReplica) error {
	if hostToDrop == nil {
		w.a.V(1).F().Error("FAILED to drop replica. Need to have host to drop. hostToDrop: %s", hostToDrop.GetName())
		return nil
	}

	if hostToRunOn == nil {
		w.a.V(1).F().Error("FAILED to drop replica. hostToRunOn: %s, hostToDrop: %s", hostToRunOn.GetName(), hostToDrop.GetName())
		return nil
	}

	if !w.canDropReplica(ctx, hostToRunOn, hostToDrop, opts) {
		w.a.V(1).F().Warning("CAN NOT drop replica. hostToDrop: %s", hostToDrop.GetName())
		return nil
	}

	err := w.ensureClusterSchemer(hostToRunOn).HostDropReplica(ctx, hostToRunOn, hostToDrop, zkReplicas)

	if err == nil {
		w.a.V(1).
			WithEvent(hostToRunOn.GetCR(), a.EventActionDelete, a.EventReasonDeleteCompleted).
			WithAction(hostToRunOn.GetCR()).
			M(hostToRunOn).F().
			Info("Drop replica host: %s in cluster: %s", hostToDrop.GetName(), hostToDrop.Runtime.Address.ClusterName)
	} else {
		w.a.WithEvent(hostToRunOn.GetCR(), a.EventActionDelete, a.EventReasonDeleteFailed).
			WithError(hostToRunOn.GetCR()).
			M(hostToRunOn).F().
			Error("FAILED to drop replica on host: %s with error: %v", hostToDrop.GetName(), err)
	}

	return err
}

// deleteTables
func (w *worker) deleteTables(ctx context.Context, host *api.Host) error {
	if util.IsContextDone(ctx) {
		log.V(1).Info("Delete tables. Host: %s ", host.GetName())
		return nil
	}

	if !w.c.pvcDeleter.HostCanDeleteAllPVCs(host) {
		return nil
	}
	err := w.ensureClusterSchemer(host).HostDropTables(ctx, host)

	if err == nil {
		w.a.V(1).
			WithEvent(host.GetCR(), a.EventActionDelete, a.EventReasonDeleteCompleted).
			WithAction(host.GetCR()).
			M(host).F().
			Info("Deleted tables on host: %s replica: %d to shard: %d in cluster: %s",
				host.GetName(), host.Runtime.Address.ReplicaIndex, host.Runtime.Address.ShardIndex, host.Runtime.Address.ClusterName)
	} else {
		w.a.WithEvent(host.GetCR(), a.EventActionDelete, a.EventReasonDeleteFailed).
			WithError(host.GetCR()).
			M(host).F().
			Error("FAILED to delete tables on host: %s with error: %v", host.GetName(), err)
	}

	return err
}

// deleteHost deletes all kubernetes resources related to a host
// chi is the new CHI in which there will be no more this host
// Returns an error when the host's StatefulSet could not be read: the resources below it
// cannot be cleaned up safely without knowing whether the host still exists.
func (w *worker) deleteHost(ctx context.Context, chi *api.ClickHouseInstallation, host *api.Host) error {
	if util.IsContextDone(ctx) {
		log.V(1).Info("Delete host is aborted. Host: %s ", host.GetName())
		return nil
	}

	w.a.V(2).M(host).S().Info("%s", host.Runtime.Address.HostName)
	defer w.a.V(2).M(host).E().Info("%s", host.Runtime.Address.HostName)

	w.a.V(1).
		WithEvent(host.GetCR(), a.EventActionDelete, a.EventReasonDeleteStarted).
		WithAction(host.GetCR()).
		M(host).F().
		Info("Delete host: %s/%s - started", host.Runtime.Address.ClusterName, host.GetName())

	sts, err := w.c.kube.STS().Get(ctx, host)
	if err != nil {
		// Never carry a StatefulSet we did not actually read. client-go's typed Get returns a
		// non-nil zero-valued object alongside the error, and the previous value may be stale.
		host.Runtime.CurStatefulSet = nil

		if apiErrors.IsNotFound(err) {
			w.a.WithEvent(host.GetCR(), a.EventActionDelete, a.EventReasonDeleteCompleted).
				WithAction(host.GetCR()).
				M(host).F().
				Info("Delete host: %s/%s - completed StatefulSet not found - already deleted",
					host.Runtime.Address.ClusterName, host.GetName())
			return nil
		}
		// Unable to tell whether the StatefulSet exists. Not retried here: the Get already runs
		// under GetWithRetry, and IsTransientAPIError excludes Forbidden, so an error arriving
		// here is either terminal or an outage that already outlived the whole back-off budget.
		//
		// Do not report deletion as completed - the cleanup below is skipped, and the host's
		// PVCs carry no owner reference (see model/common/creator/pvc.go), so nothing else
		// would reclaim them.
		//
		// No WithError: it would write CR status through an uncancellable retry loop, and the
		// CR is about to be finalized anyway. The event and the log line are what survive.
		w.a.WithEvent(host.GetCR(), a.EventActionDelete, a.EventReasonDeleteFailed).
			M(host).F().
			Error("Delete host: %s/%s - unable to get StatefulSet, host deletion not performed. err: %v",
				host.Runtime.Address.ClusterName, host.GetName(), err)
		return err
	}
	host.Runtime.CurStatefulSet = sts

	// Pre-delete host hooks: run BEFORE we touch the host's k8s objects so the pod is
	// still up and SQL hooks can drain / de-register it. A pre-delete hook with
	// failurePolicy=Fail (default) aborts deletion — leaves the host in place for the
	// user to fix and re-reconcile (similar to admission-webhook failurePolicy=Fail).
	// failurePolicy=Ignore logs a warning and proceeds with deletion.
	// Unreachable hosts skip hooks with a warning rather than blocking deletion.
	//
	// Policy gating happens upstream in runHostHookActions, NOT here:
	//   - hook succeeds                        → returns nil
	//   - hook fails + failurePolicy=Fail      → returns the error
	//   - hook fails + failurePolicy=Ignore    → returns nil (warning logged inside)
	//   - host unreachable / no hooks defined  → returns nil
	// So a non-nil err here means the user explicitly opted into "abort deletion on
	// hook failure" via failurePolicy=Fail; just propagating it suffices.
	if err := w.runHostPreDeleteHooks(ctx, host); err != nil {
		w.a.WithEvent(host.GetCR(), a.EventActionDelete, a.EventReasonDeleteFailed).
			WithError(host.GetCR()).
			M(host).F().
			Error("Pre-delete hook failed for host %s/%s: %v", host.Runtime.Address.ClusterName, host.GetName(), err)
		return err
	}

	// Each host consists of
	// 1. User-level objects - tables on the host
	//    We need to delete tables on the host in order to clean Zookeeper data.
	//    If just delete tables, Zookeeper will still keep track of non-existent tables
	// 2. Kubernetes-level objects - such as StatefulSet, PVC(s), ConfigMap(s), Service(s)
	// Need to delete all these items

	_ = w.deleteTables(ctx, host)
	err = w.c.deleteHost(ctx, host)

	// When deleting the whole CHI (not particular host), CHI may already be unavailable, so update CHI tolerantly
	chi.EnsureStatus().HostDeleted()
	_ = w.c.updateCRObjectStatus(ctx, chi, types.UpdateStatusOptions{
		TolerateAbsence: true,
		CopyStatusOptions: types.CopyStatusOptions{
			CopyStatusFieldGroup: types.CopyStatusFieldGroup{
				FieldGroupMain: true,
			},
		},
	})

	if err == nil {
		w.a.V(1).
			WithEvent(host.GetCR(), a.EventActionDelete, a.EventReasonDeleteCompleted).
			WithAction(host.GetCR()).
			M(host).F().
			Info("Delete host: %s/%s - completed", host.Runtime.Address.ClusterName, host.GetName())
	} else {
		w.a.WithEvent(host.GetCR(), a.EventActionDelete, a.EventReasonDeleteFailed).
			WithError(host.GetCR()).
			M(host).F().
			Error("FAILED Delete host: %s/%s - completed", host.Runtime.Address.ClusterName, host.GetName())
	}

	return err
}

// deleteShard deletes all kubernetes resources related to shard *chop.ChiShard
// chi is the new CHI in which there will be no more this shard
func (w *worker) deleteShard(ctx context.Context, chi *api.ClickHouseInstallation, shard *api.ChiShard, wg *sync.WaitGroup) error {
	if util.IsContextDone(ctx) {
		log.V(1).Info("Delete shard is aborted. shard: %s ", shard.GetName())
		return nil
	}

	w.a.V(2).M(shard).S().P()
	defer w.a.V(2).M(shard).E().P()

	w.a.V(1).
		WithEvent(shard.Runtime.CHI, a.EventActionDelete, a.EventReasonDeleteStarted).
		WithAction(shard.Runtime.CHI).
		M(shard).F().
		Info("Delete shard: %s/%s - started", shard.Runtime.Address.Namespace, shard.Name)

	// Delete Shard Service
	_ = w.c.deleteServiceShard(ctx, shard)

	// Delete all replicas in parallel
	shard.WalkHosts(func(host *api.Host) error {
		wg.Add(1)
		go func(h *api.Host) {
			defer wg.Done()
			// TODO: propagate this error. deleteCHI uninstalls the finalizer regardless,
			// so a failed host delete still lets the CR go away and orphans its PVCs.
			// Needs an error sink shared across these goroutines (#2056).
			_ = w.deleteHost(ctx, chi, h)
		}(host)
		return nil
	})

	w.a.V(1).
		WithEvent(shard.Runtime.CHI, a.EventActionDelete, a.EventReasonDeleteCompleted).
		WithAction(shard.Runtime.CHI).
		M(shard).F().
		Info("Delete shard: %s/%s - completed", shard.Runtime.Address.Namespace, shard.Name)

	return nil
}

// deleteCluster deletes all kubernetes resources related to cluster *chop.ChiCluster
// chi is the new CHI in which there will be no more this cluster
func (w *worker) deleteCluster(ctx context.Context, chi *api.ClickHouseInstallation, cluster *api.Cluster, wg *sync.WaitGroup) error {
	if util.IsContextDone(ctx) {
		log.V(2).Info("task is done")
		return nil
	}

	w.a.V(2).M(cluster).S().P()
	defer w.a.V(2).M(cluster).E().P()

	w.a.V(1).
		WithEvent(cluster.Runtime.CHI, a.EventActionDelete, a.EventReasonDeleteStarted).
		WithAction(cluster.Runtime.CHI).
		M(cluster).F().
		Info("Delete cluster: %s/%s - started", cluster.Runtime.Address.Namespace, cluster.Name)

	// Delete ChkCluster Service
	_ = w.c.deleteServiceCluster(ctx, cluster)

	// Delete ChkCluster's Auto Secret
	if cluster.Secret.Source() == api.ClusterSecretSourceAuto {
		// Delete ChkCluster Secret
		_ = w.c.deleteSecretCluster(ctx, cluster)
	}

	// Delete all shards
	cluster.WalkShards(func(index int, shard api.IShard) error {
		return w.deleteShard(ctx, chi, shard.(*api.ChiShard), wg)
	})

	w.a.V(1).
		WithEvent(cluster.Runtime.CHI, a.EventActionDelete, a.EventReasonDeleteCompleted).
		WithAction(cluster.Runtime.CHI).
		M(cluster).F().
		Info("Delete cluster: %s/%s - completed", cluster.Runtime.Address.Namespace, cluster.Name)

	return nil
}

// deleteCHI
func (w *worker) deleteCHI(ctx context.Context, old, new *api.ClickHouseInstallation) bool {
	if util.IsContextDone(ctx) {
		log.V(1).Info("Delete CHI is aborted")
		return false
	}

	// Do we have pending request for CHI to be deleted?
	if new.GetDeletionTimestamp().IsZero() {
		// CHI is not being deleted and operator has not deleted anything.
		return false
	}

	w.a.V(3).M(new).S().P()
	defer w.a.V(3).M(new).E().P()

	// Ok, we have pending request for CHI to be deleted.
	// However, we need to decide, should CHI's child resources be deleted or not.
	// There is a curious situation, when CRD is deleted and k8s starts to delete all resources of the type,
	// described by CRD being deleted. This is may be unexpected and very painful situation,
	// so in this case we should agree to delete CHI itself, but has to keep all CHI's child resources.

	var purge bool
	crd, err := w.c.extClient.ApiextensionsV1().CustomResourceDefinitions().Get(ctx, "clickhouseinstallations.clickhouse.altinity.com", controller.NewGetOptions())
	if err == nil {
		// CRD is in place
		if crd.GetObjectMeta().GetDeletionTimestamp().IsZero() {
			// CRD is not being deleted. It is standard request to delete a CR only.
			// Operator can delete all child resources.
			w.a.V(1).M(new).F().Info("CRD: %s/%s is not being deleted, operator will delete child resources", crd.Namespace, crd.Name)
			purge = true
		} else {
			// CRD is being deleted.
			// In most cases, users do not expect to delete all CRs with all their resources as along with CRD.
			// Operator should not delete child resources - especially storage, such as PVCs and PVs
			w.a.V(1).M(new).F().Info("CRD: %s/%s BEING DELETED, operator will NOT delete child resources", crd.Namespace, crd.Name)
			purge = false
		}
	} else {
		// CRD not found — proceed with cleanup
		w.a.V(1).M(new).F().Error("unable to get CRD, got error: %v ", err)
		w.a.V(1).M(new).F().Info("will delete CR with all resources: %s/%s", new.Namespace, new.Name)
		purge = true
	}

	if purge {
		cur, err := w.c.chopClient.ClickhouseV1().ClickHouseInstallations(new.Namespace).Get(ctx, new.Name, controller.NewGetOptions())
		if cur == nil {
			return false
		}
		if err != nil {
			return false
		}

		if !util.InArray(FinalizerName, new.GetFinalizers()) {
			// No finalizer found, unexpected behavior
			return false
		}

		_ = w.deleteCRProtocol(ctx, new)
	} else {
		new.GetRuntime().GetAttributes().SetSkipOwnerRef(true)
		_ = w.reconcileCR(ctx, old, new)
	}

	// We need to uninstall finalizer in order to allow k8s to delete CR resource
	w.a.V(2).M(new).F().Info("uninstall finalizer")
	if err := w.c.uninstallFinalizer(ctx, new); err != nil {
		w.a.V(1).M(new).F().Error("unable to uninstall finalizer. err: %v", err)
	}

	// CR delete completed
	return true
}

// removedHostFQDNs enumerates the FQDNs of the hosts this pass planned to remove.
// nameFQDN is injected so the walk is reachable from a test without a live name manager.
func removedHostFQDNs(cr *api.ClickHouseInstallation, nameFQDN func(*api.Host) string) (fqdns []string) {
	for _, host := range removedHosts(cr) {
		fqdns = append(fqdns, nameFQDN(host))
	}
	return fqdns
}

// announceCleanupPostponed surfaces the one consequence of a deferred pass that is otherwise
// invisible: clean() did not purge the removed hosts and dropZKReplicas did not drop their ZK
// paths, so they keep consuming storage and keep showing up in system.replicas.
//
// Gated on there actually being removed hosts. Events here are created directly against the API
// (chi/kube/event.go) with no client-go correlator to aggregate them, so an ungated call would
// mint a fresh Event object on every deferred pass, forever. Deliberately no WithError: the
// host-level branch already records WHY the pass deferred, and .status.errors holds only 10
// entries - filling it with per-pass cleanup notices would evict the useful one.
func (w *worker) announceCleanupPostponed(cr *api.ClickHouseInstallation) {
	fqdns := removedHostFQDNs(cr, func(host *api.Host) string {
		return w.c.namer.Name(interfaces.NameFQDN, host)
	})
	if len(fqdns) == 0 {
		return
	}
	w.a.V(1).
		WithEvent(cr, a.EventActionReconcile, a.EventReasonCleanupPostponed).
		M(cr).F().
		Warning("Reconcile deferred - removed hosts are NOT cleaned up and remain on disk: %s",
			util.StringHead(strings.Join(fqdns, ","), 1024))
}
