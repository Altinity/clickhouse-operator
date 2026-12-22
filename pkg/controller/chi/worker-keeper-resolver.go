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

// Worker-side keeper-ref resolution.
//
// This file holds methods on *worker that drive the reconcile-time keeper-ref resolution:
// waiting for the referenced CHK to be ready, then invoking the pure Controller-level
// resolver and appending the resolved endpoints into the CHI's ZookeeperConfig.
//
// Pure Controller-level resolvers live in controller-keeper-resolver.go.

package chi

import (
	"context"
	"errors"
	"fmt"
	"time"

	core "k8s.io/api/core/v1"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"

	log "github.com/altinity/clickhouse-operator/pkg/announcer"
	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/apis/common/types"
	"github.com/altinity/clickhouse-operator/pkg/chop"
	"github.com/altinity/clickhouse-operator/pkg/controller/chi/cmd_queue"
	a "github.com/altinity/clickhouse-operator/pkg/controller/common/announcer"
)

// resolveAllKeeperReferences resolves all keeper references in the CHI spec to ZooKeeper nodes.
// Must be called before normalization.
//
// The nodes are resolved into a copy of the CHI, which is returned - also along with an error, holding
// whatever has been resolved by then. The CHI given stays as it is, so it can be built from again without
// its nodes piling up.
//
// Each ZookeeperConfig level is resolved independently — resolved nodes are appended to
// that level's own Nodes slice, not to a shared one:
//   - Top-level spec.configuration.zookeeper.keeper → resolved into spec.configuration.zookeeper.nodes
//   - Cluster-level clusters[i].zookeeper.keeper    → resolved into clusters[i].zookeeper.nodes
//
// Inheritance between levels is NOT handled here — that happens later in the normalizer
// via InheritZookeeperFrom (type_cluster.go). The inheritance rule is either/or:
//   - If a cluster has NO zookeeper config (empty) → it inherits the top-level config entirely
//   - If a cluster has ANY zookeeper config (own keeper ref or own nodes) → top-level is ignored
//     for that cluster (InheritZookeeperFrom returns early when cluster.Zookeeper is non-empty)
func (w *worker) resolveAllKeeperReferences(ctx context.Context, cr *api.ClickHouseInstallation) (*api.ClickHouseInstallation, error) {
	cr = cr.DeepCopy()

	// Pass CR's namespace domain pattern to the resolver.
	// resolveKeeperReference is nil-safe (HasKeeper handles nil ZookeeperConfig),
	// so we can pass the chained getter output directly without a pre-check.
	domainPattern := cr.Spec.GetNamespaceDomainPattern()

	// Resolve top-level zookeeper keeper ref into top-level nodes
	if err := w.resolveKeeperReference(ctx, cr.GetNamespace(), domainPattern, cr.Spec.GetConfiguration().GetZookeeper()); err != nil {
		return cr, err
	}

	// Resolve each cluster's zookeeper keeper ref into that cluster's own nodes
	for _, cluster := range cr.Spec.GetConfiguration().GetClusters() {
		if err := w.resolveKeeperReference(ctx, cr.GetNamespace(), domainPattern, cluster.GetZookeeper()); err != nil {
			return cr, err
		}
	}

	return cr, nil
}

// resolveKeeperReference resolves a single KeeperRef into ZookeeperNodes within the given
// ZookeeperConfig and appends them to its Nodes slice. Does not wait for the CHK, see putOffUntilKeepersReady.
func (w *worker) resolveKeeperReference(ctx context.Context, chiNamespace string, domainPattern *types.String, zkc *api.ZookeeperConfig) error {
	// Sanity check: if no keeper reference, nothing to do
	if !zkc.HasKeeper() {
		return nil
	}

	keeper := zkc.Keeper
	ns := keeper.GetNamespace(chiNamespace)
	name := keeper.Name

	nodes, err := w.c.resolveKeeperNodes(ctx, keeper, chiNamespace, domainPattern)
	if err != nil {
		if w.c.isKeeperMissing(ctx, ns, name) {
			return fmt.Errorf("%w %s/%s: %w", ErrKeeperNotFound, ns, name, err)
		}
		return err
	}

	// Looks good, append resolved nodes to the CHI's ZookeeperConfig
	log.V(1).Info("Resolved keeper ref %s/%s to %d node(s): %s", ns, name, len(nodes), nodes)

	zkc.Nodes = zkc.Nodes.Append(nodes...)
	return nil
}

// errKeeperRefNotResolved marks a keeper reference that is left without nodes in the normalized CR.
// References are resolved before the templates are merged, so such a reference comes from a template and is never
// resolved: no retry can fix it, only a spec edit.
var errKeeperRefNotResolved = errors.New("keeper reference left unresolved (references from templates are not resolved)")

// unresolvedKeeperError reports a keeper reference that is left without nodes in the normalized CR.
func unresolvedKeeperError(cr *api.ClickHouseInstallation) error {
	if zkc := cr.Spec.GetConfiguration().GetZookeeper(); zkc.HasKeeper() && len(zkc.Nodes) == 0 {
		return fmt.Errorf("%w: keeper %q of the CR", errKeeperRefNotResolved, zkc.Keeper.Name)
	}
	for _, cluster := range cr.Spec.GetConfiguration().GetClusters() {
		if zkc := cluster.GetZookeeper(); zkc.HasKeeper() && len(zkc.Nodes) == 0 {
			return fmt.Errorf("%w: keeper %q of cluster %q", errKeeperRefNotResolved, zkc.Keeper.Name, cluster.GetName())
		}
	}
	return nil
}

// retryUnresolvedKeeper schedules a retry of a CR aborted for an unresolved keeper. saveErr is the outcome of saving
// the abort status: call it after the save, as the retry relies on that status.
// No retry fixes a reference from a template, only a spec edit does.
func (w *worker) retryUnresolvedKeeper(cr *api.ClickHouseInstallation, keeperErr, saveErr error) {
	if !errors.Is(keeperErr, errKeeperRefNotResolved) {
		w.scheduleKeeperRetry(cr, saveErr != nil)
	}
}

// scheduleKeeperRetry checks the CHI again after readyTimeout and re-enqueues it if its keeper calls for it, see
// needsKeeperRetry. Nothing else would: the CHI pods may stay Ready, the CHK watcher is off by default and skips a
// keeper whose endpoints did not change. force re-enqueues the CHI whatever its status is: the abort was not saved.
// It is enqueued as an add without an old CR, as an update without a spec change is dropped.
// Every pass can come here, including the ones started by other events, so a CR gets one pending retry at most:
// each extra one would keep a chain of its own going.
func (w *worker) scheduleKeeperRetry(cr *api.ClickHouseInstallation, force bool) {
	delay := time.Duration(chop.Config().Reconcile.Coordination.Keeper.ReadyTimeout) * time.Second
	namespace, name := cr.GetNamespace(), cr.GetName()
	key := namespace + "/" + name
	for {
		if _, pending := w.c.keeperRetries.LoadOrStore(key, force); !pending {
			break
		}
		// Pass force on to the pending retry. If it has fired meanwhile, schedule a new one
		if !force || w.c.keeperRetries.CompareAndSwap(key, false, true) || w.c.keeperRetries.CompareAndSwap(key, true, true) {
			return
		}
	}
	time.AfterFunc(delay, func() {
		// Before the enqueue: the pass it starts schedules the next retry
		value, _ := w.c.keeperRetries.LoadAndDelete(key)
		force, _ := value.(bool)
		fresh, err := w.c.GetCR(&api.ClickHouseInstallation{ObjectMeta: meta.ObjectMeta{Namespace: namespace, Name: name}})
		if err != nil {
			// A failed read must not end the chain, only a CR that is gone does
			if !apiErrors.IsNotFound(err) {
				w.scheduleKeeperRetry(cr, force)
			}
			return
		}
		if !fresh.GetDeletionTimestamp().IsZero() {
			return
		}
		enqueue, again := force, false
		if !force {
			enqueue, again = w.needsKeeperRetry(context.Background(), fresh)
		}
		switch {
		case enqueue:
			w.a.V(1).M(fresh).F().
				WithEvent(fresh, a.EventActionReconcile, a.EventReasonAutoRecoveryTriggered).
				Info("Keeper retry: re-enqueuing reconcile of CHI %s/%s", namespace, name)
			w.c.enqueueObject(cmd_queue.NewReconcileCHI(cmd_queue.ReconcileAdd, nil, fresh))
		case again:
			w.scheduleKeeperRetry(fresh, false)
		}
	})
}

// needsKeeperRetry decides what a fired retry does: re-enqueue the CR, check it again later, or neither.
func (w *worker) needsKeeperRetry(ctx context.Context, cr *api.ClickHouseInstallation) (enqueue, again bool) {
	switch {
	case cr.IsStopped() || cr.Spec.Suspend.Value():
		// Starting or resuming it is a spec edit, which reconciles it
		return false, false
	case hasAbortReason(cr, api.StatusReasonKeeperUnresolved):
		// Not shouldTriggerAutoRecovery: it refuses a CR with a stale normalize-time tag among its errors
		return true, false
	case cr.EnsureStatus().GetStatus() == api.StatusInProgress:
		// An enqueue would cancel the reconcile that is running
		return false, true
	case cr.EnsureStatus().GetStatus() == api.StatusCompleted:
		// Completed with a part of the keeper nodes: reconcile once there are other nodes to publish
		if w.c.keeperNodesChanged(ctx, cr) {
			return true, false
		}
		return false, w.c.keeperHasMissingHosts(ctx, cr)
	case cr.EnsureStatus().GetStatus() == api.StatusAborted:
		// Aborted for another reason with a part of the keeper nodes: one reconcile once all the hosts are there
		if w.c.keeperHasMissingHosts(ctx, cr) {
			return false, true
		}
		return w.c.keeperNodesChanged(ctx, cr), false
	default:
		return false, false
	}
}

const (
	// keeperReadyPollInterval is how often to re-check CHK pod readiness.
	keeperReadyPollInterval = 5 * time.Second
)

// keeperWaitOverKey marks the context of the pass that resumes a CHI put off until its keepers are ready.
type keeperWaitOverKey struct{}

// keeperWait is a CHI whose reconcile is put off until its keepers are ready. Guarded by Controller.keeperWaitsMutex.
type keeperWait struct {
	// old and new are what the pass put off was given, merged over all the events that came meanwhile
	old, new *api.ClickHouseInstallation
	// passwordSecret: nothing but changes of a referenced password Secret was put off
	passwordSecret bool
	// over: the wait has ended and the CHI is enqueued, the pass must not wait again
	over bool
}

// putOffUntilKeepersReady reports whether the pass has to stop because a keeper of the CR is not ready. The CR is
// then enqueued again once all its keepers are ready, or after readyTimeout: a keeper may have quorum with one pod
// down, so the pass goes on without it. The wait does not hold the worker, which has other CHIs to reconcile.
// A stopped or suspended CR does not need the keeper.
// Returns the old CR for a pass that goes on: it spans the changes put off too, or the gate would not see them.
func (w *worker) putOffUntilKeepersReady(ctx context.Context, old, new *api.ClickHouseInstallation) (_ *api.ClickHouseInstallation, putOff bool) {
	key := new.GetNamespace() + "/" + new.GetName()
	ready := new.IsStopped() || new.Spec.Suspend.Value() || w.c.keepersReady(ctx, new)

	w.c.keeperWaitsMutex.Lock()
	defer w.c.keeperWaitsMutex.Unlock()
	wait := w.c.keeperWaits[key]
	if wait != nil {
		resumed, _ := ctx.Value(keeperWaitOverKey{}).(bool)
		if !resumed {
			// The oldest old spans all the changes. None at all means the CR has to be reconciled anyway
			if old == nil {
				wait.old = nil
			}
			wait.passwordSecret = wait.passwordSecret && passwordSecretReconcile(ctx)
		}
		wait.new = new
		old = wait.old
	}
	switch {
	case ready, wait != nil && wait.over:
		// Also ends a wait that is still going, this pass covers what was put off
		delete(w.c.keeperWaits, key)
		return old, false
	case wait != nil:
		return old, true
	}

	wait = &keeperWait{old: old, new: new, passwordSecret: passwordSecretReconcile(ctx)}
	if w.c.keeperWaits == nil {
		w.c.keeperWaits = map[string]*keeperWait{}
	}
	w.c.keeperWaits[key] = wait
	timeout := time.Duration(chop.Config().Reconcile.Coordination.Keeper.ReadyTimeout) * time.Second
	go w.c.waitForKeepers(key, wait, time.Now().Add(timeout))
	return old, true
}

// dropKeeperWait ends the wait of a CHI that is being deleted, so that a new CHI of the same name does not inherit it.
func (c *Controller) dropKeeperWait(cr *api.ClickHouseInstallation) {
	c.keeperWaitsMutex.Lock()
	defer c.keeperWaitsMutex.Unlock()
	delete(c.keeperWaits, cr.GetNamespace()+"/"+cr.GetName())
}

// waitForKeepers enqueues the CHI put off once its keepers are ready or the deadline is reached.
func (c *Controller) waitForKeepers(key string, wait *keeperWait, deadline time.Time) {
	for {
		time.Sleep(min(keeperReadyPollInterval, time.Until(deadline)))

		c.keeperWaitsMutex.Lock()
		cr := wait.new
		c.keeperWaitsMutex.Unlock()
		ready := c.keepersReady(context.Background(), cr)
		if !ready && time.Now().Before(deadline) {
			continue
		}

		c.keeperWaitsMutex.Lock()
		if c.keeperWaits[key] != wait {
			// Another pass has gone on in the meantime, or the CHI is being deleted
			c.keeperWaitsMutex.Unlock()
			return
		}
		if wait.new != cr && time.Now().Before(deadline) {
			// The CR has changed during the check, its keepers may be other ones
			c.keeperWaitsMutex.Unlock()
			continue
		}
		wait.over = true
		new, passwordSecret := wait.new, wait.passwordSecret
		c.keeperWaitsMutex.Unlock()

		if !ready {
			log.V(1).M(new).F().Warning("Keeper of the CHI %s is not ready in time, go on with it as it is", key)
		}
		// Not as an update: that is dropped when the edits put off cancel each other out
		cmd := cmd_queue.ReconcileKeeperWaitOver
		if passwordSecret {
			cmd = cmd_queue.ReconcilePasswordSecret
		}
		c.enqueueObject(cmd_queue.NewReconcileCHI(cmd, nil, new))
		return
	}
}

// keepersReady reports whether all pods of every keeper the CR refers to are Running.
func (c *Controller) keepersReady(ctx context.Context, cr *api.ClickHouseInstallation) bool {
	for _, keeper := range keeperRefs(cr) {
		namespace := keeper.GetNamespace(cr.GetNamespace())
		pods, err := c.kubeClient.CoreV1().Pods(namespace).List(ctx, chkListOptions(keeper.Name, namespace))
		if err != nil || len(pods.Items) == 0 {
			return false
		}
		for _, pod := range pods.Items {
			if pod.Status.Phase != core.PodRunning {
				return false
			}
		}
	}
	return true
}
