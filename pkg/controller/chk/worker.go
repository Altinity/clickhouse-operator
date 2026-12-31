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

package chk

import (
	"context"
	"errors"
	"time"

	apps "k8s.io/api/apps/v1"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"

	log "github.com/altinity/clickhouse-operator/pkg/announcer"
	apiChk "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse-keeper.altinity.com/v1"
	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/apis/common/types"
	"github.com/altinity/clickhouse-operator/pkg/controller/common"
	a "github.com/altinity/clickhouse-operator/pkg/controller/common/announcer"
	"github.com/altinity/clickhouse-operator/pkg/controller/common/poller/domain"
	"github.com/altinity/clickhouse-operator/pkg/controller/common/statefulset"
	"github.com/altinity/clickhouse-operator/pkg/controller/common/storage"
	"github.com/altinity/clickhouse-operator/pkg/interfaces"
	"github.com/altinity/clickhouse-operator/pkg/model"
	"github.com/altinity/clickhouse-operator/pkg/model/chk/config"
	"github.com/altinity/clickhouse-operator/pkg/model/chk/macro"
	"github.com/altinity/clickhouse-operator/pkg/model/chk/namer"
	"github.com/altinity/clickhouse-operator/pkg/model/chk/normalizer"
	"github.com/altinity/clickhouse-operator/pkg/model/chk/tags/labeler"
	commonConfig "github.com/altinity/clickhouse-operator/pkg/model/common/config"
	commonCreator "github.com/altinity/clickhouse-operator/pkg/model/common/creator"
	commonNormalizer "github.com/altinity/clickhouse-operator/pkg/model/common/normalizer"
	"github.com/altinity/clickhouse-operator/pkg/model/managers"
	"github.com/altinity/clickhouse-operator/pkg/util"
)

// FinalizerName specifies name of the finalizer to be used with CHK
const FinalizerName = "finalizer.clickhousekeeperinstallation.altinity.com"

// worker represents worker thread which runs reconcile tasks
type worker struct {
	c *Controller
	a a.Announcer

	normalizer    *normalizer.Normalizer
	task          *common.Task
	stsReconciler *statefulset.Reconciler

	// stsGetterFn, when set, overrides the live StatefulSet lookup used by
	// hostSTSConfirmedAbsent. Tests inject NotFound / transient-error responses
	// here; production leaves it nil and hits w.c.kube.STS().
	stsGetterFn func(ctx context.Context, host *api.Host) (*apps.StatefulSet, error)
	// countReadyEnsembleMembersFn overrides live Ready counting (tests only).
	countReadyEnsembleMembersFn func(ctx context.Context, cr api.ICustomResource) int

	// quorumDisruptPollOverride / quorumDisruptWaitOverride override pacing in
	// ensureQuorumSafeToDisruptHost (tests only). Zero means use defaults.
	quorumDisruptPollOverride time.Duration
	quorumDisruptWaitOverride time.Duration

	// reconcileHostFn overrides per-host reconcile (tests only), so the shard host loop -
	// recovery-first ordering and abort-on-error - can be exercised without a live StatefulSet
	// reconciler and the whole kube surface behind it.
	reconcileHostFn func(ctx context.Context, host *api.Host) error

	// publishRaftFn overrides raft ConfigMap publication (tests only).
	publishRaftFn func(ctx context.Context, host *api.Host) error

	// quorumWaitSpent is the wait the Raft disrupt gate has already burned in THIS pass. The
	// budget is per pass, not per host: a permanently unhealthy peer would otherwise cost the
	// full timeout on every remaining host, and with ReconcileCHKsThreadsNumber defaulting to 1
	// that single worker stops reconciling every other CHK for the duration. Reset by newTask.
	// Unsynchronized on purpose - see getReconcileShardsWorkersNum on why hosts are serial.
	quorumWaitSpent time.Duration

	start time.Time
}

// newWorker
func (c *Controller) newWorker() *worker {
	start := time.Now()
	kind := "ClickHouseKeeperInstallation"
	generateName := "chop-chk-"
	component := componentName

	announcer := a.NewAnnouncer(
		a.NewEventEmitter(c.kube.Event(), kind, generateName, component),
		c.kube.CR(),
	)

	return &worker{
		c: c,
		a: announcer,

		normalizer: normalizer.New(),
		start:      start,
		task:       nil,
	}
}

func configGeneratorOptions(cr *apiChk.ClickHouseKeeperInstallation) *config.GeneratorOptions {
	return &config.GeneratorOptions{
		Settings: cr.GetSpecT().GetConfiguration().GetSettings(),
		Files:    cr.GetSpecT().GetConfiguration().GetFiles(),
	}
}

func (w *worker) buildCreator(cr *apiChk.ClickHouseKeeperInstallation) *commonCreator.Creator {
	if cr == nil {
		cr = &apiChk.ClickHouseKeeperInstallation{}
	}
	return commonCreator.NewCreator(
		cr,
		managers.NewConfigFilesGenerator(managers.FilesGeneratorTypeKeeper, cr, configGeneratorOptions(cr)),
		managers.NewContainerManager(managers.ContainerManagerTypeKeeper),
		managers.NewTagManager(managers.TagManagerTypeKeeper, cr),
		managers.NewProbeManager(managers.ProbeManagerTypeKeeper),
		managers.NewServiceManager(managers.ServiceManagerTypeKeeper),
		managers.NewVolumeManager(managers.VolumeManagerTypeKeeper),
		managers.NewConfigMapManager(managers.ConfigMapManagerTypeKeeper),
		managers.NewNameManager(managers.NameManagerTypeKeeper),
		managers.NewOwnerReferencesManager(managers.OwnerReferencesManagerTypeKeeper),
		namer.New(),
		macro.New(),
		labeler.New(cr),
	)
}

func (w *worker) newTask(new, old *apiChk.ClickHouseKeeperInstallation) {
	// A new pass gets a fresh Raft-gate wait budget. Reset here rather than relying on the
	// worker being per-request, so a pooled or reused worker cannot inherit a spent budget and
	// silently stop waiting for peers that are merely slow.
	w.quorumWaitSpent = 0
	w.task = common.NewTask(w.buildCreator(new), w.buildCreator(old))
	w.stsReconciler = statefulset.NewReconciler(
		w.a,
		w.task,
		domain.NewHostObjectsPoller(domain.NewHostObjectPoller(w.c.kube.STS()), domain.NewHostObjectPoller(w.c.kube.Pod()), nil),
		w.c.namer,
		labeler.New(new),
		storage.NewStorageReconciler(w.task, w.c.namer, w.c.kube.Storage()),
		w.c.kube,
		newChkStatefulSetFallback(),
	)
}

// shouldForceRestartHost checks whether cluster requires hosts restart
func (w *worker) shouldForceRestartHost(ctx context.Context, host *api.Host) bool {
	switch {
	case host.HasAncestor() && host.GetAncestor().IsStopped():
		w.a.V(1).M(host).F().Info("Host ancestor is stopped, no restart applicable. Host: %s", host.GetName())
		return false

	case host.HasAncestor() && host.GetAncestor().IsTroubleshoot():
		w.a.V(1).M(host).F().Info("Host ancestor is in troubleshoot, no restart applicable. Host: %s", host.GetName())
		return false

	case host.IsStopped():
		w.a.V(1).M(host).F().Info("Host is stopped, no restart applicable. Host: %s", host.GetName())
		return false

	case host.IsTroubleshoot():
		w.a.V(1).M(host).F().Info("Host is in troubleshoot, no restart applicable. Host: %s", host.GetName())
		return false

	case host.GetReconcileAttributes().GetStatus().Is(types.ObjectStatusRequested):
		w.a.V(1).M(host).F().Info("Host is new, no restart applicable. Host: %s", host.GetName())
		return false

	case !host.HasAncestor():
		w.a.V(1).M(host).F().Info("Host has no ancestor, no restart applicable. Host: %s", host.GetName())
		return false

	case host.GetCR().IsRollingUpdate():
		w.a.V(1).M(host).F().Info("RollingUpdate requires force restart. Host: %s", host.GetName())
		return true

	case model.IsConfigurationChangeRequiresReboot(host, nil):
		w.a.V(1).M(host).F().Info("Config change(s) require host restart. Host: %s", host.GetName())
		return true

	case host.Runtime.Version.IsUnknown() && w.isPodCrushed(ctx, host):
		w.a.V(1).M(host).F().Info("Host with unknown version and in CrashLoopBackOff should be restarted. It most likely is unable to start due to bad config. Host: %s", host.GetName())
		return true

	default:
		w.a.V(1).M(host).F().Info("Host force restart is not required. Host: %s", host.GetName())
		return false
	}
}

// ensureFinalizer installs the operator finalizer on the CR if not already present.
// Returns true if the finalizer was just installed (triggering a re-reconcile).
func (w *worker) ensureFinalizer(ctx context.Context, chk *apiChk.ClickHouseKeeperInstallation) bool {
	if util.IsContextDone(ctx) {
		return false
	}

	// Don't add finalizer if deletion is already in progress
	if !chk.GetDeletionTimestamp().IsZero() {
		return false
	}

	// Finalizer can already be listed, do nothing in this case
	if util.InArray(FinalizerName, chk.GetFinalizers()) {
		w.a.V(2).M(chk).F().Info("finalizer already installed")
		return false
	}

	// No finalizer found - need to install it

	if err := w.c.installFinalizer(ctx, chk); err != nil {
		w.a.V(1).M(chk).F().Error("unable to install finalizer. err: %v", err)
		return false
	}

	w.a.V(3).M(chk).F().Info("finalizer installed")
	return true
}

// finalizeCR re-derives the CR from the API server and persists the outcome. It reports whether
// its own normalize refused the spec, so a caller that announces success can stay consistent with
// the status actually written. CHI mirror: pkg/controller/chi/worker.go.
func (w *worker) finalizeCR(
	ctx context.Context,
	obj meta.Object,
	updateStatusOpts types.UpdateStatusOptions,
) (aborted bool, err error) {
	cr, err := w.buildCRFromObj(ctx, obj)
	if err != nil {
		log.V(1).Error("Unable to finalize CR: %s err: %v", util.NamespacedName(obj), err)
		return false, err
	}

	// The verdict of the normalize just performed by buildCRFromObj. Checked before the
	// completion bookkeeping runs: ReconcileComplete() overwrites Status unconditionally, so a
	// check placed after it could never observe an abort.
	if cr.EnsureStatus().GetStatus() == api.StatusAborted {
		// Skip the completion bookkeeping: it advances the ancestor to the spec just refused,
		// which would publish Completed for a spec the operator rejected and leave the next
		// action plan diffing against a spec that was never applied.
		w.a.V(1).M(cr).F().Info("CR normalize aborted - persist the abort, skip completion bookkeeping")
		// A refused spec is a finished verdict for its generation, as in the abort of the main reconcile.
		cr.EnsureStatus().SetObservedGeneration(cr.GetGeneration())
		return true, w.c.updateCRObjectStatus(ctx, cr, updateStatusOpts)
	}

	// cr is re-read from the cluster and may carry a newer generation than the one rolled out.
	reconciled, _ := obj.(*apiChk.ClickHouseKeeperInstallation)
	return false, w.persistReconcileCompleted(ctx, cr, reconciled)
}

// persistReconcileCompleted stamps the completion bookkeeping onto cr and writes it. The status
// write is reported rather than discarded: a completion the operator failed to persist must not
// be announced as one.
func (w *worker) persistReconcileCompleted(ctx context.Context, cr, reconciled *apiChk.ClickHouseKeeperInstallation) error {
	generation := cr.GetGeneration()
	ancestor := cr.GetTarget()
	if reconciled != nil && reconciled.GetGeneration() != cr.GetGeneration() {
		// The spec moved on while the reconcile ran. The ancestor is what was rolled out: with the
		// newer spec as ancestor, the reconcile of that spec would find nothing to do and never apply it.
		generation = reconciled.GetGeneration()
		ancestor = reconciled.GetTarget()
	}
	cr.SetAncestor(ancestor)
	cr.SetTarget(nil)
	cr.EnsureStatus().ReconcileComplete()
	cr.EnsureStatus().SetObservedGeneration(generation)
	return w.c.updateCRObjectStatus(ctx, cr, types.UpdateStatusOptions{
		CopyStatusOptions: types.CopyStatusOptions{
			CopyStatusFieldGroup: types.CopyStatusFieldGroup{
				FieldGroupWholeStatus: true,
			},
		},
	})
}

func (w *worker) markReconcileStart(ctx context.Context, cr *apiChk.ClickHouseKeeperInstallation) error {
	if util.IsContextDone(ctx) {
		log.V(1).Info("Reconcile is aborted. cr: %s ", cr.GetName())
		return ctx.Err()
	}

	// Write desired normalized CHI with initialized .Status, so it would be possible to monitor progress
	cr.EnsureStatus().ReconcileStart(cr.EnsureRuntime().ActionPlan)
	if err := w.c.updateCRObjectStatus(ctx, cr, types.UpdateStatusOptions{
		CopyStatusOptions: types.CopyStatusOptions{
			CopyStatusFieldGroup: types.CopyStatusFieldGroup{
				FieldGroupMain: true,
			},
		},
	}); err != nil {
		return err
	}

	w.a.V(1).
		WithEvent(cr, a.EventActionReconcile, a.EventReasonReconcileStarted).
		WithAction(cr).
		WithActions(cr).
		M(cr).F().
		Info("reconcile started, task id: %s", cr.GetSpecT().GetTaskID())
	w.a.V(2).M(cr).F().Info("action plan\n%s\n", cr.EnsureRuntime().ActionPlan.String())
	return nil
}

func (w *worker) finalizeReconcileAndMarkCompleted(ctx context.Context, _cr *apiChk.ClickHouseKeeperInstallation) error {
	if util.IsContextDone(ctx) {
		log.V(1).Info("Reconcile is aborted. cr: %s ", _cr.GetName())
		return ctx.Err()
	}

	w.a.V(1).M(_cr).F().S().Info("finalize reconcile")

	// Update CR object
	aborted, err := w.finalizeCR(
		ctx,
		_cr,
		types.UpdateStatusOptions{
			CopyStatusOptions: types.CopyStatusOptions{
				CopyStatusFieldGroup: types.CopyStatusFieldGroup{
					FieldGroupWholeStatus: true,
				},
			},
		},
	)
	if err != nil {
		return err
	}

	if aborted {
		// finalizeCR's own re-normalize refused the spec, so it persisted Aborted and skipped the
		// completion bookkeeping. Announcing success here would contradict the status just written.
		w.a.V(1).
			WithEvent(_cr, a.EventActionReconcile, a.EventReasonReconcileFailed).
			WithAction(_cr).
			M(_cr).F().
			Warning("reconcile not marked completed - spec refused on finalize, task id: %s", _cr.GetSpecT().GetTaskID())
		return nil
	}

	w.a.V(1).
		WithEvent(_cr, a.EventActionReconcile, a.EventReasonReconcileCompleted).
		WithAction(_cr).
		WithActions(_cr).
		M(_cr).F().
		Info("reconcile completed successfully, task id: %s", _cr.GetSpecT().GetTaskID())
	return nil
}

func (w *worker) markReconcileCompletedUnsuccessfully(ctx context.Context, cr *apiChk.ClickHouseKeeperInstallation, err error) {
	if util.IsContextDone(ctx) {
		log.V(1).Info("Reconcile is aborted. cr: %s ", cr.GetName())
		return
	}

	switch {
	case err == nil:
		cr.EnsureStatus().ReconcileComplete()
		cr.EnsureStatus().SetObservedGeneration(cr.GetGeneration())
	case errors.Is(err, common.ErrCRUDAbort):
		cr.EnsureStatus().ReconcileAbort()
		cr.EnsureStatus().SetObservedGeneration(cr.GetGeneration())
	}
	w.c.updateCRObjectStatus(ctx, cr, types.UpdateStatusOptions{
		CopyStatusOptions: types.CopyStatusOptions{
			CopyStatusFieldGroup: types.CopyStatusFieldGroup{
				FieldGroupMain: true,
			},
		},
	})

	w.a.V(1).
		WithEvent(cr, a.EventActionReconcile, a.EventReasonReconcileFailed).
		WithAction(cr).
		WithActions(cr).
		M(cr).F().
		Warning("reconcile completed UNSUCCESSFULLY, task id: %s", cr.GetSpecT().GetTaskID())
}

func (w *worker) setHostStatusesPreliminary(ctx context.Context, cr *apiChk.ClickHouseKeeperInstallation) {
	if util.IsContextDone(ctx) {
		log.V(1).Info("Reconcile is aborted. cr: %s ", cr.GetName())
		return
	}

	existingObjects := w.c.discovery(ctx, cr)
	cr.EnsureRuntime().ActionPlan.WalkAdded(
		// Walk over added clusters
		func(cluster api.ICluster) {
			w.a.V(1).M(cr).Info("Walking over AP added clusters. Cluster: %s", cluster.GetName())

			cluster.WalkHosts(func(host *api.Host) error {
				w.a.V(1).M(cr).Info("Walking over hosts in added clusters. Cluster: %s Host: %s", cluster.GetName(), host.GetName())

				// Name of the StatefulSet for this host
				name := w.c.namer.Name(interfaces.NameStatefulSet, host)
				// Have we found this StatefulSet
				found := false

				existingObjects.WalkStatefulSet(func(meta meta.Object) {
					w.a.V(3).M(cr).Info("Walking over existing sts list. sts: %s", util.NamespacedName(meta))
					if name == meta.GetName() {
						// StatefulSet of this host already exist
						found = true
					}
				})

				if found {
					// StatefulSet of this host already exist, we can't name it a NEW one for sure
					// It looks like FOUND is the most correct approach
					w.a.V(1).M(cr).Info("Add host as FOUND via cluster. Host was found as sts. Host: %s", host.GetName())
					host.GetReconcileAttributes().SetStatus(types.ObjectStatusFound)
				} else {
					// StatefulSet of this host does not exist, looks like we can name it as a NEW one
					w.a.V(1).M(cr).Info("Add host as NEW via cluster. Host was not found as sts. Host: %s", host.GetName())
					host.GetReconcileAttributes().SetStatus(types.ObjectStatusRequested)
				}

				return nil
			})
		},
		// Walk over added shards
		func(shard api.IShard) {
			w.a.V(1).M(cr).Info("Walking over AP added shards. Shard: %s", shard.GetName())
			// Mark all hosts of the shard as newly added
			shard.WalkHosts(func(host *api.Host) error {
				w.a.V(1).M(cr).Info("Add host as NEW via shard. Shard: %s Host: %s", shard.GetName(), host.GetName())
				host.GetReconcileAttributes().SetStatus(types.ObjectStatusRequested)
				return nil
			})
		},
		// Walk over added hosts
		func(host *api.Host) {
			w.a.V(1).M(cr).Info("Walking over AP added hosts. Host: %s", host.GetName())
			w.a.V(1).M(cr).Info("Add host as NEW via host. Host: %s", host.GetName())
			host.GetReconcileAttributes().SetStatus(types.ObjectStatusRequested)
		},
	)

	cr.EnsureRuntime().ActionPlan.WalkModified(
		func(cluster api.ICluster) {
			w.a.V(1).M(cr).Info("Walking over AP modified clusters. Cluster: %s", cluster.GetName())
		},
		func(shard api.IShard) {
			w.a.V(1).M(cr).Info("Walking over AP modified shards. Shard: %s", shard.GetName())
		},
		func(host *api.Host) {
			w.a.V(1).M(cr).Info("Walking over AP modified hosts. Host: %s", host.GetName())
			w.a.V(1).M(cr).Info("Add host as MODIFIED via host. Host: %s", host.GetName())
			host.GetReconcileAttributes().SetStatus(types.ObjectStatusModified)
		},
	)

	// Fill gaps in host statuses. Fill unfilled hosts
	cr.WalkHosts(func(host *api.Host) error {
		w.a.V(3).M(cr).Info("Walking over CR hosts. Host: %s", host.GetName())
		_, err := w.c.kube.STS().Get(ctx, host)
		switch {
		case host.GetReconcileAttributes().GetStatus().Is(types.ObjectStatusRequested):
			w.a.V(3).M(cr).Info("Walking over CR hosts. Host: is already listed as NEW. Status is clear. Host: %s", host.GetName())
			return nil
		case host.GetReconcileAttributes().GetStatus().Is(types.ObjectStatusModified):
			w.a.V(3).M(cr).Info("Walking over CR hosts. Host: is already listed as MODIFIED. Status is clear. Host: %s", host.GetName())
			return nil
		case host.HasAncestor():
			w.a.V(1).M(cr).Info("Add host as FOUND via host because host has an ancestor. Host: %s", host.GetName())
			host.GetReconcileAttributes().SetStatus(types.ObjectStatusFound)
			return nil
		case err == nil:
			w.a.V(1).M(cr).Info("Add host as FOUND via host because has found sts. Host: %s", host.GetName())
			host.GetReconcileAttributes().SetStatus(types.ObjectStatusFound)
			return nil
		default:
			w.a.V(1).M(cr).Info("Add host as New via host. Host: %s", host.GetName())
			host.GetReconcileAttributes().SetStatus(types.ObjectStatusRequested)
			return nil
		}
	})

	w.stageNewHostsForRaftJoin(ctx, cr)

	w.logHosts(cr)
}

// stageNewHostsForRaftJoin marks newly requested hosts with TagExclude when
// they join an established cluster, so the shared raft XML never contains
// more than one not-yet-committed server (split-brain guard: two fresh
// voters can elect a leader between themselves). Fresh-cluster bootstrap
// (no established cluster) is left untouched: full static XML at once.
//
// "Established cluster" is keyed off the CR ancestor (the last-completed spec
// already had hosts), NOT off mutable per-host statuses — see
// api.CRHasEstablishedCluster.
//
// A host is staged (excluded from the shared XML) ONLY while its StatefulSet
// does not yet exist. A Requested host whose STS already exists was already
// created on a prior pass (committed, or mid-join): it must stay published so
// the preliminary raft-XML rewrite does not drop it. Excluding it would
// republish a shorter membership and make Keeper (XML-diff mode) REMOVE a
// committed voter, then re-add it — churn on every interrupted reconcile. The
// STS-existence signal is host.Runtime.CurStatefulSet, populated by fillCurSTS
// during buildCR (which runs before this).
func (w *worker) stageNewHostsForRaftJoin(ctx context.Context, cr *apiChk.ClickHouseKeeperInstallation) {
	if !api.CRHasEstablishedCluster(cr) {
		return
	}
	cr.WalkHosts(func(host *api.Host) error {
		if host.GetReconcileAttributes().GetStatus().Is(types.ObjectStatusRequested) && w.hostSTSConfirmedAbsent(ctx, host) {
			w.a.V(1).M(host).Info("Stage new host for one-at-a-time raft join: %s", host.GetName())
			host.GetReconcileAttributes().SetExclude()
		}
		return nil
	})
}

// hostSTSConfirmedAbsent reports whether the host's StatefulSet is DEFINITIVELY
// absent from the API server. host.Runtime.CurStatefulSet is populated by
// fillCurSTS, which swallows every Get error — so a nil there can mean a genuine
// NotFound OR a transient apiReader error. Staging a host whose STS actually
// exists would drop a committed voter from the shared raft XML (the exact
// churn stageNewHostsForRaftJoin prevents), so we must not treat an ambiguous
// nil as "absent". When CurStatefulSet is nil we re-probe directly and stage
// only on an explicit NotFound; any other error keeps the host published
// (conservative: no churn on a flaky read).
func (w *worker) hostSTSConfirmedAbsent(ctx context.Context, host *api.Host) bool {
	if host.Runtime.CurStatefulSet != nil {
		// STS is known to exist.
		return false
	}
	_, err := w.stsGetter(ctx, host)
	return apiErrors.IsNotFound(err)
}

// stsGetter fetches a host's StatefulSet from the API server. It is a small
// indirection so staging tests can inject NotFound / transient-error responses
// without a full kube client. When unset it falls back to the live kube client.
func (w *worker) stsGetter(ctx context.Context, host *api.Host) (*apps.StatefulSet, error) {
	if w.stsGetterFn != nil {
		return w.stsGetterFn(ctx, host)
	}
	return w.c.kube.STS().Get(ctx, host)
}

// Log hosts statuses
func (w *worker) logHosts(cr api.ICustomResource) {
	cr.WalkHosts(func(host *api.Host) error {
		w.a.M(host).Info("Host status: %s. Host: %s", host.GetReconcileAttributes().GetStatus(), host.Runtime.Address.CompactString())
		return nil
	})
}

func (w *worker) createTemplatedCR(_cr *apiChk.ClickHouseKeeperInstallation, _opts ...*commonNormalizer.Options[apiChk.ClickHouseKeeperInstallation]) *apiChk.ClickHouseKeeperInstallation {
	l := w.a.V(1).M(_cr).F()

	if _cr.HasAncestor() {
		l.Info("CR has an ancestor, use it as a base for reconcile. CR: %s", util.NamespaceNameString(_cr))
	} else {
		l.Info("CR has NO ancestor, use empty base for reconcile. CR: %s", util.NamespaceNameString(_cr))
	}

	cr := w.createTemplated(_cr, _opts...)
	cr.SetAncestor(w.createTemplated(_cr.GetAncestorT()))

	return cr
}

func (w *worker) createTemplated(c *apiChk.ClickHouseKeeperInstallation, _opts ...*commonNormalizer.Options[apiChk.ClickHouseKeeperInstallation]) *apiChk.ClickHouseKeeperInstallation {
	opts := commonNormalizer.NewOptions[apiChk.ClickHouseKeeperInstallation]()
	if len(_opts) > 0 {
		opts = _opts[0]
	}
	cr, _ := w.normalizer.CreateTemplated(c, opts)
	return cr
}

// getRaftGeneratorOptions build base set of RaftOptions
func (w *worker) getRaftGeneratorOptions() *commonConfig.HostSelector {
	// Exclude from the shared raft XML all hosts staged for one-at-a-time
	// join (TagExclude, set by stageNewHostsForRaftJoin). They are published
	// individually behind committed-membership barriers. Use zero-value status
	// so this selector matches only the exclude tag, not every unknown host.
	return commonConfig.NewHostSelector().ExcludeReconcileAttributes(
		(&types.ReconcileAttributes{}).SetExclude(),
	)
}

// options build FilesGeneratorOptionsClickHouse
func (w *worker) options() *config.FilesGeneratorOptions {
	opts := w.getRaftGeneratorOptions()
	w.a.Info("RaftOptions: %s", opts)
	return config.NewFilesGeneratorOptions().SetRaftOptions(opts)
}
