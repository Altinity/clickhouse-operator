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
	"errors"
	"sync"
	"time"

	core "k8s.io/api/core/v1"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/altinity/queue"

	log "github.com/altinity/clickhouse-operator/pkg/announcer"
	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/apis/common/types"
	"github.com/altinity/clickhouse-operator/pkg/chop"
	"github.com/altinity/clickhouse-operator/pkg/controller/chi/metrics"
	"github.com/altinity/clickhouse-operator/pkg/controller/common"
	a "github.com/altinity/clickhouse-operator/pkg/controller/common/announcer"
	commonKube "github.com/altinity/clickhouse-operator/pkg/controller/common/kube"
	"github.com/altinity/clickhouse-operator/pkg/controller/common/poller/domain"
	"github.com/altinity/clickhouse-operator/pkg/controller/common/statefulset"
	"github.com/altinity/clickhouse-operator/pkg/controller/common/storage"
	"github.com/altinity/clickhouse-operator/pkg/interfaces"
	"github.com/altinity/clickhouse-operator/pkg/model"
	"github.com/altinity/clickhouse-operator/pkg/model/chi/config"
	chiCreator "github.com/altinity/clickhouse-operator/pkg/model/chi/creator"
	"github.com/altinity/clickhouse-operator/pkg/model/chi/macro"
	"github.com/altinity/clickhouse-operator/pkg/model/chi/namer"
	"github.com/altinity/clickhouse-operator/pkg/model/chi/normalizer"
	"github.com/altinity/clickhouse-operator/pkg/model/chi/tags/labeler"
	commonCreator "github.com/altinity/clickhouse-operator/pkg/model/common/creator"
	commonNormalizer "github.com/altinity/clickhouse-operator/pkg/model/common/normalizer"
	"github.com/altinity/clickhouse-operator/pkg/model/managers"
	"github.com/altinity/clickhouse-operator/pkg/util"
)

// FinalizerName specifies name of the finalizer to be used with CHI
const FinalizerName = "finalizer.clickhouseinstallation.altinity.com"

// worker represents worker thread which runs reconcile tasks
type worker struct {
	c *Controller
	a a.Announcer

	//queue workqueue.RateLimitingInterface
	queue queue.PriorityQueue

	normalizer    *normalizer.Normalizer
	task          *common.Task
	stsReconciler *statefulset.Reconciler

	// reloadability remembers, per host, which server settings ClickHouse applies
	// without a restart. A reconcile replaces it. The restart policy is not cached.
	reloadability *reconcileReloadability

	start time.Time
}

// newWorker
func (c *Controller) newWorker(q queue.PriorityQueue, sys bool) *worker {
	start := time.Now()
	if !sys {
		start = start.Add(api.DefaultReconcileThreadsWarmup)
	}
	kind := "ClickHouseInstallation"
	generateName := "chop-chi-"
	component := componentName

	announcer := a.NewAnnouncer(
		a.NewEventEmitter(c.kube.Event(), kind, generateName, component),
		c.kube.CR(),
	)

	return &worker{
		c: c,
		a: announcer,

		queue: q,

		normalizer: normalizer.New(func(namespace, name string) (*core.Secret, error) {
			return c.kube.Secret().Get(context.TODO(), &core.Secret{
				ObjectMeta: meta.ObjectMeta{
					Namespace: namespace,
					Name:      name,
				},
			})
		}),
		start: start,
		task:  nil,
	}
}

func configGeneratorOptions(cr *api.ClickHouseInstallation) *config.GeneratorOptions {
	return &config.GeneratorOptions{
		Users:          cr.GetSpecT().GetConfiguration().GetUsers(),
		Profiles:       cr.GetSpecT().GetConfiguration().GetProfiles(),
		Quotas:         cr.GetSpecT().GetConfiguration().GetQuotas(),
		Settings:       cr.GetSpecT().GetConfiguration().GetSettings(),
		Files:          cr.GetSpecT().GetConfiguration().GetFiles(),
		DistributedDDL: cr.GetSpecT().GetDefaults().GetDistributedDDL(),
	}
}

func (w *worker) buildCreator(cr *api.ClickHouseInstallation) *commonCreator.Creator {
	return buildCreator(cr)
}

// buildCreator builds the creator of the objects of the CR
func buildCreator(cr *api.ClickHouseInstallation) *commonCreator.Creator {
	if cr == nil {
		cr = &api.ClickHouseInstallation{}
	}
	return commonCreator.NewCreator(
		cr,
		managers.NewConfigFilesGenerator(managers.FilesGeneratorTypeClickHouse, cr, configGeneratorOptions(cr)),
		managers.NewContainerManager(managers.ContainerManagerTypeClickHouse),
		managers.NewTagManager(managers.TagManagerTypeClickHouse, cr),
		managers.NewProbeManager(managers.ProbeManagerTypeClickHouse),
		managers.NewServiceManager(managers.ServiceManagerTypeClickHouse),
		managers.NewVolumeManager(managers.VolumeManagerTypeClickHouse),
		managers.NewConfigMapManager(managers.ConfigMapManagerTypeClickHouse),
		managers.NewNameManager(managers.NameManagerTypeClickHouse),
		managers.NewOwnerReferencesManager(managers.OwnerReferencesManagerTypeClickHouse),
		namer.New(),
		macro.New(),
		labeler.New(cr),
	)
}

func (w *worker) newTask(new, old *api.ClickHouseInstallation) {
	// Host objects from the previous pass must not answer this one.
	w.reloadability = &reconcileReloadability{}
	w.task = common.NewTask(w.buildCreator(new), w.buildCreator(old))
	w.stsReconciler = statefulset.NewReconciler(
		w.a,
		w.task,
		domain.NewHostObjectsPoller(domain.NewHostObjectPoller(w.c.kube.STS()), domain.NewHostObjectPoller(w.c.kube.Pod()), w.c.ctrlLabeler),
		w.c.namer,
		labeler.New(new),
		storage.NewStorageReconciler(w.task, w.c.namer, w.c.kube.Storage()),
		w.c.kube,
		w.c,
	)
}

// shouldForceRestartHost checks whether cluster requires hosts restart.
// Which server settings are changeable without a restart is asked once per host
// per reconcile; a failed query is asked again on the next call.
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

	// Check for image changes BEFORE checking RollingUpdate to avoid race condition
	// where old image starts with new (potentially incompatible) config during upgrades
	case w.isImageChangeRequested(host):
		w.a.V(1).M(host).F().Info("Image change detected - deferring restart to STS rollout. Host: %s", host.GetName())
		return false

	case passwordOnlyRefresh(ctx, host) && !w.hostNeedsRecoveryRestart(ctx, host):
		// The default restart policy is RollingUpdate, so a reconcile that exists
		// only to refresh a password would otherwise software-restart every host.
		// The Pod template names the managed users Secret and does not carry its
		// bytes; ClickHouse reloads users.d when that Secret is updated.
		// Recovery is not shortcut: a Secret update must not leave a crashed or
		// persistently unhealthy Pod in place, so such a host falls through to the
		// recovery cases below.
		// A CHI spec change in the same pass is not this case: it falls through
		// to the restart checks below. Turning hotReload on is itself a spec
		// change and still rolls Pods once to install the projected volume.
		w.a.V(1).M(host).F().Info("Password Secret refresh does not require host restart. Host: %s", host.GetName())
		return false

	case host.GetCR().IsRollingUpdate():
		w.a.V(1).M(host).F().Info("RollingUpdate requires force restart. Host: %s", host.GetName())
		return true

	case w.configurationChangeRequiresReboot(ctx, host, w.reconcileReloadability()):
		w.a.V(1).M(host).F().Info("Config change(s) require host restart. Host: %s", host.GetName())
		return true

	case w.isHostUnableToStart(ctx, host):
		w.a.V(1).M(host).F().Info("Host with unknown version and in CrashLoopBackOff should be restarted. It most likely is unable to start due to bad config. Host: %s", host.GetName())
		return true

	case w.isHostStuckNotReady(ctx, host):
		// Closes the gap where Completed CHIs with a sustained-NotReady host
		// were left stuck indefinitely.
		threshold := chop.Config().CompletedOnPodNotReadyThreshold()
		w.a.V(1).M(host).F().
			WithEvent(host.GetCR(), a.EventActionReconcile, a.EventReasonHostStuckNotReady).
			Info("Host pod has been Ready=False past threshold %s — force restart. Host: %s",
				threshold, host.GetName())
		return true

	default:
		w.a.V(1).M(host).F().Info("Host force restart is not required. Host: %s", host.GetName())
		return false
	}
}

// isHostUnableToStart reports a host of unknown version whose Pod has crashed containers.
func (w *worker) isHostUnableToStart(ctx context.Context, host *api.Host) bool {
	return host.Runtime.Version.IsUnknown() && w.isPodCrushed(ctx, host)
}

// isHostStuckNotReady reports a host whose Pod has been NotReady past the recovery threshold.
func (w *worker) isHostStuckNotReady(ctx context.Context, host *api.Host) bool {
	return chop.Config().ShouldRecoverCompletedOnPodNotReady() &&
		w.isPodSustainedNotReady(ctx, host, chop.Config().CompletedOnPodNotReadyThreshold())
}

// hostNeedsRecoveryRestart reports a host that must be restarted to recover, whatever else is pending.
func (w *worker) hostNeedsRecoveryRestart(ctx context.Context, host *api.Host) bool {
	return w.isHostUnableToStart(ctx, host) || w.isHostStuckNotReady(ctx, host)
}

// passwordOnlyRefresh reports a Secret-triggered reconcile whose CHI has no other
// pending changes. The action plan is the spec diff against the last completed
// generation. A nil plan means this pass recorded no spec change.
func passwordOnlyRefresh(ctx context.Context, host *api.Host) bool {
	if !passwordSecretReconcile(ctx) {
		return false
	}
	cr, ok := host.GetCR().(*api.ClickHouseInstallation)
	if !ok || cr == nil {
		return true
	}
	plan := cr.EnsureRuntime().ActionPlan
	return plan == nil || !plan.HasActionsToDo()
}

// settingsChangeableWithoutRestartTimeout bounds one host's changeable_without_restart query.
// A host that does not answer in time is left to configurationRestartPolicy.
const settingsChangeableWithoutRestartTimeout = 10 * time.Second

// hostReloadability is one host's answer for this reconcile.
// Only an answer is remembered. A failed query is retried on the next check,
// so a pod that was briefly unreachable does not decide the whole reconcile.
type hostReloadability struct {
	mu       sync.Mutex
	done     bool
	settings model.SettingsChangeableWithoutRestart
}

// reconcileReloadability keeps hostReloadability for the hosts of one reconcile.
type reconcileReloadability struct {
	hosts sync.Map // map[*api.Host]*hostReloadability
}

// get returns the server settings this host applies without a restart.
// The query runs only when server settings changed, and only until it gets an answer.
func (c *reconcileReloadability) get(ctx context.Context, w *worker, host *api.Host) model.SettingsChangeableWithoutRestart {
	value, _ := c.hosts.LoadOrStore(host, &hostReloadability{})
	entry := value.(*hostReloadability)

	entry.mu.Lock()
	defer entry.mu.Unlock()
	if entry.done {
		return entry.settings
	}
	if !model.IsServerSettingsChanged(host) {
		entry.done = true
		return nil
	}
	settings, ok := w.settingsChangeableWithoutRestart(ctx, host)
	if ok {
		entry.settings = settings
		entry.done = true
	}
	return settings
}

// reconcileReloadability returns this reconcile's cache. newTask sets it before any host is
// reconciled. Without a task the answer is not cached, and w.reloadability is not written,
// because shard goroutines call this concurrently.
func (w *worker) reconcileReloadability() *reconcileReloadability {
	if w.reloadability == nil {
		return &reconcileReloadability{}
	}
	return w.reloadability
}

// configurationChangeRequiresReboot reports whether a configuration change requires a restart.
// cache supplies the settings ClickHouse applies without a restart. The restart policy
// is then applied to the host.
func (w *worker) configurationChangeRequiresReboot(ctx context.Context, host *api.Host, cache *reconcileReloadability) bool {
	settings := cache.get(ctx, w, host)
	return model.IsConfigurationChangeRequiresReboot(host, settings)
}

// settingsChangeableWithoutRestart asks this host which server settings it applies without a restart.
// ok is false when there is no answer: a cancelled context or a failed query. Older ClickHouse without
// changeable_without_restart is an answer: an empty set. Both leave the decision to
// configurationRestartPolicy. The column is checked first, so that settings query is not sent
// to a server that would reject it.
func (w *worker) settingsChangeableWithoutRestart(ctx context.Context, host *api.Host) (settings model.SettingsChangeableWithoutRestart, ok bool) {
	if util.IsContextDone(ctx) || host == nil {
		return nil, false
	}

	ctx, cancel := context.WithTimeout(ctx, settingsChangeableWithoutRestartTimeout)
	defer cancel()
	names, supported, err := w.ensureClusterSchemer(host).HostSettingsChangeableWithoutRestart(ctx, host)
	switch {
	case err != nil:
		w.a.V(1).M(host).F().Info("system.server_settings.changeable_without_restart query failed, configurationRestartPolicy applies. Host: %s err: %v", host.GetName(), err)
		return nil, false
	case util.IsContextDone(ctx):
		w.a.V(1).M(host).F().Info("system.server_settings.changeable_without_restart query got no answer, configurationRestartPolicy applies. Host: %s", host.GetName())
		return nil, false
	case !supported:
		w.a.V(1).M(host).F().Info("system.server_settings has no changeable_without_restart column, configurationRestartPolicy applies. Host: %s", host.GetName())
		return nil, true
	}
	w.a.V(1).M(host).F().Info("system.server_settings.changeable_without_restart = Yes lists %d settings. Host: %s", len(names), host.GetName())
	return model.NewSettingsChangeableWithoutRestart(names), true
}

// isImageChangeRequested reports whether the ClickHouse container image differs between
// the current and desired StatefulSets, i.e. a version upgrade/downgrade is in progress.
func (w *worker) isImageChangeRequested(host *api.Host) bool {
	if host.Runtime.CurStatefulSet == nil || host.Runtime.DesiredStatefulSet == nil {
		return false
	}
	curContainer, ok := chiCreator.StatefulSetContainerGetClickHouse(host.Runtime.CurStatefulSet)
	if !ok {
		return false
	}
	desiredContainer, ok := chiCreator.StatefulSetContainerGetClickHouse(host.Runtime.DesiredStatefulSet)
	if !ok {
		return false
	}
	return curContainer.Image != desiredContainer.Image
}

// ensureFinalizer installs the operator finalizer on the CR if not already present.
// Returns true if the finalizer was just installed (triggering a re-reconcile).
func (w *worker) ensureFinalizer(ctx context.Context, chi *api.ClickHouseInstallation) bool {
	if util.IsContextDone(ctx) {
		log.V(1).Info("Reconcile is aborted. CR ensure fin: %s ", chi.GetName())
		return false
	}

	// Don't add finalizer if deletion is already in progress
	if !chi.GetDeletionTimestamp().IsZero() {
		return false
	}

	// Finalizer can already be listed, do nothing in this case
	if util.InArray(FinalizerName, chi.GetFinalizers()) {
		w.a.V(2).M(chi).F().Info("finalizer already installed")
		return false
	}

	// No finalizer found - need to install it

	if err := w.c.installFinalizer(ctx, chi); err != nil {
		w.a.V(1).M(chi).F().Error("unable to install finalizer. err: %v", err)
		return false
	}

	w.a.V(3).M(chi).F().Info("finalizer installed")
	return true
}

// updateEndpoints updates endpoints
func (w *worker) updateEndpoints(ctx context.Context, m meta.Object) error {
	_, _ = w.finalizeCR(
		ctx,
		m,
		types.UpdateStatusOptions{
			TolerateAbsence: true,
			CopyStatusOptions: types.CopyStatusOptions{
				CopyStatusFieldGroup: types.CopyStatusFieldGroup{
					FieldGroupNormalized: true,
				},
			},
		},
		nil,
	)
	return nil
}

type finalizeOutcome uint8

const (
	finalizeSkipped finalizeOutcome = iota
	finalizeCompleted
	finalizeAborted
)

// finalizeCR re-derives the CR, persists its outcome, and reports whether it completed.
func (w *worker) finalizeCR(
	ctx context.Context,
	obj meta.Object,
	updateStatusOpts types.UpdateStatusOptions,
	f func(*api.ClickHouseInstallation),
) (outcome finalizeOutcome, err error) {
	raw, err := w.c.GetCR(obj)
	if err != nil {
		log.V(1).Error("Unable to finalize CR: %s err: %v", util.NamespacedName(obj), err)
		return finalizeSkipped, err
	}
	// Re-check ownership on the RAW live CR before the status/configmap writes — the shard
	// label may have flipped since this work was enqueued. Must be checked pre-normalization:
	// templates (CHIT) merge their ObjectMeta into the CR and could inject/override the shard
	// label, making this guard disagree with the enqueue-time guards that see raw labels.
	if !ownsCR(raw) {
		log.V(1).Info("CR no longer matches this operator's watch scope, skip finalize: %s", util.NamespacedName(obj))
		return finalizeSkipped, nil
	}

	chi, keeperErr := w.buildCR(ctx, raw)
	// Capture the verdict of the normalize just performed by buildCR, BEFORE f runs.
	// f is not read-only: finalizeReconcileAndMarkCompleted passes one that calls
	// ReconcileComplete(), which overwrites Status unconditionally - so a check placed after it
	// could never observe an abort. The other caller (updateEndpoints) passes a nil f.
	//
	// A rejected spec must not have its users config rewritten. This function re-derives the CR
	// from the API server and re-normalizes it, so it can reach a verdict reconcileCR never saw
	// (a spec edit landing mid-reconcile, or an endpoint event on any pod readiness flip). Writing
	// here would publish config built from a spec the operator has refused - e.g. a user whose
	// credential source was rejected and who therefore fell through to
	// ClickHouse.Config.User.Default.Password.
	aborted := chi.EnsureStatus().GetStatus() == api.StatusAborted

	// The keeper can become unresolved between the main reconcile and this re-derive. Completing then would save
	// an ancestor with no keeper nodes. An endpoint update (nil f) completes nothing, so it does not abort.
	keeperAborted := !aborted && f != nil && w.abortForUnresolvedKeeper(chi, keeperErr)
	aborted = aborted || keeperAborted

	if aborted {
		// Skip f as well as the config map. finalizeReconcileAndMarkCompleted's f calls
		// ReconcileComplete() and advances the ancestor to the spec just refused - which would
		// publish status.status: Completed for a spec the operator rejected and leave the next
		// action plan diffing against a spec that was never applied. Only the abort is persisted.
		//
		// This does NOT keep the task id out of status.taskIDsCompleted: ReconcileAbortWithReason
		// pushes it itself (type_status.go), so a caller polling that list alone cannot tell an
		// abort from a success either way. status.status is the field that distinguishes them.
		w.a.V(1).M(chi).F().Info("CR normalize aborted - persist the abort, skip completion bookkeeping and users config map")
	} else if usersErr := w.reconcileConfigMapCommonUsers(ctx, chi); usersErr != nil {
		// f calls ReconcileComplete(). A credential that cannot be rendered must not
		// be reported as a completed reconcile, and the users ConfigMap is not written
		// when rendering returns first.
		w.a.V(1).M(chi).F().Error("users configuration was not published: %v", usersErr)
		switch {
		case errors.Is(usersErr, normalizer.ErrHotReloadCredentialRejected):
			chi.EnsureStatus().ReconcileAbortWithReason(api.StatusReasonHotReloadRejected, usersErr.Error())
		case errors.Is(usersErr, normalizer.ErrHotReloadSecretUnresolved):
			chi.EnsureStatus().ReconcileAbortWithReason(api.StatusReasonHotReloadSecretUnresolved, usersErr.Error())
		default:
			chi.EnsureStatus().ReconcileAbort()
		}
		aborted = true
		err = usersErr
	} else if f != nil {
		f(chi)
	}
	if aborted {
		// A refused spec is a finished verdict for its generation, as in the abort of the main reconcile.
		chi.EnsureStatus().SetObservedGeneration(chi.GetGeneration())
	}
	saveErr := w.c.updateCRObjectStatus(ctx, chi, updateStatusOpts)
	if keeperAborted {
		w.retryUnresolvedKeeper(chi, keeperErr, saveErr)
	}
	if err == nil {
		err = saveErr
	}

	if aborted {
		return finalizeAborted, err
	}
	return finalizeCompleted, err
}

func (w *worker) unwatchCHI(ctx context.Context, old, new *api.ClickHouseInstallation) error {
	observed := old
	if observed == nil {
		observed = new
	}
	cleanup := func() {
		w.c.deleteWatch(observed)
		metrics.CRUnregister(ctx, observed)
	}

	current, err := w.getHandoffCHI(ctx, new)
	if err != nil {
		if apiErrors.IsNotFound(err) && !util.IsContextDone(ctx) {
			cleanup()
			return nil
		}
		if util.IsContextDone(ctx) {
			return nil
		}
		return err
	}
	if ownsCR(current) || util.IsContextDone(ctx) {
		return nil
	}
	cleanup()
	return nil
}

func (w *worker) watchCHI(ctx context.Context, old, new *api.ClickHouseInstallation) error {
	current, err := w.getHandoffCHI(ctx, new)
	if err != nil {
		if apiErrors.IsNotFound(err) || util.IsContextDone(ctx) {
			return nil
		}
		return err
	}
	live := current.(*api.ClickHouseInstallation)
	if !ownsCR(live) || util.IsContextDone(ctx) {
		return nil
	}
	w.c.restoreWatch(live)
	if util.IsContextDone(ctx) {
		return nil
	}
	return w.updateCHI(ctx, old, live)
}

const (
	handoffReadRetryInitial = 100 * time.Millisecond
	handoffReadRetryMax     = 30 * time.Second
)

func (w *worker) getHandoffCHI(ctx context.Context, cr *api.ClickHouseInstallation) (api.ICustomResource, error) {
	backoff := handoffReadRetryInitial
	for {
		current, err := w.c.kube.CR().Get(ctx, cr.GetNamespace(), cr.GetName())
		if err == nil || apiErrors.IsNotFound(err) {
			return current, err
		}
		if !commonKube.IsTransientAPIError(err) {
			return nil, err
		}
		if util.IsContextDone(ctx) {
			return nil, ctx.Err()
		}
		log.V(1).Warning("unable to read CHI for watch handoff %s/%s, retrying in %s: %v", cr.GetNamespace(), cr.GetName(), backoff, err)
		if util.WaitContextDoneOrTimeout(ctx, backoff) {
			return nil, ctx.Err()
		}
		backoff *= 2
		if backoff > handoffReadRetryMax {
			backoff = handoffReadRetryMax
		}
	}
}

// updateCHI sync CHI which was already created earlier
func (w *worker) updateCHI(ctx context.Context, old, new *api.ClickHouseInstallation) error {
	if util.IsContextDone(ctx) {
		log.V(1).Info("Update CHI is aborted. CR: %s ", new.GetName())
		return nil
	}

	w.a.V(3).M(new).S().P()
	defer w.a.V(3).M(new).E().P()

	update := (old != nil) && (new != nil)

	if update && (old.GetResourceVersion() == new.GetResourceVersion()) {
		// No need to react
		w.a.V(3).M(new).F().Info("ResourceVersion did not change: %s", new.GetResourceVersion())
		return nil
	}

	w.a.V(1).M(new).S().P()
	defer w.a.V(1).M(new).E().P()

	if new != nil {
		n, err := w.c.kube.CR().Get(ctx, new.GetNamespace(), new.GetName())
		if err != nil {
			return err
		}
		new = n.(*api.ClickHouseInstallation)
	}

	// Shard label may have flipped while this command sat in the queue; a stale reconcile
	// would purge the gaining operator's objects. Checked before any write, including the
	// finalizer install below.
	if !ownsCR(new) {
		w.a.V(1).M(new).F().Info("CHI no longer matches this operator's watch scope (shard label flipped?), skip reconcile: %s/%s", new.Namespace, new.Name)
		return nil
	}

	if w.ensureFinalizer(context.Background(), new) {
		w.a.M(new).F().Info("finalizer installed, let's restart reconcile cycle. CHI: %s/%s", new.Namespace, new.Name)
		w.a.M(new).F().Info("---------------------------------------------------------------------")
		return nil
	} else {
		w.a.M(new).F().Info("finalizer in place, proceed to reconcile cycle. CHI: %s/%s", new.Namespace, new.Name)
	}

	if util.IsContextDone(ctx) {
		log.V(1).Info("Reconcile is aborted")
		return nil
	}

	metrics.CRRegister(ctx, new)

	if w.deleteCHI(ctx, old, new) {
		// CHI is being deleted
		w.c.dropKeeperWait(new)
		metrics.CRUnregister(ctx, new)
		return nil
	}

	if util.IsContextDone(ctx) {
		log.V(1).Info("Reconcile is aborted")
		return nil
	}

	return w.reconcileCR(ctx, old, new)
}

func (w *worker) markReconcileStart(ctx context.Context, cr *api.ClickHouseInstallation) {
	if util.IsContextDone(ctx) {
		log.V(1).Info("Reconcile is aborted. cr: %s ", cr.GetName())
		return
	}

	// Write desired normalized CHI with initialized .Status, so it would be possible to monitor progress
	cr.EnsureStatus().ReconcileStart(cr.EnsureRuntime().ActionPlan)
	_ = w.c.updateCRObjectStatus(ctx, cr, types.UpdateStatusOptions{
		CopyStatusOptions: types.CopyStatusOptions{
			CopyStatusFieldGroup: types.CopyStatusFieldGroup{
				FieldGroupMain: true,
			},
		},
	})

	w.a.V(1).
		WithEvent(cr, a.EventActionReconcile, a.EventReasonReconcileStarted).
		WithAction(cr).
		WithActions(cr).
		M(cr).F().
		Info("reconcile started, task id: %s", cr.GetSpecT().GetTaskID())
	w.a.V(2).M(cr).F().Info("action plan\n%s\n", cr.EnsureRuntime().ActionPlan.String())
}

func (w *worker) finalizeReconcileAndMarkCompleted(ctx context.Context, _cr *api.ClickHouseInstallation) bool {
	if util.IsContextDone(ctx) {
		log.V(1).Info("Reconcile is aborted. cr: %s ", _cr.GetName())
		return false
	}

	w.a.V(1).M(_cr).F().S().Info("finalize reconcile")

	// Update CR object
	keeperNodesPublished := true
	outcome, err := w.finalizeCR(
		ctx,
		_cr,
		types.UpdateStatusOptions{
			CopyStatusOptions: types.CopyStatusOptions{
				CopyStatusFieldGroup: types.CopyStatusFieldGroup{
					FieldGroupWholeStatus: true,
				},
			},
		},
		func(c *api.ClickHouseInstallation) {
			keeperNodesPublished = sameKeeperNodes(_cr, c)
			c.SetAncestor(completedAncestor(_cr, c))
			c.SetTarget(nil)
			c.EnsureStatus().ReconcileComplete()
			// c is re-read from the cluster and may carry a newer generation than the one rolled out.
			c.EnsureStatus().SetObservedGeneration(_cr.GetGeneration())
		},
	)
	if err != nil {
		w.a.V(1).M(_cr).F().Error("unable to finalize reconcile: %v", err)
		return false
	}

	switch outcome {
	case finalizeSkipped:
		return false
	case finalizeAborted:
		// finalizeCR's own re-normalize refused the spec, so it persisted Aborted and skipped the
		// completion bookkeeping. Announcing success here would contradict the status just written
		// and hand dashboards a ReconcileCompleted event for a spec the operator rejected.
		w.a.V(1).
			WithEvent(_cr, a.EventActionReconcile, a.EventReasonReconcileFailed).
			WithAction(_cr).
			M(_cr).F().
			Warning("reconcile not marked completed - spec refused on finalize, task id: %s", _cr.GetSpecT().GetTaskID())
		metrics.CRReconcilesAborted(ctx, _cr)
		return false
	}

	if !keeperNodesPublished {
		// More keeper hosts have appeared since the host configs were written. The ancestor has them already, so a
		// comparison with it finds nothing to do
		w.scheduleKeeperRetry(_cr, true)
	}

	w.a.V(1).
		WithEvent(_cr, a.EventActionReconcile, a.EventReasonReconcileCompleted).
		WithAction(_cr).
		WithActions(_cr).
		M(_cr).F().
		Info("reconcile completed successfully, task id: %s", _cr.GetSpecT().GetTaskID())
	return true
}

// completedAncestor returns the spec to record as completed. reread is the CR finalizeCR re-read from the
// cluster. When the spec moved on while the reconcile ran, its target is the newer spec, which was never
// rolled out: as the ancestor it would leave the reconcile of that spec with nothing to do.
func completedAncestor(reconciled, reread *api.ClickHouseInstallation) *api.ClickHouseInstallation {
	if reconciled.GetGeneration() != reread.GetGeneration() {
		return reconciled.GetTarget()
	}
	return reread.GetTarget()
}

func (w *worker) markReconcileCompletedUnsuccessfully(ctx context.Context, cr *api.ClickHouseInstallation, err error) {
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

func (w *worker) setHostStatusesPreliminary(ctx context.Context, cr *api.ClickHouseInstallation) {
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

	markHostsExistedBeforeReconcile(cr)
	w.logHosts(cr)
}

// markHostsExistedBeforeReconcile records which hosts existed when this reconcile
// started. Statuses are rewritten while hosts are reconciled, some of them
// concurrently, so the schemer reads this snapshot instead when it picks peers to copy
// the schema from.
func markHostsExistedBeforeReconcile(cr *api.ClickHouseInstallation) {
	cr.WalkHosts(func(host *api.Host) error {
		host.SetExistedBeforeReconcile(!host.GetReconcileAttributes().GetStatus().Is(types.ObjectStatusRequested))
		return nil
	})
}

// Log hosts statuses
func (w *worker) logHosts(cr api.ICustomResource) {
	cr.WalkHosts(func(host *api.Host) error {
		w.a.M(host).Info("Host status: %s. Host: %s", host.GetReconcileAttributes().GetStatus(), host.Runtime.Address.CompactString())
		return nil
	})
}

func (w *worker) createTemplatedCR(_cr *api.ClickHouseInstallation, _opts ...*commonNormalizer.Options[api.ClickHouseInstallation]) *api.ClickHouseInstallation {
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

func (w *worker) createTemplated(c *api.ClickHouseInstallation, _opts ...*commonNormalizer.Options[api.ClickHouseInstallation]) *api.ClickHouseInstallation {
	opts := commonNormalizer.NewOptions[api.ClickHouseInstallation]()
	if len(_opts) > 0 {
		opts = _opts[0]
	}
	cr, _ := w.normalizer.CreateTemplated(c, opts)
	return cr
}
