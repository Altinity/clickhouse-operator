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

package chbackup

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubeTypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

	log "github.com/altinity/clickhouse-operator/pkg/announcer"
	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	a "github.com/altinity/clickhouse-operator/pkg/controller/common/announcer"
	model "github.com/altinity/clickhouse-operator/pkg/model/chbackup"
)

type runKey struct {
	kind      string
	namespace string
	name      string
	uid       kubeTypes.UID
	cluster   string
	operation api.BackupRunOperation
}

type run struct {
	chi         string
	orch        *orchestrator
	done        chan struct{}
	cancel      context.CancelFunc
	outcome     runOutcome
	interrupted bool
}

// Around a leadership change, controllers can reconcile before or after the registry runs, so the reconcile is retried.
var errRunsNotStarted = errors.New("the backup runs of this operator are not started: it does not lead the backup controllers (yet)")

// A run outlives its reconcile. After a restart or a lost lease, a reconcile resumes it from the status.
type runRegistry struct {
	mu   sync.Mutex
	runs map[runKey]*run
	// ctx is nil before the first term. No run starts after it is done.
	ctx           context.Context
	notify        map[string]chan event.GenericEvent
	newClickHouse func(spec *model.RunSpec) (clickHouse, error)
	clock         clock.WithTicker
	poll          time.Duration
}

var runs = newRunRegistry()

// Start first waits for the runs of the previous term to end, and drops the interrupted ones.
func (r *runRegistry) Start(ctx context.Context) error {
	r.mu.Lock()
	var pending []*run
	for _, run := range r.runs {
		pending = append(pending, run)
	}
	r.mu.Unlock()
	for _, run := range pending {
		select {
		case <-run.done:
		case <-ctx.Done():
			return nil
		}
	}
	r.mu.Lock()
	for key, run := range r.runs {
		if run.ended() && run.interrupted {
			delete(r.runs, key)
		}
	}
	r.ctx = ctx
	r.mu.Unlock()
	<-ctx.Done()
	return nil
}

func (r *run) ended() bool {
	select {
	case <-r.done:
		return true
	default:
		return false
	}
}

func (r *runRegistry) NeedLeaderElection() bool {
	return true
}

func Runs() *runRegistry {
	return runs
}

func (r *run) finished() (runOutcome, bool) {
	select {
	case <-r.done:
		return r.outcome, !r.interrupted
	default:
		return runOutcome{}, false
	}
}

func (r *runRegistry) get(key runKey) *run {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.runs[key]
}

func (r *runRegistry) stopOwner(kind string, uid kubeTypes.UID) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	running := false
	for key, run := range r.runs {
		if (key.kind != kind) || (key.uid != uid) || (key.operation == api.BackupRunOperationDelete) {
			continue
		}
		run.cancel()
		running = running || !run.ended()
	}
	return running
}

func (r *runRegistry) forgetOwner(kind string, uid kubeTypes.UID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for key, run := range r.runs {
		if (key.kind == kind) && (key.uid == uid) && run.ended() {
			delete(r.runs, key)
		}
	}
}

func (r *run) snapshot() *api.BackupRunStatus {
	r.orch.mu.Lock()
	defer r.orch.mu.Unlock()
	return r.orch.status.DeepCopy()
}

func (r *runRegistry) forget(key runKey) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if run := r.runs[key]; (run != nil) && run.ended() {
		delete(r.runs, key)
	}
}

func (r *runRegistry) start(
	key runKey,
	chiName string,
	owner client.Object,
	spec *model.RunSpec,
	resume *api.BackupRunStatus,
	startedAt time.Time,
	elapsed time.Duration,
	post func(obj client.Object, eventType, reason, message string),
) (*run, error) {
	r.mu.Lock()
	if existing := r.runs[key]; existing != nil {
		r.mu.Unlock()
		return existing, nil
	}
	ctx := r.ctx
	r.mu.Unlock()
	if (ctx == nil) || (ctx.Err() != nil) {
		return nil, errRunsNotStarted
	}

	ch, err := r.newClickHouse(spec)
	if err != nil {
		return nil, err
	}
	status := resume.DeepCopy()
	if status == nil {
		status = &api.BackupRunStatus{Operation: spec.Operation}
	}
	object := owner.DeepCopyObject().(client.Object)
	notify := r.Notifications(key.kind)
	runCtx, cancel := context.WithCancel(ctx)
	run := &run{chi: chiName, done: make(chan struct{}), cancel: cancel}
	run.orch = &orchestrator{
		spec:   spec,
		ch:     ch,
		mu:     &sync.Mutex{},
		status: status,
		event: func(eventType, reason, message string) {
			if post != nil {
				post(object, eventType, reason, message)
			}
		},
		changed: func() {
			select {
			case notify <- event.GenericEvent{Object: object}:
			default:
			}
		},
		log:       log.V(1).M(key.String()),
		clock:     r.clock,
		poll:      r.poll,
		startedAt: startedAt,
		resumed:   resume != nil,
		elapsed:   elapsed,
	}

	r.mu.Lock()
	r.runs[key] = run
	r.mu.Unlock()
	go func() {
		// Deferred in reverse order: cancel, close done, then notify, so the next reconcile sees the run as ended.
		defer run.orch.changed()
		defer close(run.done)
		defer cancel()
		run.outcome = run.orch.run(runCtx)
		run.interrupted = ctx.Err() != nil
	}()
	return run, nil
}

func (r *runRegistry) Notifications(kind string) chan event.GenericEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.notify[kind] == nil {
		r.notify[kind] = make(chan event.GenericEvent, 1024)
	}
	return r.notify[kind]
}

func (k runKey) String() string {
	return fmt.Sprintf("%s:%s/%s cluster %s %s", k.kind, k.namespace, k.name, k.cluster, k.operation)
}

// busy reports whether a run of another owner on the cluster of the given key, of the installation given, is going.
func (r *runRegistry) busy(chiName string, except runKey) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for key, run := range r.runs {
		own := (key.kind == except.kind) && (key.uid == except.uid)
		if own || (key.namespace != except.namespace) || (run.chi != chiName) || (key.cluster != except.cluster) {
			continue
		}
		if !run.ended() {
			return true
		}
	}
	return false
}

func newRunRegistry() *runRegistry {
	return &runRegistry{
		runs:          map[runKey]*run{},
		notify:        map[string]chan event.GenericEvent{},
		newClickHouse: func(spec *model.RunSpec) (clickHouse, error) { return newClickHouseSQL(spec.Endpoint) },
		clock:         clock.RealClock{},
		poll:          pollInterval,
	}
}

// A gate that reads the clusters of another installation names their locks in sources, so the start also runs under them.
type startGate struct {
	sources []string
	check   func(context.Context) (*pending, error)
}

var operationLocks = newKeyedLocks()

type keyedLocks struct {
	mu    sync.Mutex
	locks map[string]*keyedLock
}

type keyedLock struct {
	sync.Mutex
	users int
}

func newKeyedLocks() *keyedLocks {
	return &keyedLocks{locks: make(map[string]*keyedLock)}
}

func runKeyOf(owner client.Object, kind, cluster string, operation api.BackupRunOperation) runKey {
	return runKey{kind: kind, namespace: owner.GetNamespace(), name: owner.GetName(), uid: owner.GetUID(), cluster: cluster,
		operation: operation}
}

func noClickHouseAccess() *pending {
	return &pending{
		reason: api.BackupReasonNoClickHouseAccess,
		message: "the operator drives clickhouse-backup through SQL with the ClickHouse credentials of its configuration, " +
			"clickhouse.access, which sets none: set clickhouse.access.username and password, or clickhouse.access.secret",
		requeue: targetRequeueInterval,
	}
}

func (r *reconciler) resumeRun(
	owner client.Object,
	chiName string,
	key runKey,
	cluster *api.OperationClusterStatus,
	spec func() (*model.RunSpec, error),
) (*run, error) {
	if existing := runs.get(key); existing != nil {
		return existing, nil
	}
	runSpec, err := spec()
	if err != nil {
		return nil, err
	}
	startedAt := r.clock.Now()
	if cluster.StartTime != nil {
		startedAt = cluster.StartTime.Time
	}
	log.V(1).M(r.meta(owner)).F().Info("resuming %s of cluster %s at step %q", key.operation, key.cluster, cluster.Run.Step)
	return runs.start(key, chiName, owner, runSpec, cluster.Run, startedAt, r.clock.Since(startedAt), r.postRunEvent)
}

func (r *reconciler) postRunEvent(obj client.Object, eventType, reason, message string) {
	if eventType == core.EventTypeWarning {
		r.events.EventWarning(obj, a.EventActionReconcile, reason, message)
		return
	}
	r.events.EventInfo(obj, a.EventActionReconcile, reason, message)
}

// unfinished reports whether a run of the kind on the cluster is still going. An interrupted run counts as unfinished.
func (r *runRegistry) unfinished(kind, namespace, chiName, cluster string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for key, run := range r.runs {
		if (key.kind != kind) || (key.namespace != namespace) || (key.cluster != cluster) || (run.chi != chiName) {
			continue
		}
		if _, done := run.finished(); !done {
			return true
		}
	}
	return false
}

func observeOn(cluster *api.OperationClusterStatus, run *run) (runOutcome, bool) {
	cluster.Run = run.snapshot()
	if hosts := cluster.Run.Hosts; len(hosts) > 0 {
		cluster.Hosts = nil
		for _, host := range hosts {
			cluster.Hosts = append(cluster.Hosts, host.Host)
		}
	}
	return run.finished()
}

func outcomeReason(outcome runOutcome, operation api.BackupRunOperation) string {
	switch {
	case outcome.deadline:
		return api.BackupReasonDeadlineExceeded
	case outcome.unchanged && (operation == api.BackupRunOperationRestore):
		return api.BackupReasonFailedUnchanged
	}
	return api.BackupReasonFailed
}

// Operations on one cluster must never overlap: a restore drops what a backup reads, and both use the same sidecars.
func (r *reconciler) startRun(
	ctx context.Context,
	owner client.Object,
	chiName string,
	key runKey,
	gate *startGate,
	spec func() (*model.RunSpec, error),
) (*run, *pending, error) {
	unlock := lockKeys(append([]string{lockKey(key.namespace, chiName, key.cluster)}, gate.lockedSources()...)...)
	defer unlock()

	if gate != nil {
		if blocked, err := gate.check(ctx); (err != nil) || (blocked != nil) {
			return nil, blocked, err
		}
	}
	busy, err := r.operationInProgress(ctx, chiName, key)
	if err != nil {
		return nil, nil, err
	}
	if busy {
		return nil, &pending{
			reason:  api.BackupReasonOperationInProgress,
			message: operationInProgressMessage(chiName, key.cluster),
			requeue: pendingRequeueInterval,
		}, nil
	}
	runSpec, err := spec()
	if err != nil {
		return nil, nil, err
	}
	started, err := runs.start(key, chiName, owner, runSpec, nil, r.clock.Now(), 0, r.postRunEvent)
	if errors.Is(err, errNoClickHouseAccess) {
		return nil, noClickHouseAccess(), nil
	}
	return started, nil, err
}

// lockKeys locks each key once in sorted order, so callers with overlapping keys cannot deadlock.
func lockKeys(keys ...string) func() {
	keys = slices.Clone(keys)
	slices.Sort(keys)
	keys = slices.Compact(keys)
	unlocks := make([]func(), 0, len(keys))
	for _, key := range keys {
		unlocks = append(unlocks, operationLocks.lock(key))
	}
	return func() {
		for i := len(unlocks) - 1; i >= 0; i-- {
			unlocks[i]()
		}
	}
}

func (k *keyedLocks) lock(key string) func() {
	k.mu.Lock()
	l, ok := k.locks[key]
	if !ok {
		l = &keyedLock{}
		k.locks[key] = l
	}
	l.users++
	k.mu.Unlock()

	l.Lock()
	return func() {
		l.Unlock()
		k.mu.Lock()
		defer k.mu.Unlock()
		l.users--
		if l.users == 0 {
			delete(k.locks, key)
		}
	}
}

// lockKey names the operation lock of a cluster of an installation. The "/" that separates the installation from the
// cluster is in no namespace, installation or cluster name.
func lockKey(namespace, chiName, cluster string) string {
	return kubeTypes.NamespacedName{Namespace: namespace, Name: chiName}.String() + "/" + cluster
}

func (g *startGate) lockedSources() []string {
	if g == nil {
		return nil
	}
	return g.sources
}

// operationInProgress reports whether an operation of another owner runs on the cluster of the key, of the installation
// given, in the namespace of the key.
func (r *reconciler) operationInProgress(ctx context.Context, chiName string, except runKey) (bool, error) {
	namespace, cluster := except.namespace, except.cluster
	if runs.busy(chiName, except) {
		return true, nil
	}
	owned := func(obj client.Object, kind string) bool {
		return (except.kind == kind) && (except.uid == obj.GetUID())
	}
	running := func(statuses []api.OperationClusterStatus) bool {
		return slices.ContainsFunc(statuses, func(status api.OperationClusterStatus) bool {
			return (status.Name == cluster) && (status.Run != nil) && (status.Phase == api.OperationPhaseRunning)
		})
	}
	backups := &api.ClickHouseBackupList{}
	if err := r.apiReader.List(ctx, backups, client.InNamespace(namespace)); err != nil {
		return false, err
	}
	for i := range backups.Items {
		chb := &backups.Items[i]
		if (chb.TargetInstallation() == chiName) && !owned(chb, api.ClickHouseBackupCRDResourceKind) && running(chb.Status.Clusters) {
			return true, nil
		}
	}
	restores := &api.ClickHouseRestoreList{}
	if err := r.apiReader.List(ctx, restores, client.InNamespace(namespace)); err != nil {
		return false, err
	}
	for i := range restores.Items {
		chr := &restores.Items[i]
		if (chr.Spec.ClickHouseInstallation == chiName) && !owned(chr, api.ClickHouseRestoreCRDResourceKind) && running(chr.Status.Clusters) {
			return true, nil
		}
	}
	schedules := &api.ClickHouseBackupScheduleList{}
	if err := r.apiReader.List(ctx, schedules, client.InNamespace(namespace)); err != nil {
		return false, err
	}
	for i := range schedules.Items {
		chbs := &schedules.Items[i]
		if (chbs.Spec.ClickHouseInstallation != chiName) || owned(chbs, api.ClickHouseBackupScheduleCRDResourceKind) {
			continue
		}
		for _, active := range chbs.Status.Active {
			if (active.Name == cluster) && (active.Run != nil) && !active.Phase.IsTerminal() {
				return true, nil
			}
		}
	}
	return false, nil
}

func startOn(cluster *api.OperationClusterStatus, run *run, hosts []string, configSecret string, now time.Time) {
	cluster.Phase = api.OperationPhaseRunning
	cluster.Hosts = hosts
	cluster.ConfigSecret = configSecret
	if cluster.StartTime == nil {
		cluster.StartTime = &meta.Time{Time: now}
	}
	cluster.Reason = api.BackupReasonStarted
	cluster.Message = "started"
	cluster.Run = run.snapshot()
}

func (r *reconciler) scheduledRunActive(ctx context.Context, namespace, chiName, cluster string) (bool, error) {
	if runs.unfinished(api.ClickHouseBackupScheduleCRDResourceKind, namespace, chiName, cluster) {
		return true, nil
	}
	schedules := &api.ClickHouseBackupScheduleList{}
	if err := r.apiReader.List(ctx, schedules, client.InNamespace(namespace)); err != nil {
		return false, err
	}
	for i := range schedules.Items {
		if schedules.Items[i].Spec.ClickHouseInstallation != chiName {
			continue
		}
		for _, active := range schedules.Items[i].Status.Active {
			if (active.Name == cluster) && !active.Phase.IsTerminal() {
				return true, nil
			}
		}
	}
	return false, nil
}
