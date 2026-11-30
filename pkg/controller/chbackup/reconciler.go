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

// Package chbackup contains the backup, schedule, restore and recovery controllers.
package chbackup

import (
	"context"
	"fmt"
	"slices"

	core "k8s.io/api/core/v1"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	apiMachinery "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	log "github.com/altinity/clickhouse-operator/pkg/announcer"
	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/chop"
	"github.com/altinity/clickhouse-operator/pkg/controller/chbackup/metrics"
	"github.com/altinity/clickhouse-operator/pkg/controller/chk/kube"
	a "github.com/altinity/clickhouse-operator/pkg/controller/common/announcer"
	"github.com/altinity/clickhouse-operator/pkg/interfaces"
	model "github.com/altinity/clickhouse-operator/pkg/model/chbackup"
	"github.com/altinity/clickhouse-operator/pkg/util"
)

// reconciler holds what every backup controller needs. controller-runtime shares one controller
// across all of its reconcile goroutines, so these fields are set once, at construction, and
// never reassigned by a reconcile.
type reconciler struct {
	client.Client
	// apiReader reads past the cache where an absence decides what happens next.
	apiReader client.Reader
	scheme    *apiMachinery.Scheme
	// cr reads an installation together with the normalized state its last reconcile completed.
	cr     interfaces.IKubeCR
	events *a.EventEmitter
	kind   string
	// clock tells the time scheduled times and starting deadlines are compared with.
	clock clock.PassiveClock
}

// announcements are the events and metrics of a status transition. They are emitted only after
// the status write that makes the transition has succeeded: a write lost to a conflict is redone
// by the next reconcile, which would otherwise announce the same transition twice.
type announcements []func()

func newReconciler(
	c client.Client,
	apiReader client.Reader,
	scheme *apiMachinery.Scheme,
	cr interfaces.IKubeCR,
	kind string,
) *reconciler {
	return &reconciler{
		Client:    c,
		apiReader: apiReader,
		scheme:    scheme,
		cr:        cr,
		events:    a.NewEventEmitter(kube.NewEvent(c), kind, eventGenerateName, componentName),
		kind:      kind,
		clock:     clock.RealClock{},
	}
}

// skip reports whether a reconcile request has to be dropped. The predicates on every watch
// already filter unwatched namespaces; this also covers requests a predicate never saw.
func (r *reconciler) skip(ctx context.Context, namespace string) bool {
	if util.IsContextDone(ctx) {
		log.V(2).Info("task is done")
		return true
	}
	if !chop.Config().IsNamespaceWatched(namespace) {
		log.V(2).Info("skip reconcile, namespace '%s' is not watched", namespace)
		return true
	}
	return false
}

// warning returns an announcement that logs and emits a warning event on obj.
func (r *reconciler) warning(obj meta.Object, action, reason, format string, args ...any) func() {
	return func() {
		message := fmt.Sprintf(format, args...)
		log.V(1).M(r.meta(obj)).Warning(message)
		r.events.EventWarning(obj, action, reason, message)
	}
}

// meta names obj in log lines, which have no notion of the backup kinds.
func (r *reconciler) meta(obj meta.Object) string {
	return fmt.Sprintf("%s:%s/%s", r.kind, obj.GetNamespace(), obj.GetName())
}

// commitStatus writes the status of obj when it changed, then emits the announcements of the
// transition. The write carries the resourceVersion obj was read with, so it fails rather than
// overwrite a status written meanwhile; the transition is then recomputed on fresh state.
func (r *reconciler) commitStatus(
	ctx context.Context,
	obj client.Object,
	changed bool,
	result ctrl.Result,
	out announcements,
) (ctrl.Result, error) {
	if !changed {
		return result, nil
	}
	if err := r.Status().Update(ctx, obj); err != nil {
		if apiErrors.IsConflict(err) {
			log.V(1).M(r.meta(obj)).F().Info("status changed concurrently, reconcile again")
			return ctrl.Result{Requeue: true}, nil
		}
		return ctrl.Result{}, err
	}
	out.emit()
	return result, nil
}

// ignoreConflict requeues on a write that lost to a concurrent change, which the next reconcile redoes on fresh state.
func ignoreConflict(err error) (ctrl.Result, error) {
	if apiErrors.IsConflict(err) {
		return ctrl.Result{Requeue: true}, nil
	}
	return ctrl.Result{}, err
}

func (out announcements) emit() {
	for _, f := range out {
		f()
	}
}

func (r *reconciler) announcePhase(obj meta.Object, previous, phase api.OperationPhase, conditions []meta.Condition, out *announcements) {
	if (previous == phase) || (phase == "") {
		return
	}
	cause, message := "", ""
	types := []string{api.BackupConditionStarted, api.BackupConditionValidated}
	if phase.IsTerminal() {
		types = []string{api.BackupConditionReady}
	}
	for _, conditionType := range types {
		if condition := apiMeta.FindStatusCondition(conditions, conditionType); condition != nil {
			cause, message = condition.Reason, condition.Message
			break
		}
	}
	from := string(previous)
	if from == "" {
		from = "New"
	}
	reason := phaseEventPrefix(r.kind) + string(phase)
	if failedPhase(phase) {
		out.add(r.warning(obj, a.EventActionReconcile, reason, "%s %s: %s -> %s (%s): %s", r.kind, obj.GetName(), from, phase, cause, message))
		return
	}
	out.add(r.info(obj, a.EventActionReconcile, reason, "%s %s: %s -> %s (%s): %s", r.kind, obj.GetName(), from, phase, cause, message))
}

func phaseEventPrefix(kind string) string {
	if kind == api.ClickHouseRestoreCRDResourceKind {
		return "Restore"
	}
	return "Backup"
}

func (out *announcements) add(f func()) {
	*out = append(*out, f)
}

// info returns an announcement that logs and emits an informational event on obj.
func (r *reconciler) info(obj meta.Object, action, reason, format string, args ...any) func() {
	return func() {
		message := fmt.Sprintf(format, args...)
		log.V(1).M(r.meta(obj)).Info(message)
		r.events.EventInfo(obj, action, reason, message)
	}
}

// The cache can lag behind a new object, and a false "not found" would create a duplicate.
func (r *reconciler) getConfirmed(ctx context.Context, key client.ObjectKey, obj client.Object) error {
	err := r.Get(ctx, key, obj)
	if apiErrors.IsNotFound(err) {
		err = r.apiReader.Get(ctx, key, obj)
	}
	return err
}

func setCondition(
	conditions *[]meta.Condition,
	generation int64,
	conditionType string,
	status meta.ConditionStatus,
	reason string,
	message string,
) {
	apiMeta.SetStatusCondition(conditions, meta.Condition{
		Type:               conditionType,
		Status:             status,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: generation,
	})
}

// settingResolver reads Secrets and ConfigMaps from the API server, because the cache does not hold them.
func (r *reconciler) settingResolver(ctx context.Context, namespace string) model.SettingResolver {
	type source struct {
		kind, name string
	}
	read := map[source]map[string]string{}
	data := func(kind, name string) (map[string]string, error) {
		key := source{kind, name}
		if values, found := read[key]; found {
			return values, nil
		}
		values := map[string]string{}
		switch kind {
		case "Secret":
			secret := &core.Secret{}
			err := r.apiReader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, secret)
			if client.IgnoreNotFound(err) != nil {
				return nil, err
			}
			for k, v := range secret.Data {
				values[k] = string(v)
			}
		default:
			configMap := &core.ConfigMap{}
			err := r.apiReader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, configMap)
			if client.IgnoreNotFound(err) != nil {
				return nil, err
			}
			values = configMap.Data
		}
		read[key] = values
		return values, nil
	}
	return func(env core.EnvVar) (string, bool, error) {
		if env.ValueFrom == nil {
			return env.Value, true, nil
		}
		var (
			values map[string]string
			key    string
			err    error
		)
		switch {
		case env.ValueFrom.SecretKeyRef != nil:
			ref := env.ValueFrom.SecretKeyRef
			values, err = data("Secret", ref.Name)
			key = ref.Key
		case env.ValueFrom.ConfigMapKeyRef != nil:
			ref := env.ValueFrom.ConfigMapKeyRef
			values, err = data("ConfigMap", ref.Name)
			key = ref.Key
		default:
			return "", false, nil
		}
		if err != nil {
			return "", false, err
		}
		value, found := values[key]
		return value, found, nil
	}
}

// The last-outcome gauges live in the operator's memory only. Every reconcile sets them again from
// the status it reads, and an operator restart reconciles every resource, which brings them back, but
// for the clusters that left their installation, or turned their backup off, meanwhile. A controller that
// resolves the clusters of an installation drops the series of those that no longer back up, and one
// that finds the installation gone drops them all. A cluster that turns backup on without a
// storage keeps its series: it backs up no more while it lacks one, which the age of its last backup
// shows. They are variables so that tests can see what is set.
var (
	reportSuccess  = metrics.BackupSucceededAt
	reportFailure  = metrics.BackupFailedAt
	retainClusters = metrics.RetainClusters
)

func reportBackupOutcome(chb *api.ClickHouseBackup, reported func(cluster string) bool) {
	for _, cluster := range chb.Status.Clusters {
		switch {
		case !reported(cluster.Name):
		case cluster.CompletionTime == nil:
		case cluster.Phase == api.OperationPhaseCompleted:
			reportSuccess(chb.GetNamespace(), chb.TargetInstallation(), cluster.Name, cluster.CompletionTime.Time)
		case failedPhase(cluster.Phase):
			reportFailure(chb.GetNamespace(), chb.TargetInstallation(), cluster.Name, cluster.CompletionTime.Time)
		}
	}
}

// reportFinishedBackup sets the last-outcome gauges of the clusters of an installation from the status of
// one of its finished backups, which is read again only after an operator restart, or a resync. By then
// a cluster may have left the installation, or the installation may be gone: the gauges are set of the
// clusters it backs up as its last completed reconcile left it alone, and the series of the others go.
// Nothing is set for an installation that never completed a reconcile, nor for a backup refused before it named
// one, such as one whose schedule was never found.
//
// The installation is read past the cache for every finished backup reconciled, at an operator start and a
// resync above all. Its clusters are not kept by its resourceVersion: the state of its last completed
// reconcile lives in a ConfigMap, whose write is not bound to a change of that version.
func (r *reconciler) reportFinishedBackup(ctx context.Context, chb *api.ClickHouseBackup) error {
	namespace, chiName := chb.GetNamespace(), chb.TargetInstallation()
	if chiName == "" {
		return nil
	}
	chi, err := r.getInstallation(ctx, namespace, chiName)
	if (err != nil) || (chi.GetAncestorT() == nil) {
		return err
	}
	requested := model.BackupRequestedClusters(chi.GetAncestorT())
	retainClusters(namespace, chiName, requested)
	reportBackupOutcome(chb, func(cluster string) bool {
		return slices.Contains(requested, cluster)
	})
	return nil
}

// retainRequestedClusters drops the last-outcome series of the clusters of an installation, as its last completed
// reconcile left them, that no longer turn backup on.
func retainRequestedClusters(chi *api.ClickHouseInstallation) {
	retainClusters(chi.GetNamespace(), chi.GetName(), model.BackupRequestedClusters(chi.GetAncestorT()))
}

// reportScheduleOutcome sets the last-outcome gauges of the clusters of an installation from the
// status of one of its schedules. A cluster the schedule no longer runs on, whose entry stays for the
// hosts retention left unpruned, is left out: its series went when it left.
func reportScheduleOutcome(chbs *api.ClickHouseBackupSchedule) {
	for _, cluster := range chbs.Status.Clusters {
		if (len(cluster.RetentionHosts) == 0) && (len(cluster.UnprunedHosts) > 0) {
			continue
		}
		if succeeded := cluster.LastSuccessfulTime; succeeded != nil {
			reportSuccess(chbs.GetNamespace(), chbs.Spec.ClickHouseInstallation, cluster.Name, succeeded.Time)
		}
		if failed := cluster.LastFailureTime; failed != nil {
			reportFailure(chbs.GetNamespace(), chbs.Spec.ClickHouseInstallation, cluster.Name, failed.Time)
		}
	}
}
