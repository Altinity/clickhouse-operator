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
	"fmt"
	"strings"

	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"

	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
)

// operation is the status of a backup or a restore, which runs on every cluster it targets, with the generation its
// conditions observe.
type operation struct {
	*api.OperationStatus
	generation int64
}

// operationOutcome is what the clusters of an operation add up to.
type operationOutcome struct {
	// finished tells that the operation finished on every cluster
	finished  bool
	completed []*api.OperationClusterStatus
	failed    []*api.OperationClusterStatus
}

func (o operation) setCondition(conditionType string, status meta.ConditionStatus, reason, message string) {
	setCondition(&o.Conditions, o.generation, conditionType, status, reason, message)
}

// validated reports whether the operation was validated, which resolved the clusters it targets.
func (o operation) validated() bool {
	return len(o.Clusters) > 0
}

// pin records the clusters the operation targets once its spec and target passed validation. They
// stay what they are: a cluster added to the installation later is not targeted, and one that leaves
// it fails the operation on that cluster.
func (o operation) pin(clusters []string) {
	for _, name := range clusters {
		o.Clusters = append(o.Clusters, api.OperationClusterStatus{Name: name, Phase: api.OperationPhasePending})
	}
	o.Phase = api.OperationPhasePending
	o.setCondition(api.BackupConditionValidated, meta.ConditionTrue, api.BackupReasonValidated, messageValidated)
}

// wait records why the operation cannot be validated yet.
func (o operation) wait(conditionType, reason, message string) {
	o.Phase = api.OperationPhasePending
	o.setCondition(conditionType, meta.ConditionFalse, reason, message)
}

// refuse records the operation as failed for good before it targets any cluster, as its target
// cannot ever run it.
func (o operation) refuse(reason, message string) {
	o.setCondition(api.BackupConditionValidated, meta.ConditionFalse, reason, message)
	o.Phase = failurePhaseOf(reason)
	o.finish(meta.Now())
	o.setCondition(api.BackupConditionReady, meta.ConditionFalse, reason, message)
}

// succeeded reports whether the operation finished successfully on every cluster.
func (out operationOutcome) succeeded() bool {
	return out.finished && (len(out.failed) == 0)
}

// concludeRun adds up the clusters of the operation and, once it finished on every one of them, records its Ready
// condition and its phase: a failure tells the clusters it failed on, and a success what completion tells of the
// clusters it completed on. It reports whether the operation finished, and the message of a failure on some of its
// clusters after it completed on others, empty otherwise.
func (o operation) concludeRun(completion func(completed []*api.OperationClusterStatus) (string, string)) (bool, string) {
	outcome := o.aggregate()
	switch {
	case !outcome.finished:
		return false, ""
	case !outcome.succeeded():
		reason, message := failureOf(outcome)
		o.setCondition(api.BackupConditionReady, meta.ConditionFalse, reason, message)
		if reason == api.BackupReasonPartiallyCompleted {
			return true, message
		}
		return true, ""
	}
	reason, message := completion(outcome.completed)
	o.setCondition(api.BackupConditionReady, meta.ConditionTrue, reason, message)
	o.Phase = api.OperationPhaseCompleted
	return true, ""
}

// aggregate adds up the clusters of the operation. concludeRun sets the Ready condition, and the phase of a success.
func (o operation) aggregate() operationOutcome {
	var out operationOutcome
	if !o.validated() {
		return out
	}
	out.finished = true
	started := false
	var waiting *api.OperationClusterStatus
	var runs []string
	var completion *meta.Time
	for i := range o.Clusters {
		cluster := &o.Clusters[i]
		switch cluster.Phase {
		case api.OperationPhaseCompleted:
			out.completed = append(out.completed, cluster)
		case api.OperationPhaseFailed, api.OperationPhaseAborted:
			out.failed = append(out.failed, cluster)
		case api.OperationPhasePending:
			if (waiting == nil) && (cluster.Reason != "") {
				waiting = cluster
			}
		}
		out.finished = out.finished && cluster.Phase.IsTerminal()
		started = started || (cluster.Phase != api.OperationPhasePending)
		if cluster.Run != nil {
			runs = append(runs, cluster.Name)
		}
		if (cluster.StartTime != nil) && ((o.StartTime == nil) || cluster.StartTime.Before(o.StartTime)) {
			o.StartTime = cluster.StartTime.DeepCopy()
		}
		if later(cluster.CompletionTime, completion) {
			completion = cluster.CompletionTime
		}
	}

	switch {
	case waiting != nil:
		o.setCondition(api.BackupConditionStarted, meta.ConditionFalse, waiting.Reason, waiting.Message)
	case len(runs) > 0:
		o.setCondition(api.BackupConditionStarted, meta.ConditionTrue, api.BackupReasonStarted, fmt.Sprintf("started on %s", clusterList(runs)))
	}
	switch {
	case out.finished && (o.CompletionTime == nil):
		finished := meta.Now()
		if completion != nil {
			finished = *completion.DeepCopy()
		}
		o.finish(finished)
		if len(out.failed) > 0 {
			o.Phase = out.failurePhase()
		}
	case out.finished:
	case started:
		o.Phase = api.OperationPhaseRunning
	default:
		o.Phase = api.OperationPhasePending
	}
	return out
}

func (o operation) finish(completion meta.Time) {
	o.CompletionTime = &completion
	if o.StartTime != nil {
		o.DurationSeconds = int64(completion.Sub(o.StartTime.Time).Seconds())
	}
}

// rerun sends every cluster the operation did not complete back to Pending, and returns their names. The previous
// runs keep the actions of the ended run that the rerun needs. The run gives the ended run of a cluster and its key.
func (o operation) rerun(keep func(api.BackupRunAction) bool, run func(*api.OperationClusterStatus) (*api.BackupRunStatus, runKey)) []string {
	var clusters []string
	for i := range o.Clusters {
		cluster := &o.Clusters[i]
		if cluster.Phase == api.OperationPhaseCompleted {
			continue
		}
		ended, key := run(cluster)
		o.PreviousRuns = api.MergePreviousRun(o.PreviousRuns, cluster.Name, ended, keep)
		// Forget the ended run, so the rerun does not treat it as its own.
		runs.forget(key)
		*cluster = api.OperationClusterStatus{Name: cluster.Name, Phase: api.OperationPhasePending}
		clusters = append(clusters, cluster.Name)
	}
	// The next aggregate, which comes before the status is written, finds the start of the clusters completed already
	o.Phase = api.OperationPhasePending
	o.StartTime = nil
	o.CompletionTime = nil
	o.DurationSeconds = 0
	if !o.validated() {
		o.Conditions = nil
		return clusters
	}
	apiMeta.RemoveStatusCondition(&o.Conditions, api.BackupConditionReady)
	return clusters
}

// failurePhase returns the phase of an operation that failed on some of its clusters: Aborted when it aborted on
// every one of them, Failed otherwise.
func (out operationOutcome) failurePhase() api.OperationPhase {
	if len(out.completed) > 0 {
		return api.OperationPhaseFailed
	}
	for _, cluster := range out.failed {
		if cluster.Phase == api.OperationPhaseFailed {
			return api.OperationPhaseFailed
		}
	}
	return api.OperationPhaseAborted
}

// failurePhaseOf returns the phase an operation, or a cluster of it, ends in when it fails for the reason given:
// Failed for a failure of a run, Aborted for anything else that stops it.
func failurePhaseOf(reason string) api.OperationPhase {
	switch reason {
	case api.BackupReasonFailed, api.BackupReasonFailedUnchanged, api.BackupReasonPartiallyCompleted:
		return api.OperationPhaseFailed
	}
	return api.OperationPhaseAborted
}

// failureOf returns the reason and the message of the Ready condition of an operation that failed
// on some of its clusters: the reason of the first one, or, when it succeeded on others,
// PartiallyCompleted; the message tells every failed cluster.
func failureOf(out operationOutcome) (string, string) {
	var messages []string
	for _, cluster := range out.failed {
		messages = append(messages, clusterMessage(len(out.completed)+len(out.failed), cluster.Name, cluster.Message))
	}
	message := strings.Join(messages, "; ")
	if len(out.completed) == 0 {
		return out.failed[0].Reason, message
	}
	var completed []string
	for _, cluster := range out.completed {
		completed = append(completed, cluster.Name)
	}
	return api.BackupReasonPartiallyCompleted, fmt.Sprintf("completed on %s; %s", clusterList(completed), message)
}

// clusterMessage prefixes a message about a cluster with the cluster, unless the operation has no
// other cluster to tell it from.
func clusterMessage(clusters int, cluster, message string) string {
	if clusters <= 1 {
		return message
	}
	return fmt.Sprintf("cluster %s: %s", cluster, message)
}

// clusterList names clusters in a message.
func clusterList(clusters []string) string {
	if len(clusters) == 1 {
		return "cluster " + clusters[0]
	}
	return "clusters " + strings.Join(clusters, ", ")
}

func completeOn(cluster *api.OperationClusterStatus, reason, message string) bool {
	if cluster.CompletionTime != nil {
		return false
	}
	completion := meta.Now()
	cluster.Phase = api.OperationPhaseCompleted
	cluster.CompletionTime = &completion
	cluster.Reason = reason
	cluster.Message = message
	return true
}

func failOn(cluster *api.OperationClusterStatus, reason, message string) {
	now := meta.Now()
	cluster.Phase = failurePhaseOf(reason)
	cluster.CompletionTime = &now
	cluster.Reason = reason
	cluster.Message = message
}

func waitOn(cluster *api.OperationClusterStatus, reason, message string) {
	cluster.Phase = api.OperationPhasePending
	cluster.Reason = reason
	cluster.Message = message
}
