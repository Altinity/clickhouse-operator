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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"

	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
)

// outcome is a value a last-outcome gauge of a cluster of an installation is set to.
type outcome struct {
	namespace string
	chi       string
	cluster   string
	at        int64
}

// retained is a call that keeps the last-outcome series of the given clusters of an installation and drops the others.
type retained struct {
	namespace string
	chi       string
	clusters  []string
}

// outcomes collects what the controllers set the last-outcome gauges to, and which series they keep.
type outcomes struct {
	successes []outcome
	failures  []outcome
	retained  []retained
}

// captureOutcomes collects what the controllers set the last-outcome gauges to for the duration of the test.
func captureOutcomes(t *testing.T) *outcomes {
	t.Helper()
	captured := &outcomes{}
	savedSuccess, savedFailure, savedRetain := reportSuccess, reportFailure, retainClusters
	reportSuccess = func(_ context.Context, namespace, chi, cluster string, at time.Time) {
		captured.successes = append(captured.successes, outcome{namespace: namespace, chi: chi, cluster: cluster, at: at.Unix()})
	}
	reportFailure = func(_ context.Context, namespace, chi, cluster string, at time.Time) {
		captured.failures = append(captured.failures, outcome{namespace: namespace, chi: chi, cluster: cluster, at: at.Unix()})
	}
	retainClusters = func(namespace, chi string, clusters []string) {
		captured.retained = append(captured.retained, retained{namespace: namespace, chi: chi, clusters: clusters})
	}
	t.Cleanup(func() {
		reportSuccess, reportFailure, retainClusters = savedSuccess, savedFailure, savedRetain
	})
	return captured
}

// lastByCluster returns the time each cluster was set to last.
func lastByCluster(set []outcome) map[string]int64 {
	last := map[string]int64{}
	for _, o := range set {
		last[o.cluster] = o.at
	}
	return last
}

// finishedBackup returns a backup that finished on the given clusters with the given phase at the given time.
func finishedBackup(name string, phase api.OperationPhase, at meta.Time, clusters ...string) *api.ClickHouseBackup {
	chb := newBackupCR(name)
	chb.Status.Phase = phase
	chb.Status.CompletionTime = &at
	for _, cluster := range clusters {
		chb.Status.Clusters = append(chb.Status.Clusters, api.OperationClusterStatus{Name: cluster, Phase: phase, CompletionTime: &at})
	}
	return chb
}

// A backup run sets the gauge of each cluster it ran on, success or failure, at the time the cluster finished.
func TestBackupRunSetsTheOutcomeOfEachCluster(t *testing.T) {
	captured := captureOutcomes(t)
	ch := newFakeClickHouse()
	ch.any = true
	ch.fail["chi-demo-cold-0-0|create_remote"] = "upload failed"
	withSidecars(t, ch)
	chi := twoClusters(t, api.StatusCompleted)
	paths := func(cluster string) *core.Secret {
		return storageSettings(t, chi, cluster, map[string]string{"REMOTE_STORAGE": "s3", "S3_BUCKET": "backups",
			"S3_PATH": "backup/" + cluster + "/{shard}"})
	}
	c := newClient(t, nil, newBackupCR("b1"), paths("hot"), paths("cold"))
	controller := NewBackupController(c, c, newScheme(t), newFakeCR(chi))
	reconcile := func() (ctrl.Result, error) { return controller.Reconcile(context.Background(), request("b1")) }
	reconcileUntil(t, reconcile, func() bool { return getBackup(t, c, "b1").Status.Phase.IsTerminal() })
	_, err := reconcile()
	require.NoError(t, err)

	got := getBackup(t, c, "b1")
	require.Equal(t, api.OperationPhaseFailed, got.Status.Phase)
	finished := map[string]int64{}
	for _, cluster := range got.Status.Clusters {
		require.NotNil(t, cluster.CompletionTime, cluster.Name)
		finished[cluster.Name] = cluster.CompletionTime.Unix()
	}
	require.Equal(t, map[string]int64{"hot": finished["hot"]}, lastByCluster(captured.successes))
	require.Equal(t, map[string]int64{"cold": finished["cold"]}, lastByCluster(captured.failures))
	for _, set := range [][]outcome{captured.successes, captured.failures} {
		for _, o := range set {
			require.Equal(t, testNamespace, o.namespace)
			require.Equal(t, testCHI, o.chi)
		}
	}
}

// The gauges live in the operator's memory: a reconcile of a finished backup, as after a restart, sets them again from
// its status, of the clusters the installation still backs up, and drops the series of the others.
func TestBackupOutcomeGaugesComeBackFromTheStatus(t *testing.T) {
	captured := captureOutcomes(t)
	succeeded, failed := meta.NewTime(time.Unix(1700000000, 0)), meta.NewTime(time.Unix(1700003600, 0))
	done := finishedBackup("done", api.OperationPhaseCompleted, succeeded, "main", "gone")
	broken := finishedBackup("broken", api.OperationPhaseFailed, failed, "main")
	c := newClient(t, nil, done, broken)
	controller := NewBackupController(c, c, newScheme(t), newFakeCR(readyInstallation(t)))

	for _, name := range []string{"done", "broken"} {
		_, err := controller.Reconcile(context.Background(), request(name))
		require.NoError(t, err)
	}
	require.Equal(t, []outcome{{namespace: testNamespace, chi: testCHI, cluster: "main", at: succeeded.Unix()}}, captured.successes,
		"a cluster that left the installation is not set")
	require.Equal(t, []outcome{{namespace: testNamespace, chi: testCHI, cluster: "main", at: failed.Unix()}}, captured.failures)
	require.NotEmpty(t, captured.retained)
	for _, r := range captured.retained {
		require.Equal(t, retained{namespace: testNamespace, chi: testCHI, clusters: []string{"main"}}, r)
	}
}

// A finished backup of an installation that is gone sets no gauge and drops the series of every cluster of it.
func TestFinishedBackupOfAGoneInstallationDropsItsSeries(t *testing.T) {
	captured := captureOutcomes(t)
	done := finishedBackup("done", api.OperationPhaseCompleted, meta.NewTime(time.Unix(1700000000, 0)), "main")
	c := newClient(t, nil, done)
	controller := NewBackupController(c, c, newScheme(t), newFakeCR())

	_, err := controller.Reconcile(context.Background(), request("done"))
	require.NoError(t, err)
	require.Empty(t, captured.successes)
	require.Empty(t, captured.failures)
	require.Equal(t, []retained{{namespace: testNamespace, chi: testCHI}}, captured.retained)
}

// The gauges of a schedule come back from its status too, but for a cluster it no longer runs on, whose entry stays
// only for the hosts retention left unpruned.
func TestScheduleOutcomeGaugesComeBackFromTheStatus(t *testing.T) {
	captured := captureOutcomes(t)
	succeeded, failed := meta.NewTime(time.Unix(1700000000, 0)), meta.NewTime(time.Unix(1700003600, 0))
	chbs := newScheduleCR("s1")
	chbs.Status.Clusters = []api.ScheduleClusterStatus{
		{Name: "main", LastSuccessfulTime: &succeeded, LastFailureTime: &failed, RetentionHosts: []string{"chi-demo-main-0-0"}},
		{Name: "left", LastSuccessfulTime: &succeeded, UnprunedHosts: []string{"chi-demo-left-0-0"}},
	}
	c := newClient(t, nil, chbs)
	controller := NewScheduleController(c, c, newScheme(t), newFakeCR(readyInstallation(t)))

	_, err := controller.Reconcile(context.Background(), request("s1"))
	require.NoError(t, err)
	require.Equal(t, []outcome{{namespace: testNamespace, chi: testCHI, cluster: "main", at: succeeded.Unix()}}, captured.successes)
	require.Equal(t, []outcome{{namespace: testNamespace, chi: testCHI, cluster: "main", at: failed.Unix()}}, captured.failures)
	require.Contains(t, captured.retained, retained{namespace: testNamespace, chi: testCHI, clusters: []string{"main"}})
}
