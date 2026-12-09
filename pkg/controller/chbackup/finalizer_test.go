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
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	model "github.com/altinity/clickhouse-operator/pkg/model/chbackup"
)

// The backup hosts of the ready installation of the tests: the first replica of each of its two shards.
var backupHosts = []string{"chi-demo-main-0-0", "chi-demo-main-1-0"}

// gone reports whether the resource of the name is gone.
func gone(t *testing.T, c client.Client, obj client.Object, name string) bool {
	t.Helper()
	err := c.Get(context.Background(), key(name), obj)
	if apiErrors.IsNotFound(err) {
		return true
	}
	require.NoError(t, err)
	return false
}

// finishHanging finishes, successfully, every command a host keeps in progress, as an upload or a download that ends.
func finishHanging(ch *fakeClickHouse) {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	for _, host := range ch.hosts {
		host.hang = ""
		for i := range host.actions {
			row := &host.actions[i]
			if row.Status != actionInProgress {
				continue
			}
			row.Status, row.Finish = actionSuccess, ch.now()
			fields := strings.Fields(row.Command)
			backup := fields[len(fields)-1]
			switch {
			case strings.HasPrefix(row.Command, "create_remote"):
				host.remote = append(host.remote, backupRow{Name: backup, DataSize: 100, MetadataSize: 10})
			case strings.HasPrefix(row.Command, "download"):
				host.local = append(host.local, backupRow{Name: backup, DataSize: 100, MetadataSize: 10})
			}
		}
	}
}

// runningBackup returns a backup whose create_remote runs on both backup hosts, which keep it in progress, and the
// controller that runs it.
func runningBackup(t *testing.T, ch *fakeClickHouse, chb *api.ClickHouseBackup, chi *api.ClickHouseInstallation) (client.Client,
	*BackupController, func() (ctrl.Result, error)) {
	t.Helper()
	for _, host := range backupHosts {
		ch.hosts[host] = &fakeHost{hang: "create_remote"}
	}
	c := newClient(t, nil, chb)
	controller := NewBackupController(c, c, newScheme(t), newFakeCR(chi))
	reconcile := func() (ctrl.Result, error) { return controller.Reconcile(context.Background(), request(chb.Name)) }
	reconcileUntil(t, reconcile, func() bool { return len(commandsHolding(ch, "create_remote")) == 2 })
	reconcileUntil(t, reconcile, func() bool {
		clusters := getBackup(t, c, chb.Name).Status.Clusters
		return (len(clusters) == 1) && (clusters[0].Run != nil) && (len(clusters[0].Run.Hosts) == 2)
	})
	got := getBackup(t, c, chb.Name)
	require.Contains(t, got.Finalizers, backupFinalizer)
	require.Equal(t, api.OperationPhaseRunning, got.Status.Phase)
	return c, controller, reconcile
}

// A backup deleted while it runs has its runs stopped, the create_remote of it the sidecars run killed, its local
// copies and its partly uploaded remote copy deleted, the latter once per shard, then goes.
func TestDeletedRunningBackupIsKilledAndDeleted(t *testing.T) {
	ch := newFakeClickHouse()
	ch.any = true
	withSidecars(t, ch)
	chb := newBackupCR("b1")
	chb.Spec.BackupName = "manual"
	c, _, reconcile := runningBackup(t, ch, chb, readyInstallation(t))
	ch.mu.Lock()
	ch.hosts["chi-demo-main-0-0"].remote = []backupRow{{Name: "manual", Desc: "broken (can't stat metadata.json)"}}
	ch.mu.Unlock()

	require.NoError(t, c.Delete(context.Background(), getBackup(t, c, "b1")))
	reconcileUntil(t, reconcile, func() bool { return gone(t, c, &api.ClickHouseBackup{}, "b1") })
	commands := ch.commands()
	for _, host := range backupHosts {
		require.Contains(t, commands, host+`: kill "create_remote --rbac manual"`)
		require.Contains(t, commands, host+": delete local manual")
	}
	require.Equal(t, []string{"chi-demo-main-0-0: delete remote manual"}, commandsHolding(ch, "delete remote"))
	require.Len(t, eventMessages(t, c, reasonDeletionCleanup), 1)
	require.Len(t, eventMessages(t, c, reasonDeletionCleanedUp), 1)
	require.Empty(t, eventMessages(t, c, reasonDeletionLeftover))
	require.Len(t, eventMessages(t, c, "OrchestratorDeletionKilled"), 2)
}

// A backup refused in preflight, as one of the name the storage holds already, sent no command to any sidecar: it
// deletes nothing on its deletion, above all not the backup of that name which was there before it, and tells so.
func TestDeletedRefusedBackupDeletesNothing(t *testing.T) {
	ch := newFakeClickHouse()
	ch.any = true
	withSidecars(t, ch)
	for _, host := range backupHosts {
		ch.hosts[host] = &fakeHost{
			remote: []backupRow{{Name: "manual", DataSize: 100, MetadataSize: 10}},
			local:  []backupRow{{Name: "manual", DataSize: 100, MetadataSize: 10}},
		}
	}
	chb := newBackupCR("b1")
	chb.Spec.BackupName = "manual"
	c := newClient(t, nil, chb)
	controller := NewBackupController(c, c, newScheme(t), newFakeCR(readyInstallation(t)))
	reconcile := func() (ctrl.Result, error) { return controller.Reconcile(context.Background(), request("b1")) }
	reconcileUntil(t, reconcile, func() bool { return getBackup(t, c, "b1").Status.Phase == api.OperationPhaseFailed })
	require.Empty(t, ch.commands(), "the preflight refused the backup before any command")
	got := getBackup(t, c, "b1")
	require.Empty(t, got.Status.Clusters[0].Run.Hosts)

	require.NoError(t, c.Delete(context.Background(), got))
	reconcileUntil(t, reconcile, func() bool { return gone(t, c, &api.ClickHouseBackup{}, "b1") })
	require.Empty(t, ch.commands(), "the backup that was there before is not the refused backup's to delete")
	for _, host := range backupHosts {
		require.Len(t, ch.hosts[host].remote, 1)
		require.Len(t, ch.hosts[host].local, 1)
	}
	require.Empty(t, eventMessages(t, c, reasonDeletionCleanup))
	cleaned := eventMessages(t, c, reasonDeletionCleanedUp)
	require.Len(t, cleaned, 1)
	require.Contains(t, cleaned[0], "it sent no command to any sidecar")
}

// A backup deleted once it completed keeps its remote backup, which retention owns: no command is sent, and it goes.
func TestDeletedCompletedBackupKeepsItsRemoteBackup(t *testing.T) {
	ch := newFakeClickHouse()
	ch.any = true
	withSidecars(t, ch)
	chb := newBackupCR("b1")
	chb.Spec.BackupName = "manual"
	c := newClient(t, nil, chb)
	controller := NewBackupController(c, c, newScheme(t), newFakeCR(readyInstallation(t)))
	reconcile := func() (ctrl.Result, error) { return controller.Reconcile(context.Background(), request("b1")) }
	reconcileUntil(t, reconcile, func() bool { return getBackup(t, c, "b1").Status.Phase == api.OperationPhaseCompleted })
	made := ch.commands()

	require.NoError(t, c.Delete(context.Background(), getBackup(t, c, "b1")))
	_, err := reconcile()
	require.NoError(t, err)
	require.True(t, gone(t, c, &api.ClickHouseBackup{}, "b1"))
	require.Equal(t, made, ch.commands(), "the deletion sends no command")
	kept := eventMessages(t, c, reasonDeletionRemoteBackupKept)
	require.Len(t, kept, 1)
	require.Contains(t, kept[0], "keeps the remote backup")
}

// The deletion of a backup never kills a command it did not send, even one of the same backup name another tool runs,
// nor deletes what that command makes: the backup, deleted while it waits for the busy sidecar, sent no command, so it
// leaves every host alone and goes.
func TestDeletedBackupNeverKillsAForeignCommandOfTheSameName(t *testing.T) {
	ch := newFakeClickHouse()
	ch.any = true
	withSidecars(t, ch)
	foreign := "create_remote --rbac manual"
	ch.hosts["chi-demo-main-0-0"] = &fakeHost{
		actions: []actionRow{{Command: foreign, Start: clickHouseTime("2026-11-11 00:00:00"), Status: actionInProgress}},
		local:   []backupRow{{Name: "manual"}},
	}
	chb := newBackupCR("b1")
	chb.Spec.BackupName = "manual"
	c := newClient(t, nil, chb)
	controller := NewBackupController(c, c, newScheme(t), newFakeCR(readyInstallation(t)))
	reconcile := func() (ctrl.Result, error) { return controller.Reconcile(context.Background(), request("b1")) }
	// The backup planned its hosts and waits for the sidecar of the first host, busy with the foreign command
	reconcileUntil(t, reconcile, func() bool {
		clusters := getBackup(t, c, "b1").Status.Clusters
		return (len(clusters) == 1) && (clusters[0].Run != nil) && (len(clusters[0].Run.Hosts) == 2)
	})

	require.NoError(t, c.Delete(context.Background(), getBackup(t, c, "b1")))
	reconcileUntil(t, reconcile, func() bool { return gone(t, c, &api.ClickHouseBackup{}, "b1") })
	require.Empty(t, ch.commands(), "nothing is killed or deleted: the backup sent no command")
	ch.mu.Lock()
	require.True(t, ch.hosts["chi-demo-main-0-0"].actions[0].running(), "the foreign command still runs")
	require.Len(t, ch.hosts["chi-demo-main-0-0"].local, 1, "what it makes stays")
	ch.mu.Unlock()
	require.Empty(t, eventMessages(t, c, reasonDeletionCleanup))
	cleaned := eventMessages(t, c, reasonDeletionCleanedUp)
	require.Len(t, cleaned, 1)
	require.Contains(t, cleaned[0], "it sent no command to any sidecar")
}

// An insert the busy sidecar refused sent nothing: its action stays planned, without a time, and a deletion of the backup
// leaves the host alone.
func TestARefusedInsertIsNoSentCommand(t *testing.T) {
	ch := newFakeClickHouse("h0")
	ch.hosts["h0"].busy = 1 << 30
	spec := backupSpec("b1", "h0")
	spec.Deadline = 50 * time.Millisecond
	outcome, status, _ := runOf(t, ch, spec, nil)
	require.True(t, outcome.deadline, outcome.message)
	require.NotEmpty(t, status.Actions)
	require.Empty(t, sentActions(status.Actions))
	chb := newBackupCR("b1")
	chb.Status.BackupName = "b1"
	hosts, _ := unfinishedHosts(chb, &api.OperationClusterStatus{Name: "main", Hosts: []string{"h0"}, Run: status})
	require.Empty(t, hosts)
}

// A deletion kills a command of the backup's name only when the backup sent it: the same command on the same host, started
// no earlier than the time read before its insert.
func TestDeletionKillsOnlyTheCommandsItsBackupSent(t *testing.T) {
	host := "chi-demo-main-0-0"
	command := "create_remote --rbac manual"
	o := &orchestrator{spec: &model.RunSpec{PreviousActions: []api.BackupRunAction{
		{Step: stepCreate, Host: host, Command: command, TimeFrom: "2026-11-11 00:00:01"},
	}}}
	row := actionRow{Command: command, Start: clickHouseTime("2026-11-11 00:00:00"), Status: actionInProgress}
	require.False(t, o.isCommandSentFromOrchestrator(host, row), "started before the backup inserted its command: another tool's")
	o.spec.PreviousActions[0].TimeFrom = "2026-11-11 00:00:00"
	require.True(t, o.isCommandSentFromOrchestrator(host, row))
	require.False(t, o.isCommandSentFromOrchestrator("chi-demo-main-1-0", row), "another host")
	row.Command = "create_remote --rbac --tables=db.* manual"
	require.False(t, o.isCommandSentFromOrchestrator(host, row), "another command of the same backup name")
}

// A host that does not answer is retried for the unreachable timeout of the backup, then what the backup left there is
// told in a Warning and the backup goes; the other hosts are cleaned up all the same.
func TestDeletedBackupGivesUpOnAnUnreachableHost(t *testing.T) {
	ch := newFakeClickHouse()
	ch.any = true
	withSidecars(t, ch)
	chb := newBackupCR("b1")
	chb.Spec.BackupName = "manual"
	chb.Spec.Timeouts = &api.BackupTimeouts{UnreachableTimeout: dur(time.Second)}
	c, _, reconcile := runningBackup(t, ch, chb, readyInstallation(t))
	ch.mu.Lock()
	ch.hosts["chi-demo-main-1-0"].runningError = errors.New("connection refused")
	ch.mu.Unlock()

	started := time.Now()
	require.NoError(t, c.Delete(context.Background(), getBackup(t, c, "b1")))
	reconcileUntil(t, reconcile, func() bool { return gone(t, c, &api.ClickHouseBackup{}, "b1") })
	require.GreaterOrEqual(t, time.Since(started), time.Second, "the host is retried for the unreachable timeout")
	require.Contains(t, ch.commands(), `chi-demo-main-0-0: kill "create_remote --rbac manual"`)
	require.Contains(t, ch.commands(), "chi-demo-main-0-0: delete local manual")
	require.Empty(t, commandsHolding(ch, "chi-demo-main-1-0: kill"))
	left := eventMessagesOfType(t, c, reasonDeletionLeftover, core.EventTypeWarning)
	require.Len(t, left, 1)
	require.Contains(t, left[0], "chi-demo-main-1-0=manual")
	require.Contains(t, left[0], "connection refused")
}

// A backup whose installation is being deleted, or is gone, gives up at once: a host that does not answer is not
// waited for, and what is left is told in a Warning.
func TestDeletedBackupGivesUpAtOnceWithItsInstallation(t *testing.T) {
	for _, chiGone := range []bool{false, true} {
		t.Run(map[bool]string{false: "installation deleting", true: "installation gone"}[chiGone], func(t *testing.T) {
			ch := newFakeClickHouse()
			ch.any = true
			withSidecars(t, ch)
			chb := newBackupCR("b1")
			chb.Spec.BackupName = "manual"
			chi := readyInstallation(t)
			c, controller, reconcile := runningBackup(t, ch, chb, chi)
			ch.mu.Lock()
			for _, host := range backupHosts {
				ch.hosts[host].runningError = errors.New("connection refused")
			}
			ch.mu.Unlock()
			if chiGone {
				controller.cr = newFakeCR()
			} else {
				now := meta.Now()
				chi.DeletionTimestamp = &now
				controller.cr = newFakeCR(chi)
			}

			started := time.Now()
			require.NoError(t, c.Delete(context.Background(), getBackup(t, c, "b1")))
			reconcileUntil(t, reconcile, func() bool { return gone(t, c, &api.ClickHouseBackup{}, "b1") })
			require.Less(t, time.Since(started), 5*time.Second, "the default unreachable timeout of 10m is not waited for")
			require.Empty(t, commandsHolding(ch, "kill"))
			left := eventMessagesOfType(t, c, reasonDeletionLeftover, core.EventTypeWarning)
			require.Len(t, left, 1)
			if chiGone {
				require.Contains(t, left[0], "left on chi-demo-main-0-0=manual chi-demo-main-1-0=manual: ClickHouseInstallation demo not found")
			} else {
				require.Contains(t, left[0], "chi-demo-main-0-0=manual (chi-demo-main-0-0: cannot read the commands in progress: connection refused)")
				require.Contains(t, left[0], "chi-demo-main-1-0=manual (chi-demo-main-1-0: cannot read the commands in progress: connection refused)")
			}
		})
	}
}

// A restore deleted while it runs keeps its finalizer until its run ends, which is never killed, then goes; nothing it
// downloaded is deleted.
func TestDeletedRestoreWaitsForItsRun(t *testing.T) {
	ch := newFakeClickHouse()
	ch.any = true
	withSidecars(t, ch)
	for _, host := range []string{"chi-demo-main-0-0", "chi-demo-main-0-1"} {
		ch.hosts[host] = &fakeHost{remote: []backupRow{{Name: "nightly-20260101-000000", DataSize: 1, MetadataSize: 1}}, hang: "download"}
	}
	c := newClient(t, nil, newRestoreCR("r1"))
	controller := NewRestoreController(c, c, newScheme(t), newFakeCR(installation(t, api.StatusCompleted, backupCluster("main", 1, true))))
	reconcile := func() (ctrl.Result, error) { return controller.Reconcile(context.Background(), request("r1")) }
	reconcileUntil(t, reconcile, func() bool { return len(commandsHolding(ch, "download")) > 0 })
	require.Contains(t, getRestore(t, c, "r1").Finalizers, restoreFinalizer)

	require.NoError(t, c.Delete(context.Background(), getRestore(t, c, "r1")))
	for i := 0; i < 3; i++ {
		_, err := reconcile()
		require.NoError(t, err)
	}
	got := getRestore(t, c, "r1")
	require.NotNil(t, got.DeletionTimestamp)
	require.Contains(t, got.Finalizers, restoreFinalizer, "the run in progress is waited for")
	waiting := eventMessages(t, c, reasonDeletionWaitingForRun)
	require.Len(t, waiting, 1, "told once")
	require.Contains(t, waiting[0], "waiting for the restore run to finish before deletion")

	finishHanging(ch)
	reconcileUntil(t, reconcile, func() bool { return gone(t, c, &api.ClickHouseRestore{}, "r1") })
	require.Empty(t, commandsHolding(ch, "kill"))
	require.NotEmpty(t, commandsHolding(ch, "restore"), "the run went on to its end, which deletes its downloads as ever")
	require.Len(t, eventMessages(t, c, reasonDeletionRunFinished), 1)
}

// A schedule deleted starts no run from then on. One whose run is in progress keeps its finalizer until the run, its
// retention included, ends, then goes.
func TestDeletedScheduleStartsNoSlotAndWaitsForItsRun(t *testing.T) {
	newSchedule := func(t *testing.T, ch *fakeClickHouse) (client.Client, *clocktesting.FakePassiveClock, func() (ctrl.Result, error)) {
		chbs := newScheduleCR("nightly")
		chbs.Spec.BackupNamePrefix = "nightly"
		chbs.CreationTimestamp = meta.NewTime(time.Date(2026, time.November, 12, 2, 0, 0, 0, time.UTC))
		c := newClient(t, nil, chbs)
		controller := NewScheduleController(c, c, newScheme(t), newFakeCR(installation(t, api.StatusCompleted, backupCluster("main", 1, true))))
		clock := clocktesting.NewFakePassiveClock(time.Date(2026, time.November, 12, 2, 30, 0, 0, time.UTC))
		controller.clock = clock
		return c, clock, func() (ctrl.Result, error) { return controller.Reconcile(context.Background(), request("nightly")) }
	}

	t.Run("no run", func(t *testing.T) {
		ch := newFakeClickHouse()
		ch.any = true
		withSidecars(t, ch)
		c, clock, reconcile := newSchedule(t, ch)
		_, err := reconcile()
		require.NoError(t, err)
		require.Contains(t, getSchedule(t, c, "nightly").Finalizers, scheduleFinalizer)
		require.NoError(t, c.Delete(context.Background(), getSchedule(t, c, "nightly")))
		clock.SetTime(time.Date(2026, time.November, 12, 3, 0, 5, 0, time.UTC))
		_, err = reconcile()
		require.NoError(t, err)
		require.True(t, gone(t, c, &api.ClickHouseBackupSchedule{}, "nightly"))
		require.Empty(t, ch.commands(), "the run scheduled after the deletion never starts")
	})

	t.Run("run in progress", func(t *testing.T) {
		ch := newFakeClickHouse()
		ch.any = true
		withSidecars(t, ch)
		ch.hosts["chi-demo-main-0-0"] = &fakeHost{hang: "create_remote"}
		c, clock, reconcile := newSchedule(t, ch)
		clock.SetTime(time.Date(2026, time.November, 12, 3, 0, 5, 0, time.UTC))
		reconcileUntil(t, reconcile, func() bool { return len(ch.commands()) == 1 })
		require.Len(t, getSchedule(t, c, "nightly").Status.Active, 1)

		require.NoError(t, c.Delete(context.Background(), getSchedule(t, c, "nightly")))
		clock.SetTime(time.Date(2026, time.November, 13, 3, 0, 5, 0, time.UTC))
		for i := 0; i < 3; i++ {
			_, err := reconcile()
			require.NoError(t, err)
		}
		got := getSchedule(t, c, "nightly")
		require.Contains(t, got.Finalizers, scheduleFinalizer, "the run in progress is waited for")
		require.Len(t, got.Status.Active, 1)
		require.Len(t, eventMessages(t, c, reasonDeletionWaitingForRun), 1)

		finishHanging(ch)
		reconcileUntil(t, reconcile, func() bool { return gone(t, c, &api.ClickHouseBackupSchedule{}, "nightly") })
		require.Equal(t, []string{"chi-demo-main-0-0: create_remote --rbac nightly-20261112030000"}, ch.commands(),
			"the scheduled time of the next day never starts, the run in progress is never killed")
		require.Len(t, eventMessages(t, c, reasonDeletionRunFinished), 1)
		require.Len(t, eventMessages(t, c, reasonScheduledBackupSucceeded), 1, "the outcome of the run is recorded")
	})
}

// The command that kills a command quotes it as one argument, as the sidecar splits it.
func TestKillCommandQuotesTheCommand(t *testing.T) {
	require.Equal(t, `kill "create_remote --rbac b1"`, killCommand("create_remote --rbac b1"))
	require.Equal(t, `kill "upload --env=X=\"a\\b\" b1"`, killCommand(`upload --env=X="a\b" b1`))
}

// A command holds a backup name as an argument after its verb, not as the value of a flag.
func TestIsCommandContainsBackupName(t *testing.T) {
	require.True(t, isCommandContainsBackupName("create_remote --rbac --diff-from-remote=b0 b1", "b1"))
	require.False(t, isCommandContainsBackupName("create_remote --rbac --diff-from-remote=b1 b2", "b1"), "a base is not the backup the command makes")
	require.False(t, isCommandContainsBackupName("b1", "b1"))
}

// A run that did not record its hosts yet cleans up what it may have sent a command to: the hosts it inserted a command
// into, under the name the command tells, or any host of the cluster when it marks a command sent whose record was
// lost; one that sent none, planned commands included, cleans up nothing.
func TestUnfinishedHostsOfARunThatRecordedNoHosts(t *testing.T) {
	chb := newBackupCR("b1")
	chb.Status.BackupName = "manual"
	cluster := func(run *api.BackupRunStatus) *api.OperationClusterStatus {
		return &api.OperationClusterStatus{Name: "main", Hosts: []string{"h0", "h1"}, Run: run}
	}
	op := api.BackupRunOperationBackup
	unfinishedHosts := func(chb *api.ClickHouseBackup, cluster *api.OperationClusterStatus) []api.BackupRunHost {
		hosts, _ := unfinishedHosts(chb, cluster)
		return hosts
	}
	require.Empty(t, unfinishedHosts(chb, cluster(&api.BackupRunStatus{Operation: op})), "refused in preflight")
	require.Empty(t, unfinishedHosts(chb, cluster(&api.BackupRunStatus{Operation: op,
		Actions: []api.BackupRunAction{{Step: stepCreate, Host: "h0", Command: "create_remote --rbac manual"}}})), "planned, never inserted")
	require.Equal(t, []api.BackupRunHost{{Host: "h1", Backup: "manual"}}, unfinishedHosts(chb, cluster(&api.BackupRunStatus{
		Operation: op,
		Mutated:   true,
		Actions: []api.BackupRunAction{
			{Step: stepReplaceLocal, Host: "h1", Command: "delete local manual", TimeFrom: "2026-11-12 00:00:01"},
			{Step: stepCreate, Host: "h0", Command: "create_remote --rbac manual"},
		}})), "a command inserted before the hosts were recorded")
	require.Equal(t, []api.BackupRunHost{{Host: "h0", Backup: "manual"}, {Host: "h1", Backup: "manual"}},
		unfinishedHosts(chb, cluster(&api.BackupRunStatus{Operation: op, Mutated: true})), "a command whose record was lost")
}

// A run that recorded its hosts cleans up only those it sent a command to, and the deletion kills only the commands sent:
// a host the run waits for, its command only planned while another tool runs one of the same backup name, is left alone.
func TestUnfinishedHostsAreTheHostsACommandWasSentTo(t *testing.T) {
	chb := newBackupCR("b1")
	chb.Status.BackupName = "manual"
	sent := api.BackupRunAction{Step: stepCreate, Host: "h0", Command: "create_remote --rbac manual", TimeFrom: "2026-11-12 00:00:01"}
	planned := api.BackupRunAction{Step: stepCreate, Host: "h1", Command: "create_remote --rbac manual"}
	cluster := &api.OperationClusterStatus{Name: "main", Hosts: []string{"h0", "h1"}, Run: &api.BackupRunStatus{
		Operation: api.BackupRunOperationBackup,
		Mutated:   true,
		Hosts:     []api.BackupRunHost{{Host: "h0", Backup: "manual"}, {Host: "h1", Backup: "manual"}},
		Actions:   []api.BackupRunAction{sent, planned},
	}}
	hosts, actions := unfinishedHosts(chb, cluster)
	require.Equal(t, []api.BackupRunHost{{Host: "h0", Backup: "manual"}}, hosts)
	require.Equal(t, []api.BackupRunAction{sent}, actions)

	cluster.Run.Actions = []api.BackupRunAction{planned}
	hosts, actions = unfinishedHosts(chb, cluster)
	require.Empty(t, hosts, "only planned: nothing was sent")
	require.Empty(t, actions)

	cluster.Run = nil
	chb.Status.PreviousRuns = []api.BackupPreviousRun{{
		Cluster: "main",
		Hosts:   []api.BackupRunHost{{Host: "h0", Backup: "manual"}, {Host: "h1", Backup: "manual"}},
		Actions: []api.BackupRunAction{sent},
	}}
	hosts, actions = unfinishedHosts(chb, cluster)
	require.Equal(t, []api.BackupRunHost{{Host: "h0", Backup: "manual"}}, hosts, "an earlier run, also only where it sent a command")
	require.Equal(t, []api.BackupRunAction{sent}, actions)
}

// The announcement that a deletion waits for its runs is made once, and only as it is emitted: a status write that
// fails on a conflict drops it for the next reconcile to make, and a reconcile that changed no status makes it at once.
func TestDeletionWaitingIsAnnouncedOnceItIsEmitted(t *testing.T) {
	conflicts := 1
	chbs := newScheduleCR("waiting")
	chbs.UID = "waiting-announced-uid"
	t.Cleanup(func() { forgetDeletionNotices(chbs) })
	c := newClient(t, conflictingStatusUpdates(&conflicts), chbs)
	controller := NewScheduleController(c, c, newScheme(t), nil)
	waiting := func() func() {
		return controller.info(chbs, "Delete", reasonDeletionWaitingForRun, "waiting")
	}
	require.NoError(t, c.Get(context.Background(), key("waiting"), chbs))

	result, err := controller.commitWaiting(context.Background(), chbs, true, ctrl.Result{}, nil, waiting())
	require.NoError(t, err)
	require.True(t, result.Requeue, "the conflict requeues")
	require.Empty(t, eventMessages(t, c, reasonDeletionWaitingForRun), "the dropped write announces nothing")
	require.False(t, deletionNoticeGiven(chbs, "waiting"))

	_, err = controller.commitWaiting(context.Background(), chbs, false, ctrl.Result{}, nil, waiting())
	require.NoError(t, err)
	require.Len(t, eventMessages(t, c, reasonDeletionWaitingForRun), 1, "an unchanged status announces at once")

	_, err = controller.commitWaiting(context.Background(), chbs, true, ctrl.Result{}, nil, waiting())
	require.NoError(t, err)
	require.Len(t, eventMessages(t, c, reasonDeletionWaitingForRun), 1, "it is announced once")
}
