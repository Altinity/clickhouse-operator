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
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	core "k8s.io/api/core/v1"
	"k8s.io/utils/clock"

	log "github.com/altinity/clickhouse-operator/pkg/announcer"
	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	model "github.com/altinity/clickhouse-operator/pkg/model/chbackup"

	"regexp"

	chdriver "github.com/mailru/go-clickhouse/v2"

	"github.com/altinity/clickhouse-operator/pkg/chop"
	"github.com/altinity/clickhouse-operator/pkg/model/clickhouse"
)

// A command's row is its first row that started at or after the ClickHouse time read just before the insert.
const (
	pollInterval       = 5 * time.Second
	busyBackoffMax     = 5 * time.Minute
	errorResponsesMax  = 5
	existenceAttempts  = 3
	actionTimeout      = 12 * time.Hour
	unreachableTimeout = 10 * time.Minute
	// Long, because a isSyncCommand delete answers only when it is done.
	httpReceiveTimeout = 4 * time.Hour
	// A restart can lose a command's record. A row of an unrecorded command that started
	// up to this long before the run start still belongs to the run.
	resumeAdoptWindow    = 5 * time.Minute
	clockSkew            = 30 * time.Second
	heldReportMax        = 24
	clickHouseTimeLayout = "2006-01-02 15:04:05"
)

const (
	commandCreateRemote = "create_remote --rbac"
	commandDeleteLocal  = "delete local"
	commandDeleteRemote = "delete remote"
	commandDownload     = "download"
	commandUpload       = "upload"
	commandRestore      = "restore"
	defaultSkipTables   = "system.*,INFORMATION_SCHEMA.*,information_schema.*,_temporary_and_external_tables.*"
)

const (
	stepCreate        api.BackupRunStep = "create"
	stepReport        api.BackupRunStep = "report"
	stepDownload      api.BackupRunStep = "download"
	stepSchema        api.BackupRunStep = "schema"
	stepCopy          api.BackupRunStep = "copyToDetached"
	stepData          api.BackupRunStep = "data"
	stepCleanup       api.BackupRunStep = "cleanup"
	stepRetention     api.BackupRunStep = "retention"
	stepDropFailed    api.BackupRunStep = "dropFailed"
	stepSource        api.BackupRunStep = "source"
	stepReplaceLocal  api.BackupRunStep = "replaceLocal"
	stepReplaceRemote api.BackupRunStep = "replaceRemote"
)

type runOutcome struct {
	failed bool
	// unchanged marks a run that failed before any changing command could reach a sidecar.
	unchanged       bool
	deadline        bool
	message         string
	backupName      string
	noData          string
	hostsUsed       []string
	held            []api.HeldBackup
	rbacNotRestored bool
	// stored is the backup the run made, as listed after it; nil when not listed.
	stored []api.StoredBackup
	// series are the backups of the schedule that retention kept, as listed by it; nil when retention did not list.
	series []api.StoredBackup
}

type orchestrator struct {
	spec *model.RunSpec
	ch   clickHouse
	// mu guards status, which the controller reads while the run goes on.
	mu        *sync.Mutex
	status    *api.BackupRunStatus
	event     func(eventType, reason, message string)
	changed   func()
	log       log.Announcer
	clock     clock.WithTicker
	poll      time.Duration
	startedAt time.Time
	// resumed is true when the run goes on after an operator restart.
	resumed bool
	// elapsed is the run time before that restart. It counts against the deadline.
	elapsed time.Duration

	outcome runOutcome
	// bestEffort makes a failed command a warning, and the run goes on.
	bestEffort bool
	// backupNames maps a host to the name of its backup.
	backupNames map[string]string
	// storagePaths is the result of the storage path check.
	storagePaths model.PathCheckResult
	source       restoreSource
}

// restoreSource is set when a restore reads the backup of another installation.
type restoreSource struct {
	// env holds the --env flags that point clickhouse-backup to the storage path of that installation.
	env string
	// schemaCopies are the hosts where the preflight downloaded the schema to check the backup.
	schemaCopies []string
	// localChecked are the hosts checked to hold no local copy of the same name.
	localChecked map[string]bool
	// resumesDownload are the hosts that resume a download of an earlier run.
	resumesDownload map[string]bool
}

func (o *orchestrator) run(ctx context.Context) runOutcome {
	if o.spec.Deadline > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, max(o.spec.Deadline-o.elapsed, 0))
		defer cancel()
	}
	o.backupNames = map[string]string{}
	var err error
	switch o.spec.Operation {
	case api.BackupRunOperationBackup:
		err = o.backup(ctx)
	case api.BackupRunOperationRestore:
		err = o.restore(ctx)
	case api.BackupRunOperationDelete:
		err = o.deleteUnfinished(ctx)
	default:
		err = fmt.Errorf("unknown operation %q", o.spec.Operation)
	}
	if err != nil {
		if o.source.env != "" && len(o.source.schemaCopies) > 0 {
			o.cleanupSourceCopies(context.WithoutCancel(ctx))
		}
		o.outcome.failed = true
		o.outcome.message = err.Error()
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
			o.outcome.deadline = true
			o.outcome.message = fmt.Sprintf("the %s ran past its activeDeadlineSeconds, %s", o.spec.Operation, o.spec.Deadline)
		}
		o.mu.Lock()
		o.outcome.unchanged = !o.status.Mutated
		o.mu.Unlock()
		o.eventf(core.EventTypeWarning, "Orchestrator"+operationTitle(o.spec.Operation)+"Failed", "%s", o.outcome.message)
	}
	return o.outcome
}

func (o *orchestrator) selectNow(ctx context.Context, host string) (string, error) {
	rows, err := o.ch.Query(ctx, host, "SELECT now('UTC') AS t")
	if err != nil {
		return "", err
	}
	if len(rows) == 0 {
		return "", errors.New("no time")
	}
	now, _ := rows[0]["t"].(time.Time)
	return now.UTC().Format(clickHouseTimeLayout), nil
}

func (o *orchestrator) insertAction(ctx context.Context, host, command string) error {
	timeout := sidecarPushTimeout
	if isSyncCommand(command) {
		timeout = max(o.httpReceiveTimeout()+sidecarPushMargin, sidecarPushTimeout)
	}
	err := o.ch.Exec(ctx, host, getInsertSQL(command, o.httpReceiveTimeout()), timeout)
	if (err != nil) && isBusyError(err) {
		return fmt.Errorf("%w: %v", errSidecarBusy, err)
	}
	return err
}

// sidecarBusyText is the clickhouse-backup HTTP 500 text for ErrAPILocked.
const sidecarBusyText = "another operation is currently running"

// isBusyError matches the text only, because a status code alone could match digits of a backup name or date.
func isBusyError(err error) bool {
	return strings.Contains(err.Error(), sidecarBusyText)
}

func getInsertSQL(command string, receiveTimeout time.Duration) string {
	timeout := strconv.FormatInt(int64(max(receiveTimeout, time.Second)/time.Second), 10)
	return "INSERT INTO system.backup_actions (command) SELECT " + quote(command) +
		" SETTINGS async_insert = 0, http_receive_timeout = " + timeout + ", http_send_timeout = " + timeout
}

func (o *orchestrator) kill(ctx context.Context, host, command string) error {
	kill := killCommand(command)
	timeFrom, err := o.selectNow(ctx, host)
	if err != nil {
		return fmt.Errorf("cannot read the time of ClickHouse: %s", describeQueryError(err))
	}
	o.record(api.BackupRunAction{Step: stepKill, Host: host, Command: kill, TimeFrom: timeFrom})
	o.log.Info("%s: %s", host, kill)
	o.eventf(core.EventTypeNormal, "OrchestratorCommand", "%s: %s", host, kill)
	pushErr := o.insertAction(ctx, host, kill)
	polls := max(o.errorResponsesMax(), 1)
	for attempt := 0; attempt < polls; attempt++ {
		if (attempt > 0) && !o.sleep(ctx) {
			return ctx.Err()
		}
		rows, err := o.selectActions(ctx, host, "status = 'in progress'")
		if err != nil {
			continue
		}
		if !slices.ContainsFunc(rows, func(row actionRow) bool { return row.running() && (row.Command == command) }) {
			o.eventf(core.EventTypeNormal, "OrchestratorDeletionKilled", "%s: %s killed", host, command)
			return nil
		}
	}
	if pushErr != nil {
		return fmt.Errorf("%s: %s", kill, describeQueryError(pushErr))
	}
	return fmt.Errorf("%s still runs %d polls after it was killed", command, polls)
}

// The sidecar splits the command like a shell, so the target command is quoted.
func killCommand(command string) string {
	return commandKill + ` "` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(command) + `"`
}

func (o *orchestrator) selectAction(ctx context.Context, host, command, timeFrom string) (*actionRow, error) {
	rows, err := o.selectActions(ctx, host, "command = "+quote(command)+" AND start >= "+utcTime(timeFrom))
	if (err != nil) || (len(rows) == 0) {
		return nil, err
	}
	return &rows[0], nil
}

func (o *orchestrator) selectActions(ctx context.Context, host, where string) ([]actionRow, error) {
	rows, err := o.ch.Query(ctx, host, "SELECT command, toTimeZone(start, 'UTC') AS start, toTimeZone(finish, 'UTC') AS finish, "+
		"status, error FROM system.backup_actions WHERE "+where+" ORDER BY start ASC")
	var actions []actionRow
	for _, row := range rows {
		start, _ := row["start"].(time.Time)
		finish, _ := row["finish"].(time.Time)
		actions = append(actions, actionRow{Command: text(row["command"]), Start: start.UTC(), Finish: finish.UTC(),
			Status: text(row["status"]), Error: text(row["error"])})
	}
	return actions, err
}

func (o *orchestrator) selectBusy(ctx context.Context, host string) (bool, error) {
	rows, err := o.ch.Query(ctx, host, "SELECT count() AS n FROM system.backup_actions WHERE status = 'in progress'")
	if (err != nil) || (len(rows) == 0) {
		return false, err
	}
	return number(rows[0]["n"]) > 0, nil
}

func (o *orchestrator) selectBackups(ctx context.Context, host, location string) ([]backupRow, error) {
	rows, err := o.ch.Query(ctx, host, "SELECT *, toTimeZone(created, 'UTC') AS created_utc FROM system.backup_list WHERE location = "+
		quote(location)+" ORDER BY created DESC")
	if err != nil {
		return nil, err
	}
	var backups []backupRow
	for _, row := range rows {
		created, _ := row["created_utc"].(time.Time)
		if created.Unix() <= 0 {
			created = time.Time{}
		}
		backups = append(backups, backupRow{
			Name: text(row["name"]), Location: text(row["location"]), Required: text(row["required"]), Desc: text(row["desc"]),
			DataSize: number(row["data_size"]), ObjectDiskSize: number(row["object_disk_size"]),
			MetadataSize: number(row["metadata_size"]), RBACSize: number(row["rbac_size"]), Size: number(row["size"]),
			Created: created.UTC(),
		})
	}
	return backups, nil
}

func (o *orchestrator) selectReady(ctx context.Context, host string) error {
	rows, err := o.ch.Query(ctx, host, "SELECT count() AS n FROM system.tables WHERE database = 'system' AND "+
		"name IN ('backup_actions', 'backup_list')")
	if err != nil {
		return fmt.Errorf("%s: ClickHouse does not answer: %w", host, err)
	}
	if (len(rows) == 0) || (number(rows[0]["n"]) != 2) {
		return fmt.Errorf("%s: ClickHouse has no system.backup_actions or system.backup_list: the clickhouse-backup sidecar "+
			"creates them as it starts, with api.create_integration_tables", host)
	}
	if _, err := o.ch.Query(ctx, host, "SELECT count() FROM system.backup_actions"); err != nil {
		return fmt.Errorf("%s: the clickhouse-backup sidecar does not answer system.backup_actions: %w", host, err)
	}
	return nil
}

func (o *orchestrator) eventf(eventType, reason, format string, args ...any) {
	if o.event != nil {
		o.event(eventType, reason, fmt.Sprintf(format, args...))
	}
}

func (o *orchestrator) update(change func(status *api.BackupRunStatus)) {
	o.mu.Lock()
	change(o.status)
	o.mu.Unlock()
	if o.changed != nil {
		o.changed()
	}
}

// plan returns a copy of the plan. Its slices are shared, so callers must not change them.
func (o *orchestrator) plan() api.BackupRunPlan {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.status.Plan == nil {
		return api.BackupRunPlan{}
	}
	return *o.status.Plan
}

func (o *orchestrator) setPlan(change func(plan *api.BackupRunPlan)) {
	o.update(func(status *api.BackupRunStatus) {
		if status.Plan == nil {
			status.Plan = &api.BackupRunPlan{}
		}
		change(status.Plan)
	})
}

func (o *orchestrator) step() api.BackupRunStep {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.status.Step
}

func (o *orchestrator) setStep(step api.BackupRunStep) {
	o.update(func(status *api.BackupRunStatus) { status.Step = step })
}

func (o *orchestrator) sleep(ctx context.Context) bool {
	return o.sleepFor(ctx, o.poll)
}

func (o *orchestrator) sleepFor(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-o.clock.After(d):
		return true
	}
}

func (o *orchestrator) actionTimeout() time.Duration {
	return cmp.Or(o.spec.Timeouts.GetActionTimeout(), actionTimeout)
}

func (o *orchestrator) unreachableTimeout() time.Duration {
	return cmp.Or(o.spec.Timeouts.GetUnreachableTimeout(), unreachableTimeout)
}

func (o *orchestrator) httpReceiveTimeout() time.Duration {
	return cmp.Or(o.spec.Timeouts.GetHTTPReceiveTimeout(), httpReceiveTimeout)
}

func (o *orchestrator) errorResponsesMax() int {
	return cmp.Or(o.spec.Timeouts.GetErrorResponsesMax(), errorResponsesMax)
}

func busyBackoff(poll time.Duration, tries int) time.Duration {
	d := poll
	for i := 1; (i < tries) && (d < busyBackoffMax); i++ {
		d *= 2
	}
	return min(d, max(busyBackoffMax, poll))
}

// retry waits for a silent host, because its pod can restart.
func (o *orchestrator) retry(ctx context.Context, host, what string, f func() error) error {
	since := o.clock.Now()
	announced := false
	for {
		err := f()
		if (err == nil) || errors.Is(err, errSidecarBusy) {
			return err
		}
		if (ctx.Err() != nil) || o.bestEffort || (o.clock.Since(since) >= o.unreachableTimeout()) {
			return fmt.Errorf("%s: cannot %s: %w", host, what, err)
		}
		if !announced {
			announced = true
			o.log.Info("%s: cannot %s, retrying for %s: %s", host, what, o.unreachableTimeout(), describeQueryError(err))
		}
		if !o.sleep(ctx) {
			return ctx.Err()
		}
	}
}

func (o *orchestrator) recorded(step api.BackupRunStep, host, command string) *api.BackupRunAction {
	o.mu.Lock()
	defer o.mu.Unlock()
	for i := range o.status.Actions {
		action := &o.status.Actions[i]
		if (action.Step == step) && (action.Host == host) && (action.Command == command) {
			copied := *action
			return &copied
		}
	}
	return nil
}

func (o *orchestrator) record(action api.BackupRunAction) {
	o.update(func(status *api.BackupRunStatus) {
		status.Actions = slices.DeleteFunc(status.Actions, func(recorded api.BackupRunAction) bool {
			return (recorded.Step == action.Step) && (recorded.Host == action.Host)
		})
		status.Actions = append(status.Actions, action)
	})
}

func (o *orchestrator) adoptable(row *actionRow) bool {
	return row.running() || !row.Finish.Before(o.startedAt.Add(-clockSkew))
}

func (o *orchestrator) adoptFrom() string {
	return o.startedAt.Add(-resumeAdoptWindow).UTC().Format(clickHouseTimeLayout)
}

func (o *orchestrator) submit(ctx context.Context, step api.BackupRunStep, host, command string, mutates bool) (*api.BackupRunAction, error) {
	// An action recorded without a time was planned but never inserted.
	if action := o.recorded(step, host, command); (action != nil) && (action.TimeFrom != "") {
		return action, nil
	}
	if o.resumed {
		var row *actionRow
		if err := o.retry(ctx, host, "read the actions of the sidecar", func() (err error) {
			row, err = o.selectAction(ctx, host, command, o.adoptFrom())
			return err
		}); err != nil {
			return nil, err
		}
		if (row != nil) && o.adoptable(row) {
			action := api.BackupRunAction{Step: step, Host: host, Command: command, TimeFrom: row.Start.Format(clickHouseTimeLayout), Status: row.Status, Error: row.Error}
			o.recordStarted(action, mutates)
			o.log.Info("%s: %s already started at %s", host, command, row.Start)
			return &action, nil
		}
	}
	for tries := 1; ; tries++ {
		var busy bool
		if err := o.retry(ctx, host, "read the actions of the sidecar", func() (err error) {
			busy, err = o.selectBusy(ctx, host)
			return err
		}); err != nil {
			return nil, err
		}
		if busy {
			if tries == 1 {
				o.log.Info("%s: another operation is in progress, waiting", host)
			}
			if !o.sleepFor(ctx, busyBackoff(o.poll, tries)) {
				return nil, ctx.Err()
			}
			continue
		}
		var timeFrom string
		if err := o.retry(ctx, host, "read the time of ClickHouse", func() (err error) {
			timeFrom, err = o.selectNow(ctx, host)
			return err
		}); err != nil {
			return nil, err
		}
		action := api.BackupRunAction{Step: step, Host: host, Command: command, TimeFrom: timeFrom}
		o.recordStarted(action, mutates)
		o.log.Info("%s: %s", host, command)
		o.eventf(core.EventTypeNormal, "OrchestratorCommand", "%s: %s", host, command)
		pushErr := o.insertAction(ctx, host, command)
		if errors.Is(pushErr, errSidecarBusy) {
			o.log.Info("%s: sidecar busy, queueing %s", host, command)
			if !o.sleepFor(ctx, busyBackoff(o.poll, tries)) {
				return nil, ctx.Err()
			}
			continue
		}
		if err := o.findStarted(ctx, action, pushErr); err != nil {
			o.log.Warning("%v", err)
			return nil, err
		}
		return &action, nil
	}
}

func (o *orchestrator) recordStarted(action api.BackupRunAction, mutates bool) {
	o.update(func(status *api.BackupRunStatus) { status.Mutated = status.Mutated || mutates })
	o.record(action)
}

func (o *orchestrator) findStarted(ctx context.Context, action api.BackupRunAction, pushErr error) error {
	host, command := action.Host, action.Command
	// A synchronous command whose insert failed, for example on a timeout, can still run on the sidecar.
	attempts := existenceAttempts
	if (pushErr != nil) && isSyncCommand(command) {
		attempts = max(o.errorResponsesMax(), existenceAttempts)
		o.log.Info("%s: the insert of %s failed (%s), looking for its row in system.backup_actions", host, command,
			describeQueryError(pushErr))
	}
	var failingSince time.Time
	for attempt := 0; attempt < attempts; {
		row, err := o.selectAction(ctx, host, command, action.TimeFrom)
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case (err != nil) && o.bestEffort:
			attempt++
		case err != nil:
			if failingSince.IsZero() {
				failingSince = o.clock.Now()
				o.log.Info("%s: cannot read the row of %s, retrying for %s: %s", host, command, o.unreachableTimeout(),
					describeQueryError(err))
			}
			if o.clock.Since(failingSince) >= o.unreachableTimeout() {
				return fmt.Errorf("%s: %s: cannot read its row in system.backup_actions for %s: %s", host, command,
					o.unreachableTimeout(), describeQueryError(err))
			}
		case row != nil:
			if pushErr != nil {
				o.log.Info("%s: %s reached the sidecar despite the failed insert, its status: %s", host, command, row.Status)
			}
			return nil
		default:
			failingSince = time.Time{}
			attempt++
		}
		if !o.sleep(ctx) {
			return ctx.Err()
		}
	}
	if pushErr != nil {
		return fmt.Errorf("%s: %s failed: %v", host, command, pushErr)
	}
	return fmt.Errorf("%s: %s: no response from the server", host, command)
}

func isSyncCommand(command string) bool {
	return strings.HasPrefix(command, commandDeleteLocal+" ") || strings.HasPrefix(command, commandDeleteRemote+" ")
}

// lostState is what happened to a command whose row is gone from system.backup_actions.
type lostState int

const (
	// lostRunning: the sidecar runs the command again, in a new row.
	lostRunning lostState = iota
	// lostDone: the command finished before the sidecar restarted.
	lostDone
	// lostFailed: the outcome is unknown, so the command counts as failed.
	lostFailed
)

// findLost checks a command whose row is gone. system.backup_actions lives in the sidecar memory,
// so a sidecar restart removes the row.
func (o *orchestrator) findLost(ctx context.Context, action *api.BackupRunAction, name string) (lostState, error) {
	if rows, err := o.selectActions(ctx, action.Host, "start >= "+utcTime(action.TimeFrom)); err == nil {
		for _, row := range rows {
			if strings.HasSuffix(row.Command, " "+name) && row.running() {
				return lostRunning, nil
			}
		}
	}
	where := ""
	switch {
	case strings.HasPrefix(action.Command, "create_remote"):
		where = "remote"
	case strings.HasPrefix(action.Command, commandDownload):
		where = "local"
	default:
		return lostFailed, fmt.Errorf("%s: the sidecar restarted during %s, which it does not resume: the %s is partially applied",
			action.Host, action.Command, o.spec.Operation)
	}
	if usable, err := o.usable(ctx, action.Host, where, name); (err == nil) && usable {
		o.log.Info("%s: %s completed before the sidecar restarted", action.Host, action.Command)
		return lostDone, nil
	}
	return lostFailed, fmt.Errorf("%s: the sidecar restarted during %s and resumed nothing, the outcome is unknown", action.Host,
		action.Command)
}

func (o *orchestrator) wait(ctx context.Context, actions []*api.BackupRunAction, names map[string]string) map[string]error {
	failures := map[string]error{}
	empty := map[string]int{}
	failing := map[string]time.Time{}
	failure := map[string]string{}
	pending := slices.Clone(actions)
	since := o.clock.Now()
	for len(pending) > 0 {
		var running []*api.BackupRunAction
		for _, action := range pending {
			if action.Status == actionSuccess {
				continue
			}
			row, err := o.selectAction(ctx, action.Host, action.Command, action.TimeFrom)
			switch {
			case ctx.Err() != nil:
				failures[action.Host] = ctx.Err()
				continue
			case err != nil:
				// A failed poll says nothing about the command, so poll again until the unreachable timeout.
				description := describeQueryError(err)
				first, failed := failing[action.Host]
				if !failed {
					first = o.clock.Now()
					failing[action.Host] = first
				}
				if description != failure[action.Host] {
					failure[action.Host] = description
					o.log.Info("%s: cannot read the row of %s, retrying for %s from the first error: %s", action.Host,
						action.Command, o.unreachableTimeout(), description)
				}
				if o.clock.Since(first) >= o.unreachableTimeout() {
					failures[action.Host] = fmt.Errorf("%s: %s: cannot read its row in system.backup_actions for %s: %s",
						action.Host, action.Command, o.unreachableTimeout(), description)
					continue
				}
				running = append(running, action)
				continue
			}
			if _, failed := failing[action.Host]; failed {
				o.log.Info("%s: system.backup_actions answers again", action.Host)
				delete(failing, action.Host)
				delete(failure, action.Host)
			}
			if row == nil {
				empty[action.Host]++
				o.log.Info("%s: no row of %s started at %s or later in system.backup_actions, %d of %d polls in a row",
					action.Host, action.Command, action.TimeFrom, empty[action.Host], o.errorResponsesMax())
				if empty[action.Host] <= o.errorResponsesMax() {
					running = append(running, action)
					continue
				}
				state, lostErr := o.findLost(ctx, action, names[action.Host])
				switch state {
				case lostRunning:
					empty[action.Host] = 0
					running = append(running, action)
				case lostDone:
					action.Status = actionSuccess
					o.record(*action)
				case lostFailed:
					failures[action.Host] = lostErr
				}
				continue
			}
			empty[action.Host] = 0
			if row.running() {
				if action.Status != actionInProgress {
					action.Status = actionInProgress
					o.record(*action)
				}
				running = append(running, action)
				continue
			}
			action.Status, action.Error = row.Status, row.Error
			o.record(*action)
			o.eventf(core.EventTypeNormal, "OrchestratorCommandFinished", "%s: %s ended with status %s", action.Host, action.Command,
				row.Status)
			if row.Status != actionSuccess {
				failures[action.Host] = fmt.Errorf("%s: %s ended with status '%s': %s", action.Host, action.Command, row.Status, row.Error)
			}
		}
		pending = running
		if len(pending) == 0 {
			break
		}
		if o.clock.Since(since) >= o.actionTimeout() {
			for _, action := range pending {
				failures[action.Host] = fmt.Errorf("%s: %s: Action Timeout, not finished in %s", action.Host, action.Command,
					o.actionTimeout())
			}
			break
		}
		if !o.sleep(ctx) {
			for _, action := range pending {
				failures[action.Host] = ctx.Err()
			}
			break
		}
	}
	return failures
}

func (o *orchestrator) runAll(
	ctx context.Context, step api.BackupRunStep, hosts []string, mutates bool,
	command func(host string) string,
) ([]string, []string) {
	var actions []*api.BackupRunAction
	var failed, failures []string
	for _, host := range hosts {
		action, err := o.submit(ctx, step, host, command(host), mutates)
		if err == nil {
			actions = append(actions, action)
			continue
		}
		failed, failures = append(failed, host), append(failures, err.Error())
		o.eventf(core.EventTypeWarning, "OrchestratorHostFailed", "%s: %s failed: %v", host, step, err)
		break
	}
	return o.waitAll(ctx, step, hosts, actions, failed, failures)
}

func (o *orchestrator) waitAll(ctx context.Context, step api.BackupRunStep, hosts []string, actions []*api.BackupRunAction,
	failed, failures []string) ([]string, []string) {
	results := o.wait(ctx, actions, o.backupNames)
	for _, host := range hosts {
		if err := results[host]; err != nil {
			failed, failures = append(failed, host), append(failures, err.Error())
			o.eventf(core.EventTypeWarning, "OrchestratorHostFailed", "%s: %s failed: %v", host, step, err)
		} else if slices.ContainsFunc(actions, func(action *api.BackupRunAction) bool { return action.Host == host }) {
			o.eventf(core.EventTypeNormal, "OrchestratorHostStepSucceeded", "%s: %s %s succeeded%s", host, step, o.backupNames[host],
				o.downloadNote(step, host))
		}
	}
	return failed, failures
}

func (o *orchestrator) runOne(ctx context.Context, step api.BackupRunStep, host, command string, mutates bool) error {
	failed, failures := o.runAll(ctx, step, []string{host}, mutates, func(string) string { return command })
	if len(failed) > 0 {
		return errors.New(strings.Join(failures, "; "))
	}
	return nil
}

func (o *orchestrator) list(ctx context.Context, host, location string) ([]backupRow, error) {
	var rows []backupRow
	err := o.retry(ctx, host, "list the "+location+" backups", func() (err error) {
		rows, err = o.selectBackups(ctx, host, location)
		return err
	})
	if err != nil {
		o.log.Warning("%v", err)
	}
	return rows, err
}

func findBackup(rows []backupRow, name string) *backupRow {
	for i := range rows {
		if rows[i].Name == name {
			return &rows[i]
		}
	}
	return nil
}

func (o *orchestrator) usable(ctx context.Context, host, location, name string) (bool, error) {
	rows, err := o.list(ctx, host, location)
	if err != nil {
		return false, err
	}
	row := findBackup(rows, name)
	return (row != nil) && !row.broken(), nil
}

func (o *orchestrator) deleteBackup(ctx context.Context, step api.BackupRunStep, host, location, name string) error {
	command := commandDeleteLocal + " " + name
	if location == "remote" {
		command = commandDeleteRemote + " " + name
	}
	return o.runOne(ctx, step, host, command, location == "remote")
}

// cleanup is bounded, so the run always ends, even if ctx is never canceled.
func (o *orchestrator) cleanup(ctx context.Context, step api.BackupRunStep, host, name string) error {
	return o.cleanupCommand(ctx, step, host, commandDeleteLocal+" "+name)
}

func (o *orchestrator) cleanupCommand(ctx context.Context, step api.BackupRunStep, host, command string) error {
	busy, err := o.selectBusy(ctx, host)
	switch {
	case err != nil:
		return fmt.Errorf("cannot read the actions of the sidecar: %s", describeQueryError(err))
	case busy:
		return errors.New("the sidecar runs another command")
	}
	timeFrom, err := o.selectNow(ctx, host)
	if err != nil {
		return fmt.Errorf("cannot read the time of ClickHouse: %s", describeQueryError(err))
	}
	action := api.BackupRunAction{Step: step, Host: host, Command: command, TimeFrom: timeFrom}
	o.record(action)
	o.log.Info("%s: %s", host, command)
	o.eventf(core.EventTypeNormal, "OrchestratorCommand", "%s: %s", host, command)
	pushErr := o.insertAction(ctx, host, command)
	if errors.Is(pushErr, errSidecarBusy) {
		return errors.New("the sidecar runs another command")
	}
	polls := max(o.errorResponsesMax(), 1)
	for attempt := 0; attempt < polls; attempt++ {
		if (attempt > 0) && !o.sleep(ctx) {
			return ctx.Err()
		}
		row, err := o.selectAction(ctx, host, command, timeFrom)
		if (err != nil) || (row == nil) || row.running() {
			continue
		}
		action.Status, action.Error = row.Status, row.Error
		o.record(action)
		if row.Status != actionSuccess {
			return fmt.Errorf("%s ended with status '%s': %s", command, row.Status, row.Error)
		}
		return nil
	}
	if pushErr != nil {
		return fmt.Errorf("%s: %s", command, describeQueryError(pushErr))
	}
	return fmt.Errorf("%s: no finished row of it in system.backup_actions after %d polls", command, polls)
}

func deleteByHand(name string) string {
	return fmt.Sprintf("INSERT INTO system.backup_actions(command) VALUES ('%s %s')", commandDeleteLocal, name)
}

func (o *orchestrator) shardOf(host string) string {
	if o.spec.Shard != nil {
		if shard := o.spec.Shard(host); shard != "" {
			return shard
		}
	}
	return host
}

func (o *orchestrator) succeeded(step api.BackupRunStep, host string) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, action := range o.status.Actions {
		if (action.Step == step) && (action.Host == host) && (action.Status == actionSuccess) {
			return true
		}
	}
	return false
}

func operationTitle(operation api.BackupRunOperation) string {
	switch operation {
	case api.BackupRunOperationBackup:
		return "Backup"
	case api.BackupRunOperationDelete:
		return "Deletion"
	}
	return "Restore"
}

func (o *orchestrator) fallBackHosts(ctx context.Context) []string {
	hosts := slices.Clone(o.spec.BackupHosts)
	if len(o.spec.FallbackHosts) != len(hosts) {
		return hosts
	}
	for i, host := range hosts {
		fallback := o.spec.FallbackHosts[i]
		if host == fallback {
			continue
		}
		if err := o.selectReady(ctx, host); err != nil {
			o.log.Info("%s: the preferred replica does not answer (%v), backing up %s instead", host, err, fallback)
			o.eventf(core.EventTypeNormal, "OrchestratorReplicaFallback", "%s does not answer, the backup of its shard runs on %s",
				host, fallback)
			hosts[i] = fallback
		}
	}
	return hosts
}

func (o *orchestrator) ready(ctx context.Context, hosts []string) error {
	for _, host := range hosts {
		if err := o.retry(ctx, host, "drive the sidecar", func() error { return o.selectReady(ctx, host) }); err != nil {
			return fmt.Errorf("preflight failed: %v", err)
		}
	}
	return nil
}

func (o *orchestrator) checkPaths() error {
	if o.spec.PathCheck == nil {
		return nil
	}
	result, err := o.spec.PathCheck.Check()
	if err != nil {
		return err
	}
	o.storagePaths = result
	for _, advice := range result.Advice {
		o.log.Info("WARNING: %s", advice)
		o.eventf(core.EventTypeWarning, "OrchestratorStoragePathAdvice", "%s", advice)
	}
	if result.Log != "" {
		o.log.Info("%s", result.Log)
	}
	return nil
}

func configOverrides(overrides []string) string {
	var flags strings.Builder
	for _, item := range overrides {
		flags.WriteString(" " + api.BackupConfigOverrideFlag + item)
	}
	return flags.String()
}

// skipEnv adds the default system tables, because a custom list would replace them.
func skipEnv(skipTables, skipEngines []string) []string {
	var flags []string
	if len(skipTables) > 0 {
		flags = append(flags, "--env=CLICKHOUSE_SKIP_TABLES="+defaultSkipTables+","+strings.Join(skipTables, ","))
	}
	if len(skipEngines) > 0 {
		flags = append(flags, "--env=CLICKHOUSE_SKIP_TABLE_ENGINES="+strings.Join(skipEngines, ","))
	}
	return flags
}

func heldReport(names []string) string {
	shown := names
	more := ""
	if len(names) > heldReportMax {
		shown, more = names[:heldReportMax], fmt.Sprintf(" +%d", len(names)-heldReportMax)
	}
	return strings.Join(shown, " ") + more
}

type actionRow struct {
	Command string
	Start   time.Time
	Finish  time.Time
	Status  string
	Error   string
}

const (
	actionInProgress = "in progress"
	actionSuccess    = "success"
)

func (row *actionRow) running() bool {
	return (row.Finish.Year() <= 1970) || (row.Status == actionInProgress)
}

type backupRow struct {
	Name           string
	Location       string
	Required       string
	Desc           string
	DataSize       uint64
	ObjectDiskSize uint64
	MetadataSize   uint64
	RBACSize       uint64
	Size           uint64
	// Created is zero when the row tells no time.
	Created time.Time
}

func (row *backupRow) broken() bool {
	return strings.HasPrefix(row.Desc, "broken")
}

func (row *backupRow) holdsData() bool {
	return (row.DataSize != 0) || (row.ObjectDiskSize != 0)
}

func (row *backupRow) sized() bool {
	return (row.DataSize != 0) || (row.ObjectDiskSize != 0) || (row.MetadataSize != 0) || (row.RBACSize != 0)
}

type clickHouse interface {
	Query(ctx context.Context, host, query string) ([]map[string]any, error)
	Exec(ctx context.Context, host, query string, timeout time.Duration) error
}

var (
	errSidecarBusy        = errors.New("the sidecar runs another operation")
	errNoClickHouseAccess = errors.New("the operator configuration sets no ClickHouse username and password, " +
		"clickhouse.access.username and password or the Secret clickhouse.access.secret names: backup uses no default credentials")
)

// Such queries can list the remote storage, so the limit is long.
const sidecarQueryTimeout = 10 * time.Minute

// A isSyncCommand delete answers only when done, so its limit is the run HTTP receive timeout plus sidecarPushMargin.
const (
	sidecarPushTimeout = 30 * time.Second
	sidecarPushMargin  = 30 * time.Second
)

type clickHouseSQL struct {
	endpoint func(host string) model.HostEndpoint
}

func newClickHouseSQL(endpoint func(host string) model.HostEndpoint) (*clickHouseSQL, error) {
	if err := clickHouseAccess(); err != nil {
		return nil, err
	}
	return &clickHouseSQL{endpoint: endpoint}, nil
}

// Default ClickHouse credentials do not count.
func clickHouseAccess() error {
	if !chop.Config().HasExplicitClickHouseAccess() {
		return errNoClickHouseAccess
	}
	return nil
}

func (s *clickHouseSQL) connection(host string) *clickhouse.Connection {
	params := clickhouse.NewClusterConnectionParamsFromCHOpConfig(chop.Config())
	params.SetQueryTimeout(sidecarQueryTimeout)
	address := host
	if s.endpoint != nil {
		endpoint := s.endpoint(host)
		address = endpoint.Address
		params.OverlayClusterSecurityTLS(endpoint.TLS).OverlayHostPorts(endpoint.HTTPPort, endpoint.HTTPSPort)
	}
	return clickhouse.GetPooledDBConnection(params.NewEndpointConnectionParams(address))
}

var quoter = strings.NewReplacer(`\`, `\\`, `'`, `\'`)

func quote(value string) string {
	return "'" + quoter.Replace(value) + "'"
}

func utcTime(value string) string {
	return "toDateTime(" + quote(value) + ", 'UTC')"
}

func text(value any) string {
	s, _ := value.(string)
	return s
}

func number(value any) uint64 {
	switch n := value.(type) {
	case uint64:
		return n
	case uint32:
		return uint64(n)
	case int64:
		return uint64(max(n, 0))
	}
	return 0
}

func (s *clickHouseSQL) Query(ctx context.Context, host, query string) ([]map[string]any, error) {
	result, err := s.connection(host).QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer result.Close()
	if result == nil || result.Rows == nil {
		return nil, nil
	}
	columns, err := result.Rows.Columns()
	if err != nil {
		return nil, err
	}
	var rows []map[string]any
	for result.Rows.Next() {
		values := make([]any, len(columns))
		pointers := make([]any, len(columns))
		for i := range values {
			pointers[i] = &values[i]
		}
		if err := result.Rows.Scan(pointers...); err != nil {
			return nil, err
		}
		row := map[string]any{}
		for i, column := range columns {
			row[column] = values[i]
		}
		rows = append(rows, row)
	}
	return rows, result.Rows.Err()
}

func (s *clickHouseSQL) Exec(ctx context.Context, host, query string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	opts := clickhouse.NewQueryOptions().SetSilent(true)
	opts.SetQueryTimeout(timeout)
	return s.connection(host).Exec(ctx, query, opts)
}

var invalidResponseCodes = map[int]bool{
	6:   true, // CANNOT_PARSE_TEXT
	26:  true, // CANNOT_PARSE_QUOTED_STRING
	27:  true, // CANNOT_PARSE_INPUT_ASSERTION_FAILED
	38:  true, // CANNOT_PARSE_DATE
	41:  true, // CANNOT_PARSE_DATETIME
	72:  true, // CANNOT_PARSE_NUMBER
	117: true, // INCORRECT_DATA
}

var (
	clickHouseCodeRegexp = regexp.MustCompile(`(?i)(status\s+)?code:\s*(\d+)`)
	httpStatusRegexp     = regexp.MustCompile(`(?i)HTTP status code:\s*(\d+)`)
)

func describeQueryError(err error) string {
	if err == nil {
		return ""
	}
	text := err.Error()
	var details []string
	code := 0
	var driverErr *chdriver.Error
	if errors.As(err, &driverErr) {
		code = driverErr.Code
	} else {
		for _, match := range clickHouseCodeRegexp.FindAllStringSubmatch(text, -1) {
			if match[1] == "" {
				code, _ = strconv.Atoi(match[2])
				break
			}
		}
	}
	if code != 0 {
		details = append(details, "ClickHouse error code "+strconv.Itoa(code))
	}
	if match := httpStatusRegexp.FindStringSubmatch(text); match != nil {
		details = append(details, "HTTP status code "+match[1]+" from the sidecar")
	}
	lower := strings.ToLower(text)
	switch {
	case invalidResponseCodes[code] || strings.Contains(lower, "cannot parse") || strings.Contains(lower, "jsoneachrow"):
		details = append(details, "the response of the sidecar is not valid JSON")
	case (code == 0) && (errors.Is(err, context.DeadlineExceeded) || strings.Contains(lower, "connection refused") ||
		strings.Contains(lower, "no such host") || strings.Contains(lower, "i/o timeout") ||
		strings.Contains(lower, "transport failed") || strings.Contains(lower, "eof")):
		details = append(details, "ClickHouse does not answer")
	}
	if len(details) == 0 {
		return text
	}
	return strings.Join(details, ", ") + ": " + text
}
