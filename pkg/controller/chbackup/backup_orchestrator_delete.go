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
	"fmt"
	"slices"
	"strings"

	core "k8s.io/api/core/v1"

	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
)

const (
	commandKill                   = "kill"
	stepKill    api.BackupRunStep = "kill"
	stepDelete  api.BackupRunStep = "delete"
)

func (o *orchestrator) deleteUnfinished(ctx context.Context) error {
	o.mu.Lock()
	hosts := slices.Clone(o.status.Hosts)
	o.mu.Unlock()
	o.bestEffort = o.plan().GiveUp
	defer func() { o.bestEffort = false }()
	deletedRemote := map[string]bool{}
	var left []string
	for _, host := range hosts {
		if host.Backup == "" {
			continue
		}
		unreachable, err := o.deleteFrom(ctx, host.Host, host.Backup, deletedRemote)
		if err == nil {
			continue
		}
		left = append(left, fmt.Sprintf("%s=%s (%v)", host.Host, host.Backup, err))
		o.eventf(core.EventTypeWarning, "OrchestratorDeletionLeft", "%s: what the unfinished backup %s left there is left: %v; %s",
			host.Host, host.Backup, err, deleteBackupByHand(host.Backup))
		if unreachable && !o.bestEffort {
			o.log.Info("%s does not answer: every host left is tried once", host.Host)
			o.bestEffort = true
		}
	}
	if len(left) > 0 {
		return fmt.Errorf("left on %s", strings.Join(left, "; "))
	}
	return nil
}

func (o *orchestrator) deleteFrom(ctx context.Context, host, name string, deletedRemote map[string]bool) (bool, error) {
	var rows []actionRow
	if err := o.retry(ctx, host, "read the commands in progress", func() (err error) {
		rows, err = o.selectActions(ctx, host, "status = 'in progress'")
		return err
	}); err != nil {
		return true, err
	}
	for _, row := range rows {
		// Never kill a command of another backup or tool. The delete that follows is then refused.
		if !row.running() || !isCommandContainsBackupName(row.Command, name) {
			continue
		}
		if err := o.kill(ctx, host, row.Command); err != nil {
			return false, err
		}
	}

	local, err := o.listed(ctx, host, "local", name)
	if err != nil {
		return true, err
	}
	if local {
		if err := o.cleanup(ctx, stepDelete, host, name); err != nil {
			return false, err
		}
		o.eventf(core.EventTypeNormal, "OrchestratorDeletionDeleted", "%s: the local copy of the unfinished backup %s deleted", host, name)
	}

	shard := o.shardOf(host) + "|" + name
	if deletedRemote[shard] {
		return false, nil
	}
	remote, err := o.listed(ctx, host, "remote", name)
	if err != nil {
		return true, err
	}
	if remote {
		if err := o.cleanupCommand(ctx, stepDelete, host, commandDeleteRemote+" "+name); err != nil {
			return false, err
		}
		o.eventf(core.EventTypeNormal, "OrchestratorDeletionDeleted", "%s: the remote copy of the unfinished backup %s deleted", host, name)
	}
	deletedRemote[shard] = true
	return false, nil
}

func isCommandContainsBackupName(command, name string) bool {
	fields := strings.Fields(command)
	return (len(fields) > 1) && slices.Contains(fields[1:], name)
}

func deleteBackupByHand(name string) string {
	return fmt.Sprintf("delete it by hand with %s and INSERT INTO system.backup_actions(command) VALUES ('%s %s')",
		deleteByHand(name), commandDeleteRemote, name)
}
