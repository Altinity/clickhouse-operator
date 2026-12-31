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

package config

import (
	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/util"
)

const (
	// CommonConfigDir specifies folder's name, where generated common XML files for ClickHouse would be placed
	CommonConfigDir = api.CommonConfigDirClickHouse

	// UsersConfigDir specifies folder's name, where generated users XML files for ClickHouse would be placed
	UsersConfigDir = api.UsersConfigDirClickHouse

	// HostConfigDir specifies folder's name, where generated host XML files for ClickHouse would be placed
	HostConfigDir = api.HostConfigDirClickHouse

	// TemplatesDir specifies folder's name where ClickHouseInstallationTemplates are located
	TemplatesDir = api.TemplatesDirClickHouse
)

const (
	DirPathConfigRoot = "/etc/clickhouse-server"

	// DirPathConfigCommon specifies full path to folder,
	// where generated common XML files for the following sections would be placed:
	// 1. remote servers
	// 2. operator-provided additional config files
	DirPathConfigCommon = DirPathConfigRoot + "/" + CommonConfigDir + "/"

	// DirPathConfigUsers specifies full path to folder, where generated users XML files would be placed
	// for the following sections:
	// 1. users
	// 2. quotas
	// 3. profiles
	// 4. operator-provided additional config files
	DirPathConfigUsers = DirPathConfigRoot + "/" + UsersConfigDir + "/"

	// DirPathConfigHost specifies full path to folder, where generated host XML files would be placed
	// for the following sections:
	// 1. macros
	// 2. zookeeper
	// 3. settings
	// 4. files
	// 5. operator-provided additional config files
	DirPathConfigHost = DirPathConfigRoot + "/" + HostConfigDir + "/"

	// DirPathSecretFilesConfig specifies full path to folder, where secrets are mounted
	DirPathSecretFilesConfig = DirPathConfigRoot + "/" + "secrets.d" + "/"

	// DirPathDataStorage specifies full path of data folder where ClickHouse would place its data storage
	DirPathDataStorage = "/var/lib/clickhouse"

	// DirPathLogStorage  specifies full path of data folder where ClickHouse would place its log files
	DirPathLogStorage = "/var/log/clickhouse-server"
)

const (
	// DefaultBusyBoxDockerImage specifies default BusyBox docker image to be used
	DefaultBusyBoxDockerImage = "busybox"

	// Name of container within Pod with ClickHouse instance.
	// Pod may have other containers included, such as monitoring, logging

	// ClickHouseContainerName specifies name of the clickhouse container in the pod
	ClickHouseContainerName = "clickhouse"

	// ClickHouseLogContainerName specifies name of the logger container in the pod
	ClickHouseLogContainerName = "clickhouse-log"

	// ClickHouseBackupContainerName specifies name of the operator-managed clickhouse-backup sidecar in the pod
	ClickHouseBackupContainerName = "clickhouse-backup"
)

// Default images can be overridden through the operator's environment, so that an OLM bundle (Red Hat certified
// operator) can pin them by digest to the images listed in the CSV relatedImages, as disconnected clusters require
var (
	// DefaultClickHouseDockerImage specifies default ClickHouse docker image to be used.
	DefaultClickHouseDockerImage = util.GetEnvOrDefault("CLICKHOUSE_OPERATOR_DEFAULT_CLICKHOUSE_IMAGE", "clickhouse/clickhouse-server:latest")

	// DefaultUbiDockerImage specifies default UBI image to be used.
	DefaultUbiDockerImage = util.GetEnvOrDefault("CLICKHOUSE_OPERATOR_DEFAULT_LOG_IMAGE", "registry.access.redhat.com/ubi8/ubi-minimal:latest")
)

// ClickHouseSidecarContainerNames are the containers the operator runs next to ClickHouse in a pod, none of which is
// ever ClickHouse: a pod template that names no container ClickHouseContainerName runs ClickHouse in its first other one
var ClickHouseSidecarContainerNames = []string{
	ClickHouseLogContainerName,
	ClickHouseBackupContainerName,
}

const (
	// The stable tag moves with each release, so the pull policy is Always unless the base container sets one.
	DefaultClickHouseBackupDockerImage     = "altinity/clickhouse-backup:stable"
	DefaultClickHouseBackupImagePullPolicy = "Always"

	// ClickHouseBackupAPIPortName specifies name of the clickhouse-backup REST API port of the sidecar
	ClickHouseBackupAPIPortName = "backup-api"
	// ClickHouseBackupAPIPortNumber specifies number of the clickhouse-backup REST API port of the sidecar
	ClickHouseBackupAPIPortNumber = 7171

	// ClickHouseBackupSharedDataVolumeName specifies name of the volume the operator mounts at DirPathDataStorage
	// in both the ClickHouse container and the sidecar of a host that has no volume there
	ClickHouseBackupSharedDataVolumeName = "clickhouse-backup-shared-data"

	// ClickHouseBackupConfigVolumeName specifies name of the volume of the generated backup configuration Secret,
	// which the sidecar alone mounts at DirPathClickHouseBackupConfig. kubelet keeps the file up to date, and
	// clickhouse-backup reads it anew for every operation, so a change reaches the sidecar without a restart.
	ClickHouseBackupConfigVolumeName = "clickhouse-backup-config"

	// DirPathClickHouseBackupConfig is where clickhouse-backup reads its configuration file from, unless
	// ClickHouseBackupEnvConfig names another one
	DirPathClickHouseBackupConfig = "/etc/clickhouse-backup"

	// Keys of the operator-generated backup Secret. They are named after the clickhouse-backup
	// environment variables they stand for. The integration tables call the REST API with the credentials,
	// and the generated configuration file of the sidecar takes all of them. The operator generates the REST API
	// credentials only: the ClickHouse ones are set by the user, or not at all, leaving clickhouse-backup with its
	// own defaults.
	ClickHouseBackupSecretKeyAPIUsername        = "API_USERNAME"
	ClickHouseBackupSecretKeyAPIPassword        = "API_PASSWORD"
	ClickHouseBackupSecretKeyClickHouseUsername = "CLICKHOUSE_USERNAME"
	ClickHouseBackupSecretKeyClickHousePassword = "CLICKHOUSE_PASSWORD"

	// ClickHouseBackupCommand starts the clickhouse-backup REST API server in the sidecar
	ClickHouseBackupCommand       = "/bin/clickhouse-backup"
	ClickHouseBackupCommandServer = "server"

	// Environment variables of the clickhouse-backup sidecar the operator sets besides the ones fed by the backup Secret
	ClickHouseBackupEnvAPIListen                = "API_LISTEN"
	ClickHouseBackupEnvAPISecure                = "API_SECURE"
	ClickHouseBackupEnvClickHouseHost           = "CLICKHOUSE_HOST"
	ClickHouseBackupEnvClickHousePort           = "CLICKHOUSE_PORT"
	ClickHouseBackupEnvClickHouseSecure         = "CLICKHOUSE_SECURE"
	ClickHouseBackupEnvClickHouseSkipVerify     = "CLICKHOUSE_SKIP_VERIFY"
	ClickHouseBackupEnvClickHouseRestartCommand = "CLICKHOUSE_RESTART_COMMAND"
	ClickHouseBackupEnvRestoreSchemaOnCluster   = "RESTORE_SCHEMA_ON_CLUSTER"
	ClickHouseBackupEnvBackupsToKeepLocal       = "BACKUPS_TO_KEEP_LOCAL"
	// Pinned: only schedule retention deletes backups, and a delete first rebases the incrementals that depend on it.
	ClickHouseBackupEnvBackupsToKeepRemote         = "BACKUPS_TO_KEEP_REMOTE"
	ClickHouseBackupEnvRebaseDuringDelete          = "REBASE_DURING_DELETE"
	ClickHouseBackupEnvRebaseBeforeRemoveOldRemote = "REBASE_BEFORE_REMOVE_OLD_REMOTE"
	// Kept off: clickhouse-backup sets operation overrides as process env vars, so a parallel operation would see them.
	ClickHouseBackupEnvAPIAllowParallel = "API_ALLOW_PARALLEL"
	// UTC: system.backup_actions shows times in container local time without a zone, compared with now('UTC').
	ClickHouseBackupEnvTZ = "TZ"
	ClickHouseBackupTZ    = "UTC"
	// Kept empty: a mapping makes clickhouse-backup restore into, and drop, other databases and tables.
	ClickHouseBackupEnvRestoreDatabaseMapping = "RESTORE_DATABASE_MAPPING"
	ClickHouseBackupEnvRestoreTableMapping    = "RESTORE_TABLE_MAPPING"
	// ClickHouseBackupEnvConfig names the configuration file clickhouse-backup reads instead of the one in
	// DirPathClickHouseBackupConfig
	ClickHouseBackupEnvConfig = "CLICKHOUSE_BACKUP_CONFIG"
	// ClickHouseBackupEnvAllowEmptyBackups lets a backup of a cluster without tables succeed. Without it every
	// scheduled backup of a freshly created cluster fails with "no tables for backup".
	ClickHouseBackupEnvAllowEmptyBackups = "ALLOW_EMPTY_BACKUPS"
	// Pinned: the operator calls the sidecar through the system.backup_actions and system.backup_list URL tables.
	ClickHouseBackupEnvAPICreateIntegrationTables = "API_CREATE_INTEGRATION_TABLES"
	ClickHouseBackupEnvAPIIntegrationTablesHost   = "API_INTEGRATION_TABLES_HOST"
	ClickHouseBackupIntegrationTablesHost         = "127.0.0.1"

	// ClickHouseBackupBackupsToKeepLocalDeleteAfterUpload makes clickhouse-backup delete the local copy of a
	// backup once it is uploaded. Its default keeps every local copy, and these fill up the data disk.
	ClickHouseBackupBackupsToKeepLocalDeleteAfterUpload = "-1"

	// The default restart command uses systemctl, which a sidecar lacks, so restored access objects stay unloaded.
	// Reload needs ClickHouse 23.3 or later.
	ClickHouseBackupRestartCommandReload = "sql:SYSTEM RELOAD USERS; sql:SYSTEM RELOAD CONFIG"

	// ClickHouseBackupClickHouseHost is where the sidecar reaches ClickHouse - both share the pod's network namespace
	ClickHouseBackupClickHouseHost = "localhost"
	// ClickHouseBackupAPIListenHost makes the REST API reachable through the host Service
	ClickHouseBackupAPIListenHost = "0.0.0.0"
)

// ClickHouseBackupUserNetworksIP lists the only addresses the backup user may connect from - the pod's loopback
var ClickHouseBackupUserNetworksIP = []string{"::1", "127.0.0.1"}

const (
	xmlTagYandex = "yandex"
)

const (
	configMacros        = "macros"
	configHostnamePorts = "hostname-ports"
	configProfiles      = "profiles"
	configQuotas        = "quotas"
	configRemoteServers = "remote_servers"
	configSettings      = "settings"
	configUsers         = "users"
	// UsersSection is the ClickHouse XML section generated as chop-generated-users.xml.
	UsersSection    = configUsers
	configZookeeper = "zookeeper"
)

const (
	// ZkDefaultPort specifies Zookeeper default port
	ZkDefaultPort = 2181
)
