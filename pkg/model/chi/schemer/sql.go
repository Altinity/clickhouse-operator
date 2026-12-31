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

package schemer

import (
	"context"
	"fmt"
	"strings"

	"github.com/MakeNowJust/heredoc"

	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/interfaces"
)

const ignoredDBs = `'system', 'information_schema', 'INFORMATION_SCHEMA'`
const createTableDBEngines = `'Ordinary','Atomic','Memory','Lazy'`

func (s *ClusterSchemer) sqlMaxReplicaDelay() string {
	sql := heredoc.Docf(`
		SELECT
			MAX(absolute_delay)
		FROM
			system.replicas
		`,
	)
	return sql
}

// sqlDropTable returns set of 'DROP TABLE ...' SQLs
func (s *ClusterSchemer) sqlDropTable(ctx context.Context, host *api.Host) ([]string, []string, error) {
	// There isn't a separate query for deleting views. To delete a view, use DROP TABLE
	// See https://clickhouse.yandex/docs/en/query_language/create/
	sql := heredoc.Docf(`
	    SELECT
	        DISTINCT name,
	        concat('DROP DICTIONARY IF EXISTS "', database, '"."', name, '"') AS drop_table_query
	    FROM
	        system.dictionaries
	    WHERE database != ''
	    UNION ALL
		SELECT
			DISTINCT name,
			concat('DROP TABLE IF EXISTS "', database, '"."', name, '" SYNC') AS drop_table_query
		FROM
			system.tables
		WHERE
			database NOT IN (%s) AND
			(engine like '%%MergeTree%%' OR engine like '%%View%%')
		UNION ALL
		SELECT
			DISTINCT name,
			concat('DROP DATABASE IF EXISTS "', name, '" SYNC') AS drop_table_query
		FROM
			system.databases
		WHERE
			engine = 'Replicated'
		`,
		ignoredDBs,
	)

	names, sqlStatements, _ := s.QueryUnzip2Columns(ctx, s.Names(interfaces.NameFQDNs, host, api.Host{}, false), sql)
	return names, sqlStatements, nil
}

// sqlSyncTable returns set of 'SYSTEM SYNC REPLICA database.table ...' SQLs
func (s *ClusterSchemer) sqlSyncTable(ctx context.Context, host *api.Host) ([]string, []string, error) {
	sql := heredoc.Doc(`
		SELECT
			DISTINCT name,
			concat('SYSTEM SYNC REPLICA "', database, '"."', name, '"') AS sync_table_query
		FROM
			system.tables
		WHERE
			engine LIKE 'Replicated%'
		`,
	)

	names, sqlStatements, _ := s.QueryUnzip2Columns(ctx, s.Names(interfaces.NameFQDNs, host, api.Host{}, false), sql)
	return names, sqlStatements, nil
}

func (s *ClusterSchemer) sqlCreateDatabaseDistributed(cluster string) string {
	var createDatabaseStmt string
	switch {
	case s.version.Matches(">= 22.12"):
		createDatabaseStmt = `'CREATE DATABASE IF NOT EXISTS "' || name || '" Engine = ' || engine_full AS create_db_query`
	default:
		createDatabaseStmt = `'CREATE DATABASE IF NOT EXISTS "' || name || '" Engine = ' || engine      AS create_db_query`
	}

	return heredoc.Docf(`
		SELECT
			DISTINCT name,
			%s
		FROM (
			SELECT
				*
			FROM
				clusterAllReplicas('%s', system.databases) databases
			SETTINGS skip_unavailable_shards = 1
		)
		WHERE name IN (
			SELECT
				DISTINCT arrayJoin([database, extract(engine_full, 'Distributed\\([^,]+, *\'?([^,\']+)\'?, *[^,]+')]) database
			FROM
				clusterAllReplicas('%s', system.tables) tables
			WHERE
				engine = 'Distributed'
			SETTINGS skip_unavailable_shards = 1
		)
		`,
		createDatabaseStmt,
		cluster,
		cluster,
	)
}

func (s *ClusterSchemer) sqlCreateTableDistributed(cluster string) string {
	return heredoc.Docf(`
		SELECT
			DISTINCT concat(database, '.', name) AS name,
			replaceRegexpOne(create_table_query, 'CREATE (TABLE|VIEW|MATERIALIZED VIEW|DICTIONARY)', 'CREATE \\1 IF NOT EXISTS'),
			extract(create_table_query, 'UUID \'([^\(\']*)') AS uuid,
			extract(create_table_query, 'INNER UUID \'([^\(\']*)') AS inner_uuid
		FROM
		(
			SELECT
				database,
				name,
				create_table_query,
				2 AS order
			FROM
				clusterAllReplicas('%s', system.tables) tables
			WHERE
				engine = 'Distributed'
			SETTINGS skip_unavailable_shards = 1
			UNION ALL
			SELECT
				extract(engine_full, 'Distributed\\([^,]+, *\'?([^,\']+)\'?, *[^,]+') AS e_database,
				extract(engine_full, 'Distributed\\([^,]+, [^,]+, *\'?([^,\\\')]+)') AS e_name,
				t.create_table_query,
				1 AS order
			FROM
				clusterAllReplicas('%s', system.tables) tables
			LEFT JOIN
				(
					SELECT
						DISTINCT database,
						name,
						create_table_query
					FROM
						clusterAllReplicas('%s', system.tables)
					SETTINGS skip_unavailable_shards = 1, show_table_uuid_in_table_create_query_if_not_nil=1
				) t
				ON (t.database = e_database and  t.name = e_name)
			WHERE
				engine = 'Distributed' AND t.create_table_query != ''
			SETTINGS skip_unavailable_shards = 1
		) tables
		ORDER BY order
		`,
		cluster,
		cluster,
		cluster,
	)
}

func (s *ClusterSchemer) sqlCreateDatabaseReplicated(cluster string) string {
	var createDatabaseStmt string
	switch {
	case s.version.Matches(">= 22.12"):
		createDatabaseStmt = `'CREATE DATABASE IF NOT EXISTS "' || name || '" Engine = ' || engine_full AS create_db_query`
	default:
		createDatabaseStmt = `'CREATE DATABASE IF NOT EXISTS "' || name || '" Engine = ' || engine      AS create_db_query`
	}

	return heredoc.Docf(`
		SELECT
			DISTINCT name,
			%s
		FROM
			clusterAllReplicas('%s', system.databases) databases
		WHERE
			name NOT IN (%s)
		SETTINGS skip_unavailable_shards = 1
		`,
		createDatabaseStmt,
		cluster,
		ignoredDBs,
	)
}

func (s *ClusterSchemer) sqlCreateTableReplicated(cluster string) string {
	return heredoc.Docf(`
		SELECT
			DISTINCT tables.name,
			replaceRegexpOne(create_table_query, 'CREATE (TABLE|VIEW|MATERIALIZED VIEW|DICTIONARY|LIVE VIEW|WINDOW VIEW)', 'CREATE \\1 IF NOT EXISTS'),
			extract(create_table_query, 'UUID \'([^\(\']*)') AS uuid,
			extract(create_table_query, 'INNER UUID \'([^\(\']*)') AS inner_uuid
		FROM
			clusterAllReplicas('%s', system.tables) tables
        LOCAL JOIN system.databases databases on (databases.name = tables.database)
		WHERE
			database NOT IN (%s) AND
			databases.engine IN (%s) AND
			create_table_query != '' AND
			name NOT LIKE '.inner.%%' AND
			name NOT LIKE '.inner_id.%%'
		SETTINGS skip_unavailable_shards=1, show_table_uuid_in_table_create_query_if_not_nil=1
		`,
		cluster,
		ignoredDBs,
		createTableDBEngines,
	)
}

func (s *ClusterSchemer) sqlCreateFunction(cluster string) string {
	return heredoc.Docf(`
		SELECT
			DISTINCT name,
			replaceRegexpOne(create_query, 'CREATE (FUNCTION)', 'CREATE \\1 IF NOT EXISTS')
		FROM
			clusterAllReplicas('%s', system.functions) tables
		WHERE
			create_query != ''
		SETTINGS skip_unavailable_shards=1
		`,
		cluster,
	)
}

func (s *ClusterSchemer) sqlDropReplica(databaseShards []string, replica string) []string {
	sqls := []string{
		fmt.Sprintf("SYSTEM DROP REPLICA '%s'", replica),
	}
	for _, shard := range databaseShards {
		// The shard name comes from the database definition, so it has to be escaped
		shard = strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(shard)
		sqls = append(sqls, fmt.Sprintf("SYSTEM DROP DATABASE REPLICA '%s|%s'", shard, replica))
	}
	return sqls
}

// sqlDatabaseReplicaShards lists shard names the replica has in the clusters of Replicated databases.
// These clusters are built from Keeper, thus include replicas which are down.
func (s *ClusterSchemer) sqlDatabaseReplicaShards(replica string) string {
	return fmt.Sprintf("SELECT DISTINCT database_shard_name FROM system.clusters WHERE database_replica_name = '%s'", replica)
}

func (s *ClusterSchemer) sqlIsReplicaActive(replica string) string {
	return fmt.Sprintf("SELECT sumMap(replica_is_active)['%s'] FROM system.replicas", replica)
}

func (s *ClusterSchemer) sqlActiveQueriesNum() string {
	return `SELECT count() FROM system.processes`
}

// sqlClusterDoesNotExistErrorCount counts CLUSTER_DOESNT_EXIST occurrences on a host.
// Non-zero means a cluster-dependent object (Distributed / DICTIONARY / refreshable MV) hit a
// terminal async startup-load failure because the host booted before its remote_servers was
// complete - i.e. the issue #2013 condition. A host with no cluster-dependent objects (or one that
// loaded them cleanly) reports 0.
func (s *ClusterSchemer) sqlClusterDoesNotExistErrorCount() string {
	return `SELECT sum(value) FROM system.errors WHERE name = 'CLUSTER_DOESNT_EXIST'`
}

func (s *ClusterSchemer) sqlVersion() string {
	return `SELECT version()`
}

// sqlSettingsChangeableWithoutRestartColumn is 1 when system.server_settings has
// changeable_without_restart. Asking system.columns avoids a failing query
func (s *ClusterSchemer) sqlSettingsChangeableWithoutRestartColumn() string {
	return `SELECT count() FROM system.columns WHERE database = 'system' AND table = 'server_settings' AND name = 'changeable_without_restart'`
}

// sqlSettingsChangeableWithoutRestart lists server settings ClickHouse applies without a restart.
func (s *ClusterSchemer) sqlSettingsChangeableWithoutRestart() string {
	return `SELECT name FROM system.server_settings WHERE changeable_without_restart = 'Yes'`
}

func (s *ClusterSchemer) sqlHostInCluster(cluster string) string {
	return heredoc.Docf(`
		SELECT
			count()
		FROM
			system.clusters
		WHERE
			cluster='%s' AND is_local
		`,
		cluster,
	)
}

func (s *ClusterSchemer) sqlShutDown() []string {
	return []string{"SYSTEM SHUTDOWN"}
}
