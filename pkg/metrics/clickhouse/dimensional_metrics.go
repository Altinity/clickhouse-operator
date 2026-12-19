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

package clickhouse

import (
	"context"
	"database/sql"
	"regexp"
	"strings"
)

const dimensionalPartsName = "dimensional.merge_tree_parts"

// Require an explicit table name, so existing wildcards don't opt hosts in.
func dimensionalMetricsEnabled(pattern string, filter MetricsFilter) bool {
	if !strings.Contains(pattern, "dimensional_metrics") || IsExcluded(filter, dimensionalPartsName) {
		return false
	}
	matched, err := regexp.MatchString(pattern, "dimensional_metrics")
	return err == nil && matched
}

const queryDimensionalPartsSQL = `
	SELECT labels['part_state'] AS state, toString(sum(value))
	FROM system.dimensional_metrics
	WHERE metric = 'merge_tree_parts'
	  AND labels['part_state'] IN ('Temporary', 'PreActive', 'Active', 'Outdated', 'Deleting', 'DeleteOnDestroy')
	GROUP BY state
	LIMIT 6`

func getDimensionalParts(ctx context.Context, query func(context.Context, string, ScanFunction) (Table, error)) (Table, error) {
	// Older servers cannot resolve the table even inside an unused UNION branch.
	var supported bool
	_, err := query(ctx, `
		SELECT 1 FROM system.columns
		WHERE database = 'system' AND table = 'dimensional_metrics' AND name = 'labels'
		LIMIT 1`, func(_ *sql.Rows, _ *Table) error {
		supported = true
		return nil
	})
	if err != nil || !supported {
		return nil, err
	}
	return query(ctx, queryDimensionalPartsSQL, func(rows *sql.Rows, data *Table) error {
		var state, value string
		if err := rows.Scan(&state, &value); err != nil {
			return err
		}
		*data = append(*data, []string{state, value})
		return nil
	})
}
