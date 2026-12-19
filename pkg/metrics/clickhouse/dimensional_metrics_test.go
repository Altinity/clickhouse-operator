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
	"strings"
	"testing"
)

func TestDimensionalMetricsOptIn(t *testing.T) {
	const enabled = "^(metrics|custom_metrics|dimensional_metrics|asynchronous_metrics)$"
	for _, pattern := range []string{"", "^(metrics|custom_metrics)$", ".*", "^other_dimensional_metrics$", "[dimensional_metrics"} {
		if dimensionalMetricsEnabled(pattern, nil) {
			t.Errorf("unexpected opt-in for %q", pattern)
		}
	}

	if !dimensionalMetricsEnabled(enabled, nil) {
		t.Fatal("explicit opt-in ignored")
	}
}

func TestDimensionalPartsQueryBound(t *testing.T) {
	for _, clause := range []string{"FROM system.dimensional_metrics", "metric = 'merge_tree_parts'", "labels['part_state'] IN", "sum(value)", "GROUP BY state", "LIMIT 6"} {
		if !strings.Contains(queryDimensionalPartsSQL, clause) {
			t.Errorf("missing %q", clause)
		}
	}
}

func TestDimensionalPartsProbe(t *testing.T) {
	for _, supported := range []bool{false, true} {
		calls := 0
		_, err := getDimensionalParts(t.Context(), func(_ context.Context, q string, scan ScanFunction) (Table, error) {
			calls++
			if calls == 1 {
				if !strings.Contains(q, "FROM system.columns") || !strings.Contains(q, "name = 'labels'") {
					t.Fatalf("unexpected probe %s", q)
				}
				if supported {
					return nil, scan(nil, nil)
				}
				return nil, nil
			}
			if !supported || q != queryDimensionalPartsSQL {
				t.Fatalf("unexpected query %s", q)
			}
			return nil, nil
		})
		if err != nil || calls != 1 && !supported || calls != 2 && supported {
			t.Fatalf("supported=%v calls=%d err=%v", supported, calls, err)
		}
	}
}

func TestDimensionalPartsProbeError(t *testing.T) {
	calls := 0
	data, err := getDimensionalParts(t.Context(), func(_ context.Context, _ string, _ ScanFunction) (Table, error) {
		calls++
		return nil, context.DeadlineExceeded
	})
	if calls != 1 || err != context.DeadlineExceeded || data != nil {
		t.Fatalf("calls=%d data=%v err=%v", calls, data, err)
	}
}
