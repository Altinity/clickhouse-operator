// Copyright 2026 Altinity Ltd and/or its affiliates. All rights reserved.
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

package util

import "testing"

func TestGetEnvOrDefault(t *testing.T) {
	t.Setenv("CLICKHOUSE_OPERATOR_TEST_IMAGE", "registry.example/image@sha256:test")
	if got := GetEnvOrDefault("CLICKHOUSE_OPERATOR_TEST_IMAGE", "fallback"); got != "registry.example/image@sha256:test" {
		t.Fatalf("GetEnvOrDefault() = %q", got)
	}
	t.Setenv("CLICKHOUSE_OPERATOR_EMPTY_TEST_IMAGE", "")
	if got := GetEnvOrDefault("CLICKHOUSE_OPERATOR_EMPTY_TEST_IMAGE", "fallback"); got != "fallback" {
		t.Fatalf("GetEnvOrDefault() empty = %q", got)
	}
	if got := GetEnvOrDefault("CLICKHOUSE_OPERATOR_UNSET_TEST_IMAGE", "fallback"); got != "fallback" {
		t.Fatalf("GetEnvOrDefault() unset = %q", got)
	}
}
