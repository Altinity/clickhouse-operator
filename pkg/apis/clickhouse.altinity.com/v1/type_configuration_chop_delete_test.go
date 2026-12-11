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

package v1

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/altinity/clickhouse-operator/pkg/apis/common/types"
)

// TestPurgeOnCRDCheckFailure verifies the accessor's behavior across the
// possible values for reconcile.delete.onCRDCheckFailure.
// Only an explicit retain opts out, so unset and unknown values keep the pre-existing purge behavior.
func TestPurgeOnCRDCheckFailure(t *testing.T) {
	tests := []struct {
		name     string
		value    *types.String
		expected bool
	}{
		{"nil defaults to purge", nil, true},
		{"empty string defaults to purge", types.NewString(""), true},
		{"purge lowercase", types.NewString("purge"), true},
		{"Purge mixed case", types.NewString("Purge"), true},
		{"retain lowercase", types.NewString("retain"), false},
		{"Retain mixed case", types.NewString("Retain"), false},
		{"RETAIN upper case", types.NewString("RETAIN"), false},
		{"unknown value treated as purge", types.NewString("bogus"), true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := &OperatorConfig{}
			c.Reconcile.Delete.OnCRDCheckFailure = tc.value
			require.Equal(t, tc.expected, c.PurgeOnCRDCheckFailure())
		})
	}
}
