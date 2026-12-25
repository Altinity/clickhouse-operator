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

package chi

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/altinity/clickhouse-operator/pkg/apis/common/types"
	"github.com/altinity/clickhouse-operator/pkg/model/chi/config"
	commonConfig "github.com/altinity/clickhouse-operator/pkg/model/common/config"
)

func TestFinalRemoteServersSelector(t *testing.T) {
	filtered := commonConfig.NewHostSelector().ExcludeReconcileAttributes(
		types.NewReconcileAttributes().SetStatus(types.ObjectStatusRequested).SetExclude(),
	)
	opts := config.NewFilesGeneratorOptions().SetRemoteServersOptions(filtered)

	t.Run("completed pass: no options -> unfiltered", func(t *testing.T) {
		require.Nil(t, finalRemoteServersSelector(finalRemoteServersOptions(false, opts)))
	})

	t.Run("deferred pass: the selector of the options the ConfigMap was written with", func(t *testing.T) {
		require.Same(t, filtered, finalRemoteServersSelector(finalRemoteServersOptions(true, opts)))
	})
}

func TestClusterTopologyIsVisible(t *testing.T) {
	for _, tc := range []struct {
		name     string
		seen     int
		err      error
		expected int
		want     bool
	}{
		{"stale config: pod knows a smaller cluster -> keep waiting", 1, nil, 2, false},
		{"pod sees nothing of the cluster yet -> keep waiting", 0, nil, 2, false},
		{"pod sees the full cluster -> done", 2, nil, 2, true},
		{"stale config lists a host that is going away -> done", 3, nil, 2, true},
		{"unreadable host is not waited for (best-effort)", 0, errors.New("connection refused"), 2, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, clusterTopologyIsVisible(tc.seen, tc.err, tc.expected))
		})
	}
}
