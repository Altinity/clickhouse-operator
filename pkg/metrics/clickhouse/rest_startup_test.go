// Copyright 2026 Altinity Ltd and/or its affiliates.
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
	"net"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/altinity/clickhouse-operator/pkg/chop"
)

func TestStartMetricsRESTBindFailure(t *testing.T) {
	security := &chop.Config().Security
	previousIPC := security.IPC
	security.IPC = nil
	t.Cleanup(func() { security.IPC = previousIPC })

	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = occupied.Close() })
	occupiedAddress := occupied.Addr().String()

	t.Run("shared metrics endpoint occupied", func(t *testing.T) {
		exporter, err := StartMetricsREST(occupiedAddress, "/metrics", time.Second, occupiedAddress, "/chi")
		require.Nil(t, exporter)
		require.ErrorIs(t, err, syscall.EADDRINUSE)
		require.ErrorContains(t, err, "metrics endpoint")
		require.ErrorContains(t, err, occupiedAddress)
	})

	t.Run("split CHI list endpoint occupied", func(t *testing.T) {
		available, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		metricsAddress := available.Addr().String()
		require.NoError(t, available.Close())

		exporter, err := StartMetricsREST(metricsAddress, "/metrics", time.Second, occupiedAddress, "/chi")
		require.Nil(t, exporter)
		require.ErrorIs(t, err, syscall.EADDRINUSE)
		require.ErrorContains(t, err, "CHI list endpoint")
		require.ErrorContains(t, err, occupiedAddress)

		rebound, err := net.Listen("tcp", metricsAddress)
		require.NoError(t, err, "the failed start must release the metrics address")
		require.NoError(t, rebound.Close())
	})
}
