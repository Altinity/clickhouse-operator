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

package chop

import (
	"testing"

	sigsyaml "github.com/kubernetes-sigs/yaml"
	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"

	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
)

// TestPodSecurityContextUnmarshal reads pod.securityContext with the yaml package the config loader uses,
// so the camelCase keys of config.yaml reach the JSON tags of core.PodSecurityContext.
func TestPodSecurityContextUnmarshal(t *testing.T) {
	const cfg = `
pod:
  terminationGracePeriod: 30
  securityContext:
    runAsUser: 101
    runAsGroup: 101
    fsGroup: 101
    fsGroupChangePolicy: OnRootMismatch
`
	var oc api.OperatorConfig
	require.NoError(t, sigsyaml.Unmarshal([]byte(cfg), &oc))
	sc := oc.GetPodSecurityContext()
	require.NotNil(t, sc)
	require.Equal(t, int64(101), *sc.RunAsUser)
	require.Equal(t, int64(101), *sc.RunAsGroup)
	require.Equal(t, int64(101), *sc.FSGroup)
	require.Equal(t, core.FSGroupChangeOnRootMismatch, *sc.FSGroupChangePolicy)

	var unset api.OperatorConfig
	require.NoError(t, sigsyaml.Unmarshal([]byte("pod:\n  terminationGracePeriod: 30\n"), &unset))
	require.Nil(t, unset.GetPodSecurityContext())
}
