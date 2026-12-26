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
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

// configBefore024 has paths of config.yaml from release 0.20.3
const configBefore024 = `
clickhouse:
  configuration:
    file:
      path:
        common: config.d
        host: conf.d
        user: users.d
`

func TestIsOutdatedConfig(t *testing.T) {
	defaultConfig, err := os.ReadFile("../../config/config.yaml")
	require.NoError(t, err)

	for name, test := range map[string]struct {
		config   string
		outdated bool
	}{
		"current default":   {string(defaultConfig), false},
		"before 0.24.0":     {configBefore024, true},
		"no keeper section": {"clickhouse: {configuration: {file: {path: {user: chi/users.d}}}}", true},
		"empty":             {"", true},
	} {
		t.Run(name, func(t *testing.T) {
			outdated, err := isOutdatedConfig(test.config)
			require.NoError(t, err)
			require.Equal(t, test.outdated, outdated)
		})
	}

	_, err = isOutdatedConfig("clickhouse: [")
	require.Error(t, err)
}

func TestMoveOutdatedConfigMaps(t *testing.T) {
	ctx := context.Background()
	configMap := func(name string, data map[string]string) *core.ConfigMap {
		return &core.ConfigMap{ObjectMeta: meta.ObjectMeta{Name: name, Namespace: "ns"}, Data: data}
	}
	defaultConfig, err := os.ReadFile("../../config/config.yaml")
	require.NoError(t, err)
	users := map[string]string{"custom.xml": "<clickhouse/>"}

	t.Run("outdated ConfigMaps are moved", func(t *testing.T) {
		client := fake.NewSimpleClientset(
			configMap(operatorConfigMapName, map[string]string{"config.yaml": configBefore024}),
			configMap("etc-clickhouse-operator-usersd-files", users),
			configMap("etc-keeper-operator-configd-files", users),
		)
		configMaps := client.CoreV1().ConfigMaps("ns")
		require.NoError(t, moveOutdatedConfigMaps(ctx, client, "ns"))

		for _, name := range []string{operatorConfigMapName, "etc-clickhouse-operator-usersd-files"} {
			_, err := configMaps.Get(ctx, name, meta.GetOptions{})
			require.True(t, apiErrors.IsNotFound(err), name)
		}
		moved, err := configMaps.Get(ctx, "etc-clickhouse-operator-usersd-files"+outdatedConfigMapSuffix, meta.GetOptions{})
		require.NoError(t, err)
		require.Equal(t, users, moved.Data)
		moved, err = configMaps.Get(ctx, operatorConfigMapName+outdatedConfigMapSuffix, meta.GetOptions{})
		require.NoError(t, err)
		require.Equal(t, configBefore024, moved.Data["config.yaml"])
		_, err = configMaps.Get(ctx, "etc-keeper-operator-configd-files", meta.GetOptions{})
		require.NoError(t, err)
	})

	t.Run("current ConfigMaps with user edits are kept", func(t *testing.T) {
		client := fake.NewSimpleClientset(
			configMap(operatorConfigMapName, map[string]string{"config.yaml": string(defaultConfig)}),
			configMap("etc-clickhouse-operator-usersd-files", users),
		)
		require.NoError(t, moveOutdatedConfigMaps(ctx, client, "ns"))
		list, err := client.CoreV1().ConfigMaps("ns").List(ctx, meta.ListOptions{})
		require.NoError(t, err)
		require.Len(t, list.Items, 2)
		kept, err := client.CoreV1().ConfigMaps("ns").Get(ctx, "etc-clickhouse-operator-usersd-files", meta.GetOptions{})
		require.NoError(t, err)
		require.Equal(t, users, kept.Data)
	})

	t.Run("no ConfigMaps", func(t *testing.T) {
		require.NoError(t, moveOutdatedConfigMaps(ctx, fake.NewSimpleClientset(), "ns"))
	})
}

func TestIsConfigMapMounted(t *testing.T) {
	dir := t.TempDir()
	data := map[string]string{"config.yaml": "new"}
	write := func(name, content string) {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600))
	}

	require.False(t, isConfigMapMounted(filepath.Join(dir, "absent"), data))
	require.False(t, isConfigMapMounted(dir, data), "file is absent")
	require.True(t, isConfigMapMounted(dir, map[string]string{}), "ConfigMap without files")

	write("config.yaml", "old")
	require.False(t, isConfigMapMounted(dir, data), "file of the replaced ConfigMap")

	write("config.yaml", "new")
	require.NoError(t, os.Mkdir(filepath.Join(dir, "chi"), 0o700))
	require.NoError(t, os.Mkdir(filepath.Join(dir, "..data"), 0o700))
	require.True(t, isConfigMapMounted(dir, data))

	write("old.xml", "old")
	require.False(t, isConfigMapMounted(dir, data), "extra file of the replaced ConfigMap")
}
