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

package v1

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
	"k8s.io/utils/ptr"
)

func TestOperatorConfigMetricsSources(t *testing.T) {
	enabled := OperatorConfigMetricsSources{
		Metrics: ptr.To(true), AsynchronousMetrics: ptr.To(true), Events: ptr.To(true),
	}
	disabled := OperatorConfigMetricsSources{
		Metrics: ptr.To(false), AsynchronousMetrics: ptr.To(false), Events: ptr.To(false),
	}
	t.Run("omitted", func(t *testing.T) {
		var config OperatorConfig
		config.normalize()
		require.Equal(t, enabled, config.Metrics.Sources)
	})

	t.Run("file config", func(t *testing.T) {
		var config OperatorConfig
		require.NoError(t, yaml.Unmarshal([]byte(`
metrics:
  sources:
    metrics: false
    asynchronousMetrics: false
    events: false
`), &config))
		config.normalize()
		require.Equal(t, disabled, config.Metrics.Sources)

		var fromYAML OperatorConfig
		require.NoError(t, yaml.Unmarshal([]byte(config.String(true)), &fromYAML))
		require.Equal(t, disabled, fromYAML.Metrics.Sources)

		encoded, err := json.Marshal(&config)
		require.NoError(t, err)
		var fromJSON OperatorConfig
		require.NoError(t, json.Unmarshal(encoded, &fromJSON))
		require.Equal(t, disabled, fromJSON.Metrics.Sources)
	})

	t.Run("CHOPCONF overrides", func(t *testing.T) {
		config := OperatorConfig{Metrics: OperatorConfigMetrics{Sources: *enabled.DeepCopy()}}
		mixed := OperatorConfigMetricsSources{
			Metrics: ptr.To(false), AsynchronousMetrics: ptr.To(true), Events: ptr.To(false),
		}
		for _, test := range []struct {
			document string
			want     OperatorConfigMetricsSources
		}{
			{`{"spec":{"metrics":{"sources":{"metrics":false,"asynchronousMetrics":false,"events":false}}}}`, disabled},
			{`{"spec":{"metrics":{"sources":{"asynchronousMetrics":true}}}}`, mixed},
			{`{"spec":{"metrics":{}}}`, mixed},
		} {
			var overlay ClickHouseOperatorConfiguration
			require.NoError(t, json.Unmarshal([]byte(test.document), &overlay))
			require.NoError(t, config.MergeFrom(&overlay.Spec))
			require.Equal(t, test.want, config.Metrics.Sources)
		}
		config.normalize()
		require.Equal(t, mixed, config.Metrics.Sources)
	})
}
