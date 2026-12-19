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

package normalizer

import (
	"testing"

	"github.com/stretchr/testify/require"

	chk "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse-keeper.altinity.com/v1"
	commonNormalizer "github.com/altinity/clickhouse-operator/pkg/model/common/normalizer"
)

// A CHK deleted while its child resources are to be retained is reconciled once more with SkipOwnerRef set, so
// that its children lose their owner reference and the garbage collector keeps them. That only works when the
// attribute survives normalization, as it does for a CHI.
func TestSkipOwnerRefSurvivesNormalization(t *testing.T) {
	cr := &chk.ClickHouseKeeperInstallation{}
	cr.Name = "chk"
	cr.Namespace = "ns"
	cr.GetRuntime().GetAttributes().SetSkipOwnerRef(true)

	got, err := New().CreateTemplated(cr, commonNormalizer.NewOptions[chk.ClickHouseKeeperInstallation]())
	require.NoError(t, err)

	require.True(t, got.GetRuntime().GetAttributes().GetSkipOwnerRef())
}
