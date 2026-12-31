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

package creator_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"

	"github.com/altinity/clickhouse-operator/pkg/chop"
)

// withPodSecurityContext sets pod.securityContext of the operator config for the test
func withPodSecurityContext(t *testing.T, securityContext *core.PodSecurityContext) {
	t.Helper()
	saved := chop.Config().Pod.SecurityContext
	chop.Config().Pod.SecurityContext = securityContext
	t.Cleanup(func() {
		chop.Config().Pod.SecurityContext = saved
	})
}

// TestStatefulSetPodSecurityContext builds the StatefulSet of a host the way the controller does and checks
// that pod.securityContext of the operator config is taken only by a pod whose template has none.
func TestStatefulSetPodSecurityContext(t *testing.T) {
	clickHouseUser := func() *core.PodSecurityContext {
		return &core.PodSecurityContext{
			RunAsUser:           ptr.To(int64(101)),
			RunAsGroup:          ptr.To(int64(101)),
			FSGroup:             ptr.To(int64(101)),
			FSGroupChangePolicy: ptr.To(core.FSGroupChangeOnRootMismatch),
		}
	}
	nonRoot := &core.PodSecurityContext{RunAsNonRoot: ptr.To(true)}

	tests := []struct {
		name        string
		config      *core.PodSecurityContext
		podTemplate *core.PodSecurityContext
		expected    *core.PodSecurityContext
	}{
		{"unset", nil, nil, nil},
		{"unset keeps the pod template one", nil, nonRoot, nonRoot},
		{"set", clickHouseUser(), nil, clickHouseUser()},
		{"set keeps the pod template one", clickHouseUser(), nonRoot, nonRoot},
		{"set keeps an empty pod template one", clickHouseUser(), &core.PodSecurityContext{}, &core.PodSecurityContext{}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			withPodSecurityContext(t, tc.config)
			cr := newCR(newCluster("c1", nil))
			cr.Spec.Templates.PodTemplates[0].Spec.SecurityContext = tc.podTemplate
			sts, _ := createStatefulSet(t, normalize(t, cr), "c1")

			require.Equal(t, tc.expected, sts.Spec.Template.Spec.SecurityContext)
		})
	}

	t.Run("set on the default pod template", func(t *testing.T) {
		withPodSecurityContext(t, clickHouseUser())
		cr := newCR(newCluster("c1", nil))
		cr.Spec.Defaults.Templates.PodTemplate = ""
		cr.Spec.Templates.PodTemplates = nil
		sts, _ := createStatefulSet(t, normalize(t, cr), "c1")

		require.Equal(t, clickHouseUser(), sts.Spec.Template.Spec.SecurityContext)
	})

	t.Run("each StatefulSet gets a copy", func(t *testing.T) {
		withPodSecurityContext(t, clickHouseUser())
		sts, _ := createStatefulSet(t, normalize(t, newCR(newCluster("c1", nil))), "c1")
		sts.Spec.Template.Spec.SecurityContext.RunAsUser = ptr.To(int64(0))

		require.Equal(t, clickHouseUser(), chop.Config().Pod.SecurityContext)
	})
}
