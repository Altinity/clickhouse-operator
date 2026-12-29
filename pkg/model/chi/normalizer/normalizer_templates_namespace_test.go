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

	chi "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/apis/common/types"
	"github.com/altinity/clickhouse-operator/pkg/chop"
	commonNormalizer "github.com/altinity/clickhouse-operator/pkg/model/common/normalizer"
)

const (
	operatorNamespace     = "operator-ns"
	installationNamespace = "ns-b"
	templateUser          = "template_user"
)

// setTemplateNamespaces sets the operator's namespace and trusted namespaces for the duration of the test.
func setTemplateNamespaces(t *testing.T, trusted ...string) {
	t.Helper()
	config := chop.Config()
	namespace, trustedNamespaces := config.Runtime.Namespace, config.Template.CHI.TrustedNamespaces
	t.Cleanup(func() {
		config.Runtime.Namespace, config.Template.CHI.TrustedNamespaces = namespace, trustedNamespaces
	})
	config.Runtime.Namespace = operatorNamespace
	config.Template.CHI.TrustedNamespaces = types.NewStrings(trusted)
}

// normalizeWithTemplate normalizes an installation of installationNamespace, optionally naming the template explicitly.
func normalizeWithTemplate(t *testing.T, templateNamespace, policy string, useTemplates ...*chi.TemplateRef) *chi.ClickHouseInstallation {
	t.Helper()
	chit := newCHIT("tpl", policy)
	chit.Namespace = templateNamespace
	chit.Spec.Configuration = &chi.Configuration{Users: users(templateUser+"/profile", "readonly")}
	registerCHIT(t, chit)

	cr := &chi.ClickHouseInstallation{}
	cr.Name = "simple"
	cr.Namespace = installationNamespace
	cr.Spec.UseTemplates = useTemplates
	normalized, err := New(nil).CreateTemplated(cr, commonNormalizer.NewOptions[chi.ClickHouseInstallation]())
	require.NoError(t, err)
	return normalized
}

func hasTemplateUser(cr *chi.ClickHouseInstallation) bool {
	return cr.GetSpecT().Configuration.Users.Has(templateUser + "/profile")
}

func TestTemplateNamespaceScope(t *testing.T) {
	for name, tc := range map[string]struct {
		templateNamespace string
		trusted           []string
		allowed           bool
	}{
		"another namespace":                  {templateNamespace: "ns-a", allowed: false},
		"own namespace":                      {templateNamespace: installationNamespace, allowed: true},
		"operator namespace":                 {templateNamespace: operatorNamespace, allowed: true},
		"operator configuration file":        {templateNamespace: "", allowed: true},
		"trusted by name":                    {templateNamespace: "shared", trusted: []string{"shared"}, allowed: true},
		"trusted by regexp":                  {templateNamespace: "shared-1", trusted: []string{"shared-[0-9]+"}, allowed: true},
		"everything trusted":                 {templateNamespace: "ns-a", trusted: []string{".*"}, allowed: true},
		"trusted name is only a prefix":      {templateNamespace: "shared-not", trusted: []string{"shared"}, allowed: false},
		"trusted name is only a suffix":      {templateNamespace: "not-shared", trusted: []string{"shared"}, allowed: false},
		"alternation is anchored as a whole": {templateNamespace: "a-not", trusted: []string{"a|b"}, allowed: false},
		"broken regexp trusts nothing":       {templateNamespace: "ns-a", trusted: []string{"("}, allowed: false},
	} {
		t.Run("auto template: "+name, func(t *testing.T) {
			setTemplateNamespaces(t, tc.trusted...)
			cr := normalizeWithTemplate(t, tc.templateNamespace, "auto")
			require.Equal(t, tc.allowed, hasTemplateUser(cr))
			require.Equal(t, tc.allowed, cr.EnsureStatus().GetUsedTemplatesCount() == 1)
			// The owner did not ask for the template, so its absence is not an error
			require.NotEqual(t, chi.StatusAborted, cr.EnsureStatus().GetStatus())
		})

		t.Run("useTemplates: "+name, func(t *testing.T) {
			setTemplateNamespaces(t, tc.trusted...)
			cr := normalizeWithTemplate(t, tc.templateNamespace, "manual",
				&chi.TemplateRef{Name: "tpl", Namespace: tc.templateNamespace})
			require.Equal(t, tc.allowed, hasTemplateUser(cr))
			if tc.allowed {
				require.NotEqual(t, chi.StatusAborted, cr.EnsureStatus().GetStatus())
			} else {
				require.Equal(t, chi.StatusAborted, cr.EnsureStatus().GetStatus())
				require.Contains(t, cr.EnsureStatus().GetErrors()[0], chi.StatusReasonTemplateNamespaceNotAllowed)
			}
		})
	}
}

// The verdict depends on the namespace only, not on whether the template exists.
func TestTemplateNamespaceScopeRejectsMissingTemplateAlike(t *testing.T) {
	setTemplateNamespaces(t)
	existing := normalizeWithTemplate(t, "ns-a", "manual", &chi.TemplateRef{Name: "tpl", Namespace: "ns-a"})
	missing := normalizeWithTemplate(t, "ns-c", "manual", &chi.TemplateRef{Name: "tpl", Namespace: "ns-a"})
	require.Equal(t, existing.EnsureStatus().GetErrors()[0], missing.EnsureStatus().GetErrors()[0])
}

// Without a namespace the reference means the installation's own namespace or a configuration file.
func TestTemplateReferenceWithoutNamespace(t *testing.T) {
	setTemplateNamespaces(t)
	ref := func() *chi.TemplateRef { return &chi.TemplateRef{Name: "tpl"} }

	require.False(t, hasTemplateUser(normalizeWithTemplate(t, "ns-a", "manual", ref())))
	require.True(t, hasTemplateUser(normalizeWithTemplate(t, installationNamespace, "manual", ref())))
}
