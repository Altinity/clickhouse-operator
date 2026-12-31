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

package common

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	apiExtensions "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestShouldPurgeOnCRDelete(t *testing.T) {
	gr := schema.GroupResource{Group: "apiextensions.k8s.io", Resource: "customresourcedefinitions"}
	name := "clickhouseinstallations.clickhouse.altinity.com"
	now := meta.Now()

	present := &apiExtensions.CustomResourceDefinition{ObjectMeta: meta.ObjectMeta{Name: name}}
	deleting := &apiExtensions.CustomResourceDefinition{ObjectMeta: meta.ObjectMeta{Name: name, DeletionTimestamp: &now}}
	forbidden := apiErrors.NewForbidden(gr, name, errors.New("no RBAC"))
	notFound := apiErrors.NewNotFound(gr, name)
	transient := errors.New("connection refused")

	tests := []struct {
		name                string
		crd                 *apiExtensions.CustomResourceDefinition
		err                 error
		purgeOnCheckFailure bool
		expected            bool
	}{
		{"CRD present", present, nil, false, true},
		{"CRD being deleted", deleting, nil, true, false},
		{"CRD not found ignores policy", nil, notFound, false, true},
		{"forbidden, policy purge", nil, forbidden, true, true},
		{"forbidden, policy retain", nil, forbidden, false, false},
		{"other error, policy purge", nil, transient, true, true},
		{"other error, policy retain", nil, transient, false, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			purge, reason := ShouldPurgeOnCRDelete(tc.crd, tc.err, tc.purgeOnCheckFailure)
			require.Equal(t, tc.expected, purge)
			require.NotEmpty(t, reason)
		})
	}
}
