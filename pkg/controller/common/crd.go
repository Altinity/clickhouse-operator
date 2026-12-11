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
	"fmt"

	apiExtensions "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
)

// ShouldPurgeOnCRDelete decides whether child resources of a CR being deleted should be deleted too.
// crd and err are the result of getting the CR's CRD.
// When the CRD is being deleted, k8s cascades deletion to all CRs of the kind, which the user
// most likely did not intend, so child resources (especially storage) are kept.
// When the CRD can not be read for any reason other than NotFound (e.g. no RBAC to get CRDs),
// the decision falls back to purgeOnCheckFailure.
// Returns the decision and a human-readable reason for logging.
func ShouldPurgeOnCRDelete(crd *apiExtensions.CustomResourceDefinition, err error, purgeOnCheckFailure bool) (bool, string) {
	switch {
	case err == nil && crd != nil && !crd.GetDeletionTimestamp().IsZero():
		return false, "CRD is being deleted, operator will NOT delete child resources"
	case err == nil && crd != nil:
		return true, "CRD is not being deleted, operator will delete child resources"
	case err == nil || apiErrors.IsNotFound(err):
		return true, "CRD not found, operator will delete child resources"
	case purgeOnCheckFailure:
		return true, fmt.Sprintf("unable to get CRD (%v), reconcile.delete.onCRDCheckFailure is purge, operator will delete child resources", err)
	default:
		return false, fmt.Sprintf("unable to get CRD (%v), reconcile.delete.onCRDCheckFailure is retain, operator will NOT delete child resources", err)
	}
}
