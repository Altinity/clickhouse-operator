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

package controller

import (
	"context"

	meta "k8s.io/apimachinery/pkg/apis/meta/v1"

	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	chopClientSet "github.com/altinity/clickhouse-operator/pkg/client/clientset/versioned"
)

// ListCHIs lists the ClickHouseInstallations of the namespaces, one List per namespace, as returned by
// OperatorConfig.GetInformerNamespaces: either each watched namespace, so that access to these is enough,
// or NamespaceAll. The first failing List fails the whole call, so callers never act on a partial list.
func ListCHIs(
	ctx context.Context,
	client chopClientSet.Interface,
	namespaces []string,
	opts meta.ListOptions,
) ([]api.ClickHouseInstallation, error) {
	var items []api.ClickHouseInstallation
	for _, namespace := range namespaces {
		list, err := client.ClickhouseV1().ClickHouseInstallations(namespace).List(ctx, opts)
		if err != nil {
			return nil, err
		}
		if list != nil {
			items = append(items, list.Items...)
		}
	}
	return items, nil
}
