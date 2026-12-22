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

package namer

import (
	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/apis/common/types"
	"github.com/altinity/clickhouse-operator/pkg/interfaces"
	"github.com/altinity/clickhouse-operator/pkg/model/chi/macro"
	commonNamer "github.com/altinity/clickhouse-operator/pkg/model/common/namer"
)

type Namer struct {
	commonNamer *commonNamer.Namer
	macro       interfaces.IMacro
}

// New creates new namer with specified context
func New() *Namer {
	me := macro.New()
	return &Namer{
		commonNamer: commonNamer.New(me),
		macro:       me,
	}
}

// UsesHotReloadUsers reports whether the normalized spec publishes users through
// the hot-reload Secret. The users ConfigMap name, the projected Secret mount and
// the Secret lifecycle all follow this one predicate. Backup sync reads the last
// completed spec from status without runtime attributes, so it is spec-based.
func UsesHotReloadUsers(cr api.ICustomResource) bool {
	return len(cr.GetSpec().GetConfiguration().GetUsers().HotReloadUsernames()) > 0
}

// UsersConfigMapType selects the users ConfigMap from the normalized spec.
func UsersConfigMapType(cr api.ICustomResource) interfaces.NameType {
	if UsesHotReloadUsers(cr) {
		return interfaces.NameConfigMapHotUsers
	}
	return interfaces.NameConfigMapCommonUsers
}

func (n *Namer) Name(what interfaces.NameType, params ...any) string {
	switch what {
	case interfaces.NameConfigMapHost:
		host := params[0].(*api.Host)
		return n.createConfigMapNameHost(host)
	case interfaces.NameConfigMapCommon:
		cr := params[0].(api.ICustomResource)
		return n.createConfigMapNameCommon(cr)
	case interfaces.NameConfigMapCommonUsers:
		cr := params[0].(api.ICustomResource)
		return n.createConfigMapNameCommonUsers(cr)
	case interfaces.NameConfigMapHotUsers:
		cr := params[0].(api.ICustomResource)
		return n.macro.Scope(cr).Line(patterns.Get(patternConfigMapHotUsersName))
	case interfaces.NameConfigMapRemoteServers:
		cr := params[0].(api.ICustomResource)
		clusterName := params[1].(string)
		shardStart := params[2].(int)
		return n.createConfigMapNameRemoteServers(cr, clusterName, shardStart)
	case interfaces.NameSecretCommonUsers:
		cr := params[0].(api.ICustomResource)
		return n.createSecretNameCommonUsers(cr)

	case interfaces.NameCRService:
		if len(params) > 1 {
			cr := params[0].(api.ICustomResource)
			template := params[1].(*api.ServiceTemplate)
			return n.createCRServiceName(cr, template)
		}
		cr := params[0].(api.ICustomResource)
		return n.createCRServiceName(cr)
	case interfaces.NameCRServiceFQDN:
		if len(params) > 2 {
			cr := params[0].(api.ICustomResource)
			namespaceDomainPattern := params[1].(*types.String)
			template := params[2].(*api.ServiceTemplate)
			return n.createCRServiceFQDN(cr, namespaceDomainPattern, template)
		}
		cr := params[0].(api.ICustomResource)
		namespaceDomainPattern := params[1].(*types.String)
		return n.createCRServiceFQDN(cr, namespaceDomainPattern)
	case interfaces.NameClusterService:
		cluster := params[0].(api.ICluster)
		return n.createClusterServiceName(cluster)
	case interfaces.NameShardService:
		shard := params[0].(api.IShard)
		return n.createShardServiceName(shard)
	case interfaces.NameInstanceHostname:
		host := params[0].(*api.Host)
		return n.createInstanceHostname(host)
	case interfaces.NameStatefulSet:
		host := params[0].(*api.Host)
		return n.createStatefulSetName(host)
	case interfaces.NameStatefulSetService:
		host := params[0].(*api.Host)
		return n.createStatefulSetServiceName(host)
	case interfaces.NamePodHostname:
		host := params[0].(*api.Host)
		return n.createPodHostname(host)
	case interfaces.NameFQDN:
		host := params[0].(*api.Host)
		return n.createFQDN(host)
	case interfaces.NamePod:
		return n.createPodName(params[0])
	case interfaces.NamePVCNameByVolumeClaimTemplate:
		host := params[0].(*api.Host)
		volumeClaimTemplate := params[1].(*api.VolumeClaimTemplate)
		return n.createPVCNameByVolumeClaimTemplate(host, volumeClaimTemplate)
	case interfaces.NameClusterPDB:
		cluster := params[0].(api.ICluster)
		return n.createClusterPDBName(cluster)

	default:
		// Delegate any type not handled above to the common namer, whose Name()
		// has no default case and panics on an unspecified type. That is the
		// single fail-loud guard, so an unknown type cannot sneak through to a
		// silent zero-value return here.
		return n.commonNamer.Name(what, params...)
	}
}

func (n *Namer) Names(what interfaces.NameType, params ...any) []string {
	switch what {
	case interfaces.NameFQDNs:
		obj := params[0]
		scope := params[1]
		excludeSelf := params[2].(bool)
		return n.createFQDNs(obj, scope, excludeSelf)
	default:
		// Delegate any type not handled above to the common namer, whose Names()
		// panics on an unspecified type. That is the single fail-loud guard, so
		// an unknown type cannot sneak through to a silent nil return here.
		return n.commonNamer.Names(what, params...)
	}
}
