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

package volume

import (
	"fmt"

	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"

	log "github.com/altinity/clickhouse-operator/pkg/announcer"
	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/interfaces"
	"github.com/altinity/clickhouse-operator/pkg/model/chi/config"
	"github.com/altinity/clickhouse-operator/pkg/model/chi/namer"
	"github.com/altinity/clickhouse-operator/pkg/model/k8s"
)

type Manager struct {
	cr    api.ICustomResource
	namer *namer.Namer
}

func NewManager() *Manager {
	return &Manager{
		namer: namer.New(),
	}
}

func (m *Manager) SetupVolumes(what interfaces.VolumeType, statefulSet *apps.StatefulSet, host *api.Host) {
	switch what {
	case interfaces.VolumesForConfigMaps:
		m.stsSetupVolumesForConfigMaps(statefulSet, host)
		return
	case interfaces.VolumesUserDataWithFixedPaths:
		m.stsSetupVolumesUserDataWithFixedPaths(statefulSet, host)
		return
	}
	panic("unknown volume type")
}

func (m *Manager) SetCR(cr api.ICustomResource) {
	m.cr = cr
}

// stsSetupVolumesForConfigMaps adds to each container in the Pod VolumeMount objects
func (m *Manager) stsSetupVolumesForConfigMaps(statefulSet *apps.StatefulSet, host *api.Host) {
	configMapCommonName := m.namer.Name(interfaces.NameConfigMapCommon, m.cr)
	usersKind := namer.UsersConfigMapType(m.cr)
	configMapCommonUsersName := m.namer.Name(usersKind, m.cr)
	configMapHostName := m.namer.Name(interfaces.NameConfigMapHost, host)
	remoteServersMounts := host.GetCR().GetRuntime().GetAttributes().GetRemoteServersMounts()

	var configCommonVolume core.Volume
	if len(remoteServersMounts) > 0 {
		configCommonVolume = createProjectedConfigCommonVolume(configMapCommonName, remoteServersMounts)
	} else {
		configCommonVolume = k8s.CreateVolumeForConfigMap(configMapCommonName)
	}

	// Add all ConfigMap objects as Volume objects of type ConfigMap
	k8s.StatefulSetAppendVolumes(
		statefulSet,
		configCommonVolume,
		k8s.CreateVolumeForConfigMap(configMapCommonUsersName),
		k8s.CreateVolumeForConfigMap(configMapHostName),
	)

	// Mount order is common config.d, users.d, host conf.d. An upgrade compares the
	// existing Pod template by index, so moving users.d changes both the name and
	// the path of the following mount and rolls every Pod.
	k8s.StatefulSetAppendVolumeMountsInAllContainers(
		statefulSet,
		k8s.CreateVolumeMount(configMapCommonName, config.DirPathConfigCommon),
	)

	if usersKind == interfaces.NameConfigMapHotUsers {
		secretName := m.namer.Name(interfaces.NameSecretCommonUsers, m.cr)
		if err := appendHotReloadUsersVolume(statefulSet, configMapCommonUsersName, secretName); err != nil {
			log.New().F().Error("unable to mount hot-reload users configuration: %s", err)
		}
	} else {
		k8s.StatefulSetAppendVolumeMountsInAllContainers(
			statefulSet,
			k8s.CreateVolumeMount(configMapCommonUsersName, config.DirPathConfigUsers),
		)
	}

	k8s.StatefulSetAppendVolumeMountsInAllContainers(
		statefulSet,
		k8s.CreateVolumeMount(configMapHostName, config.DirPathConfigHost),
	)
}

func createProjectedConfigCommonVolume(configMapCommonName string, remoteServersMounts []api.RemoteServersMount) core.Volume {
	var defaultMode int32 = 0644

	sources := []core.VolumeProjection{
		{
			ConfigMap: &core.ConfigMapProjection{
				LocalObjectReference: core.LocalObjectReference{Name: configMapCommonName},
			},
		},
	}

	for _, mount := range remoteServersMounts {
		sources = append(sources, core.VolumeProjection{
			ConfigMap: &core.ConfigMapProjection{
				LocalObjectReference: core.LocalObjectReference{Name: mount.ConfigMapName},
				Items:                []core.KeyToPath{{Key: mount.FileName, Path: mount.FileName}},
			},
		})
	}

	return core.Volume{
		Name: configMapCommonName,
		VolumeSource: core.VolumeSource{
			Projected: &core.ProjectedVolumeSource{
				Sources:     sources,
				DefaultMode: &defaultMode,
			},
		},
	}
}

// appendHotReloadUsersVolume projects the users ConfigMap and the hot-reload users
// Secret into users.d on the ClickHouse container only. The ConfigMap keeps
// chop-generated-users.xml for users that do not opt in. The Secret adds
// chop-generated-hot-reload-users.xml. Sidecars get the ConfigMap alone.
// The application container is the one named clickhouse, or the first container
// that is not an operator-managed sidecar when a PodTemplate renames it.
func appendHotReloadUsersVolume(statefulSet *apps.StatefulSet, configMapName, secretName string) error {
	k8s.StatefulSetAppendVolumes(
		statefulSet,
		k8s.CreateProjectedConfigAndSecretVolume(
			secretName,
			configMapName,
			secretName,
			config.ChopGeneratedHotReloadUsersConfigFilename(),
		),
	)
	app, ok := k8s.PodSpecContainerGetOrFirstOther(
		&statefulSet.Spec.Template.Spec,
		config.ClickHouseContainerName,
		config.ClickHouseSidecarContainerNames...,
	)
	k8s.StatefulSetWalkContainers(statefulSet, func(container *core.Container) {
		if ok && container == app {
			return
		}
		k8s.ContainerAppendVolumeMounts(container, k8s.CreateVolumeMount(configMapName, config.DirPathConfigUsers))
	})
	if !ok {
		return fmt.Errorf("application container not found")
	}
	k8s.ContainerAppendVolumeMounts(app, k8s.CreateVolumeMount(secretName, config.DirPathConfigUsers))
	return nil
}

// stsSetupVolumesUserDataWithFixedPaths
// appends VolumeMounts for Data and Log VolumeClaimTemplates on all containers.
// Creates VolumeMounts for Data and Log volumes in case these volume templates are specified in `templates`.
func (m *Manager) stsSetupVolumesUserDataWithFixedPaths(statefulSet *apps.StatefulSet, host *api.Host) {
	// Mount all named (data and log so far) VolumeClaimTemplates into all containers
	k8s.StatefulSetAppendVolumeMountsInAllContainers(
		statefulSet,
		k8s.CreateVolumeMount(host.GetTemplates().GetDataVolumeClaimTemplate(), config.DirPathDataStorage),
		k8s.CreateVolumeMount(host.GetTemplates().GetLogVolumeClaimTemplate(), config.DirPathLogStorage),
	)
}
