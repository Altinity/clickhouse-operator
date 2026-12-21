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

package creator

import (
	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"

	log "github.com/altinity/clickhouse-operator/pkg/announcer"
	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/apis/common/types"
	"github.com/altinity/clickhouse-operator/pkg/chop"
	"github.com/altinity/clickhouse-operator/pkg/interfaces"
	"github.com/altinity/clickhouse-operator/pkg/model/k8s"
	"github.com/altinity/clickhouse-operator/pkg/util"
)

// stsSetupApplication performs PodTemplate setup of StatefulSet
func (c *Creator) stsSetupApplication(statefulSet *apps.StatefulSet, host *api.Host) {
	// Post-process StatefulSet
	// Setup application container
	c.stsSetupAppContainer(statefulSet, host)
	// Setup dedicated log container
	c.stsSetupLogContainer(statefulSet, host)
	// Setup backup sidecar container
	c.stsSetupBackupContainer(statefulSet, host)
	// Setup additional host alias(es)
	c.stsSetupHostAliases(statefulSet, host)
}

func (c *Creator) stsSetupAppContainer(statefulSet *apps.StatefulSet, host *api.Host) {
	// We need to be sure app container is healthy
	c.stsEnsureAppContainerSpecified(statefulSet, host)
	c.stsEnsureAppContainerProbesSpecified(statefulSet, host)
	c.stsEnsureAppContainerNamedPortsSpecified(statefulSet, host)
	// Setup ENV vars for the app
	c.stsAppContainerSetupEnvVars(statefulSet, host)
	// Setup app according to troubleshoot mode (if any)
	c.stsAppContainerSetupTroubleshootingMode(statefulSet, host)
}

// stsEnsureAppContainerSpecified is a unification wrapper.
// Ensures main application container is specified
func (c *Creator) stsEnsureAppContainerSpecified(statefulSet *apps.StatefulSet, host *api.Host) {
	c.cm.EnsureAppContainer(statefulSet, host)
}

// stsEnsureLogContainerSpecified is a unification wrapper
// Ensures log container is in place, if required
func (c *Creator) stsEnsureLogContainerSpecified(statefulSet *apps.StatefulSet) {
	c.cm.EnsureLogContainer(statefulSet)
}

// stsAppContainerSetupEnvVars setup ENV vars for main application container
func (c *Creator) stsAppContainerSetupEnvVars(statefulSet *apps.StatefulSet, host *api.Host) {
	container, ok := c.stsGetAppContainer(statefulSet)
	if !ok {
		return
	}

	c.setupAdditionalEnvVars(host, container)
	c.applyAdditionalEnvVars(host, container)
	c.logEnvVars(host, container)
}

func (c *Creator) setupAdditionalEnvVars(host *api.Host, container *core.Container) {
	c.cm.SetupAdditionalEnvVars(host, container)
}

func (c *Creator) applyAdditionalEnvVars(host *api.Host, container *core.Container) {
	l := log.V(2).F().Info
	l("going to merge additional vars len()=%d", len(host.GetCR().GetRuntime().GetAttributes().GetAdditionalEnvVars()))
	l("container env vars len()=%d", len(container.Env))

	container.Env = util.MergeEnvVars(container.Env, host.GetCR().GetRuntime().GetAttributes().GetAdditionalEnvVars()...)
	l("container env vars len()=%d", len(container.Env))
}

func (c *Creator) logEnvVars(host *api.Host, container *core.Container) {
	l := log.V(2).F().Info
	l("additional env vars for host: %s num: %d", host.GetName(), len(host.GetCR().GetRuntime().GetAttributes().GetAdditionalEnvVars()))
	for _, envVar := range host.GetCR().GetRuntime().GetAttributes().GetAdditionalEnvVars() {
		l("additional env var for host: %s name: %s", host.GetName(), envVar.Name)
	}
	l("env vars for host: %s num: %d", host.GetName(), len(host.GetCR().GetRuntime().GetAttributes().GetAdditionalEnvVars()))
	for _, envVar := range container.Env {
		l("env var for host: %s name: %s", host.GetName(), envVar.Name)
	}
}

// stsEnsureAppContainerProbesSpecified
func (c *Creator) stsEnsureAppContainerProbesSpecified(statefulSet *apps.StatefulSet, host *api.Host) {
	container, ok := c.stsGetAppContainer(statefulSet)
	if !ok {
		return
	}

	if container.StartupProbe == nil {
		if host.GetCluster().GetReconcile().Host.Wait.Probes.GetStartup().IsTrue() {
			container.StartupProbe = c.pm.CreateProbe(interfaces.ProbeDefaultStartup, host)
		}
	}
	if container.LivenessProbe == nil {
		container.LivenessProbe = c.pm.CreateProbe(interfaces.ProbeDefaultLiveness, host)
	}
	if container.ReadinessProbe == nil {
		container.ReadinessProbe = c.pm.CreateProbe(interfaces.ProbeDefaultReadiness, host)
	}
}

// stsSetupHostAliases sets the hostAliases of the pod: "127.0.0.1 <host service name>", unless
// pod.localhostHostAlias of the operator config turns it off, followed by the hostAliases of the
// PodTemplate. With no aliases at all hostAliases stays unset, which admission policies that forbid
// hostAliases (such as Gatekeeper podsecurity) require.
func (c *Creator) stsSetupHostAliases(statefulSet *apps.StatefulSet, host *api.Host) {
	addLocalhostAlias := chop.Config().IsLocalhostHostAliasEnabled()
	var podTemplateAliases []core.HostAlias
	if podTemplate, ok := host.GetPodTemplate(); ok {
		podTemplateAliases = podTemplate.Spec.HostAliases
	}
	statefulSet.Spec.Template.Spec.HostAliases = buildHostAliases(
		c.nm.Name(interfaces.NamePodHostname, host),
		addLocalhostAlias,
		podTemplateAliases,
	)

	if !addLocalhostAlias {
		serviceTemplate, _ := host.GetServiceTemplate()
		if problem := hostServiceBreaksSelfResolution(serviceTemplate); problem != "" {
			log.M(host).F().Warning(
				"Host %s: pod.localhostHostAlias is off and the host Service %s: ClickHouse may treat its own replica "+
					"as remote (prefer_localhost_replica stops working, ON CLUSTER DDL may not find the host). "+
					"Use a headless Service (clusterIP: None) with publishNotReadyAddresses: true, or turn pod.localhostHostAlias back on",
				host.GetName(), problem)
		}
	}
}

// buildHostAliases returns the hostAliases of a pod: the localhost alias of podHostname when
// addLocalhostAlias, then podTemplateAliases. It returns nil, not an empty list, when there are none.
func buildHostAliases(podHostname string, addLocalhostAlias bool, podTemplateAliases []core.HostAlias) []core.HostAlias {
	var aliases []core.HostAlias
	if addLocalhostAlias {
		aliases = append(aliases, core.HostAlias{
			IP:        "127.0.0.1",
			Hostnames: []string{podHostname},
		})
	}
	aliases = append(aliases, podTemplateAliases...)
	return aliases
}

// hostServiceBreaksSelfResolution tells why, without the localhost alias, a pod may fail to see its
// own host Service name as a local address, or "" when it does not. No serviceTemplate means the
// operator's default host Service, which is headless and publishes not-ready addresses.
func hostServiceBreaksSelfResolution(serviceTemplate *api.ServiceTemplate) string {
	if serviceTemplate == nil {
		return ""
	}
	if serviceTemplate.Spec.ClusterIP != "None" {
		return "from serviceTemplate " + serviceTemplate.Name + " is not headless, its name resolves to a ClusterIP that is not on the pod"
	}
	if !serviceTemplate.Spec.PublishNotReadyAddresses {
		return "from serviceTemplate " + serviceTemplate.Name + " does not publish not-ready addresses, its name does not resolve while the pod starts"
	}
	return ""
}

// stsAppContainerSetupTroubleshootingMode
func (c *Creator) stsAppContainerSetupTroubleshootingMode(statefulSet *apps.StatefulSet, host *api.Host) {
	if !host.IsTroubleshoot() {
		// We are not troubleshooting
		return
	}

	container, ok := c.stsGetAppContainer(statefulSet)
	if !ok {
		// Unable to locate ClickHouse container
		return
	}

	// Let's setup troubleshooting in ClickHouse container

	sleep := " || sleep 1800"
	if len(container.Command) > 0 {
		// In case we have user-specified command, let's
		// append troubleshooting-capable tail and hope for the best
		container.Command[len(container.Command)-1] += sleep
	} else {
		// Assume standard ClickHouse container is used
		// Substitute entrypoint with troubleshooting-capable command
		container.Command = []string{
			"/bin/sh",
			"-c",
			"/entrypoint.sh" + sleep,
		}
	}
	// Appended `sleep` command makes Pod unable to respond to probes and probes would fail all the time,
	// causing repeated restarts of the Pod by k8s. Restart is triggered by probes failures.
	// Thus we need to disable all probes in troubleshooting mode.
	container.LivenessProbe = nil
	container.ReadinessProbe = nil
}

// stsSetupLogContainer
func (c *Creator) stsSetupLogContainer(statefulSet *apps.StatefulSet, host *api.Host) {
	// In case we have default LogVolumeClaimTemplate specified - need to append log container to Pod Template
	if host.GetTemplates().HasLogVolumeClaimTemplate() {
		c.stsEnsureLogContainerSpecified(statefulSet)
		c.a.V(1).F().Info("add log container for host: %s", host.Runtime.Address.HostName)
	}
}

// stsSetupBackupContainer is a unification wrapper.
// Ensures backup sidecar container is in place, if required
func (c *Creator) stsSetupBackupContainer(statefulSet *apps.StatefulSet, host *api.Host) {
	c.cm.EnsureBackupContainer(statefulSet, host)
}

// stsSetupBackupContainerStorage is a unification wrapper.
// Runs after storage setup, so the backup sidecar gets every volume the app container has been given
func (c *Creator) stsSetupBackupContainerStorage(statefulSet *apps.StatefulSet, host *api.Host) {
	c.cm.EnsureBackupContainerVolumeMounts(statefulSet, host)
}

// stsGetAppContainer is a unification wrapper
func (c *Creator) stsGetAppContainer(statefulSet *apps.StatefulSet) (*core.Container, bool) {
	return c.cm.GetAppContainer(statefulSet)
}

func (c *Creator) GetAppImageTag(host *api.Host) (string, bool) {
	return c.cm.GetAppImageTag(host.Runtime.DesiredStatefulSet)
}

// stsEnsureAppContainerNamedPortsSpecified
func (c *Creator) stsEnsureAppContainerNamedPortsSpecified(statefulSet *apps.StatefulSet, host *api.Host) {
	// Ensure ClickHouse container has all named ports specified
	container, ok := c.stsGetAppContainer(statefulSet)
	if !ok {
		return
	}
	// Walk over all assigned ports of the host and ensure each port in container
	host.WalkSpecifiedPorts(
		func(name string, port *types.Int32, protocol core.Protocol) bool {
			// Suppress the plaintext Keeper ZK client port when the host opts out of insecure exposure;
			// mirrors appendHostExposedContainerPorts so a user-supplied podTemplate cannot reintroduce it.
			if (name == api.KpDefaultZKPortName) && !host.IsInsecure() {
				return false
			}
			k8s.ContainerEnsurePortByName(container, name, port.Value())
			// Do not abort, continue iterating
			return false
		},
	)
}
