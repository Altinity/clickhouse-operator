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
	"sync"

	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"

	log "github.com/altinity/clickhouse-operator/pkg/announcer"
	apiChk "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse-keeper.altinity.com/v1"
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
// pod.localhostHostAlias of the operator config turns it off, and "::1 <host service name>" when
// pod.localhostHostAliasIPv6 turns it on, followed by the hostAliases of the PodTemplate. With no aliases at all hostAliases stays unset, which admission policies that forbid
// hostAliases (such as Gatekeeper podsecurity) require.
func (c *Creator) stsSetupHostAliases(statefulSet *apps.StatefulSet, host *api.Host) {
	addLocalhostAlias := chop.Config().IsLocalhostHostAliasEnabled()
	podHostname := c.nm.Name(interfaces.NamePodHostname, host)
	var podTemplateAliases []core.HostAlias
	if podTemplate, ok := host.GetPodTemplate(); ok {
		podTemplateAliases = podTemplate.Spec.HostAliases
	}
	statefulSet.Spec.Template.Spec.HostAliases = buildHostAliases(
		podHostname,
		addLocalhostAlias,
		chop.Config().IsLocalhostHostAliasIPv6Enabled(),
		podTemplateAliases,
	)

	// Keeper finds itself in the raft configuration by server_id, not by host name: the alias does not matter to it.
	if _, isKeeper := host.GetCR().(*apiChk.ClickHouseKeeperInstallation); addLocalhostAlias || isKeeper {
		return
	}
	serviceTemplate, _ := host.GetServiceTemplate()
	for _, problem := range selfResolutionProblems(podHostname, serviceTemplate, podTemplateAliases) {
		// StatefulSets are built on every reconcile: warn once per host and problem
		if !isFirstSelfResolutionWarning(host.GetRuntime().GetAddress().GetNamespace(), podHostname, problem) {
			continue
		}
		log.M(host).F().Warning(
			"Host %s: pod.localhostHostAlias is off and %s. ClickHouse may treat its own replica as remote: "+
				"prefer_localhost_replica stops working, parallel replicas queries fail with INCONSISTENT_CLUSTER_DEFINITION. "+
				"See docs/operator_configuration.md#pod",
			host.GetName(), problem)
	}
}

// selfResolutionWarnings holds the host problems stsSetupHostAliases has already warned about
var selfResolutionWarnings sync.Map

// isFirstSelfResolutionWarning tells whether the problem of the host is reported for the first time
// since the operator started, and remembers it
func isFirstSelfResolutionWarning(namespace, podHostname, problem string) bool {
	_, warned := selfResolutionWarnings.LoadOrStore(namespace+"/"+podHostname+": "+problem, true)
	return !warned
}

// buildHostAliases returns the hostAliases of a pod: the 127.0.0.1 alias of podHostname when
// addLocalhostAlias, the ::1 alias when addLocalhostAliasIPv6 too, then podTemplateAliases.
// It returns nil, not an empty list, when there are none.
func buildHostAliases(podHostname string, addLocalhostAlias, addLocalhostAliasIPv6 bool, podTemplateAliases []core.HostAlias) []core.HostAlias {
	var aliases []core.HostAlias
	if addLocalhostAlias {
		aliases = append(aliases, core.HostAlias{
			IP:        "127.0.0.1",
			Hostnames: []string{podHostname},
		})
		if addLocalhostAliasIPv6 {
			aliases = append(aliases, core.HostAlias{
				IP:        "::1",
				Hostnames: []string{podHostname},
			})
		}
	}
	aliases = append(aliases, podTemplateAliases...)
	return aliases
}

// selfResolutionProblems tells why, without the localhost alias, ClickHouse may fail to see podHostname,
// its own name in remote_servers, as a local address. No serviceTemplate means the operator's default
// host Service, which is headless and publishes not-ready addresses.
func selfResolutionProblems(podHostname string, serviceTemplate *api.ServiceTemplate, podTemplateAliases []core.HostAlias) []string {
	var problems []string
	if serviceTemplate != nil {
		name := serviceTemplate.Name
		if name == "" {
			name = serviceTemplate.GenerateName
		}
		switch {
		case serviceTemplate.Spec.ClusterIP != core.ClusterIPNone:
			problems = append(problems, "the host Service from serviceTemplate "+name+
				" is not headless (clusterIP: None), its name does not resolve to the pod address")
		case !serviceTemplate.Spec.PublishNotReadyAddresses:
			problems = append(problems, "the host Service from serviceTemplate "+name+
				" does not publish not-ready addresses, its name does not resolve while the pod starts")
		}
	}
	for _, alias := range podTemplateAliases {
		if alias.IP == "127.0.0.1" || alias.IP == "::1" {
			continue
		}
		for _, hostname := range alias.Hostnames {
			if hostname == podHostname {
				problems = append(problems, "hostAliases of the pod template map "+podHostname+" to "+alias.IP+", not to the pod")
			}
		}
	}
	return problems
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
