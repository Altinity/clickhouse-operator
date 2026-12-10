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

package k8s

import (
	"time"

	core "k8s.io/api/core/v1"
)

// Maps container name => restarts count. Given names or indexes, it maps only the container PodSpecContainerGet
// finds by them.
func PodContainersRestartCountsGet(pod *core.Pod, namesOrIndexes ...any) map[string]int {
	if pod == nil {
		return nil
	}
	if len(pod.Status.ContainerStatuses) < 1 {
		return nil
	}
	only := ""
	if len(namesOrIndexes) > 0 {
		container, ok := PodSpecContainerGet(&pod.Spec, namesOrIndexes...)
		if !ok {
			return nil
		}
		only = container.Name
	}
	res := map[string]int{}
	for _, containerStatus := range pod.Status.ContainerStatuses {
		if (only == "") || (containerStatus.Name == only) {
			res[containerStatus.Name] = int(containerStatus.RestartCount)
		}
	}
	return res
}

func PodHasCrushedContainers(pod *core.Pod) bool {
	// pod.Status.ContainerStatuses[0].State.Waiting.Reason
	for _, containerStatus := range pod.Status.ContainerStatuses {
		if containerStatus.State.Waiting != nil {
			if containerStatus.State.Waiting.Reason == "CrashLoopBackOff" {
				// Crashed
				return true
			}
		}
	}
	// No crashed
	return false
}

func PodHasNotReadyContainers(pod *core.Pod) bool {
	for _, containerStatus := range pod.Status.ContainerStatuses {
		if !containerStatus.Ready {
			// Not ready
			return true
		}
	}
	// All are ready
	return false
}

// PodHasAllContainersStarted requires a positive status for every regular
// container in the pod spec. Missing status is not successful startup.
func PodHasAllContainersStarted(pod *core.Pod) bool {
	if pod == nil || len(pod.Spec.Containers) == 0 {
		return false
	}
	for _, container := range pod.Spec.Containers {
		started := false
		for _, status := range pod.Status.ContainerStatuses {
			if status.Name == container.Name {
				started = status.Started != nil && *status.Started
				break
			}
		}
		if !started {
			return false
		}
	}
	return true
}

// runningStartupProbes visits only containers that are running under a startup
// probe. Pending pods, image pulls and failed containers do not earn extra time.
func runningStartupProbes(pod *core.Pod, visit func(*core.Probe, *core.ContainerStateRunning)) {
	if pod == nil || !pod.GetDeletionTimestamp().IsZero() {
		return
	}
	for _, container := range pod.Spec.Containers {
		if container.StartupProbe == nil {
			continue
		}
		for _, status := range pod.Status.ContainerStatuses {
			if status.Name == container.Name && status.State.Running != nil &&
				(status.Started == nil || !*status.Started) {
				visit(container.StartupProbe, status.State.Running)
			}
		}
	}
}

func PodHasRunningStartupProbe(pod *core.Pod) bool {
	starting := false
	runningStartupProbes(pod, func(_ *core.Probe, _ *core.ContainerStateRunning) {
		starting = true
	})
	return starting
}

// PodStartupProbeRemaining estimates the remaining startup-probe budget from
// actual container start time. Include one period for status propagation.
// A caller may extend a wait once, not reset the deadline on every restart.
func PodStartupProbeRemaining(pod *core.Pod, now time.Time) time.Duration {
	var remaining time.Duration
	runningStartupProbes(pod, func(probe *core.Probe, running *core.ContainerStateRunning) {
		if running.StartedAt.IsZero() {
			return
		}
		period := int64(probe.PeriodSeconds)
		if period <= 0 {
			period = 10
		}
		failures := int64(probe.FailureThreshold)
		if failures <= 0 {
			failures = 3
		}
		seconds := min(int64(probe.InitialDelaySeconds)+period*(failures+1), int64((1<<63-1)/time.Second))
		elapsed := max(now.Sub(running.StartedAt.Time), 0)
		remaining = max(remaining, time.Duration(seconds)*time.Second-elapsed)
	})
	return remaining
}

func PodHasNotStartedContainers(pod *core.Pod) bool {
	return !PodHasAllContainersStarted(pod)
}

func PodPhaseIsRunning(pod *core.Pod) bool {
	return pod.Status.Phase == core.PodRunning
}

func IsPodOK(pod *core.Pod) bool {
	if len(pod.Status.ContainerStatuses) < 1 {
		return false
	}
	if PodHasCrushedContainers(pod) {
		return false
	}
	if PodHasNotReadyContainers(pod) {
		return false
	}
	if PodHasNotStartedContainers(pod) {
		return false
	}
	if !PodPhaseIsRunning(pod) {
		return false
	}
	return true
}
