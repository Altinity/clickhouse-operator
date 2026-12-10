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

package domain

import (
	"context"
	"errors"
	"time"

	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"

	log "github.com/altinity/clickhouse-operator/pkg/announcer"
	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/controller/common/poller"
	"github.com/altinity/clickhouse-operator/pkg/model/k8s"
)

type HostObjectsPoller struct {
	stsPoller        *HostObjectPoller[apps.StatefulSet]
	podPoller        *HostObjectPoller[core.Pod]
	readyMarkDeleter readyMarkDeleter
}

// NewHostObjectsPoller creates new HostObjectsPoller
func NewHostObjectsPoller(
	stsPoller *HostObjectPoller[apps.StatefulSet],
	podPoller *HostObjectPoller[core.Pod],
	readyMarkDeleter readyMarkDeleter,
) *HostObjectsPoller {
	return (&HostObjectsPoller{
		stsPoller:        stsPoller,
		podPoller:        podPoller,
		readyMarkDeleter: readyMarkDeleter,
	}).validate()
}

func (p *HostObjectsPoller) validate() *HostObjectsPoller {
	if p.readyMarkDeleter == nil {
		p.readyMarkDeleter = newDefaultReadyMarkDeleter()
	}

	return p
}

// WaitHostStatefulSetReady polls host's StatefulSet until it is ready
func (p *HostObjectsPoller) WaitHostPodStarted(ctx context.Context, host *api.Host) error {
	log.V(2).F().Info("Wait for StatefulSet to reach target generation")
	err := p.stsPoller.Poll(
		ctx,
		host,
		func(_ctx context.Context, sts *apps.StatefulSet) bool {
			if sts == nil {
				return false
			}
			_ = p.readyMarkDeleter.DeleteReadyMarkOnPodAndService(_ctx, host)
			return k8s.IsStatefulSetReconcileCompleted(sts)
		},
	)
	if err != nil {
		log.V(1).F().Warning("FAILED wait for StatefulSet to reach generation")
		return err
	}

	log.V(2).F().Info("Wait Pod to reach started status")
	err = WaitPodStarted(ctx, host, p.podPoller, func(ctx context.Context, _ *core.Pod) {
		_ = p.readyMarkDeleter.DeleteReadyMarkOnPodAndService(ctx, host)
	})
	if err != nil {
		log.V(1).F().Warning("FAILED wait Pod to reach started status")
		return err
	}

	log.V(2).F().Info("Wait Pod to reach started status completed OK")
	return nil
}

// WaitHostStatefulSetReady polls host's StatefulSet until it is ready
func (p *HostObjectsPoller) WaitHostStatefulSetReady(ctx context.Context, host *api.Host) error {
	log.V(2).F().Info("Wait for StatefulSet to reach target generation")
	err := p.stsPoller.Poll(
		ctx,
		host,
		func(_ctx context.Context, sts *apps.StatefulSet) bool {
			if sts == nil {
				return false
			}
			_ = p.readyMarkDeleter.DeleteReadyMarkOnPodAndService(_ctx, host)
			return k8s.IsStatefulSetReconcileCompleted(sts)
		},
	)
	if err != nil {
		log.V(1).F().Warning("FAILED wait for StatefulSet to reach generation")
		return err
	}

	log.V(2).F().Info("Wait StatefulSet to reach ready status")
	err = p.stsPoller.Poll(
		ctx,
		host,
		func(_ctx context.Context, sts *apps.StatefulSet) bool {
			_ = p.readyMarkDeleter.DeleteReadyMarkOnPodAndService(_ctx, host)
			return k8s.IsStatefulSetReady(sts)
		},
	)
	if err != nil {
		log.V(1).F().Warning("FAILED wait StatefulSet to reach ready status")
		return err
	}

	log.V(2).F().Info("Wait StatefulSet to reach ready status completed OK")
	return nil
}

// WaitPodStarted uses the existing poller and ordinary timeout. If it expires
// during an active startup probe, grant the remaining budget once.
func WaitPodStarted(ctx context.Context, host *api.Host, p *HostObjectPoller[core.Pod], onPoll func(context.Context, *core.Pod)) error {
	done := func(ctx context.Context, pod *core.Pod) bool {
		if onPoll != nil {
			onPoll(ctx, pod)
		}
		return k8s.PodHasAllContainersStarted(pod)
	}
	err := p.Poll(ctx, host, done)
	if !errors.Is(err, poller.ErrTimeout) {
		return err
	}
	pod, getErr := p.getter.Get(ctx, host)
	if getErr != nil {
		return getErr
	}
	if k8s.PodHasAllContainersStarted(pod) {
		return nil
	}
	remaining := k8s.PodStartupProbeRemaining(pod, time.Now())
	if remaining <= 0 {
		return err
	}
	return p.Poll(ctx, host, done, &poller.Options{Timeout: remaining})
}
