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

package chi

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicFake "k8s.io/client-go/dynamic/fake"
	kube "k8s.io/client-go/kubernetes"
	kubeFake "k8s.io/client-go/kubernetes/fake"
	k8sTesting "k8s.io/client-go/testing"

	chkApi "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse-keeper.altinity.com/v1"
	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/apis/common/types"
	"github.com/altinity/clickhouse-operator/pkg/chop"
	chopFake "github.com/altinity/clickhouse-operator/pkg/client/clientset/versioned/fake"
	"github.com/altinity/clickhouse-operator/pkg/controller/chi/cmd_queue"
	chiKube "github.com/altinity/clickhouse-operator/pkg/controller/chi/kube"
	a "github.com/altinity/clickhouse-operator/pkg/controller/common/announcer"
	"github.com/altinity/clickhouse-operator/pkg/interfaces"
	chkNamer "github.com/altinity/clickhouse-operator/pkg/model/chk/namer"
	"github.com/altinity/clickhouse-operator/pkg/model/managers"
	"github.com/altinity/queue"
)

// keeperRefFakeService serves the CR-level Service of every CHK it is asked for
type keeperRefFakeService struct {
	interfaces.IKubeService
}

func (f *keeperRefFakeService) Get(ctx context.Context, params ...any) (*core.Service, error) {
	return &core.Service{
		ObjectMeta: meta.ObjectMeta{Namespace: params[0].(string), Name: params[1].(string)},
		Spec:       core.ServiceSpec{Ports: []core.ServicePort{{Name: api.KpDefaultZKPortName, Port: api.KpDefaultZKPortNumber}}},
	}, nil
}

// keeperRefFakeKube exposes Service() only. IKube is embedded as a nil interface, so reaching any other
// accessor panics.
type keeperRefFakeKube struct {
	interfaces.IKube
}

func (k *keeperRefFakeKube) Service() interfaces.IKubeService { return &keeperRefFakeService{} }

// newKeeperPod builds the pod of a CHK that has one host
func newKeeperPod(t *testing.T, namespace, chkName string, phase core.PodPhase) *core.Pod {
	t.Helper()
	podLabels, err := labels.ConvertSelectorToLabelsMap(chkListOptions(chkName, namespace).LabelSelector)
	require.NoError(t, err)
	return &core.Pod{
		ObjectMeta: meta.ObjectMeta{Namespace: namespace, Name: chkName + "-0", Labels: podLabels},
		Status:     core.PodStatus{Phase: phase},
	}
}

// Keeper references resolve into ZooKeeper nodes of the spec. A reconcile builds the CR more than once - anew
// once the backup Secret is complete - so resolving must leave the CR it is given as it is: resolved into that
// CR, the nodes of every build would pile up on the previous ones.
func TestResolveAllKeeperReferencesKeepsInput(t *testing.T) {
	const (
		namespace = "ns"
		chkName   = "keeper"
	)
	raw := &api.ClickHouseInstallation{}
	raw.Name = "chi"
	raw.Namespace = namespace
	raw.Spec.Configuration = &api.Configuration{
		Zookeeper: &api.ZookeeperConfig{Keeper: &api.KeeperRef{
			Name:        chkName,
			ServiceType: api.KeeperServiceTypeService,
		}},
		Clusters: []*api.Cluster{{Name: "c"}},
	}
	pristine := raw.DeepCopy()
	w := &worker{
		c: &Controller{kube: &keeperRefFakeKube{}, kubeClient: kubeFake.NewSimpleClientset()},
		a: a.NewAnnouncer(nil, nil),
	}

	wantFQDN := chkNamer.New().Name(interfaces.NameCRServiceFQDN, chkApi.NewClickHouseKeeperInstallation(chkName, namespace), raw.Spec.GetNamespaceDomainPattern())
	for build := 1; build <= 2; build++ {
		resolved, err := w.resolveAllKeeperReferences(context.Background(), raw)
		require.NoError(t, err)
		nodes := resolved.Spec.GetConfiguration().GetZookeeper().Nodes
		require.Len(t, nodes, 1, "build %d", build)
		require.Equal(t, wantFQDN, nodes[0].Host, "build %d", build)
		require.Equal(t, pristine, raw, "build %d changed the CR it was given", build)
	}
}

// The wait for a keeper must not hold the worker: the pass stops, and the CHI is enqueued again when the wait is over.
// A keeper with a pod that is not Running may still have quorum, so the pass then goes on with it.
func TestPutOffUntilKeepersReady(t *testing.T) {
	setKeeperReadyTimeout(t, 1)
	ctx := context.Background()
	newWorker := func(phase core.PodPhase) (*worker, chan queue.PriorityQueueItem) {
		w, _, items := newKeeperRetryWorker(newKeeperCHI(""))
		w.c.kubeClient = kubeFake.NewSimpleClientset(newKeeperPod(t, "ns", "keeper", phase))
		return w, items
	}
	newCR := func(generation int64) *api.ClickHouseInstallation {
		cr := newKeeperCHI("")
		cr.Generation = generation
		cr.Labels = map[string]string{"edit": fmt.Sprint(generation)}
		return cr
	}

	resumed := context.WithValue(ctx, keeperWaitOverKey{}, true)

	w, _ := newWorker(core.PodRunning)
	_, off := w.putOffUntilKeepersReady(ctx, nil, newCR(1))
	require.False(t, off, "the keeper is ready")

	w, items := newWorker(core.PodPending)
	stopped := newCR(1)
	stopped.Spec.Stop = types.NewStringBool(true)
	_, off = w.putOffUntilKeepersReady(ctx, nil, stopped)
	require.False(t, off, "a stopped CR does not need the keeper")

	// Two spec edits while the keeper is not ready end up in one pass that spans both
	start := time.Now()
	_, off = w.putOffUntilKeepersReady(ctx, newCR(1), newCR(2))
	require.True(t, off)
	_, off = w.putOffUntilKeepersReady(ctx, newCR(2), newCR(3))
	require.True(t, off)
	require.Less(t, time.Since(start), 500*time.Millisecond, "the worker is not held")
	select {
	case item := <-items:
		cmd := item.(*cmd_queue.ReconcileCHI)
		require.Equal(t, cmd_queue.ReconcileKeeperWaitOver, cmd.Cmd)
		require.EqualValues(t, 3, cmd.New.Generation)
	case <-time.After(5 * time.Second):
		t.Fatal("the CHI is not enqueued again")
	}
	old, off := w.putOffUntilKeepersReady(resumed, nil, newCR(3))
	require.False(t, off, "the timeout is over: go on")
	require.EqualValues(t, 1, old.Generation)

	// The keeper gets ready and an event without a spec change comes ahead of the poll: its pass covers the edit put off
	_, off = w.putOffUntilKeepersReady(ctx, newCR(3), newCR(4))
	require.True(t, off)
	w.c.kubeClient = kubeFake.NewSimpleClientset(newKeeperPod(t, "ns", "keeper", core.PodRunning))
	old, off = w.putOffUntilKeepersReady(ctx, newCR(4), newCR(4))
	require.False(t, off)
	require.EqualValues(t, 3, old.Generation)

	// A deleted CHI leaves no wait behind
	w, items = newWorker(core.PodPending)
	_, off = w.putOffUntilKeepersReady(ctx, nil, newCR(1))
	require.True(t, off)
	w.c.dropKeeperWait(newCR(1))
	require.Empty(t, w.c.keeperWaits)
	w.c.waitForKeepers("ns/chi", &keeperWait{new: newCR(1)}, time.Now())
	require.Empty(t, items)
}

// Edits that cancel each other out must still resume the reconcile: the queue drops an update without a difference
func TestKeeperWaitOverOfRevertedEdit(t *testing.T) {
	setKeeperReadyTimeout(t, 0)
	w, _, items := newKeeperRetryWorker(newKeeperCHI(""))
	_, off := w.putOffUntilKeepersReady(context.Background(), newKeeperCHI(""), newKeeperCHI(""))
	require.True(t, off)
	require.Eventually(t, func() bool { return len(items) == 1 }, 5*time.Second, 20*time.Millisecond)
}

// A keeper host that appears between the main build and finalizeCR is in the ancestor, but not in the host configs
func TestSameKeeperNodes(t *testing.T) {
	cr := func(hosts ...string) *api.ClickHouseInstallation {
		cr := newKeeperCHI("")
		cr.Spec.Configuration.Clusters = []*api.Cluster{{Name: "c", Zookeeper: &api.ZookeeperConfig{Keeper: &api.KeeperRef{Name: "keeper"}}}}
		for _, host := range hosts {
			zkc := cr.Spec.Configuration.Clusters[0].Zookeeper
			zkc.Nodes = zkc.Nodes.Append(api.ZookeeperNode{Host: host})
		}
		return cr
	}
	require.True(t, sameKeeperNodes(cr("a", "b"), cr("b", "a")))
	require.False(t, sameKeeperNodes(cr("a"), cr("a", "b")))
}

// A missing CHK is told apart from one that has no Services yet
func TestMissingKeeperHasItsOwnError(t *testing.T) {
	w, _, _ := newKeeperRetryWorker(newKeeperCHI(""))
	w.c.dynamicClient = newKeeperDynamicClient(3)
	cr := newKeeperCHI("")
	_, err := w.resolveAllKeeperReferences(context.Background(), cr)
	require.ErrorIs(t, err, ErrKeeperRefResolve)
	require.NotErrorIs(t, err, ErrKeeperNotFound)

	cr.Spec.Configuration.Zookeeper.Keeper.Name = "renamed"
	_, err = w.resolveAllKeeperReferences(context.Background(), cr)
	require.ErrorIs(t, err, ErrKeeperNotFound)
}

// https://github.com/Altinity/clickhouse-operator/issues/2164
func TestBuildCRReportsUnresolvedKeeper(t *testing.T) {
	w, _, chi := newReadsWorker()
	cr := chi()
	// Neither the CHK nor its Services exist
	cr.Spec.Configuration.Zookeeper = &api.ZookeeperConfig{Keeper: &api.KeeperRef{Name: "keeper"}}

	_, err := w.buildCR(context.Background(), cr)
	require.ErrorIs(t, err, ErrKeeperRefResolve)
}

// The nodes of a resolved keeper reach the normalized CR, so the check for an unresolved one does not fire on it
func TestBuildCRKeepsResolvedKeeper(t *testing.T) {
	const chkName = "keeper"
	w, client, chi := newReadsWorker()
	cr := chi()
	cr.Spec.Configuration.Zookeeper = &api.ZookeeperConfig{Keeper: &api.KeeperRef{Name: chkName, ServiceType: api.KeeperServiceTypeService}}

	svcName := chkNamer.New().Name(interfaces.NameCRService, chkApi.NewClickHouseKeeperInstallation(chkName, cr.Namespace))
	_, err := client.CoreV1().Services(cr.Namespace).Create(context.Background(), &core.Service{
		ObjectMeta: meta.ObjectMeta{Namespace: cr.Namespace, Name: svcName},
		Spec:       core.ServiceSpec{Ports: []core.ServicePort{{Name: api.KpDefaultZKPortName, Port: api.KpDefaultZKPortNumber}}},
	}, meta.CreateOptions{})
	require.NoError(t, err)

	built, err := w.buildCR(context.Background(), cr)
	require.NoError(t, err)
	require.Len(t, built.Spec.GetConfiguration().GetZookeeper().Nodes, 1)
	for _, cluster := range built.Spec.GetConfiguration().GetClusters() {
		require.Len(t, cluster.GetZookeeper().Nodes, 1)
	}
}

// A keeper reference from a template is merged into the CR after the references are resolved
func TestUnresolvedKeeperError(t *testing.T) {
	keeper := &api.KeeperRef{Name: "keeper"}
	nodes := api.ZookeeperNodes{{Host: "zk"}}
	cr := func(top *api.ZookeeperConfig, clusterZk *api.ZookeeperConfig) *api.ClickHouseInstallation {
		cr := &api.ClickHouseInstallation{}
		cr.Spec.Configuration = &api.Configuration{Zookeeper: top, Clusters: []*api.Cluster{{Name: "c", Zookeeper: clusterZk}}}
		return cr
	}

	require.NoError(t, unresolvedKeeperError(cr(nil, nil)))
	require.NoError(t, unresolvedKeeperError(cr(&api.ZookeeperConfig{Keeper: keeper, Nodes: nodes}, nil)))
	require.ErrorIs(t, unresolvedKeeperError(cr(&api.ZookeeperConfig{Keeper: keeper}, nil)), errKeeperRefNotResolved)
	// One cluster left behind while the installation-level reference is resolved
	require.Error(t, unresolvedKeeperError(cr(&api.ZookeeperConfig{Keeper: keeper, Nodes: nodes}, &api.ZookeeperConfig{Keeper: keeper})))
}

func TestKeeperUnresolvedAbort(t *testing.T) {
	cr := &api.ClickHouseInstallation{}
	require.False(t, hasAbortReason(cr, api.StatusReasonKeeperUnresolved))

	cr.EnsureStatus().ReconcileAbortWithReason(api.StatusReasonKeeperUnresolved, "keeper not ready")
	require.True(t, hasAbortReason(cr, api.StatusReasonKeeperUnresolved))
	require.False(t, hasAbortReason(cr, api.StatusReasonFIPSValidationFailed))
	// Recoverable without a spec edit
	require.True(t, shouldTriggerAutoRecovery(cr))

	// An untagged error prepended after the abort does not hide it
	cr.EnsureStatus().PushError("some later error")
	require.True(t, hasAbortReason(cr, api.StatusReasonKeeperUnresolved))

	// A stale error of a CHI that has since completed is not a retry
	cr.EnsureStatus().ReconcileComplete()
	require.False(t, hasAbortReason(cr, api.StatusReasonKeeperUnresolved))
}

// setKeeperReadyTimeout sets the keeper timeout, which is also the delay of a keeper retry, for the test
func setKeeperReadyTimeout(t *testing.T, seconds int) {
	t.Helper()
	keeper := &chop.Config().Reconcile.Coordination.Keeper
	prev := keeper.ReadyTimeout
	t.Cleanup(func() { keeper.ReadyTimeout = prev })
	keeper.ReadyTimeout = seconds
}

// keeperRetryQueue records the objects enqueued
type keeperRetryQueue struct {
	queue.PriorityQueue
	items chan queue.PriorityQueueItem
}

func (q *keeperRetryQueue) Insert(item queue.PriorityQueueItem) { q.items <- item }

// newKeeperRetryWorker wires a worker with the CHI in the API server and queues that record what a retry enqueues
func newKeeperRetryWorker(cr *api.ClickHouseInstallation) (*worker, *chopFake.Clientset, chan queue.PriorityQueueItem) {
	items := make(chan queue.PriorityQueueItem, 10)
	kubeClient, chopClient := kubeFake.NewSimpleClientset(), chopFake.NewSimpleClientset(cr)
	c := &Controller{
		kubeClient: kubeClient,
		kube:       chiKube.NewAdapter(kubeClient, chopClient, managers.NewNameManager(managers.NameManagerTypeClickHouse)),
	}
	for i := 0; i <= api.DefaultReconcileSystemThreadsNumber; i++ {
		c.queues = append(c.queues, &keeperRetryQueue{items: items})
	}
	return &worker{c: c, a: a.NewAnnouncer(nil, nil)}, chopClient, items
}

func newKeeperCHI(status string) *api.ClickHouseInstallation {
	cr := &api.ClickHouseInstallation{ObjectMeta: meta.ObjectMeta{Name: "chi", Namespace: "ns"}}
	cr.Spec.Configuration = &api.Configuration{Zookeeper: &api.ZookeeperConfig{Keeper: &api.KeeperRef{Name: "keeper"}}}
	cr.EnsureStatus().Status = status
	return cr
}

// createKeeperHostService creates the client Service of a keeper host
func createKeeperHostService(t *testing.T, client kube.Interface, name string) {
	t.Helper()
	svcLabels, err := labels.ConvertSelectorToLabelsMap(chkClientServiceListOptions("keeper", "ns").LabelSelector)
	require.NoError(t, err)
	_, err = client.CoreV1().Services("ns").Create(context.Background(), &core.Service{
		ObjectMeta: meta.ObjectMeta{Namespace: "ns", Name: name, Labels: svcLabels},
		Spec:       core.ServiceSpec{Ports: []core.ServicePort{{Name: api.KpDefaultZKPortName, Port: api.KpDefaultZKPortNumber}}},
	}, meta.CreateOptions{})
	require.NoError(t, err)
}

// newKeeperDynamicClient serves the CHK with the number of hosts given in its status
func newKeeperDynamicClient(hosts int64) *dynamicFake.FakeDynamicClient {
	return dynamicFake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{chkGVR: "ClickHouseKeeperInstallationList"},
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "clickhouse-keeper.altinity.com/v1",
			"kind":       "ClickHouseKeeperInstallation",
			"metadata":   map[string]any{"namespace": "ns", "name": "keeper"},
			"status":     map[string]any{"hosts": hosts},
		}},
	)
}

// Every aborted pass schedules a retry, including the ones started by other events: a CR must get one at most,
// or each extra retry keeps a chain of its own going
func TestScheduleKeeperRetryOnePending(t *testing.T) {
	setKeeperReadyTimeout(t, 1)
	// The CR is neither Aborted nor Completed, so a fired retry reads it and stops: the reads count the retries that fired
	cr := newKeeperCHI("")
	w, chopClient, items := newKeeperRetryWorker(cr)
	reads := func() (n int) {
		for _, action := range chopClient.Actions() {
			if action.GetVerb() == "get" && action.GetResource().Resource == "clickhouseinstallations" {
				n++
			}
		}
		return n
	}

	w.scheduleKeeperRetry(cr, false)
	w.scheduleKeeperRetry(cr, false)
	require.Eventually(t, func() bool { return reads() > 0 }, 5*time.Second, 20*time.Millisecond)
	time.Sleep(200 * time.Millisecond)
	require.Equal(t, 1, reads(), "the second pass found a retry pending")

	// The retry has fired, so the pass it starts can schedule the next one
	w.scheduleKeeperRetry(cr, false)
	require.Eventually(t, func() bool { return reads() == 2 }, 5*time.Second, 20*time.Millisecond)
	require.Empty(t, items)
}

// The abort status was not saved, so the CHI still has its previous status. The retry must go on regardless,
// also when it joins a retry that is already pending.
func TestKeeperRetryOfAbortNotSaved(t *testing.T) {
	setKeeperReadyTimeout(t, 1)
	cr := newKeeperCHI("")
	w, _, items := newKeeperRetryWorker(cr)

	w.scheduleKeeperRetry(cr, false)
	w.retryUnresolvedKeeper(cr, ErrKeeperRefNoNodes, errors.New("status write failed"))
	require.Eventually(t, func() bool { return len(items) == 1 }, 5*time.Second, 20*time.Millisecond)
}

// A new keeper gets the Services of its hosts one by one, so a CHI can complete with a part of the nodes.
// It must be reconciled once the rest is there.
func TestKeeperRetryPicksUpMissingHosts(t *testing.T) {
	ctx := context.Background()
	cr := newKeeperCHI(api.StatusCompleted)
	w, _, _ := newKeeperRetryWorker(cr)
	w.c.dynamicClient = newKeeperDynamicClient(3)
	createKeeperHostService(t, w.c.kubeClient, "host-0")

	completed := newKeeperCHI("")
	nodes, err := w.c.resolveKeeperNodes(ctx, cr.Spec.Configuration.Zookeeper.Keeper, "ns", nil)
	require.NoError(t, err)
	require.Len(t, nodes, 1)
	completed.Spec.Configuration.Zookeeper.Nodes = nodes
	cr.SetAncestor(completed)

	enqueue, again := w.needsKeeperRetry(ctx, cr)
	require.False(t, enqueue, "nothing new to publish")
	require.True(t, again, "2 hosts are missing")

	cr.EnsureStatus().Status = api.StatusAborted
	enqueue, again = w.needsKeeperRetry(ctx, cr)
	require.False(t, enqueue)
	require.True(t, again, "an abort for another reason does not end the checks")

	createKeeperHostService(t, w.c.kubeClient, "host-1")
	cr.EnsureStatus().Status = api.StatusInProgress
	enqueue, again = w.needsKeeperRetry(ctx, cr)
	require.False(t, enqueue, "a running reconcile must not be cancelled")
	require.True(t, again)

	cr.EnsureStatus().Status = api.StatusCompleted
	enqueue, _ = w.needsKeeperRetry(ctx, cr)
	require.True(t, enqueue, "there is a new node to publish")

	cr.Spec.Suspend = types.NewStringBool(true)
	enqueue, again = w.needsKeeperRetry(ctx, cr)
	require.False(t, enqueue, "a suspended CR is left alone")
	require.False(t, again)
	cr.Spec.Suspend = nil

	// All nodes are there and published: the checks end
	createKeeperHostService(t, w.c.kubeClient, "host-2")
	require.False(t, w.c.keeperHasMissingHosts(ctx, cr))
	completed.Spec.Configuration.Zookeeper.Nodes, err = w.c.resolveKeeperNodes(ctx, cr.Spec.Configuration.Zookeeper.Keeper, "ns", nil)
	require.NoError(t, err)
	require.Len(t, completed.Spec.Configuration.Zookeeper.Nodes, 3)
	enqueue, again = w.needsKeeperRetry(ctx, cr)
	require.False(t, enqueue)
	require.False(t, again)
}

// Clusters inherit the keeper reference of the CHI. The keeper must be read once, not once per cluster.
func TestInheritedKeeperIsReadOnce(t *testing.T) {
	cr := newKeeperCHI("")
	for i := range 10 {
		cluster := &api.Cluster{Name: fmt.Sprintf("c%d", i)}
		cluster.InheritZookeeperFrom(cr)
		cr.Spec.Configuration.Clusters = append(cr.Spec.Configuration.Clusters, cluster)
	}
	// References that differ are all kept
	cr.Spec.Configuration.Clusters = append(cr.Spec.Configuration.Clusters,
		&api.Cluster{Name: "service", Zookeeper: &api.ZookeeperConfig{Keeper: &api.KeeperRef{Name: "keeper", ServiceType: api.KeeperServiceTypeService}}},
	)
	require.Len(t, keeperRefs(cr), 2)

	w, _, _ := newKeeperRetryWorker(cr)
	chkClient, kubeClient := newKeeperDynamicClient(1), kubeFake.NewSimpleClientset()
	w.c.dynamicClient, w.c.kubeClient = chkClient, kubeClient
	createKeeperHostService(t, kubeClient, "host-0")
	kubeClient.ClearActions()

	require.False(t, w.c.keeperHasMissingHosts(context.Background(), cr))
	require.Len(t, chkClient.Actions(), 1)
	require.Len(t, kubeClient.Actions(), 1)
}

// A failed request for the host Services must not replace the per-replica endpoints with the CR-level one
func TestResolveKeeperNodesFailedListIsAnError(t *testing.T) {
	client := kubeFake.NewSimpleClientset()
	c := &Controller{kube: &keeperRefFakeKube{}, kubeClient: client}
	keeper := &api.KeeperRef{Name: "keeper"}

	nodes, err := c.resolveKeeperNodes(context.Background(), keeper, "ns", nil)
	require.NoError(t, err, "no host Services: the CR-level one is used")
	require.Len(t, nodes, 1)

	client.PrependReactor("list", "services", func(k8sTesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("api server timeout")
	})
	_, err = c.resolveKeeperNodes(context.Background(), keeper, "ns", nil)
	require.ErrorIs(t, err, ErrKeeperRefResolve)
}

// The main reconcile and finalizeCR abort alike for an unresolved keeper, unless the CR is stopped or suspended
func TestAbortForUnresolvedKeeper(t *testing.T) {
	// The retry it schedules must not fire during the test
	setKeeperReadyTimeout(t, 3600)

	w := &worker{c: &Controller{}, a: a.NewAnnouncer(nil, nil)}
	newCR := func(name string) *api.ClickHouseInstallation {
		return &api.ClickHouseInstallation{ObjectMeta: meta.ObjectMeta{Name: name, Namespace: "ns"}}
	}

	cr := newCR("resolved")
	require.False(t, w.abortForUnresolvedKeeper(cr, nil))
	require.NotEqual(t, api.StatusAborted, cr.EnsureStatus().GetStatus())

	cr = newCR("unresolved")
	require.True(t, w.abortForUnresolvedKeeper(cr, ErrKeeperRefNoNodes))
	require.True(t, hasAbortReason(cr, api.StatusReasonKeeperUnresolved))
	w.retryUnresolvedKeeper(cr, ErrKeeperRefNoNodes, nil)
	_, pending := w.c.keeperRetries.Load("ns/unresolved")
	require.True(t, pending, "a retry is scheduled")

	// A reference from a template is never resolved, so no retry is scheduled for it
	cr = newCR("from-template")
	templateErr := unresolvedKeeperError(newKeeperCHI(""))
	require.True(t, w.abortForUnresolvedKeeper(cr, templateErr))
	w.retryUnresolvedKeeper(cr, templateErr, nil)
	require.True(t, hasAbortReason(cr, api.StatusReasonKeeperUnresolved))
	_, pending = w.c.keeperRetries.Load("ns/from-template")
	require.False(t, pending, "no retry is scheduled")

	cr = newCR("stopped")
	cr.Spec.Stop = types.NewStringBool(true)
	require.False(t, w.abortForUnresolvedKeeper(cr, ErrKeeperRefNoNodes))

	cr = newCR("suspended")
	cr.Spec.Suspend = types.NewStringBool(true)
	require.False(t, w.abortForUnresolvedKeeper(cr, ErrKeeperRefNoNodes))
}

// While a retry is pending, an update event of the same generation must not start a pass: the pass would only
// abort again.
func TestReconcileCRSkipsStatusUpdateOfCRAbortedForKeeper(t *testing.T) {
	w := &worker{c: &Controller{}, a: a.NewAnnouncer(nil, nil)}
	w.c.keeperRetries.Store("ns/chi", false)
	newCR := func(generation int64) *api.ClickHouseInstallation {
		cr := &api.ClickHouseInstallation{ObjectMeta: meta.ObjectMeta{Name: "chi", Namespace: "ns", Generation: generation}}
		cr.EnsureStatus().ReconcileAbortWithReason(api.StatusReasonKeeperUnresolved, "keeper not ready")
		return cr
	}
	// buildCR would fail on the nil kube client of this worker, if it were reached
	require.NoError(t, w.reconcileCR(context.Background(), newCR(1), newCR(1)))

	// No retry is pending - the tag may be a stale one of an earlier abort - so the event is not skipped
	w.c.keeperRetries.Delete("ns/chi")
	require.Panics(t, func() { _ = w.reconcileCR(context.Background(), newCR(1), newCR(1)) })
}
