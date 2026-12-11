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
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	kubeFake "k8s.io/client-go/kubernetes/fake"
	k8sTesting "k8s.io/client-go/testing"

	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	commonTypes "github.com/altinity/clickhouse-operator/pkg/apis/common/types"
	"github.com/altinity/clickhouse-operator/pkg/chop"
	chopFake "github.com/altinity/clickhouse-operator/pkg/client/clientset/versioned/fake"
	chopInformers "github.com/altinity/clickhouse-operator/pkg/client/informers/externalversions"
)

// roleOnly makes a fake client answer like an API server granting the operator Roles in the allowed namespaces
// only: any list or watch elsewhere, cluster-wide included, is forbidden and recorded.
type roleOnly struct {
	allowed   []string
	mu        sync.Mutex
	forbidden []string
}

func (r *roleOnly) react(action k8sTesting.Action) (bool, runtime.Object, error) {
	for _, namespace := range r.allowed {
		if action.GetNamespace() == namespace {
			return false, nil, nil
		}
	}
	r.mu.Lock()
	r.forbidden = append(r.forbidden, action.GetVerb()+" "+action.GetResource().Resource+" in "+`"`+action.GetNamespace()+`"`)
	r.mu.Unlock()
	return true, nil, apiErrors.NewForbidden(schema.GroupResource{Resource: action.GetResource().Resource}, "", nil)
}

func (r *roleOnly) watchReact(action k8sTesting.Action) (bool, watch.Interface, error) {
	handled, _, err := r.react(action)
	return handled, nil, err
}

func (r *roleOnly) forbiddenCalls() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.forbidden...)
}

func setWatchNamespaces(t *testing.T, include, exclude []string) {
	t.Helper()
	cfg := chop.Config()
	prevInclude, prevExclude := cfg.Watch.Namespaces.Include, cfg.Watch.Namespaces.Exclude
	cfg.Watch.Namespaces.Include = commonTypes.NewStrings(include)
	cfg.Watch.Namespaces.Exclude = commonTypes.NewStrings(exclude)
	t.Cleanup(func() {
		cfg.Watch.Namespaces.Include, cfg.Watch.Namespaces.Exclude = prevInclude, prevExclude
	})
}

func newScopesTestCHI(namespace, name string) *api.ClickHouseInstallation {
	return &api.ClickHouseInstallation{ObjectMeta: meta.ObjectMeta{Namespace: namespace, Name: name}}
}

// With the watched namespaces listed by name, the operator gets informers of these namespaces only, wired as
// initClickHouse wires them: their CHIs are reconciled, the CHIs of any other namespace are not, and nothing is
// listed or watched outside of them - so Roles in these namespaces are all the access it needs.
func TestControllerWatchesNamespacesOneByOne(t *testing.T) {
	setWatchNamespaces(t, []string{"team-a", "team-b", "team-x"}, []string{"team-x"})
	namespaces := chop.Config().GetInformerNamespaces()
	require.ElementsMatch(t, []string{"team-a", "team-b"}, namespaces)

	access := &roleOnly{allowed: namespaces}
	chopClient := chopFake.NewSimpleClientset(
		newScopesTestCHI("team-a", "chi-a"),
		newScopesTestCHI("team-b", "chi-b"),
		newScopesTestCHI("team-c", "chi-c"),
		newScopesTestCHI("team-x", "chi-x"),
	)
	chopClient.PrependReactor("list", "*", access.react)
	chopClient.PrependWatchReactor("*", access.watchReact)
	kubeClient := kubeFake.NewSimpleClientset()
	kubeClient.PrependReactor("list", "*", access.react)
	kubeClient.PrependWatchReactor("*", access.watchReact)

	var scopes []InformerScope
	for _, namespace := range namespaces {
		scopes = append(scopes, InformerScope{
			Namespace: namespace,
			CHOP:      chopInformers.NewSharedInformerFactoryWithOptions(chopClient, 0, chopInformers.WithNamespace(namespace)),
			Kube:      NewInformerFactoryForCHOPGeneratedObjects(kubeClient, 0, namespace),
		})
	}
	// The config informer is scoped to the operator's own namespace, as in initClickHouse
	configFactory := chopInformers.NewSharedInformerFactoryWithOptions(chopFake.NewSimpleClientset(), 0)

	c := NewController(chopClient, nil, kubeClient, nil, configFactory, scopes)
	for _, scope := range scopes {
		c.WatchPasswordSecrets(scope.Namespace, scope.CHOP, scope.Kube.Core().V1().Secrets().Informer())
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, scope := range scopes {
		scope.CHOP.Start(ctx.Done())
		scope.Kube.Start(ctx.Done())
		defer scope.CHOP.Shutdown()
		defer scope.Kube.Shutdown()
		for informer, synced := range scope.CHOP.WaitForCacheSync(ctx.Done()) {
			require.True(t, synced, "informer of %v in %s must sync", informer, scope.Namespace)
		}
		for informer, synced := range scope.Kube.WaitForCacheSync(ctx.Done()) {
			require.True(t, synced, "informer of %v in %s must sync", informer, scope.Namespace)
		}
	}

	require.Eventually(t, func() bool {
		queued := 0
		for _, q := range c.queues {
			queued += q.Len()
		}
		return queued >= 2
	}, 5*time.Second, 10*time.Millisecond, "the CHIs of the watched namespaces must be enqueued")
	require.ElementsMatch(t, []string{"chi-a", "chi-b"}, queuedCRs(t, c))

	// A source password Secret is matched against the CHIs of its own namespace
	for namespace, want := range map[string]string{"team-a": "chi-a", "team-b": "chi-b"} {
		lister := c.chiLister(namespace)
		require.NotNil(t, lister, namespace)
		chis, err := lister.ClickHouseInstallations(namespace).List(labels.Everything())
		require.NoError(t, err)
		require.Len(t, chis, 1)
		require.Equal(t, want, chis[0].Name)
	}
	require.Nil(t, c.chiLister("team-c"), "no informer may cover a namespace not watched")

	// The periodic and CHK-driven lists stay within the watched namespaces as well
	chis, err := c.listWatchedCHIs(ctx)
	require.NoError(t, err)
	var listed []string
	for i := range chis {
		listed = append(listed, chis[i].Name)
	}
	require.ElementsMatch(t, []string{"chi-a", "chi-b"}, listed)

	require.Empty(t, access.forbiddenCalls(), "nothing may be listed or watched outside of the watched namespaces")
}

// Without names to watch one by one, a single cluster-wide informer covers every namespace, as before.
func TestControllerChiListerClusterWide(t *testing.T) {
	setWatchNamespaces(t, []string{"team-.*"}, nil)
	require.Equal(t, []string{meta.NamespaceAll}, chop.Config().GetInformerNamespaces())

	c := &Controller{}
	factory := chopInformers.NewSharedInformerFactory(chopFake.NewSimpleClientset(), 0)
	c.WatchPasswordSecrets(meta.NamespaceAll, factory, NewInformerFactoryForCHOPGeneratedObjects(kubeFake.NewSimpleClientset(), 0, meta.NamespaceAll).Core().V1().Secrets().Informer())
	require.NotNil(t, c.chiLister("team-a"))
	require.NotNil(t, c.chiLister("anything"))
}
