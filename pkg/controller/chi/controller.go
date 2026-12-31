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
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/sanity-io/litter"
	"gopkg.in/d4l3k/messagediff.v1"

	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	discovery "k8s.io/api/discovery/v1"
	apiExtensions "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sLabels "k8s.io/apimachinery/pkg/labels"
	kubeTypes "k8s.io/apimachinery/pkg/types"
	utilRuntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/dynamic"
	kubeInformers "k8s.io/client-go/informers"
	kube "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	typedCore "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"

	log "github.com/altinity/clickhouse-operator/pkg/announcer"
	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/apis/metrics"
	"github.com/altinity/clickhouse-operator/pkg/chop"
	chopClientSet "github.com/altinity/clickhouse-operator/pkg/client/clientset/versioned"
	chopClientSetScheme "github.com/altinity/clickhouse-operator/pkg/client/clientset/versioned/scheme"
	chopInformers "github.com/altinity/clickhouse-operator/pkg/client/informers/externalversions"
	chopListers "github.com/altinity/clickhouse-operator/pkg/client/listers/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/controller"
	"github.com/altinity/clickhouse-operator/pkg/controller/chi/cmd_queue"
	chiKube "github.com/altinity/clickhouse-operator/pkg/controller/chi/kube"
	ctrlLabeler "github.com/altinity/clickhouse-operator/pkg/controller/chi/labeler"
	"github.com/altinity/clickhouse-operator/pkg/interfaces"
	"github.com/altinity/clickhouse-operator/pkg/metrics/clickhouse"
	operatorMetrics "github.com/altinity/clickhouse-operator/pkg/metrics/operator"
	chiLabeler "github.com/altinity/clickhouse-operator/pkg/model/chi/tags/labeler"
	"github.com/altinity/clickhouse-operator/pkg/model/common/volume"
	"github.com/altinity/clickhouse-operator/pkg/model/managers"
	"github.com/altinity/clickhouse-operator/pkg/util"
	"github.com/altinity/queue"
)

// Controller defines CRO controller
type Controller struct {
	// kube is a generalized kube client
	kube interfaces.IKube

	//
	// Native clients
	//
	kubeClient    kube.Interface
	extClient     apiExtensions.Interface
	chopClient    chopClientSet.Interface
	dynamicClient dynamic.Interface

	// chiLister resolves CHIs for child ownership and source Secret updates.
	chiLister chopListers.ClickHouseInstallationLister
	// chiListerSynced reports whether the CHI informer cache has completed its initial sync;
	// before that, a cache miss means "not synced yet", not "CHI does not exist"
	chiListerSynced cache.InformerSynced

	// queues used to organize events queue processed by the operator
	queues []queue.PriorityQueue
	// watchOps retains the latest metrics-exporter update per CHI.
	watchOpsMu sync.Mutex
	watchOps   map[string]*watchOperation
	// not used explicitly
	recorder record.EventRecorder

	namer       interfaces.INameManager
	ctrlLabeler *ctrlLabeler.Labeler
	pvcDeleter  *volume.PVCDeleter

	// backupConfigProblems is what is wrong with the backup configuration Secrets as last warned about
	backupConfigProblems backupConfigProblems
	// keeperRetries holds namespace/name of every CHI that has a keeper retry pending, and whether the retry has to
	// re-enqueue the CHI whatever its status is
	keeperRetries sync.Map

	// keeperWaits holds namespace/name of every CHI whose reconcile is put off until its keepers are ready
	keeperWaits      map[string]*keeperWait
	keeperWaitsMutex sync.Mutex
}

type watchOperation struct {
	generation uint64
	run        func() error
	wake       chan struct{}
}

const (
	watchOperationRetryInitial = 100 * time.Millisecond
	watchOperationRetryMax     = 30 * time.Second
)

// NewController creates instance of Controller
func NewController(
	chopClient chopClientSet.Interface,
	extClient apiExtensions.Interface,
	kubeClient kube.Interface,
	dynamicClient dynamic.Interface,
	chopConfigInformerFactory chopInformers.SharedInformerFactory,
	chopInformerFactory chopInformers.SharedInformerFactory,
	kubeInformerFactory kubeInformers.SharedInformerFactory,
) *Controller {

	// Initializations
	_ = chopClientSetScheme.AddToScheme(scheme.Scheme)

	// Setup events
	eventBroadcaster := record.NewBroadcaster()
	eventBroadcaster.StartLogging(log.Info)
	eventBroadcaster.StartRecordingToSink(
		&typedCore.EventSinkImpl{
			Interface: kubeClient.CoreV1().Events(""),
		},
	)
	recorder := eventBroadcaster.NewRecorder(
		scheme.Scheme,
		core.EventSource{
			Component: componentName,
		},
	)

	namer := managers.NewNameManager(managers.NameManagerTypeClickHouse)
	kube := chiKube.NewAdapter(kubeClient, chopClient, namer)

	// Create Controller instance
	controller := &Controller{
		kubeClient:      kubeClient,
		extClient:       extClient,
		chopClient:      chopClient,
		dynamicClient:   dynamicClient,
		chiLister:       chopInformerFactory.Clickhouse().V1().ClickHouseInstallations().Lister(),
		chiListerSynced: chopInformerFactory.Clickhouse().V1().ClickHouseInstallations().Informer().HasSynced,
		recorder:        recorder,
		namer:           namer,
		kube:            kube,
		ctrlLabeler:     ctrlLabeler.New(kube),
		pvcDeleter:      volume.NewPVCDeleter(managers.NewNameManager(managers.NameManagerTypeClickHouse)),
	}
	controller.initQueues()
	controller.addEventHandlers(chopConfigInformerFactory, chopInformerFactory, kubeInformerFactory)

	return controller
}

// initQueues
func (c *Controller) initQueues() {
	for i := 0; i < c.getQueuesNum(); i++ {
		c.queues = append(c.queues, c.createQueue())
	}
}

func (c *Controller) getQueuesNum() int {
	return chop.Config().Reconcile.Runtime.ReconcileCHIsThreadsNumber + api.DefaultReconcileSystemThreadsNumber
}

func (c *Controller) createQueue() queue.PriorityQueue {
	return queue.New()
	//workqueue.NewNamedRateLimitingQueue(
	//	workqueue.DefaultControllerRateLimiter(),
	//	fmt.Sprintf("chi%d", i),
	//),
}

// deletedObject decodes an informer delete payload into *T, transparently
// unwrapping a client-go DeletedFinalStateUnknown tombstone (delivered when a
// watch delete is missed and a relist finds the cached object gone). T is the
// value type so the result stays pointer-nil-comparable: a tombstone can carry
// a typed-nil *T that satisfies the assertion, so the nil check is required.
func deletedObject[T any](obj interface{}) (*T, error) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	deleted, ok := obj.(*T)
	if !ok || deleted == nil {
		return nil, fmt.Errorf("unexpected object type %T", obj)
	}
	return deleted, nil
}

func deleteHandler[T any](name string, handle func(*T)) func(interface{}) {
	return func(obj interface{}) {
		deleted, err := deletedObject[T](obj)
		if err != nil {
			utilRuntime.HandleError(fmt.Errorf("%s: %w", name, err))
			return
		}
		handle(deleted)
	}
}

func (c *Controller) addEventHandlersCHI(
	chopInformerFactory chopInformers.SharedInformerFactory,
) {
	chopInformerFactory.Clickhouse().V1().ClickHouseInstallations().Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			chi := obj.(*api.ClickHouseInstallation)
			if !ShouldEnqueue(chi) {
				return
			}
			log.V(3).M(chi).Info("chiInformer.AddFunc")
			c.enqueueObject(cmd_queue.NewReconcileCHI(cmd_queue.ReconcileAdd, nil, chi))
		},
		UpdateFunc: func(old, new interface{}) {
			oldChi := old.(*api.ClickHouseInstallation)
			newChi := new.(*api.ClickHouseInstallation)
			if !ShouldEnqueue(newChi) {
				if isFlipAway(oldChi, newChi) {
					// Same-handle work cancels the active reconcile before dropping local state.
					log.V(1).M(newChi).Info("CHI flipped out of this operator's shard, enqueue unwatch")
					c.enqueueObject(cmd_queue.NewReconcileCHI(cmd_queue.ReconcileUnwatch, oldChi, newChi))
				}
				return
			}
			if isFlipToward(oldChi, newChi) {
				log.V(1).M(newChi).Info("CHI flipped into this operator's shard, enqueue watch")
				c.enqueueObject(cmd_queue.NewReconcileCHI(cmd_queue.ReconcileWatch, oldChi, newChi))
				return
			}
			log.V(3).M(newChi).Info("chiInformer.UpdateFunc")
			c.enqueueObject(cmd_queue.NewReconcileCHI(cmd_queue.ReconcileUpdate, oldChi, newChi))
		},
		DeleteFunc: deleteHandler("chiInformer.DeleteFunc", func(chi *api.ClickHouseInstallation) {
			// Same guard as Add/Update: another shard's CHI is not ours to tear down
			if !ShouldEnqueue(chi) {
				return
			}
			log.V(3).M(chi).Info("chiInformer.DeleteFunc")
			c.enqueueObject(cmd_queue.NewReconcileCHI(cmd_queue.ReconcileDelete, chi, nil))
		}),
	})
}

func (c *Controller) addEventHandlersCHIT(
	chopInformerFactory chopInformers.SharedInformerFactory,
) {
	chopInformerFactory.Clickhouse().V1().ClickHouseInstallationTemplates().Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			chit := obj.(*api.ClickHouseInstallationTemplate)
			if !chop.Config().IsNamespaceWatched(chit.Namespace) {
				log.V(2).M(chit).Info("chitInformer: skip event, namespace '%s' is not watched or is in deny list", chit.Namespace)
				return
			}
			log.V(3).M(chit).Info("chitInformer.AddFunc")
			c.enqueueObject(cmd_queue.NewReconcileCHIT(cmd_queue.ReconcileAdd, nil, chit))
		},
		UpdateFunc: func(old, new interface{}) {
			oldChit := old.(*api.ClickHouseInstallationTemplate)
			newChit := new.(*api.ClickHouseInstallationTemplate)
			if !chop.Config().IsNamespaceWatched(newChit.Namespace) {
				return
			}
			log.V(3).M(newChit).Info("chitInformer.UpdateFunc")
			c.enqueueObject(cmd_queue.NewReconcileCHIT(cmd_queue.ReconcileUpdate, oldChit, newChit))
		},
		DeleteFunc: deleteHandler("chitInformer.DeleteFunc", func(chit *api.ClickHouseInstallationTemplate) {
			if !chop.Config().IsNamespaceWatched(chit.Namespace) {
				return
			}
			log.V(3).M(chit).Info("chitInformer.DeleteFunc")
			c.enqueueObject(cmd_queue.NewReconcileCHIT(cmd_queue.ReconcileDelete, chit, nil))
		}),
	})
}

func (c *Controller) addEventHandlersChopConfig(
	chopConfigInformerFactory chopInformers.SharedInformerFactory,
) {
	chopConfigInformerFactory.Clickhouse().V1().ClickHouseOperatorConfigurations().Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			chopConfig := obj.(*api.ClickHouseOperatorConfiguration)
			log.V(3).M(chopConfig).Info("chopInformer.AddFunc")
			c.enqueueObject(cmd_queue.NewReconcileChopConfig(cmd_queue.ReconcileAdd, nil, chopConfig))
		},
		UpdateFunc: func(old, new interface{}) {
			newChopConfig := new.(*api.ClickHouseOperatorConfiguration)
			oldChopConfig := old.(*api.ClickHouseOperatorConfiguration)
			log.V(3).M(newChopConfig).Info("chopInformer.UpdateFunc")
			c.enqueueObject(cmd_queue.NewReconcileChopConfig(cmd_queue.ReconcileUpdate, oldChopConfig, newChopConfig))
		},
		DeleteFunc: deleteHandler("chopInformer.DeleteFunc", func(chopConfig *api.ClickHouseOperatorConfiguration) {
			log.V(3).M(chopConfig).Info("chopInformer.DeleteFunc")
			c.enqueueObject(cmd_queue.NewReconcileChopConfig(cmd_queue.ReconcileDelete, chopConfig, nil))
		}),
	})
}

func (c *Controller) addEventHandlersService(
	kubeInformerFactory kubeInformers.SharedInformerFactory,
) {
	kubeInformerFactory.Core().V1().Services().Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			service := obj.(*core.Service)
			if !c.isTrackedObject(service.GetObjectMeta()) {
				return
			}
			log.V(3).M(service).Info("serviceInformer.AddFunc")
		},
		UpdateFunc: func(old, new interface{}) {
			oldService := old.(*core.Service)
			if !c.isTrackedObject(&oldService.ObjectMeta) {
				return
			}
			log.V(3).M(oldService).Info("serviceInformer.UpdateFunc")
		},
		DeleteFunc: deleteHandler("serviceInformer.DeleteFunc", func(service *core.Service) {
			if !c.isTrackedObject(&service.ObjectMeta) {
				return
			}
			log.V(3).M(service).Info("serviceInformer.DeleteFunc")
		}),
	})
}

func normalizeEndpoints(e *core.Endpoints) *core.Endpoints {
	if e == nil {
		e = &core.Endpoints{}
	}
	if len(e.Subsets) == 0 {
		e.Subsets = []core.EndpointSubset{
			{},
		}
	}
	if len(e.Subsets[0].Addresses) == 0 {
		e.Subsets[0].Addresses = []core.EndpointAddress{
			{},
		}
	}
	e.Subsets[0].Addresses[0].TargetRef = nil
	return e
}

func checkIP(path *messagediff.Path, iValue interface{}) bool {
	for _, pathNode := range *path {
		// .String() function adds "." in front of the pathNode
		// So it would be ".IP" for pathNode "IPs"
		s := pathNode.String()
		if s == ".IP" {
			if typed, ok := iValue.(string); ok {
				if typed != "" {
					// Have IP address assigned|modified
					return true
				}
			}
		}
	}
	return false
}

func isUpdatedEndpoints(old, new *core.Endpoints) bool {
	oldSubsets := normalizeEndpoints(old).Subsets
	newSubsets := normalizeEndpoints(new).Subsets

	log.V(2).M(new).F().Info("Check whether is updated Endpoints. %s/%s", new.Namespace, new.Name)

	diff, equal := messagediff.DeepDiff(oldSubsets[0].Addresses, newSubsets[0].Addresses)
	if equal {
		log.V(3).M(old).Info("endpointsInformer.UpdateFunc: no changes found")
		// No need to react
		return false
	}

	assigned := false
	for path, iValue := range diff.Added {
		log.V(3).M(old).Info("endpointsInformer.UpdateFunc: added %v", path)
		if address, ok := iValue.(core.EndpointAddress); ok {
			if address.IP != "" {
				assigned = true
			}
		}
	}
	for path := range diff.Removed {
		log.V(3).M(old).Info("endpointsInformer.UpdateFunc: removed %v", path)
	}
	for path, iValue := range diff.Modified {
		log.V(3).M(old).Info("endpointsInformer.UpdateFunc: modified %v", path)
		assigned = assigned || checkIP(path, iValue)
	}

	if assigned {
		log.V(1).M(old).Info("endpointsInformer.UpdateFunc: IP ASSIGNED: %s", litter.Sdump(new.Subsets))
		return true
	}

	return false
}

func isUpdatedEndpointSlice(old, new *discovery.EndpointSlice) bool {
	log.V(2).M(new).F().Info("Check whether is updated EndpointSlice. %s/%s Transition: '%s'=>'%s'", new.Namespace, new.Name, buildComparableEndpointAddresses(old), buildComparableEndpointAddresses(new))
	return buildComparableEndpointAddresses(old) != buildComparableEndpointAddresses(new)
}

func buildComparableEndpointAddresses(epSlice *discovery.EndpointSlice) string {
	return strings.Join(fetchUniqueReadyAddresses(epSlice), ",")
}

// fetchUniqueReadyAddresses returns sorted list of ready addresses
func fetchUniqueReadyAddresses(epSlice *discovery.EndpointSlice) (res []string) {
	if epSlice == nil {
		return nil
	}
	// Extract ready addresses from endpoints
	for _, ep := range epSlice.Endpoints {
		if (ep.Conditions.Ready != nil) && (*ep.Conditions.Ready == false) {
			// Skip not-ready address
			continue
		}
		res = append(res, ep.Addresses...)
	}
	// Be ready for duplicate endpoints, though
	res = util.Unique(res)
	// And unique does not preserve order
	sort.Strings(res)

	return res
}

func (c *Controller) addEventHandlersEndpoints(
	kubeInformerFactory kubeInformers.SharedInformerFactory,
) {
	kubeInformerFactory.Core().V1().Endpoints().Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			endpoints := obj.(*core.Endpoints)
			if !c.isTrackedObject(&endpoints.ObjectMeta) {
				return
			}
			log.V(3).M(endpoints).Info("endpointsInformer.AddFunc")
		},
		UpdateFunc: func(old, new interface{}) {
			oldEndpoints := old.(*core.Endpoints)
			newEndpoints := new.(*core.Endpoints)
			if !c.isTrackedObject(&oldEndpoints.ObjectMeta) {
				return
			}
			log.V(3).M(newEndpoints).Info("endpointsInformer.UpdateFunc")
			if isUpdatedEndpoints(oldEndpoints, newEndpoints) {
				c.enqueueObject(cmd_queue.NewReconcileEndpoints(cmd_queue.ReconcileUpdate, oldEndpoints, newEndpoints))
			}
		},
		DeleteFunc: deleteHandler("endpointsInformer.DeleteFunc", func(endpoints *core.Endpoints) {
			if !c.isTrackedObject(&endpoints.ObjectMeta) {
				return
			}
			log.V(3).M(endpoints).Info("endpointsInformer.DeleteFunc")
		}),
	})
}

func (c *Controller) addEventHandlersEndpointSlice(
	kubeInformerFactory kubeInformers.SharedInformerFactory,
) {
	kubeInformerFactory.Discovery().V1().EndpointSlices().Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			endpointSlice := obj.(*discovery.EndpointSlice)
			if !c.isTrackedObject(&endpointSlice.ObjectMeta) {
				return
			}
			log.V(3).M(endpointSlice).Info("endpointSliceInformer.AddFunc")
		},
		UpdateFunc: func(old, new interface{}) {
			oldEndpointSlice := old.(*discovery.EndpointSlice)
			newEndpointSlice := new.(*discovery.EndpointSlice)
			if !c.isTrackedObject(&oldEndpointSlice.ObjectMeta) {
				return
			}
			log.V(3).M(newEndpointSlice).Info("endpointSliceInformer.UpdateFunc")
			if isUpdatedEndpointSlice(oldEndpointSlice, newEndpointSlice) {
				c.enqueueObject(cmd_queue.NewReconcileEndpointSlice(cmd_queue.ReconcileUpdate, oldEndpointSlice, newEndpointSlice))
			}
		},
		DeleteFunc: deleteHandler("endpointSliceInformer.DeleteFunc", func(endpointSlice *discovery.EndpointSlice) {
			if !c.isTrackedObject(&endpointSlice.ObjectMeta) {
				return
			}
			log.V(3).M(endpointSlice).Info("endpointSliceInformer.DeleteFunc")
		}),
	})
}

func (c *Controller) addEventHandlersConfigMap(
	kubeInformerFactory kubeInformers.SharedInformerFactory,
) {
	kubeInformerFactory.Core().V1().ConfigMaps().Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			configMap := obj.(*core.ConfigMap)
			if !c.isTrackedObject(&configMap.ObjectMeta) {
				return
			}
			log.V(3).M(configMap).Info("configMapInformer.AddFunc")
		},
		UpdateFunc: func(old, new interface{}) {
			configMap := old.(*core.ConfigMap)
			if !c.isTrackedObject(&configMap.ObjectMeta) {
				return
			}
			log.V(3).M(configMap).Info("configMapInformer.UpdateFunc")
		},
		DeleteFunc: deleteHandler("configMapInformer.DeleteFunc", func(configMap *core.ConfigMap) {
			if !c.isTrackedObject(&configMap.ObjectMeta) {
				return
			}
			log.V(3).M(configMap).Info("configMapInformer.DeleteFunc")
		}),
	})
}

func (c *Controller) addEventHandlersStatefulSet(
	kubeInformerFactory kubeInformers.SharedInformerFactory,
) {
	kubeInformerFactory.Apps().V1().StatefulSets().Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			statefulSet := obj.(*apps.StatefulSet)
			if !c.isTrackedObject(&statefulSet.ObjectMeta) {
				return
			}
			log.V(3).M(statefulSet).Info("statefulSetInformer.AddFunc")
		},
		UpdateFunc: func(old, new interface{}) {
			statefulSet := old.(*apps.StatefulSet)
			if !c.isTrackedObject(&statefulSet.ObjectMeta) {
				return
			}
			log.V(3).M(statefulSet).Info("statefulSetInformer.UpdateFunc")
		},
		DeleteFunc: deleteHandler("statefulSetInformer.DeleteFunc", func(statefulSet *apps.StatefulSet) {
			if !c.isTrackedObject(&statefulSet.ObjectMeta) {
				return
			}
			log.V(3).M(statefulSet).Info("statefulSetInformer.DeleteFunc")
		}),
	})
}

func (c *Controller) addEventHandlersPod(
	kubeInformerFactory kubeInformers.SharedInformerFactory,
) {
	kubeInformerFactory.Core().V1().Pods().Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			pod := obj.(*core.Pod)
			if !c.isTrackedObject(&pod.ObjectMeta) {
				return
			}
			log.V(3).M(pod).Info("podInformer.AddFunc")
			c.enqueueObject(cmd_queue.NewReconcilePod(cmd_queue.ReconcileAdd, nil, pod))
		},
		UpdateFunc: func(old, new interface{}) {
			oldPod := old.(*core.Pod)
			newPod := new.(*core.Pod)
			if !c.isTrackedObject(&newPod.ObjectMeta) {
				return
			}
			log.V(3).M(newPod).Info("podInformer.UpdateFunc")
			c.enqueueObject(cmd_queue.NewReconcilePod(cmd_queue.ReconcileUpdate, oldPod, newPod))
		},
		DeleteFunc: deleteHandler("podInformer.DeleteFunc", func(pod *core.Pod) {
			if !c.isTrackedObject(&pod.ObjectMeta) {
				return
			}
			log.V(3).M(pod).Info("podInformer.DeleteFunc")
			c.enqueueObject(cmd_queue.NewReconcilePod(cmd_queue.ReconcileDelete, pod, nil))
		}),
	})
}

func (c *Controller) addEventHandlersSecret(
	kubeInformerFactory kubeInformers.SharedInformerFactory,
) {
	kubeInformerFactory.Core().V1().Secrets().Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		UpdateFunc: func(old, new interface{}) {
			oldSecret, ok := old.(*core.Secret)
			if !ok {
				return
			}
			newSecret, ok := new.(*core.Secret)
			if !ok || !c.isTrackedObject(&newSecret.ObjectMeta) {
				return
			}
			c.enqueueBackupSecretRotation(oldSecret, newSecret)
		},
		DeleteFunc: deleteHandler("secretInformer.DeleteFunc", func(secret *core.Secret) {
			if !c.isTrackedObject(&secret.ObjectMeta) {
				return
			}
			log.V(3).M(secret).Info("secretInformer.DeleteFunc")
			c.enqueueBackupSecretOwner(secret)
		}),
	})
}

// NewInformerFactoryForCHOPGeneratedObjects builds the kube informer factory, narrowed at the
// API server to objects the operator generated.
//
// Without the selector these caches, and the DeltaFIFO feeding them, scale with the size of the
// whole cluster rather than with the number of managed installations: GetInformerNamespace falls
// back to NamespaceAll for every watch-namespace form except a single literal name, which covers
// the shipped kube-system bundle (where an empty include means watch-all) and OLM AllNamespaces
// (which arrives as ".*" and fails the DNS-label check).
//
// Safe because these informers are an event source only - nothing takes a Lister or an Indexer off
// this factory, and reads go through the kube client directly - and because every handler already
// gates on the same label through isTrackedObject. The selector tests one of that gate's two
// conjuncts - the gate also requires the namespace to be watched - so everything it drops was
// already discarded by the handlers.
//
// One behaviour does change: an object that LOSES the label leaves the selector, and the API server
// reports that to a filtered watch as a deletion carrying the last matching version. The handler
// therefore runs, and for a Pod that means one log line and one PodDelete counter - nothing
// destructive, and no further events for that object.
//
// EndpointSlices are watched but written by kube, not by us; they match only because the
// EndpointSlice controller mirrors the Service's labels onto them.
func NewInformerFactoryForCHOPGeneratedObjects(
	kubeClient kube.Interface,
	resyncPeriod time.Duration,
) kubeInformers.SharedInformerFactory {
	selector := k8sLabels.SelectorFromSet(chiLabeler.New(nil).CHOPGeneratedSelector()).String()

	// This narrowing fails silently when it is wrong - the operator simply stops seeing objects -
	// so the effective selector goes in the boot log, where support will look for it first.
	// Unconditional, not V(1): one line at startup, and it is the first thing to check when the
	// operator appears to ignore objects that exist.
	log.F().Info("Kube informers label selector: '%s'", selector)

	return kubeInformers.NewSharedInformerFactoryWithOptions(
		kubeClient,
		resyncPeriod,
		kubeInformers.WithNamespace(chop.Config().GetInformerNamespace()),
		kubeInformers.WithTweakListOptions(func(options *meta.ListOptions) {
			options.LabelSelector = selector
		}),
	)
}

// addEventHandlers registers the handlers for every informer the operator consumes.
//
// NOTE on kubeInformerFactory: despite the name it is NOT every kube object. It is narrowed
// server-side to those carrying the operator's app label (see
// NewInformerFactoryForCHOPGeneratedObjects), so any informer taken from it delivers only
// labelled objects - one added here for a type the operator does not label returns nothing at
// all, silently. Types the operator creates are labelled; EndpointSlices are not created by us
// and match only because kube mirrors the Service's labels onto them.
func (c *Controller) addEventHandlers(
	chopConfigInformerFactory chopInformers.SharedInformerFactory,
	chopInformerFactory chopInformers.SharedInformerFactory,
	kubeInformerFactory kubeInformers.SharedInformerFactory,
) {
	c.addEventHandlersChopConfig(chopConfigInformerFactory)
	c.addEventHandlersCHI(chopInformerFactory)
	c.addEventHandlersCHIT(chopInformerFactory)
	c.addEventHandlersService(kubeInformerFactory)
	//c.addEventHandlersEndpoints(kubeInformerFactory)
	c.addEventHandlersEndpointSlice(kubeInformerFactory)
	c.addEventHandlersConfigMap(kubeInformerFactory)
	c.addEventHandlersStatefulSet(kubeInformerFactory)
	c.addEventHandlersPod(kubeInformerFactory)
	c.addEventHandlersSecret(kubeInformerFactory)
}

// isTrackedObject checks whether operator is interested in changes of this object
func (c *Controller) isTrackedObject(meta meta.Object) bool {
	return chop.Config().IsNamespaceWatched(meta.GetNamespace()) &&
		chiLabeler.New(nil).IsCHOPGeneratedObject(meta) &&
		c.isOwningCRWatched(meta)
}

// isOwningCRWatched checks watch.labelSelector against a child object's owning CHI (child
// objects stay unlabeled — labeling them would restart pods on every shard flip).
// Unresolvable owner => not tracked.
func (c *Controller) isOwningCRWatched(obj meta.Object) bool {
	if !chop.Config().HasWatchLabelSelector() {
		return true
	}
	chiName, err := chiLabeler.New(nil).GetCRNameFromObjectMeta(obj)
	if err != nil {
		log.V(2).Info("skip child object %s/%s: unable to resolve owning CHI name: %v", obj.GetNamespace(), obj.GetName(), err)
		return false
	}
	if c.chiLister == nil {
		log.V(2).Info("skip child object %s/%s: no CHI lister available to check watch.labelSelector", obj.GetNamespace(), obj.GetName())
		return false
	}
	// Until the CHI cache completes its initial sync, a miss means "not synced yet", not
	// "does not exist". Dropping edge-triggered events here (e.g. EndpointSlice IP assignment)
	// would lose them permanently — resync re-fires with old==new and produces no diff. Track
	// the object instead; every downstream write path re-checks ownership at dequeue time.
	if (c.chiListerSynced != nil) && !c.chiListerSynced() {
		return true
	}
	chi, err := c.chiLister.ClickHouseInstallations(obj.GetNamespace()).Get(chiName)
	if (err != nil) || (chi == nil) {
		log.V(2).Info("skip child object %s/%s: owning CHI '%s' not found in cache: %v", obj.GetNamespace(), obj.GetName(), chiName, err)
		return false
	}
	return chop.Config().IsLabelSelectorWatched(chi.GetLabels())
}

// Run syncs caches, starts workers
func (c *Controller) Run(ctx context.Context) {
	defer utilRuntime.HandleCrash()
	defer func() {
		for i := range c.queues {
			//c.queues[i].ShutDown()
			c.queues[i].Close()
		}
	}()

	log.V(1).Info("Starting ClickHouseInstallation controller")

	// Label controller runtime objects with proper labels
	max := 10
	for cnt := 0; cnt < max; cnt++ {
		switch err := c.ctrlLabeler.LabelMyObjectsTree(ctx); err {
		case nil:
			cnt = max
		case ctrlLabeler.ErrOperatorPodNotSpecified:
			log.V(1).F().Error("Since operator pod is not specified, will not perform labeling")
			cnt = max
		default:
			log.V(1).F().Error("ERROR label objects, will retry. Err: %v", err)
			util.WaitContextDoneOrTimeout(ctx, 5*time.Second)
		}
	}

	//
	// Start threads
	//
	workersNum := len(c.queues)
	log.V(1).F().Info("ClickHouseInstallation controller: starting workers number: %d", workersNum)
	for i := 0; i < workersNum; i++ {
		log.V(1).F().Info("ClickHouseInstallation controller: starting worker %d out of %d", i+1, workersNum)
		sys := false
		if i < api.DefaultReconcileSystemThreadsNumber {
			sys = true
		}
		worker := c.newWorker(c.queues[i], sys)
		go wait.Until(worker.run, runWorkerPeriod, ctx.Done())
	}
	defer log.V(1).F().Info("ClickHouseInstallation controller: shutting down workers")

	log.V(1).F().Info("ClickHouseInstallation controller: workers started")
	<-ctx.Done()
}

func prepareCHIAdd(command *cmd_queue.ReconcileCHI) bool {
	newjs, _ := json.Marshal(command.New)
	newchi := api.ClickHouseInstallation{
		TypeMeta: meta.TypeMeta{
			APIVersion: api.SchemeGroupVersion.String(),
			Kind:       api.ClickHouseInstallationCRDResourceKind,
		},
	}
	_ = json.Unmarshal(newjs, &newchi)
	command.New = &newchi
	logCommand(command)
	return true
}

func prepareCHIUpdate(command *cmd_queue.ReconcileCHI) bool {
	actionPlan := api.MakeActionPlan(command.Old, command.New)
	if !actionPlan.HasActionsToDo() {
		return false
	}
	oldjson, _ := json.MarshalIndent(command.Old, "", "  ")
	newjson, _ := json.MarshalIndent(command.New, "", "  ")
	log.V(2).Info("AP enqueue---------------------------------------------:\n%s\n", actionPlan)
	log.V(3).Info("old enqueue--------------------------------------------:\n%s\n", string(oldjson))
	log.V(3).Info("new enqueue--------------------------------------------:\n%s\n", string(newjson))

	oldjs, _ := json.Marshal(command.Old)
	newjs, _ := json.Marshal(command.New)
	oldchi := api.ClickHouseInstallation{}
	newchi := api.ClickHouseInstallation{
		TypeMeta: meta.TypeMeta{
			APIVersion: api.SchemeGroupVersion.String(),
			Kind:       api.ClickHouseInstallationCRDResourceKind,
		},
	}
	_ = json.Unmarshal(oldjs, &oldchi)
	_ = json.Unmarshal(newjs, &newchi)
	command.Old = &oldchi
	command.New = &newchi
	logCommand(command)
	return true
}

func logCommand(command *cmd_queue.ReconcileCHI) {
	namespace := "uns"
	name := "un"
	switch {
	case command.New != nil:
		namespace = command.New.Namespace
		name = command.New.Name
	case command.Old != nil:
		namespace = command.Old.Namespace
		name = command.Old.Name
	}
	log.V(1).Info("ENQUEUE new ReconcileCHI cmd=%s for %s/%s", command.Cmd, namespace, name)
}

// enqueueObject adds ClickHouseInstallation object to the work queue
func (c *Controller) enqueueObject(obj queue.PriorityQueueItem) {
	handle := []byte(obj.Handle().(string))
	index := 0
	enqueue := false
	switch command := obj.(type) {
	case *cmd_queue.ReconcileCHI:
		variants := len(c.queues) - api.DefaultReconcileSystemThreadsNumber
		index = api.DefaultReconcileSystemThreadsNumber + util.HashIntoIntTopped(handle, variants)
		switch command.Cmd {
		case cmd_queue.ReconcileAdd, cmd_queue.ReconcilePasswordSecret, cmd_queue.ReconcileKeeperWaitOver:
			enqueue = prepareCHIAdd(command)
		case cmd_queue.ReconcileUpdate:
			enqueue = prepareCHIUpdate(command)
		case cmd_queue.ReconcileUnwatch, cmd_queue.ReconcileWatch:
			logCommand(command)
			enqueue = true
		}
	case
		*cmd_queue.ReconcileCHIT,
		*cmd_queue.ReconcileChopConfig,
		*cmd_queue.ReconcileEndpoints,
		*cmd_queue.ReconcileEndpointSlice,
		*cmd_queue.ReconcilePod:
		variants := api.DefaultReconcileSystemThreadsNumber
		index = util.HashIntoIntTopped(handle, variants)
		enqueue = true
	}
	if enqueue {
		//c.queues[index].AddRateLimited(obj)
		c.queues[index].Insert(obj)
	}
}

func (c *Controller) enqueueWatchOperation(chi *metrics.WatchedCR, op func() error) {
	key := chi.IndexKey()
	c.watchOpsMu.Lock()
	if c.watchOps == nil {
		c.watchOps = make(map[string]*watchOperation)
	}
	if current := c.watchOps[key]; current != nil {
		current.generation++
		current.run = op
		select {
		case current.wake <- struct{}{}:
		default:
		}
		c.watchOpsMu.Unlock()
		return
	}
	state := &watchOperation{
		generation: 1,
		run:        op,
		wake:       make(chan struct{}, 1),
	}
	c.watchOps[key] = state
	c.watchOpsMu.Unlock()

	go c.runWatchOperations(key, state)
}

func (c *Controller) runWatchOperations(key string, state *watchOperation) {
	backoff := watchOperationRetryInitial
	for {
		c.watchOpsMu.Lock()
		if c.watchOps[key] != state {
			c.watchOpsMu.Unlock()
			return
		}
		generation, op := state.generation, state.run
		c.watchOpsMu.Unlock()
		select {
		case <-state.wake:
		default:
		}

		err := op()

		c.watchOpsMu.Lock()
		latest := c.watchOps[key] == state && state.generation == generation
		if err == nil && latest {
			delete(c.watchOps, key)
			c.watchOpsMu.Unlock()
			return
		}
		c.watchOpsMu.Unlock()
		if !latest {
			backoff = watchOperationRetryInitial
			continue
		}

		timer := time.NewTimer(backoff)
		select {
		case <-timer.C:
			backoff *= 2
			if backoff > watchOperationRetryMax {
				backoff = watchOperationRetryMax
			}
		case <-state.wake:
			if !timer.Stop() {
				<-timer.C
			}
			backoff = watchOperationRetryInitial
		}
	}
}

// updateWatch
func (c *Controller) updateWatch(chi *api.ClickHouseInstallation) {
	watched := metrics.NewWatchedCR(chi)
	c.enqueueWatchOperation(watched, func() error {
		return c.updateWatchSync(watched)
	})
}

// allocateWatch
func (c *Controller) allocateWatch(chi *api.ClickHouseInstallation) {
	watched := metrics.NewWatchedCR(chi)
	watched.Clusters = nil
	c.enqueueWatchOperation(watched, func() error {
		return c.updateWatchSync(watched)
	})
}

// restoreWatch transfers exporter ownership using completed topology and current labels.
func (c *Controller) restoreWatch(chi *api.ClickHouseInstallation) {
	if chi == nil || chi.IsStopped() {
		return
	}
	watched := watchedCRForHandoff(chi)
	c.enqueueWatchOperation(watched, func() error {
		return c.updateWatchSync(watched)
	})
}

func watchedCRForHandoff(chi *api.ClickHouseInstallation) *metrics.WatchedCR {
	ancestor := chi.GetAncestorT()
	if ancestor == nil {
		return &metrics.WatchedCR{
			Namespace:   chi.GetNamespace(),
			Name:        chi.GetName(),
			Labels:      chi.GetLabels(),
			Annotations: chi.GetAnnotations(),
		}
	}
	watched := metrics.NewWatchedCR(ancestor)
	watched.Labels = chi.GetLabels()
	watched.Annotations = chi.GetAnnotations()
	return watched
}

func (c *Controller) updateWatchSync(chi *metrics.WatchedCR) error {
	err := clickhouse.InformMetricsExporterAboutWatchedCHI(chi)
	if err != nil {
		log.V(1).F().Info("FAIL update watch (%s/%s): %q", chi.Namespace, chi.Name, err)
	} else {
		log.V(1).Info("OK update watch (%s/%s): %s", chi.Namespace, chi.Name, chi)
	}
	return err
}

// addHostWatch adds a single host to monitoring
func (c *Controller) addHostWatch(host *api.Host) {
	req := &clickhouse.HostRequest{
		CRNamespace: host.Runtime.Address.Namespace,
		CRName:      host.Runtime.Address.CHIName,
		ClusterName: host.Runtime.Address.ClusterName,
		ClusterTLS:  metrics.NewWatchedTLS(host.GetCluster()),
		Host: &metrics.WatchedHost{
			Name:      host.Name,
			Hostname:  host.Runtime.Address.FQDN,
			TCPPort:   host.TCPPort.Value(),
			TLSPort:   host.TLSPort.Value(),
			HTTPPort:  host.HTTPPort.Value(),
			HTTPSPort: host.HTTPSPort.Value(),
		},
	}
	go c.addHostWatchAsync(req)
}

// addHostWatchAsync
func (c *Controller) addHostWatchAsync(req *clickhouse.HostRequest) {
	if err := clickhouse.InformMetricsExporterAboutWatchedHost(req); err != nil {
		log.V(1).F().Info("FAIL add host watch (%s/%s/%s/%s): %q", req.CRNamespace, req.CRName, req.ClusterName, req.Host.Hostname, err)
	} else {
		log.V(1).Info("OK add host watch (%s/%s/%s/%s)", req.CRNamespace, req.CRName, req.ClusterName, req.Host.Hostname)
	}
}

// deleteWatch
func (c *Controller) deleteWatch(chi *api.ClickHouseInstallation) {
	watched := metrics.NewWatchedCR(chi)
	c.enqueueWatchOperation(watched, func() error {
		return c.deleteWatchSync(watched)
	})
}

func (c *Controller) deleteWatchSync(chi *metrics.WatchedCR) error {
	err := clickhouse.InformMetricsExporterToDeleteWatchedCHI(chi)
	if err != nil {
		log.V(1).F().Info("FAIL delete watch (%s/%s): %q", chi.Namespace, chi.Name, err)
	} else {
		log.V(1).Info("OK delete watch (%s/%s)", chi.Namespace, chi.Name)
	}
	return err
}

// addChopConfig
func (c *Controller) addChopConfig(chopConfig *api.ClickHouseOperatorConfiguration) error {
	if chop.Get().ConfigManager.IsConfigListed(chopConfig) {
		log.V(1).M(chopConfig).F().Info("already known config - do nothing")
	} else {
		log.V(1).M(chopConfig).F().Info("new, previously unknown config")
		c.restartOperatorOnConfigChange("ClickHouseOperatorConfiguration added")
	}

	return nil
}

// updateChopConfig
func (c *Controller) updateChopConfig(old, new *api.ClickHouseOperatorConfiguration) error {
	if old.GetObjectMeta().GetResourceVersion() == new.GetObjectMeta().GetResourceVersion() {
		log.V(2).M(old).F().Info("ResourceVersion did not change: %s", old.GetObjectMeta().GetResourceVersion())
		// No need to react
		return nil
	}

	log.V(2).M(new).F().Info("ResourceVersion change: %s to %s", old.GetObjectMeta().GetResourceVersion(), new.GetObjectMeta().GetResourceVersion())
	c.restartOperatorOnConfigChange("ClickHouseOperatorConfiguration updated")

	return nil
}

// deleteChopConfig deletes CHOPCONF
func (c *Controller) deleteChopConfig(chopConfig *api.ClickHouseOperatorConfiguration) error {
	log.V(2).M(chopConfig).F().P()
	c.restartOperatorOnConfigChange("ClickHouseOperatorConfiguration deleted")

	return nil
}

func (c *Controller) restartOperatorOnConfigChange(reason string) {
	// Delegate to the shared helper so the operator and the metrics-exporter
	// react to ClickHouseOperatorConfiguration changes identically. See
	// chop.RestartOnConfigChange and the exporter's chopconf watcher.
	chop.RestartOnConfigChange(reason)
}

type patchFinalizers struct {
	Op    string   `json:"op"`
	Path  string   `json:"path"`
	Value []string `json:"value"`
}

// patchCHIFinalizers patch ClickHouseInstallation finalizers
func (c *Controller) patchCHIFinalizers(ctx context.Context, chi *api.ClickHouseInstallation) error {
	if util.IsContextDone(ctx) {
		log.V(1).Info("Reconcile is aborted. CR patch fin: %s ", chi.GetName())
		return nil
	}

	// TODO fix this with verbosity update
	// Start Debug object
	//js, err := json.MarshalIndent(chi, "", "  ")
	//if err != nil {
	//	log.V(1).M(chi).F().Error("%q", err)
	//}
	//log.V(3).M(chi).F().Info("\n%s\n", js)
	// End Debug object

	payload, _ := json.Marshal([]patchFinalizers{{
		Op:    "replace",
		Path:  "/metadata/finalizers",
		Value: chi.GetFinalizers(),
	}})

	_new, err := c.chopClient.ClickhouseV1().ClickHouseInstallations(chi.Namespace).Patch(ctx, chi.Name, kubeTypes.JSONPatchType, payload, controller.NewPatchOptions())
	if err != nil {
		// Error update
		log.V(1).M(chi).F().Error("%q", err)
		return err
	}

	if chi.GetResourceVersion() != _new.GetResourceVersion() {
		// Updated
		log.V(2).M(chi).F().Info("ResourceVersion change: %s to %s", chi.GetResourceVersion(), _new.GetResourceVersion())
		chi.SetResourceVersion(_new.GetResourceVersion())
		return nil
	}

	// ResourceVersion not changed - no update performed?

	return nil
}

func (c *Controller) poll(ctx context.Context, chi *api.ClickHouseInstallation, f func(c *api.ClickHouseInstallation, e error) bool) {
	if util.IsContextDone(ctx) {
		log.V(1).Info("Reconcile is aborted. Polling CR: %s ", chi.GetName())
		return
	}

	namespace, name := util.NamespaceName(chi)

	for {
		cur, err := c.kube.CR().Get(ctx, namespace, name)
		if f(cur.(*api.ClickHouseInstallation), err) {
			// Continue polling
			if util.IsContextDone(ctx) {
				log.V(1).Info("Reconcile is aborted. Polling CR: %s ", chi.GetName())
				return
			}
			time.Sleep(15 * time.Second)
		} else {
			// Stop polling
			return
		}
	}
}

// installFinalizer
func (c *Controller) installFinalizer(ctx context.Context, chi *api.ClickHouseInstallation) error {
	if util.IsContextDone(ctx) {
		log.V(1).Info("Reconcile is aborted. CR install fn: %s ", chi.GetName())
		return nil
	}

	log.V(2).M(chi).S().P()
	defer log.V(2).M(chi).E().P()

	cur, err := c.chopClient.ClickhouseV1().ClickHouseInstallations(chi.Namespace).Get(ctx, chi.Name, controller.NewGetOptions())
	if err != nil {
		return err
	}
	if cur == nil {
		return fmt.Errorf("ERROR GetCR (%s/%s): NULL returned", chi.Namespace, chi.Name)
	}

	if util.InArray(FinalizerName, cur.GetFinalizers()) {
		// Already installed
		return nil
	}
	log.V(3).M(chi).F().Info("no finalizer found, need to install one")

	cur.SetFinalizers(append(cur.GetFinalizers(), FinalizerName))
	return c.patchCHIFinalizers(ctx, cur)
}

// uninstallFinalizer
func (c *Controller) uninstallFinalizer(ctx context.Context, chi *api.ClickHouseInstallation) error {
	if util.IsContextDone(ctx) {
		log.V(1).Info("Reconcile is aborted. CR uninstall fin: %s ", chi.GetName())
		return nil
	}

	log.V(2).M(chi).S().P()
	defer log.V(2).M(chi).E().P()

	cur, err := c.chopClient.ClickhouseV1().ClickHouseInstallations(chi.Namespace).Get(ctx, chi.Name, controller.NewGetOptions())
	if err != nil {
		return err
	}
	if cur == nil {
		return fmt.Errorf("ERROR GetCR (%s/%s): NULL returned", chi.Namespace, chi.Name)
	}

	cur.SetFinalizers(util.RemoveFromArray(FinalizerName, cur.GetFinalizers()))

	return c.patchCHIFinalizers(ctx, cur)
}

// ownsCR re-checks watch scope against fresh CR state (labels may flip after enqueue).
func ownsCR(cr meta.Object) bool {
	return chop.Config().IsCRWatched(cr.GetNamespace(), cr.GetLabels())
}

// isFlipAway reports whether an update moves a CR out of this operator's shard.
func isFlipAway(old, new *api.ClickHouseInstallation) bool {
	return ownsCR(old) && !ownsCR(new)
}

// isFlipToward reports whether an update moves a CR into this operator's shard.
func isFlipToward(old, new *api.ClickHouseInstallation) bool {
	return !ownsCR(old) && ownsCR(new)
}

func ShouldEnqueue(cr *api.ClickHouseInstallation) bool {
	ns := cr.GetNamespace()
	if !chop.Config().IsNamespaceWatched(ns) {
		log.V(2).M(cr).Info("skip enqueue, namespace '%s' is not watched or is in deny list", ns)
		return false
	}

	if !chop.Config().IsLabelSelectorWatched(cr.GetLabels()) {
		log.V(2).M(cr).Info("skip enqueue, CHI labels do not match watch.labelSelector '%s'", chop.Config().Watch.LabelSelector)
		operatorMetrics.CRSkippedByLabelSelector("chi", cr.GetNamespace(), cr.GetName())
		return false
	}

	return true
}
