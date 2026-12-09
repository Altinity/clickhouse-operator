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

	core "k8s.io/api/core/v1"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"

	log "github.com/altinity/clickhouse-operator/pkg/announcer"
	chi "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	a "github.com/altinity/clickhouse-operator/pkg/controller/common/announcer"
	"github.com/altinity/clickhouse-operator/pkg/util"
)

// Service type changes and ClusterIP <-> headless transitions cannot be updated in place.
// Only these changes (or a missing Service) justify deletion and recreation.
var (
	errServiceTypeChanged     = errors.New("service type changed")
	errServiceHeadlessChanged = errors.New("service headless mode changed")
)

func shouldRecreateService(err error) bool {
	return apiErrors.IsNotFound(err) || errors.Is(err, errServiceTypeChanged) || errors.Is(err, errServiceHeadlessChanged)
}

// reconcileService reconciles core.Service
func (w *worker) reconcileService(ctx context.Context, cr chi.ICustomResource, service, prevService *core.Service) error {
	w.a.V(2).M(cr).S().Info("%s", service.GetName())
	defer w.a.V(2).M(cr).E().Info("%s", service.GetName())

	// Check whether this object already exists
	curService, err := w.c.getService(ctx, service)

	if curService != nil {
		// We have the Service - try to update it
		w.a.V(1).M(cr).F().Info("Service found: %s. Will try to update", util.NamespaceNameString(service))
		err = w.updateService(ctx, cr, curService, service, prevService)
		if apiErrors.IsConflict(err) {
			// A concurrent Service update may have changed resourceVersion. Re-read the
			// live object and retry once. Do not delete it if the retry also conflicts.
			latestService, getErr := w.c.getService(ctx, service)
			switch {
			case getErr != nil:
				err = getErr
			case latestService != nil:
				err = w.updateService(ctx, cr, latestService, service, prevService)
			}
		}
	}

	// Recreate is for the situations a recreate actually fixes, see shouldRecreateService. Any other
	// error - a read that was Forbidden or spent its retry budget, an update that hit a Conflict or
	// an admission webhook that is down - says nothing about whether the Service is healthy, so
	// surface it rather than deleting the Service. Falling through would delete and create it,
	// dropping its endpoints and its address, which for a LoadBalancer is the external one.
	if (err != nil) && !shouldRecreateService(err) {
		message := "Reconcile Service: %s failed, leaving it alone. err: %v"
		if apiErrors.IsInvalid(err) {
			// Invalid may mean a bad desired spec OR an immutable field change.
			// Never delete a working Service on that ambiguous response. Explain
			// how an intentional immutable change can be applied explicitly.
			message = "Reconcile Service: %s update rejected as Invalid; preserving the existing Service. " +
				"Check the desired spec. If an immutable field must change, delete the Service manually " +
				"and trigger reconciliation after correcting the spec. err: %v"
		}
		w.a.WithEvent(cr, a.EventActionReconcile, a.EventReasonReconcileFailed).
			WithAction(cr).
			WithError(cr).
			M(cr).F().
			Error(message, util.NamespaceNameString(service), err)
		return err
	}

	if err != nil {
		// The Service is either not found or not updated. Try to recreate it
		if apiErrors.IsNotFound(err) {
			w.a.V(1).M(cr).F().Info("Service: %s not found. err: %v", util.NamespaceNameString(service), err)
		} else {
			w.a.WithEvent(cr, a.EventActionUpdate, a.EventReasonUpdateFailed).
				WithAction(cr).
				WithError(cr).
				M(cr).F().
				Error("Update Service: %s failed with error: %v", util.NamespaceNameString(service), err)
		}

		_ = w.c.deleteServiceIfExists(ctx, service.GetNamespace(), service.GetName())
		err = w.createService(ctx, cr, service)
	}

	if err == nil {
		w.a.V(1).M(cr).F().Info("Service reconcile successful: %s", util.NamespaceNameString(service))
	} else {
		w.a.WithEvent(cr, a.EventActionReconcile, a.EventReasonReconcileFailed).
			WithAction(cr).
			WithError(cr).
			M(cr).F().
			Error("FAILED to reconcile Service: %s CHI: %s ", util.NamespaceNameString(service), cr.GetName())
	}

	return err
}

// updateService
func (w *worker) updateService(
	ctx context.Context,
	cr chi.ICustomResource,
	curService *core.Service,
	targetService *core.Service,
	prevService *core.Service,
) error {
	if curService.Spec.Type != targetService.Spec.Type {
		// A Service type change must be handled by deleting and recreating it.
		return fmt.Errorf("%w: '%s'=>'%s'",
			errServiceTypeChanged, curService.Spec.Type, targetService.Spec.Type)
	}
	// ClusterIP is immutable: switching between a headless Service ("None") and a
	// normal Service (an assigned IP) needs recreation. An empty desired ClusterIP
	// for an existing normal Service is not a transition: it means reuse its IP.
	if (curService.Spec.ClusterIP == core.ClusterIPNone) != (targetService.Spec.ClusterIP == core.ClusterIPNone) {
		return fmt.Errorf("%w: ClusterIP '%s'=>'%s'",
			errServiceHeadlessChanged, curService.Spec.ClusterIP, targetService.Spec.ClusterIP)
	}

	// Updating a Service is a complicated business

	newService := targetService.DeepCopy()

	// spec.resourceVersion is required in order to update an object
	newService.ResourceVersion = curService.ResourceVersion

	if newService.Spec.ClusterIP == core.ClusterIPNone {
		// In case if new service has no ClusterIP requested, we'll keep it unassigned.
		// Otherwise we need to migrate IP address assigned earlier to new service in order to reuse it
		log.V(1).Info("switch service %s to IP-less mode. ClusterIP=None", util.NamespacedName(newService))
	} else {
		// Migrate assigned IP value - ClusterIP - to the new service
		// spec.clusterIP field is immutable, need to use already assigned value
		// From https://kubernetes.io/docs/concepts/services-networking/service/#defining-a-service
		// Kubernetes assigns this Service an IP address (sometimes called the “cluster IP”), which is used by the Service proxies
		// See also https://kubernetes.io/docs/concepts/services-networking/service/#virtual-ips-and-service-proxies
		// You can specify your own cluster IP address as part of a Service creation request. To do this, set the .spec.clusterIP
		newService.Spec.ClusterIP = curService.Spec.ClusterIP
	}

	//
	// Migrate existing ports to the new service for NodePort and LoadBalancer services
	//
	// The port on each node on which this service is exposed when type=NodePort or LoadBalancer.
	// Usually assigned by the system. If specified, it will be allocated to the service if unused
	// or else creation of the service will fail.
	// Default is to auto-allocate a port if the ServiceType of this Service requires one.
	// More info: https://kubernetes.io/docs/concepts/services-networking/service/#type-nodeport

	// !!! IMPORTANT !!!
	// No changes in service type is allowed.
	// Already exposed port details can not be changed.

	// Service type of new and cur service is the same.
	// In case it is not the same service has to be just recreated.
	// So we can check for one type only - let's check for type of new service
	typeIsNodePort := newService.Spec.Type == core.ServiceTypeNodePort
	typeIsLoadBalancer := newService.Spec.Type == core.ServiceTypeLoadBalancer
	if typeIsNodePort || typeIsLoadBalancer {
		// Migrate cur ports to new service
		for i := range newService.Spec.Ports {
			newPort := &newService.Spec.Ports[i]
			for j := range curService.Spec.Ports {
				curPort := &curService.Spec.Ports[j]
				if newPort.Port == curPort.Port {
					// Already have this port specified - reuse all internals,
					// due to limitations with auto-assigned values
					*newPort = *curPort
					w.a.M(cr).F().Info("reuse Port %d values", newPort.Port)
					break
				}
			}
		}
	}

	//
	// Migrate HealthCheckNodePort to the new service
	//
	// spec.healthCheckNodePort field is used with ExternalTrafficPolicy=Local only and is immutable within ExternalTrafficPolicy=Local
	// In case ExternalTrafficPolicy is changed it seems to be irrelevant
	// https://kubernetes.io/docs/tasks/access-application-cluster/create-external-load-balancer/#preserving-the-client-source-ip
	curExternalTrafficPolicyTypeLocal := curService.Spec.ExternalTrafficPolicy == core.ServiceExternalTrafficPolicyTypeLocal
	newExternalTrafficPolicyTypeLocal := newService.Spec.ExternalTrafficPolicy == core.ServiceExternalTrafficPolicyTypeLocal
	if curExternalTrafficPolicyTypeLocal && newExternalTrafficPolicyTypeLocal {
		newService.Spec.HealthCheckNodePort = curService.Spec.HealthCheckNodePort
	}

	//
	// Migrate LoadBalancerClass to the new service
	//
	// This field can only be set when creating or updating a Service to type 'LoadBalancer'.
	// Once set, it can not be changed. This field will be wiped when a service is updated to a non 'LoadBalancer' type.
	if curService.Spec.LoadBalancerClass != nil {
		newService.Spec.LoadBalancerClass = curService.Spec.LoadBalancerClass
	}

	//
	// Migrate labels, annotations and finalizers to the new service
	//
	newService.SetLabels(w.prepareLabels(curService, newService, ensureService(prevService)))
	newService.SetAnnotations(w.prepareAnnotations(curService, newService, ensureService(prevService)))
	newService.SetFinalizers(w.prepareFinalizers(curService, newService, ensureService(prevService)))

	//
	// And only now we are ready to actually update the service with the new version of the service
	//

	err := w.c.updateService(ctx, newService)
	if err == nil {
		w.a.V(1).
			WithEvent(cr, a.EventActionUpdate, a.EventReasonUpdateCompleted).
			WithAction(cr).
			M(cr).F().
			Info("Update Service success: %s", util.NamespaceNameString(newService))
	} else {
		w.a.M(cr).F().Error("Update Service fail: %s failed with error: %v", util.NamespaceNameString(newService), err)
	}

	return err
}

func ensureService(svc *core.Service) *core.Service {
	if svc == nil {
		return &core.Service{}
	}
	return svc
}

func (w *worker) prepareLabels(curService, newService, oldService *core.Service) map[string]string {
	return util.MapMigrate(curService.GetLabels(), newService.GetLabels(), oldService.GetLabels())
}

func (w *worker) prepareAnnotations(curService, newService, oldService *core.Service) map[string]string {
	return util.MapMigrate(curService.GetAnnotations(), newService.GetAnnotations(), oldService.GetAnnotations())
}

func (w *worker) prepareFinalizers(curService, newService, oldService *core.Service) []string {
	return util.MergeStringArrays(newService.GetFinalizers(), curService.GetFinalizers())
}

// createService
func (w *worker) createService(ctx context.Context, cr chi.ICustomResource, service *core.Service) error {
	err := w.c.createService(ctx, service)
	if err == nil {
		w.a.V(1).
			WithEvent(cr, a.EventActionCreate, a.EventReasonCreateCompleted).
			WithAction(cr).
			M(cr).F().
			Info("OK Create Service: %s", util.NamespaceNameString(service))
	} else {
		w.a.WithEvent(cr, a.EventActionCreate, a.EventReasonCreateFailed).
			WithAction(cr).
			WithError(cr).
			M(cr).F().
			Error("FAILED Create Service: %s err: %v", util.NamespaceNameString(service), err)
	}

	return err
}
