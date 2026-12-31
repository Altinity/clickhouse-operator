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

package app

import (
	"context"
	"time"

	log "github.com/altinity/clickhouse-operator/pkg/announcer"
	"github.com/altinity/clickhouse-operator/pkg/chop"
	chopinformers "github.com/altinity/clickhouse-operator/pkg/client/informers/externalversions"
	"github.com/altinity/clickhouse-operator/pkg/controller/chi"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/metadata/metadatainformer"
	"k8s.io/client-go/tools/cache"
)

// Prometheus exporter defaults
const (
	defaultInformerFactoryResyncPeriod      = 60 * time.Second
	defaultInformerFactoryResyncDebugPeriod = 60 * time.Second
)

// CLI parameter variables
var (
	// Setting to 0 disables resync
	// Informer fires Update() func to periodically verify current state
	kubeInformerFactoryResyncPeriod = defaultInformerFactoryResyncPeriod
	chopInformerFactoryResyncPeriod = defaultInformerFactoryResyncPeriod
)

func init() {
}

var chiController *chi.Controller

// newPasswordSecretMetadataInformerFactory watches names and resource versions,
// not Secret data. No periodic resync is needed for rotation events.
func newPasswordSecretMetadataInformerFactory(client metadata.Interface, namespace string) (metadatainformer.SharedInformerFactory, cache.SharedIndexInformer) {
	factory := metadatainformer.NewFilteredSharedInformerFactory(client, 0, namespace, nil)
	informer := factory.ForResource(schema.GroupVersionResource{Version: "v1", Resource: "secrets"}).Informer()
	return factory, informer
}

// initClickHouse is an entry point of the application
func initClickHouse(ctx context.Context) {
	log.S().P()
	defer log.E().P()

	if debugRequest {
		kubeInformerFactoryResyncPeriod = defaultInformerFactoryResyncDebugPeriod
		chopInformerFactoryResyncPeriod = defaultInformerFactoryResyncDebugPeriod
	}

	// Initialize k8s API clients
	kubeClient, extClient, chopClient, dynamicClient, metadataClient := chop.GetClientset(kubeConfigFile, masterURL, chopConfigFile)

	// Create operator instance. The chopconf load inside chop.New gates on
	// clickhouse.security.kubernetes.allowInsecure BEFORE the first network call,
	// so an insecure kubeconfig forbidden by chopconf will Fatal here rather than
	// after the first List has already crossed the wire.
	chop.New(kubeClient, chopClient, chopConfigFile)
	log.V(1).F().Info("Config parsed:")
	log.Info("\n" + chop.Config().String(true))
	chop.WarnIfK8sClientQPSTooLow(kubeClient, chop.Config())
	chop.WarnIfLocalhostHostAliasDisabled(chop.Config())

	// Validate the runtime FIPS posture against chopconf security.policy.
	// Fatals when chopconf requires FIPS but the binary/runtime can't deliver.
	fipsGate()

	// Provision the operator↔exporter IPC token. No-op in Plain mode (default).
	// In Secure mode this writes a fresh random token to the shared-volume path
	// before the metrics-exporter sidecar polls for it.
	if err := chop.ProvisionIPCToken(); err != nil {
		log.F().Fatal("IPC token provisioning failed: %s", err.Error())
	}
	if chop.Config().RestartOnOperatorConfigurationChange() {
		log.Info("Auto-restart on ClickHouseOperatorConfiguration change is enabled")
	} else {
		log.Info("Auto-restart on ClickHouseOperatorConfiguration change is disabled")
	}

	// Log namespace deny list configuration
	if chop.Config().Watch.Namespaces.Exclude.Len() > 0 {
		log.Info("Namespace deny list configured: %v - these namespaces will NOT be reconciled", chop.Config().Watch.Namespaces.Exclude.Value())
	} else {
		log.V(1).Info("No namespace deny list configured - all watched namespaces will be reconciled")
	}

	// Create Informers.
	// The watched namespaces get informers of their own - one set per namespace when they are listed by name, so that
	// access to these namespaces is enough, or one cluster-wide set otherwise. See GetInformerNamespaces.
	informerNamespaces := chop.Config().GetInformerNamespaces()
	log.Info("Informer namespaces: %q", informerNamespaces)
	if len(informerNamespaces) == 0 {
		log.Warning("All watched namespaces are excluded - no ClickHouseInstallation will be reconciled")
	}
	var scopes []chi.InformerScope
	for _, namespace := range informerNamespaces {
		scopes = append(scopes, chi.InformerScope{
			Namespace: namespace,
			CHOP: chopinformers.NewSharedInformerFactoryWithOptions(
				chopClient,
				chopInformerFactoryResyncPeriod,
				chopinformers.WithNamespace(namespace),
			),
			Kube: chi.NewInformerFactoryForCHOPGeneratedObjects(kubeClient, kubeInformerFactoryResyncPeriod, namespace),
		})
	}
	chopConfigInformerFactory := chopinformers.NewSharedInformerFactoryWithOptions(
		chopClient,
		chopInformerFactoryResyncPeriod,
		chopinformers.WithNamespace(chop.Config().Runtime.Namespace),
	)

	// Create Controller
	chiController = chi.NewController(
		chopClient,
		extClient,
		kubeClient,
		dynamicClient,
		chopConfigInformerFactory,
		scopes,
	)

	// Source password Secrets do not carry the operator app label. Watch their
	// metadata without caching Secret data; values are fetched only when rendering.
	var secretMetadataFactories []metadatainformer.SharedInformerFactory
	for _, scope := range scopes {
		secretMetadataFactory, secretMetadataInformer := newPasswordSecretMetadataInformerFactory(metadataClient, scope.Namespace)
		chiController.WatchPasswordSecrets(scope.Namespace, scope.CHOP, secretMetadataInformer)
		secretMetadataFactories = append(secretMetadataFactories, secretMetadataFactory)
	}

	// Start CHK watcher (if enabled by config)
	chiController.StartCHKWatcher(ctx)

	// Keep the configuration files of the clickhouse-backup sidecars in step with their storage Secrets
	chiController.StartBackupConfigSync(ctx)

	// Start Informers
	for _, scope := range scopes {
		scope.Kube.Start(ctx.Done())
		scope.CHOP.Start(ctx.Done())
	}
	chopConfigInformerFactory.Start(ctx.Done())
	for _, secretMetadataFactory := range secretMetadataFactories {
		secretMetadataFactory.Start(ctx.Done())
	}
}

// runClickHouse is an entry point of the application
func runClickHouse(ctx context.Context) {
	log.S().P()
	defer log.E().P()

	// Start main CHI controller
	log.V(1).F().Info("Starting CHI controller")
	chiController.Run(ctx)
}
