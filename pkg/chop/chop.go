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

package chop

import (
	"flag"
	"fmt"
	"os"

	"context"

	kube "k8s.io/client-go/kubernetes"

	log "github.com/altinity/clickhouse-operator/pkg/announcer"
	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/apis/deployment"
	chopconfig "github.com/altinity/clickhouse-operator/pkg/chop/config"
	"github.com/altinity/clickhouse-operator/pkg/client/clientset/versioned"
	"github.com/altinity/clickhouse-operator/pkg/controller"
)

// CHOp defines ClickHouse Operator
type CHOp struct {
	// Version specifies version of the operator
	Version string
	// Commit specifies git commit of the operator
	Commit string
	// Date specified date when operator was built
	Date string
	// ConfigManager specifies configuration manager in charge of operator's configuration
	ConfigManager *chopconfig.ConfigManager
}

// newCHOp creates new CHOp
func newCHOp(
	version string,
	commit string,
	date string,
	kubeClient *kube.Clientset,
	chopClient *versioned.Clientset,
	initConfigFilePath string,
) *CHOp {
	return &CHOp{
		Version: version,
		Commit:  commit,
		Date:    date,
		ConfigManager: chopconfig.NewManager(
			crConfigListerFrom(chopClient),
			secretGetterFrom(kubeClient),
			lastKubeConfigInsecure,
			initConfigFilePath,
		),
	}
}

// crConfigListerFrom adapts the operator's custom-resource clientset to
// the config package's CRConfigLister seam — the only place the CR
// listing touches the k8s wire.
func crConfigListerFrom(chopClient *versioned.Clientset) chopconfig.CRConfigLister {
	if chopClient == nil {
		return nil
	}
	return func(namespace string) ([]*api.OperatorConfig, map[string]string, error) {
		list, err := chopClient.ClickhouseV1().ClickHouseOperatorConfigurations(namespace).List(context.TODO(), controller.NewListOptions())
		if err != nil {
			return nil, nil, err
		}
		configs := make([]*api.OperatorConfig, 0, len(list.Items))
		versions := make(map[string]string, len(list.Items))
		for i := range list.Items {
			cr := &list.Items[i]
			cr.Spec.Runtime.ConfigCRName = cr.Name
			configs = append(configs, &cr.Spec)
			versions[cr.Namespace+"/"+cr.Name] = cr.ResourceVersion
		}
		return configs, versions, nil
	}
}

// secretGetterFrom adapts the operator's kube clientset to the config
// package's secretDataGetter seam.
func secretGetterFrom(kubeClient *kube.Clientset) func(namespace, name string) (map[string][]byte, error) {
	if kubeClient == nil {
		return nil
	}
	return func(namespace, name string) (map[string][]byte, error) {
		secret, err := kubeClient.CoreV1().Secrets(namespace).Get(context.TODO(), name, controller.NewGetOptions())
		if err != nil {
			return nil, err
		}
		return secret.Data, nil
	}
}

// Init initializes CHOp
func (c *CHOp) Init() error {
	if c == nil {
		return fmt.Errorf("chop not created")
	}
	return c.ConfigManager.Init()
}

// Config returns operator config
func (c *CHOp) Config() *api.OperatorConfig {
	if c == nil {
		return nil
	}
	return c.ConfigManager.Config()
}

// GetRuntimeParam returns operator runtime parameter by name
func (c *CHOp) GetRuntimeParam(name string) (string, bool) {
	if c == nil {
		return "", false
	}
	return c.ConfigManager.GetRuntimeParam(name)
}

// SetupLog sets up logging options.
// Each option is taken from the logger section of the config file, overridden by its CHOP_LOGGER_* env var when set.
func (c *CHOp) SetupLog() {
	logger := c.Config().Logger
	options := []struct {
		flag   string
		value  string
		envVar string
	}{
		{"logtostderr", logger.LogToStderr, deployment.CHOP_LOGGER_LOGTOSTDERR},
		{"alsologtostderr", logger.AlsoLogToStderr, deployment.CHOP_LOGGER_ALSOLOGTOSTDERR},
		{"stderrthreshold", logger.StderrThreshold, deployment.CHOP_LOGGER_STDERRTHRESHOLD},
		{"v", logger.V, deployment.CHOP_LOGGER_V},
		{"vmodule", logger.VModule, deployment.CHOP_LOGGER_VMODULE},
		{"log_backtrace_at", logger.LogBacktraceAt, deployment.CHOP_LOGGER_LOG_BACKTRACE_AT},
	}

	updated := false
	for _, option := range options {
		value := option.value
		if env := os.Getenv(option.envVar); env != "" {
			value = env
		}
		if value == "" {
			continue
		}
		c.logUpdate(option.flag, value)
		updated = true
		_ = flag.Set(option.flag, value)
	}

	if updated {
		log.V(1).Info("Additional log options applied")
	}
}

// logUpdate
func (c *CHOp) logUpdate(name, value string) {
	log.V(1).Info("Log option '%s' change value from '%s' to '%s'", name, flag.Lookup(name).Value, value)
}

// WarnIfLocalhostHostAliasDisabled warns when pod.localhostHostAlias is off, so the operator no longer
// adds "127.0.0.1 <host service name>" to the hostAliases of ClickHouse and Keeper pods, or when its value
// or the value of pod.localhostHostAliasIPv6 is not recognized. Returns whether it warned.
func WarnIfLocalhostHostAliasDisabled(config *api.OperatorConfig) bool {
	if config.IsLocalhostHostAliasValueUnrecognized() {
		log.Warning("pod.localhostHostAlias has unrecognized value %q, the operator keeps adding the "+
			"\"127.0.0.1 <host service name>\" hostAlias. Use \"no\" to turn it off", config.Pod.LocalhostHostAlias)
		return true
	}
	if config.IsLocalhostHostAliasIPv6ValueUnrecognized() {
		log.Warning("pod.localhostHostAliasIPv6 has unrecognized value %q, the operator adds no "+
			"\"::1 <host service name>\" hostAlias. Use \"yes\" to turn it on", config.Pod.LocalhostHostAliasIPv6)
		return true
	}
	if config.IsLocalhostHostAliasEnabled() {
		return false
	}
	log.Warning("pod.localhostHostAlias is off: pods get no \"127.0.0.1 <host service name>\" hostAlias. " +
		"ClickHouse then finds its own replica in remote_servers through DNS when it loads remote_servers. " +
		"If the name does not resolve to the pod address at that moment, the replica counts as remote until remote_servers " +
		"is reloaded: prefer_localhost_replica stops working, parallel replicas queries fail with INCONSISTENT_CLUSTER_DEFINITION. " +
		"SYSTEM DROP DNS CACHE reloads remote_servers. Keeper does not need the alias. " +
		"Changing this setting restarts every ClickHouse and Keeper pod. See docs/operator_configuration.md#pod")
	return true
}
