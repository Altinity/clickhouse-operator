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
	"errors"
	"fmt"
	"os"
	"os/user"
	"path/filepath"
	"sort"

	"github.com/kubernetes-sigs/yaml"

	log "github.com/altinity/clickhouse-operator/pkg/announcer"
	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/apis/deployment"
)

// CRConfigLister reads every ClickHouseOperatorConfiguration in a
// namespace, answering the config specs (location info filled) and
// each CR's ResourceVersion by "namespace/name" (IsConfigListed
// compares it to detect a changed config). The kube clientset wiring
// behind this seam lives in the operator binary's path (pkg/chop wires
// it from its chopclientset) — this package stays free of k8s client
// imports so library consumers of the config machinery do not inherit
// the client-go surface.
type CRConfigLister func(namespace string) ([]*api.OperatorConfig, map[string]string, error)

// ErrInsecureKubeconfigRejected is returned by ConfigManager.Init when the loaded
// kubeconfig has TLSClientConfig.Insecure=true but the file-based chopconf has
// security.kubernetes.tls.verify=Strict. Sentinel so callers/tests
// can errors.Is against it.
var ErrInsecureKubeconfigRejected = errors.New("kubeconfig declares TLSClientConfig.Insecure=true but security.kubernetes.tls.verify=Strict — refusing to start")

// ConfigManager specifies configuration manager in charge of operator's configuration
type ConfigManager struct {
	// listCRConfigs reads operator-configuration Custom Resources
	// through the caller's seam (nil = no CR-based configs, the
	// library-consumer and pre-client shapes).
	listCRConfigs CRConfigLister

	// getSecret reads Kubernetes Secret data through the caller's
	// seam (nil = secret references log a warning and stay
	// unresolved; the secretDataGetter seam shape).
	getSecret secretDataGetter

	// kubeConfigInsecure records whether the caller's kubeconfig
	// declared TLSClientConfig.Insecure=true — the caller (pkg/chop's
	// client machinery) sets it at load time; the strict-TLS startup
	// gate below reads it before any CR-based wire call.
	kubeConfigInsecure bool

	// crVersions maps "namespace/name" of a listed operator-config
	// CR to its ResourceVersion — the raw CR metadata the lister
	// seam cannot carry through the spec-only OperatorConfig, but
	// IsConfigListed compares it to detect a changed config.
	crVersions map[string]string

	// initConfigFilePath is a path to the configuration file, which will be used as initial/seed
	// to build final config, which will be used/consumed by users
	initConfigFilePath string

	// fileConfig is a prepared file-based config
	fileConfig *api.OperatorConfig

	// crConfigs is a slice of prepared Custom Resource based configs
	crConfigs []*api.OperatorConfig

	// config is the final config, built as merge of all available configs.
	// This config is ready to use/be consumed by users
	config *api.OperatorConfig

	// runtimeParams is set/map of runtime params, influencing configuration
	runtimeParams map[string]string
}

// newConfigManager creates new ConfigManager
// NewManager creates the kube-free ConfigManager. The seams are the
// caller's wire adapters (the operator binary passes its clientsets
// through pkg/chop's adapters); nil seams load file/env-only config —
// the library-consumer shape. kubeConfigInsecure records the caller's
// kubeconfig TLSClientConfig.Insecure for the strict-TLS startup gate.
func NewManager(
	listCRConfigs CRConfigLister,
	getSecret secretDataGetter,
	kubeConfigInsecure bool,
	initConfigFilePath string,
) *ConfigManager {
	return &ConfigManager{
		listCRConfigs:      listCRConfigs,
		getSecret:          getSecret,
		kubeConfigInsecure: kubeConfigInsecure,
		initConfigFilePath: initConfigFilePath,
	}
}

// Init reads config from all sources
func (cm *ConfigManager) Init() error {
	var err error

	// Get ENV vars
	cm.runtimeParams = cm.getEnvVarParams()
	cm.logEnvVarParams()

	// Get initial config from the file
	cm.fileConfig, err = cm.GetFileBasedConfig(cm.initConfigFilePath)
	if err != nil {
		return err
	}
	log.V(1).Info("File-based CHOP config:")
	log.V(1).Info("\n" + cm.fileConfig.String(true))

	// Refuse a FIPS switch that is not a boolean before the first network call.
	// The file-based checks below would read it as off, and the FIPS gate of
	// the binary, which refuses it as well, runs only after them.
	if err = cm.fileConfig.Security.GetFIPS().Validate(); err != nil {
		return err
	}

	// Refuse an insecure kubeconfig before issuing the first network call.
	// Evaluated against the FILE-based config only — moving this check after the
	// CR-based merge (which requires a List over the kube wire) would defeat the
	// purpose, since the ServiceAccount bearer token would already have crossed
	// the unverified channel once. Users who place security.kubernetes.tls.verify=Strict
	// (or security.policy=Enforced, which one-way coerces verify to Strict) in a
	// CR-based ChOpConfig accept that the file-based config still wins for the
	// startup gate.
	if cm.kubeConfigInsecure && cm.fileConfig.RequiresStrictK8sTLS() {
		return ErrInsecureKubeconfigRejected
	}

	// Get configs from all config Custom Resources that are located in the namespace where Operator is running
	if namespace, ok := cm.GetRuntimeParam(deployment.OPERATOR_POD_NAMESPACE); ok {
		cm.getAllCRBasedConfigs(namespace)
		cm.logAllCRBasedConfigs()
	}

	// Prepare one unified config from all available config pieces
	cm.buildUnifiedConfig()

	cm.fetchSecretCredentials()
	cm.fetchSecurityRootCA()
	cm.fetchAccessRootCA()

	// From now on we have one unified CHOP config
	log.V(1).Info("Unified CHOP config - with secret data fetched (but not post-processed yet):")
	log.V(1).Info("\n" + cm.config.String(true))

	// Finalize config by post-processing
	cm.Postprocess()

	// OperatorConfig is ready
	log.V(1).Info("Final CHOP config:")
	log.V(1).Info("\n" + cm.config.String(true))

	return nil
}

// Config is an access wrapper
func (cm *ConfigManager) Config() *api.OperatorConfig {
	return cm.config
}

// getAllCRBasedConfigs reads all ClickHouseOperatorConfiguration objects in specified namespace
func (cm *ConfigManager) getAllCRBasedConfigs(namespace string) {
	// The caller wires the CR listing seam (the operator binary's kube
	// path); a nil seam means no CR-based configs are available — the
	// library-consumer shape.
	if cm.listCRConfigs == nil {
		return
	}

	log.V(1).F().Info("Looking for ClickHouseOperatorConfigurations in namespace '%s'.", namespace)

	crConfigs, versions, err := cm.listCRConfigs(namespace)
	if err != nil {
		log.V(1).F().Error("Error read ClickHouseOperatorConfigurations in namespace '%s'. Err: %v", namespace, err)
		return
	}
	cm.crVersions = versions

	// Save location info into OperatorConfig itself
	for _, crConfig := range crConfigs {
		crConfig.Runtime.ConfigCRNamespace = namespace

		cm.crConfigs = append(cm.crConfigs, crConfig)

		log.V(1).F().Info("Append ClickHouseOperatorConfigurations '%s/%s'.", namespace, crConfig.Runtime.ConfigCRName)
	}
}

// logAllCRBasedConfigs writes all ClickHouseOperatorConfiguration objects into log
func (cm *ConfigManager) logAllCRBasedConfigs() {
	for _, chOperatorConfiguration := range cm.crConfigs {
		log.V(1).Info("CR-based chop config: %s/%s :", chOperatorConfiguration.Runtime.ConfigCRNamespace, chOperatorConfiguration.Runtime.ConfigCRName)
		log.V(1).Info("\n" + chOperatorConfiguration.String(true))
	}
}

// buildUnifiedConfig prepares one config from all accumulated parts
func (cm *ConfigManager) buildUnifiedConfig() {
	// Start with file config as a base
	cm.config = cm.fileConfig
	cm.fileConfig = nil

	// Merge all the rest CR-based configs into base config
	for _, chOperatorConfiguration := range cm.crConfigs {
		_ = cm.config.MergeFrom(chOperatorConfiguration)
		cm.config.Runtime.ConfigCRSources = append(cm.config.Runtime.ConfigCRSources, api.ConfigCRSource{
			Namespace: chOperatorConfiguration.Runtime.ConfigCRNamespace,
			Name:      chOperatorConfiguration.Runtime.ConfigCRName,
		})
	}
}

// IsConfigListed checks whether specified ClickHouseOperatorConfiguration is listed in list of ClickHouseOperatorConfiguration(s)
func (cm *ConfigManager) IsConfigListed(config *api.ClickHouseOperatorConfiguration) bool {
	version, ok := cm.crVersions[config.Namespace+"/"+config.Name]
	return ok && version == config.ResourceVersion
}

const (
	fileIsOptional  = true
	fileIsMandatory = false
)

// getFileBasedConfig creates one OperatorConfig object based on the first available configuration file
func (cm *ConfigManager) GetFileBasedConfig(configFilePath string) (*api.OperatorConfig, error) {
	// Check config files availability in the following order:
	// 1. Explicitly specified config file as CLI option
	// 2. Explicitly specified config file as ENV var
	// 3. Well-known config file in home dir
	// 4. Well-known config file in /etc
	// In case no file found fallback to the default config

	// 1. Check config file as explicitly specified CLI option
	if len(configFilePath) > 0 {
		// Config file is explicitly specified as a CLI flag, has to have this file.
		// Absence of the file is an error.
		conf, err := cm.buildConfigFromFile(configFilePath, fileIsMandatory)
		if err != nil {
			return nil, err
		}
		if conf != nil {
			return conf, nil
		}
		// Since this file is a mandatory one - has to fail
		return nil, fmt.Errorf("welcome Schrodinger: no conf, no err")
	}

	// 2. Check config file as explicitly specified ENV var
	configFilePath = os.Getenv(deployment.CHOP_CONFIG)
	if len(configFilePath) > 0 {
		// Config file is explicitly specified as an ENV var, has to have this file.
		// Absence of the file is an error.
		conf, err := cm.buildConfigFromFile(configFilePath, fileIsMandatory)
		if err != nil {
			return nil, err
		}
		if conf != nil {
			return conf, nil
		}
		// Since this file is a mandatory one - has to fail
		return nil, fmt.Errorf("welcome Schrodinger: no conf, no err")
	}

	// 3. Check config file as well-known config file in home dir
	// Try to find ~/.clickhouse-operator/config.yaml
	if usr, err := user.Current(); err == nil {
		// OS user found. Parse ~/.clickhouse-operator/config.yaml file
		// File is optional, absence of the file is not an error.
		configFilePath = filepath.Join(usr.HomeDir, ".clickhouse-operator", "config.yaml")
		conf, err := cm.buildConfigFromFile(configFilePath, fileIsOptional)
		if err != nil {
			return nil, err
		}
		if conf != nil {
			return conf, nil
		}
		// Since this file is an optional one - no return, continue to the next option
	}

	// 3. Check config file as well-known config file in /etc
	// Try to find /etc/clickhouse-operator/config.yaml
	{
		configFilePath = "/etc/clickhouse-operator/config.yaml"
		// File is optional, absence of the file is not an error
		conf, err := cm.buildConfigFromFile(configFilePath, fileIsOptional)
		if err != nil {
			return nil, err
		}
		if conf != nil {
			return conf, nil
		}
		// Since this file is an optional one - no return, continue to the next option
	}

	// No any config file found, fallback to default configuration
	return cm.buildDefaultConfig()
}

// buildConfigFromFile returns OperatorConfig struct built out of specified file path
func (cm *ConfigManager) buildConfigFromFile(configFilePath string, optional bool) (*api.OperatorConfig, error) {
	if _, err := os.Stat(configFilePath); errors.Is(err, os.ErrNotExist) && optional {
		// File does not exist, but it is optional. so there is not error per se
		return nil, nil
	}

	// Read config file content
	yamlText, err := os.ReadFile(filepath.Clean(configFilePath))
	if err != nil {
		return nil, err
	}

	// Parse config file content into OperatorConfig struct
	config := new(api.OperatorConfig)
	err = yaml.Unmarshal(yamlText, config)
	if err != nil {
		return nil, err
	}

	// Fill OperatorConfig's paths
	config.Runtime.ConfigFilePath, _ = filepath.Abs(configFilePath)
	config.Runtime.ConfigFolderPath = filepath.Dir(config.Runtime.ConfigFilePath)

	return config, nil

}

// buildDefaultConfig returns default OperatorConfig
func (cm *ConfigManager) buildDefaultConfig() (*api.OperatorConfig, error) {
	config := api.OperatorConfig{}

	return &config, nil
}

// listSupportedEnvVarNames return list of ENV vars that the operator supports
func (cm *ConfigManager) listSupportedEnvVarNames() []string {
	// This list of ENV VARS is specified in operator .yaml manifest, section "kind: Deployment"
	return []string{
		deployment.OPERATOR_POD_NODE_NAME,
		deployment.OPERATOR_POD_NAME,
		deployment.OPERATOR_POD_NAMESPACE,
		deployment.OPERATOR_POD_IP,
		deployment.OPERATOR_POD_SERVICE_ACCOUNT,

		deployment.OPERATOR_CONTAINER_CPU_REQUEST,
		deployment.OPERATOR_CONTAINER_CPU_LIMIT,
		deployment.OPERATOR_CONTAINER_MEM_REQUEST,
		deployment.OPERATOR_CONTAINER_MEM_LIMIT,

		deployment.WATCH_NAMESPACE,
		deployment.WATCH_NAMESPACES,
		deployment.WATCH_NAMESPACES_EXCLUDE,
	}
}

// getEnvVarParams returns base set of runtime parameters filled by ENV vars
func (cm *ConfigManager) getEnvVarParams() map[string]string {
	params := make(map[string]string)
	// Extract parameters from ENV VARS
	for _, varName := range cm.listSupportedEnvVarNames() {
		params[varName] = os.Getenv(varName)
	}

	return params
}

// logEnvVarParams writes runtime parameters into log
func (cm *ConfigManager) logEnvVarParams() {
	// Log params according to sorted names
	// So we need to
	// 1. Extract and sort names aka keys
	// 2. Walk over keys and log params

	// Sort names aka keys
	var keys []string
	for k := range cm.runtimeParams {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	// Walk over sorted names aka keys
	log.V(1).Info("Parameters num: %d", len(cm.runtimeParams))
	for _, k := range keys {
		log.V(1).Info("%s=%s", k, cm.runtimeParams[k])
	}
}

// HasRuntimeParam checks whether specified runtime param exists
func (cm *ConfigManager) HasRuntimeParam(name string) bool {
	_map := cm.getEnvVarParams()
	_, ok := _map[name]
	return ok
}

// GetRuntimeParam gets specified runtime param
func (cm *ConfigManager) GetRuntimeParam(name string) (string, bool) {
	_map := cm.getEnvVarParams()
	value, ok := _map[name]
	return value, ok
}

// fetchSecretCredentials
func (cm *ConfigManager) fetchSecretCredentials() {
	// Secret name where to look for ClickHouse access credentials
	name := cm.config.ClickHouse.Access.Secret.Name

	// Do we need to fetch credentials from the secret?
	if name == "" {
		// No secret name specified, no need to read it
		return
	}

	// We have secret name specified, let's move on and read credentials

	// Figure out namespace where to look for the secret
	namespace := cm.config.ClickHouse.Access.Secret.Namespace
	if namespace == "" {
		// No namespace explicitly specified, let's look into namespace where pod is running
		if cm.HasRuntimeParam(deployment.OPERATOR_POD_NAMESPACE) {
			namespace, _ = cm.GetRuntimeParam(deployment.OPERATOR_POD_NAMESPACE)
		}
	}

	log.V(1).Info("Going to search for username/password in the secret '%s/%s'", namespace, name)

	// Sanity check
	if namespace == "" {
		// We've already checked that name is not empty
		cm.config.ClickHouse.Access.Secret.Runtime.Error = fmt.Sprintf("Still empty namespace for secret '%s'", name)
		return
	}

	if cm.getSecret == nil {
		cm.config.ClickHouse.Access.Secret.Runtime.Error = fmt.Sprintf("No secret-reading capability wired for secret '%s'", name)
		return
	}
	secret, err := cm.getSecret(namespace, name)
	if err != nil {
		cm.config.ClickHouse.Access.Secret.Runtime.Error = err.Error()
		log.V(1).Warning("Unable to fetch secret: '%s/%s'", namespace, name)
		return
	}

	cm.config.ClickHouse.Access.Secret.Runtime.Fetched = true
	log.V(1).Info("Secret fetched: '%s/%s'", namespace, name)

	// Find username and password from credentials
	for key, value := range secret {
		switch key {
		case "username":
			cm.config.ClickHouse.Access.Secret.Runtime.Username = string(value)
			log.V(1).Info("Username read from the secret: '%s/%s'", namespace, name)
		case "password":
			cm.config.ClickHouse.Access.Secret.Runtime.Password = string(value)
			log.V(1).Info("Password read from the secret: '%s/%s'", namespace, name)
		}
	}
}

// secretDataGetter returns the data map of a Secret in the given namespace.
// Extracted as a function-type seam so fetchSecurityRootCAResolve is unit-testable
// without faking the whole kubernetes.Clientset.
type secretDataGetter func(namespace, name string) (map[string][]byte, error)

// fetchSecurityRootCA resolves a chopconf-level security.clickhouse.tls.rootCASecretRef
// to an inline RootCA string at config-load time, BEFORE the value flows into CHIs
// via the 3-level MergeFrom inheritance. The Secret is looked up in the operator's
// pod namespace because chopconf-level references are operator-scoped.
//
// Cluster- and CHI-level rootCASecretRefs are resolved separately in the CHI
// normalizer (resolveTLSRootCASecretRef) against the CHI's own namespace; this
// chopconf-level resolution must happen here because the normalizer cannot
// know which namespace originally owned the reference after merge.
//
// On ANY failure (Secret missing, key missing, API error, conflict), the ref
// is CLEARED so the CHI normalizer does not later try to resolve it against
// every CHI's namespace and abort every CHI forever. The failure is logged at
// Warning so operators see it in default-verbosity logs; the user fixes the
// Secret and restarts the operator.
func (cm *ConfigManager) fetchSecurityRootCA() {
	ns, _ := cm.GetRuntimeParam(deployment.OPERATOR_POD_NAMESPACE)
	fetchSecurityRootCAResolve(cm.config.Security.GetClickHouse().GetTLS(), ns, cm.getSecret)
}

// fetchAccessRootCA resolves clickhouse.access.rootCASecretRef into the inline
// clickhouse.access.rootCA via the shared resolver (see resolveRootCAFromSecret).
// Unlike the security path it does not clear the ref afterwards: Access.RootCASecretRef
// is read only here and never flows into per-CHI merges, so there is nothing to clear.
func (cm *ConfigManager) fetchAccessRootCA() {
	ns, _ := cm.GetRuntimeParam(deployment.OPERATOR_POD_NAMESPACE)
	access := &cm.config.ClickHouse.Access
	resolveRootCAFromSecret(
		&access.RootCA,
		access.RootCASecretRef.Name,
		access.RootCASecretRef.Key,
		ns,
		"chopconf clickhouse.access",
		cm.getSecret,
	)
}

// getSecretData is the ConfigManager's secret-reading seam — the
// caller wires it (the operator binary adapts its kubeClient here);
// nil means the config loads without resolving secret references.

// resolveRootCAFromSecret is the shared decision logic for inlining a CA bundle
// from a Kubernetes Secret into an inline RootCA PEM string at config-load time.
// Used by BOTH chopconf security.clickhouse.tls (fetchSecurityRootCA) and
// clickhouse.access (fetchAccessRootCA). It sets *inline on success and is
// nil-safe / fail-open: empty secretName is the "not used" sentinel; an inline
// value already set wins; any fetch/key failure leaves *inline untouched and logs
// at Warning so operators see it at default verbosity (fix the Secret, restart).
// `what` labels the config path in log messages. Callers own clearing their own
// ref form (e.g. the *core.SecretKeySelector on the security TLS struct).
func resolveRootCAFromSecret(inline *string, secretName, secretKey, operatorNs, what string, getSecret secretDataGetter) {
	if (inline == nil) || (secretName == "") {
		// Empty secretName is the documented "not used" sentinel — silent no-op.
		return
	}
	if *inline != "" {
		// Inline rootCA wins; operators see the warning and pick one.
		log.Warning("%s: both rootCA and rootCASecretRef=%q set — using inline rootCA, ignoring ref", what, secretName)
		return
	}
	if getSecret == nil {
		// Defensive: a nil getter would panic below. Treat as a fetch failure.
		log.Warning("%s rootCASecretRef=%q: secret getter is nil — ignoring ref", what, secretName)
		return
	}
	if operatorNs == "" {
		log.Warning("%s rootCASecretRef=%q: operator namespace unknown; secret-sourced CA disabled", what, secretName)
		return
	}
	keys := []string{secretKey}
	if secretKey == "" {
		keys = []string{"ca.crt", "tls.crt"}
	}
	data, err := getSecret(operatorNs, secretName)
	if err != nil {
		log.Warning("%s rootCASecretRef: unable to fetch %s/%s: %v — ignoring ref (fix the Secret and restart the operator)", what, operatorNs, secretName, err)
		return
	}
	for _, k := range keys {
		if v, ok := data[k]; ok {
			*inline = string(v)
			log.V(1).Info("%s: inlined RootCA from %s/%s key=%s", what, operatorNs, secretName, k)
			return
		}
	}
	log.Warning("%s rootCASecretRef: secret %s/%s exists but none of keys %v found — ignoring ref (fix the Secret and restart the operator)", what, operatorNs, secretName, keys)
}

// fetchSecurityRootCAResolve resolves the chopconf security.clickhouse.tls
// rootCASecretRef via the shared resolveRootCAFromSecret, then ALWAYS clears
// RootCASecretRef: this ref is operator-scoped and terminal once processed here
// (success or failure), so it must not propagate into the per-CHI MergeFrom
// inheritance where the normalizer would re-resolve it against every CHI's
// namespace. Nil-safe: nil tls or nil RootCASecretRef return early.
func fetchSecurityRootCAResolve(tls *api.ClusterSecurityClickHouseTLS, operatorNs string, getSecret secretDataGetter) {
	if (tls == nil) || (tls.RootCASecretRef == nil) {
		return
	}
	ref := tls.RootCASecretRef
	resolveRootCAFromSecret(&tls.RootCA, ref.Name, ref.Key, operatorNs, "chopconf security.clickhouse.tls", getSecret)
	tls.RootCASecretRef = nil
}

// Postprocess performs postprocessing of the configuration
func (cm *ConfigManager) Postprocess() {
	cm.config.Postprocess()
}

// NewWithConfig builds a ConfigManager over a pre-built OperatorConfig —
// the seam the chop package's own tests use to drive SetupLog without a
// config-load cycle.
func NewWithConfig(config *api.OperatorConfig) *ConfigManager {
	return &ConfigManager{config: config}
}
