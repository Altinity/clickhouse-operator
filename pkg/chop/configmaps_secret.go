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
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	core "k8s.io/api/core/v1"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	kube "k8s.io/client-go/kubernetes"

	"github.com/kubernetes-sigs/yaml"

	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
)

// operatorConfigDir is where the operator image ships its default configuration files
const operatorConfigDir = "/etc/clickhouse-operator"

// configMapsMountDir is where the init container mounts the same ConfigMaps the operator container mounts
// to operatorConfigDir, with the same layout. The init container waits for the created ConfigMaps to appear there:
// ConfigMap volumes are set up before init containers run, so the ConfigMaps created by the init container
// reach the volumes only with a later kubelet sync, and the operator container must not start with empty volumes.
const configMapsMountDir = "/etc/clickhouse-operator-configmaps"

// configMapsMountTimeout limits the wait for the kubelet to put the created ConfigMaps into the pod volumes
const configMapsMountTimeout = 5 * time.Minute

// operatorSecretName is the Secret referenced by clickhouse.access.secret.name in the default config.yaml
const operatorSecretName = "clickhouse-operator"

// operatorConfigMapName is the ConfigMap with config.yaml
const operatorConfigMapName = "etc-clickhouse-operator-files"

// outdatedConfigMapSuffix is added to the name of a ConfigMap kept as a copy of an outdated one
const outdatedConfigMapSuffix = "-before-0.24"

// configMapFolders maps ConfigMap name -> folder, relative to operatorConfigDir, the ConfigMap is filled from
// and mounted to. Names and folders are the same as in the install bundle (with-configmap deployment template).
var configMapFolders = map[string]string{
	operatorConfigMapName:                      "",
	"etc-clickhouse-operator-confd-files":      "chi/conf.d",
	"etc-clickhouse-operator-configd-files":    "chi/config.d",
	"etc-clickhouse-operator-templatesd-files": "chi/templates.d",
	"etc-clickhouse-operator-usersd-files":     "chi/users.d",
	"etc-keeper-operator-confd-files":          "chk/conf.d",
	"etc-keeper-operator-configd-files":        "chk/keeper_config.d",
	"etc-keeper-operator-templatesd-files":     "chk/templates.d",
	"etc-keeper-operator-usersd-files":         "chk/users.d",
}

// CreateDefaultConfigMapsAndSecret creates in the operator's namespace the ConfigMaps with the default
// operator configuration from the image and the Secret with credentials the operator uses to connect to ClickHouse.
// Already existing objects are left as they are, so user's edits survive pod restarts and operator upgrades.
// The only exception is ConfigMaps of an operator older than 0.24.0, see moveOutdatedConfigMaps.
// It is used by an init container of an OLM deployment, where the bundle can not ship editable ConfigMaps.
func CreateDefaultConfigMapsAndSecret(kubeClient kube.Interface) error {
	namespace := os.Getenv("OPERATOR_POD_NAMESPACE")
	if namespace == "" {
		return fmt.Errorf("OPERATOR_POD_NAMESPACE env var is empty")
	}
	ctx := context.Background()

	if err := moveOutdatedConfigMaps(ctx, kubeClient, namespace); err != nil {
		return err
	}

	// Folder in the init container mounts -> files of the ConfigMap created here
	createdFolders := map[string]map[string]string{}

	for name, folder := range configMapFolders {
		dir := filepath.Join(operatorConfigDir, folder)
		_, err := kubeClient.CoreV1().ConfigMaps(namespace).Get(ctx, name, meta.GetOptions{})
		if err == nil {
			log.Printf("ConfigMap %s/%s already exists, keep it", namespace, name)
			continue
		}
		if !apiErrors.IsNotFound(err) {
			return fmt.Errorf("get ConfigMap %s/%s: %w", namespace, name, err)
		}

		// config.yaml is the only file of the root folder the operator needs, the rest of it are sub-folders
		data := map[string]string{}
		entries, err := os.ReadDir(dir)
		if err != nil {
			return fmt.Errorf("read folder %s: %w", dir, err)
		}
		for _, entry := range entries {
			if entry.IsDir() || strings.HasPrefix(entry.Name(), ".gitkeep") {
				continue
			}
			if folder == "" && entry.Name() != "config.yaml" {
				continue
			}
			content, err := os.ReadFile(filepath.Join(dir, entry.Name()))
			if err != nil {
				return fmt.Errorf("read file %s: %w", entry.Name(), err)
			}
			data[entry.Name()] = string(content)
		}

		configMap := &core.ConfigMap{
			ObjectMeta: meta.ObjectMeta{
				Name:      name,
				Namespace: namespace,
				Labels:    map[string]string{"app": "clickhouse-operator"},
			},
			Data: data,
		}
		if _, err := kubeClient.CoreV1().ConfigMaps(namespace).Create(ctx, configMap, meta.CreateOptions{}); err != nil && !apiErrors.IsAlreadyExists(err) {
			return fmt.Errorf("create ConfigMap %s/%s: %w", namespace, name, err)
		}
		log.Printf("ConfigMap %s/%s created with %d files from %s", namespace, name, len(data), dir)
		createdFolders[filepath.Join(configMapsMountDir, folder)] = data
	}

	_, err := kubeClient.CoreV1().Secrets(namespace).Get(ctx, operatorSecretName, meta.GetOptions{})
	switch {
	case err == nil:
		log.Printf("Secret %s/%s already exists, keep it", namespace, operatorSecretName)
	case !apiErrors.IsNotFound(err):
		return fmt.Errorf("get Secret %s/%s: %w", namespace, operatorSecretName, err)
	default:
		// Random password per installation instead of a well-known default one
		randomBytes := make([]byte, 16)
		if _, err := rand.Read(randomBytes); err != nil {
			return fmt.Errorf("generate password: %w", err)
		}
		secret := &core.Secret{
			ObjectMeta: meta.ObjectMeta{
				Name:      operatorSecretName,
				Namespace: namespace,
				Labels:    map[string]string{"app": "clickhouse-operator"},
			},
			Type: core.SecretTypeOpaque,
			StringData: map[string]string{
				"username": "clickhouse_operator",
				"password": hex.EncodeToString(randomBytes),
			},
		}
		if _, err := kubeClient.CoreV1().Secrets(namespace).Create(ctx, secret, meta.CreateOptions{}); err != nil && !apiErrors.IsAlreadyExists(err) {
			return fmt.Errorf("create Secret %s/%s: %w", namespace, operatorSecretName, err)
		}
		log.Printf("Secret %s/%s created", namespace, operatorSecretName)
	}

	log.Printf("Wait for the kubelet to put %d created ConfigMaps into %s", len(createdFolders), configMapsMountDir)
	deadline := time.Now().Add(configMapsMountTimeout)
	for dir, data := range createdFolders {
		for !isConfigMapMounted(dir, data) {
			if time.Now().After(deadline) {
				return fmt.Errorf("created ConfigMap did not appear in the pod volume %s in %s", dir, configMapsMountTimeout)
			}
			time.Sleep(2 * time.Second)
		}
	}
	log.Printf("Created ConfigMaps are in the pod volumes")
	return nil
}

// moveOutdatedConfigMaps renames etc-clickhouse-operator-* ConfigMaps left in the namespace by an operator older
// than 0.24.0, so the default ones are created instead of them.
// OLM deployments before 0.28.1 did not mount these ConfigMaps, so they could stay unused in the namespace for years.
// Their config.yaml points to users.d, config.d and conf.d, while the files are mounted to chi/ and chk/ sub-folders:
// with such config.yaml the operator finds no default files and breaks all running ClickHouse and Keeper clusters.
func moveOutdatedConfigMaps(ctx context.Context, kubeClient kube.Interface, namespace string) error {
	configMaps := kubeClient.CoreV1().ConfigMaps(namespace)

	operatorConfigMap, err := configMaps.Get(ctx, operatorConfigMapName, meta.GetOptions{})
	if apiErrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("get ConfigMap %s/%s: %w", namespace, operatorConfigMapName, err)
	}
	outdated, err := isOutdatedConfig(operatorConfigMap.Data["config.yaml"])
	if err != nil {
		return fmt.Errorf("parse config.yaml of ConfigMap %s/%s: %w", namespace, operatorConfigMapName, err)
	}
	if !outdated {
		return nil
	}

	// The ConfigMap with config.yaml goes last: when the move is interrupted, the next run detects it and continues.
	// Keeper ConfigMaps appeared in 0.24.0, so they can not be outdated.
	for _, name := range []string{
		"etc-clickhouse-operator-confd-files",
		"etc-clickhouse-operator-configd-files",
		"etc-clickhouse-operator-templatesd-files",
		"etc-clickhouse-operator-usersd-files",
		operatorConfigMapName,
	} {
		configMap, err := configMaps.Get(ctx, name, meta.GetOptions{})
		if apiErrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return fmt.Errorf("get ConfigMap %s/%s: %w", namespace, name, err)
		}
		backup := &core.ConfigMap{
			ObjectMeta: meta.ObjectMeta{
				Name:      name + outdatedConfigMapSuffix,
				Namespace: namespace,
				Labels:    map[string]string{"app": "clickhouse-operator"},
			},
			Data:       configMap.Data,
			BinaryData: configMap.BinaryData,
		}
		if _, err := configMaps.Create(ctx, backup, meta.CreateOptions{}); err != nil && !apiErrors.IsAlreadyExists(err) {
			return fmt.Errorf("create ConfigMap %s/%s: %w", namespace, backup.Name, err)
		}
		if err := configMaps.Delete(ctx, name, meta.DeleteOptions{}); err != nil && !apiErrors.IsNotFound(err) {
			return fmt.Errorf("delete ConfigMap %s/%s: %w", namespace, name, err)
		}
		log.Printf("ConfigMap %s/%s is from an operator older than 0.24.0, moved to %s", namespace, name, backup.Name)
	}
	return nil
}

// isOutdatedConfig checks whether config.yaml does not point to chi/ and chk/ sub-folders, introduced in 0.24.0
func isOutdatedConfig(configYAML string) (bool, error) {
	config := api.OperatorConfig{}
	if err := yaml.Unmarshal([]byte(configYAML), &config); err != nil {
		return false, err
	}
	hasCHI := strings.Contains(config.ClickHouse.Config.File.Path.User, "chi/")
	hasCHK := strings.Contains(config.Keeper.Config.File.Path.Common, "chk/")
	return !hasCHI || !hasCHK, nil
}

// isConfigMapMounted checks whether the folder a ConfigMap is mounted to has exactly the files of the ConfigMap.
// Contents are compared as well: a volume keeps files of a replaced ConfigMap until the next kubelet sync.
func isConfigMapMounted(dir string, data map[string]string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	files := 0
	for _, entry := range entries {
		// Skip mount points of the nested ConfigMaps and ..data links of the kubelet
		if entry.IsDir() || strings.HasPrefix(entry.Name(), "..") {
			continue
		}
		content, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			return false
		}
		if expected, ok := data[entry.Name()]; !ok || expected != string(content) {
			return false
		}
		files++
	}
	return files == len(data)
}
