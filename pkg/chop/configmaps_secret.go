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

	core "k8s.io/api/core/v1"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	kube "k8s.io/client-go/kubernetes"
)

// operatorConfigDir is where the operator image ships its default configuration files
const operatorConfigDir = "/etc/clickhouse-operator"

// operatorSecretName is the Secret referenced by clickhouse.access.secret.name in the default config.yaml
const operatorSecretName = "clickhouse-operator"

// configMapSources maps ConfigMap name -> folder of the operator image the ConfigMap is filled from.
// Names and folders are the same as in the install bundle (with-configmap deployment template),
// so the ConfigMaps are mounted back to the same folders.
var configMapSources = map[string]string{
	"etc-clickhouse-operator-files":            operatorConfigDir,
	"etc-clickhouse-operator-confd-files":      operatorConfigDir + "/chi/conf.d",
	"etc-clickhouse-operator-configd-files":    operatorConfigDir + "/chi/config.d",
	"etc-clickhouse-operator-templatesd-files": operatorConfigDir + "/chi/templates.d",
	"etc-clickhouse-operator-usersd-files":     operatorConfigDir + "/chi/users.d",
	"etc-keeper-operator-confd-files":          operatorConfigDir + "/chk/conf.d",
	"etc-keeper-operator-configd-files":        operatorConfigDir + "/chk/keeper_config.d",
	"etc-keeper-operator-templatesd-files":     operatorConfigDir + "/chk/templates.d",
	"etc-keeper-operator-usersd-files":         operatorConfigDir + "/chk/users.d",
}

// CreateDefaultConfigMapsAndSecret creates in the operator's namespace the ConfigMaps with the default
// operator configuration from the image and the Secret with credentials the operator uses to connect to ClickHouse.
// Already existing objects are left as they are, so user's edits survive pod restarts and operator upgrades.
// It is used by an init container of an OLM deployment, where the bundle can not ship editable ConfigMaps.
func CreateDefaultConfigMapsAndSecret(kubeClient *kube.Clientset) error {
	namespace := os.Getenv("OPERATOR_POD_NAMESPACE")
	if namespace == "" {
		return fmt.Errorf("OPERATOR_POD_NAMESPACE env var is empty")
	}
	ctx := context.Background()

	for name, dir := range configMapSources {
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
			if dir == operatorConfigDir && entry.Name() != "config.yaml" {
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
	}

	_, err := kubeClient.CoreV1().Secrets(namespace).Get(ctx, operatorSecretName, meta.GetOptions{})
	if err == nil {
		log.Printf("Secret %s/%s already exists, keep it", namespace, operatorSecretName)
		return nil
	}
	if !apiErrors.IsNotFound(err) {
		return fmt.Errorf("get Secret %s/%s: %w", namespace, operatorSecretName, err)
	}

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
	return nil
}
