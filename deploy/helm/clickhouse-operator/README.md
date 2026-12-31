# altinity-clickhouse-operator

![Version: 0.29.0](https://img.shields.io/badge/Version-0.29.0-informational?style=flat-square) ![Type: application](https://img.shields.io/badge/Type-application-informational?style=flat-square) ![AppVersion: 0.29.0](https://img.shields.io/badge/AppVersion-0.29.0-informational?style=flat-square)

Helm chart to deploy [altinity-clickhouse-operator](https://github.com/Altinity/clickhouse-operator).

The ClickHouse Operator creates, configures and manages ClickHouse clusters running on Kubernetes.

## CRD Management

CRDs are automatically installed and updated during `helm install` and `helm upgrade` using pre-install/pre-upgrade hooks (enabled by default).

With `crdHook.enabled: false`, use `crds.templated: true` and `--skip-crds` to manage CRDs as release resources, or apply them manually:
```bash
  kubectl apply -f https://github.com/Altinity/clickhouse-operator/raw/master/deploy/helm/clickhouse-operator/crds/CustomResourceDefinition-clickhouseinstallations.clickhouse.altinity.com.yaml
  kubectl apply -f https://github.com/Altinity/clickhouse-operator/raw/master/deploy/helm/clickhouse-operator/crds/CustomResourceDefinition-clickhouseinstallationtemplates.clickhouse.altinity.com.yaml
  kubectl apply -f https://github.com/Altinity/clickhouse-operator/raw/master/deploy/helm/clickhouse-operator/crds/CustomResourceDefinition-clickhouseoperatorconfigurations.clickhouse.altinity.com.yaml
  kubectl apply -f https://github.com/Altinity/clickhouse-operator/raw/master/deploy/helm/clickhouse-operator/crds/CustomResourceDefinition-clickhousekeeperinstallations.clickhouse-keeper.altinity.com.yaml
  kubectl apply -f https://github.com/Altinity/clickhouse-operator/raw/master/deploy/helm/clickhouse-operator/crds/CustomResourceDefinition-clickhousebackups.clickhouse.altinity.com.yaml
  kubectl apply -f https://github.com/Altinity/clickhouse-operator/raw/master/deploy/helm/clickhouse-operator/crds/CustomResourceDefinition-clickhousebackupschedules.clickhouse.altinity.com.yaml
  kubectl apply -f https://github.com/Altinity/clickhouse-operator/raw/master/deploy/helm/clickhouse-operator/crds/CustomResourceDefinition-clickhouserestores.clickhouse.altinity.com.yaml
```

**Homepage:** <https://github.com/Altinity/clickhouse-operator>

## Maintainers

| Name | Email | URL |
| ---- | ------ | --- |
| altinity | <support@altinity.com> |  |

## Source Code

* <https://github.com/Altinity/clickhouse-operator>

## CRD Management

This chart includes automatic CRD installation and update functionality using Helm hooks. CRDs are automatically applied during `helm install` and `helm upgrade` operations.

### How It Works

- **Automatic Updates**: CRDs are installed/updated via pre-install and pre-upgrade hooks (enabled by default)
- **Backward Compatible**: CRDs remain in the `crds/` directory for standard Helm 3 behavior
- **Server-Side Apply**: Uses kubectl with `--server-side` flag for better conflict resolution
- **Configurable**: Can be disabled via `crdHook.enabled: false` in values.yaml

### Manage CRDs as Helm release resources

Save these settings in `crd-values.yaml` to have Helm upgrade the CRDs and apply custom metadata.

```yaml
crdHook:
  enabled: false
crds:
  templated: true
  labels:
    team: data
  annotations:
    example.com/owner: analytics
```

Run this command from the repository root. Use `--skip-crds` to avoid creating each CRD twice.

```bash
helm upgrade --install chop ./deploy/helm/clickhouse-operator --skip-crds -f crd-values.yaml
```

For a separate CRD-only chart, copy `templates/crds.yaml` into its `templates/` directory and
the static YAML files into `files/crds/`. This keeps Helm from installing the static files separately.
Set `crds.templated: true` in that chart and supply the same labels and annotations as above.

Use the same settings on subsequent upgrades. The chart rejects enabling both the hook and templated CRDs.
Only `crds.labels` and `crds.annotations` customize CRD metadata. Matching keys override the source values,
except that `helm.sh/resource-policy: keep` is enforced so uninstall retains the CRDs and their custom resources.

Before adopting existing cluster-wide CRDs, verify that no other release manages them. Set the label
`app.kubernetes.io/managed-by: Helm` and the annotations `meta.helm.sh/release-name` and
`meta.helm.sh/release-namespace` to match the target release, or use Helm 4's `--take-ownership`.

### Manual CRD Management

If you prefer to manage CRDs manually or have disabled the automatic hooks, you can apply CRDs using kubectl:

```bash
kubectl apply -f https://github.com/Altinity/clickhouse-operator/raw/master/deploy/helm/clickhouse-operator/crds/CustomResourceDefinition-clickhouseinstallations.clickhouse.altinity.com.yaml
kubectl apply -f https://github.com/Altinity/clickhouse-operator/raw/master/deploy/helm/clickhouse-operator/crds/CustomResourceDefinition-clickhouseinstallationtemplates.clickhouse.altinity.com.yaml
kubectl apply -f https://github.com/Altinity/clickhouse-operator/raw/master/deploy/helm/clickhouse-operator/crds/CustomResourceDefinition-clickhouseoperatorconfigurations.clickhouse.altinity.com.yaml
kubectl apply -f https://github.com/Altinity/clickhouse-operator/raw/master/deploy/helm/clickhouse-operator/crds/CustomResourceDefinition-clickhousekeeperinstallations.clickhouse-keeper.altinity.com.yaml
kubectl apply -f https://github.com/Altinity/clickhouse-operator/raw/master/deploy/helm/clickhouse-operator/crds/CustomResourceDefinition-clickhousebackups.clickhouse.altinity.com.yaml
kubectl apply -f https://github.com/Altinity/clickhouse-operator/raw/master/deploy/helm/clickhouse-operator/crds/CustomResourceDefinition-clickhousebackupschedules.clickhouse.altinity.com.yaml
kubectl apply -f https://github.com/Altinity/clickhouse-operator/raw/master/deploy/helm/clickhouse-operator/crds/CustomResourceDefinition-clickhouserestores.clickhouse.altinity.com.yaml
```

### Troubleshooting

**Hook Job Fails with Permission Denied**
- Ensure the cluster has RBAC enabled and the ServiceAccount has proper permissions to manage CRDs
- The hook requires cluster-level permissions for `apiextensions.k8s.io/customresourcedefinitions`

**CRDs Not Updating**

In templated mode, check that `crds.templated` is enabled, the hook is disabled and Helm owns the CRDs.
No hook Job runs in this mode. For hook-based installs, follow these steps:

- Check if `crdHook.enabled` is set to `true` in your values
- Verify the hook Job ran successfully: `kubectl get jobs -n <namespace> | grep crd-install`
- Check Job logs: `kubectl logs -n <namespace> job/<release-name>-crd-install`

**Disabling Automatic CRD Updates**
```yaml
crdHook:
  enabled: false
```

## Values

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| additionalResources | list | `[]` | list of additional resources to create (processed via `tpl` function), useful for create ClickHouse clusters together with clickhouse-operator. check `kubectl explain chi` for details |
| affinity | object | `{}` | affinity for scheduler pod assignment, check `kubectl explain pod.spec.affinity` for details |
| commonAnnotations | object | `{}` | set of annotations that will be applied to all the resources for the operator |
| commonLabels | object | `{}` | set of labels that will be applied to all the resources for the operator |
| configs | object | check the `values.yaml` file for the config content (auto-generated from latest operator release) | clickhouse operator configs |
| crdHook.affinity | object | `{}` | affinity for CRD installation job |
| crdHook.annotations | object | `{}` | additional annotations for CRD installation job |
| crdHook.containerSecurityContext | object | `{"allowPrivilegeEscalation":false,"capabilities":{"drop":["ALL"]}}` | container security context for CRD installation job check `kubectl explain pod.spec.containers.securityContext` for details |
| crdHook.enabled | bool | `true` | enable automatic CRD installation/update via pre-install/pre-upgrade hooks |
| crdHook.image.pullPolicy | string | `"IfNotPresent"` | image pull policy for CRD installation job |
| crdHook.image.repository | string | `"registry.k8s.io/kubectl"` | image repository for CRD installation job |
| crdHook.image.tag | string | `"v1.36.3"` | image tag for CRD installation job. registry.k8s.io/kubectl publishes no `latest` tag, so this must name an explicit version |
| crdHook.imagePullSecrets | list | `[]` | image pull secrets for CRD installation job possible value format `[{"name":"your-secret-name"}]`, check `kubectl explain pod.spec.imagePullSecrets` for details |
| crdHook.nodeSelector | object | `{}` | node selector for CRD installation job |
| crdHook.podAnnotations | object | `{}` | additional annotations for CRD installation job pod template useful to opt out of service mesh injection, e.g. `sidecar.istio.io/inject: "false"` |
| crdHook.podSecurityContext | object | `{"runAsGroup":65534,"runAsNonRoot":true,"runAsUser":65534,"seccompProfile":{"type":"RuntimeDefault"}}` | pod-level security context for CRD installation job required by some admission policies (e.g. Kyverno `restrict-seccomp-strict`) check `kubectl explain pod.spec.securityContext` for details. The default meets the restricted Pod Security Standard, so the pre-install hook is not rejected in a namespace that enforces it. The kubectl image runs as root by default; it only talks to the API server, so it runs as uid/gid 65534 here. Set a key to `null` to drop that default. On OpenShift, set `runAsUser` and `runAsGroup` to `null` so the restricted-v2 SCC can assign a uid from the namespace range. |
| crdHook.resources | object | `{}` | resource limits and requests for CRD installation job |
| crdHook.tolerations | list | `[]` | tolerations for CRD installation job |
| crds.annotations | object | `{}` | annotations for templated CRDs (helm.sh/resource-policy is always keep) |
| crds.labels | object | `{}` | labels for templated CRDs |
| crds.templated | bool | `false` | render CRDs as release resources when the CRD hook is disabled |
| dashboards.additionalLabels | object | `{"grafana_dashboard":""}` | labels to add to a secret with dashboards |
| dashboards.annotations | object | `{"grafana_folder":"clickhouse-operator"}` | annotations to add to a secret with dashboards |
| dashboards.annotations.grafana_folder | string | `"clickhouse-operator"` | folder where will place dashboards, requires define values in official grafana helm chart sidecar.dashboards.folderAnnotation: grafana_folder |
| dashboards.enabled | bool | `false` | provision grafana dashboards as configMaps (can be synced by grafana dashboards sidecar https://github.com/grafana/helm-charts/blob/grafana-8.3.4/charts/grafana/values.yaml#L778 ) |
| deployment.strategy.type | string | `"Recreate"` |  |
| fullnameOverride | string | `""` | full name of the chart. |
| imagePullSecrets | list | `[]` | image pull secret for private images in clickhouse-operator pod possible value format `[{"name":"your-secret-name"}]`, check `kubectl explain pod.spec.imagePullSecrets` for details |
| metrics.containerSecurityContext | object | `{"allowPrivilegeEscalation":false,"capabilities":{"drop":["ALL"]}}` | security context of the metrics-exporter container, check `kubectl explain pod.spec.containers.securityContext` for details. The default meets the restricted Pod Security Standard. Set a key to `null` to drop that default. |
| metrics.enabled | bool | `true` |  |
| metrics.env | list | `[]` | additional environment variables for the deployment of metrics-exporter containers possible format value `[{"name": "SAMPLE", "value": "text"}]` |
| metrics.image.pullPolicy | string | `"IfNotPresent"` | image pull policy |
| metrics.image.registry | string | `""` | optional image registry prefix (e.g. 1234567890.dkr.ecr.us-east-1.amazonaws.com) |
| metrics.image.repository | string | `"altinity/metrics-exporter"` | image repository |
| metrics.image.tag | string | `""` | image tag (chart's appVersion value will be used if not set) |
| metrics.livenessProbe | string | `nil` | optional liveness probe for the metrics-exporter container check `kubectl explain pod.spec.containers.livenessProbe` for details example:   httpGet:     path: /metrics     port: ch-metrics   initialDelaySeconds: 10   periodSeconds: 10 |
| metrics.logVerbosity | string | `""` | log verbosity level (glog `-v`) of the metrics-exporter container, e.g. `0` to reduce log noise. Rendered as `CHOP_LOGGER_V` env var, which overrides `logger.v` of the operator configuration for the metrics-exporter only. Empty value keeps `logger.v` from the operator configuration. |
| metrics.portName | string | `"ch-metrics"` | name of the metrics-exporter port (8888). Use a unique IANA service name and update references in custom probes and monitors when renaming it. |
| metrics.readinessProbe | string | `nil` | optional readiness probe for the metrics-exporter container check `kubectl explain pod.spec.containers.readinessProbe` for details example:   httpGet:     path: /metrics     port: ch-metrics   initialDelaySeconds: 5   periodSeconds: 5 |
| metrics.resources | object | `{}` | custom resource configuration |
| nameOverride | string | `""` | override name of the chart |
| namespaceOverride | string | `""` |  |
| nodeSelector | object | `{}` | node for scheduler pod assignment, check `kubectl explain pod.spec.nodeSelector` for details |
| operator.containerSecurityContext | object | `{"allowPrivilegeEscalation":false,"capabilities":{"drop":["ALL"]}}` | security context of the clickhouse-operator container, check `kubectl explain pod.spec.containers.securityContext` for details. The default meets the restricted Pod Security Standard. Set a key to `null` to drop that default. |
| operator.env | list | `[]` | additional environment variables for the clickhouse-operator container in deployment possible format value `[{"name": "SAMPLE", "value": "text"}]` |
| operator.image.pullPolicy | string | `"IfNotPresent"` | image pull policy |
| operator.image.registry | string | `""` | optional image registry prefix (e.g. 1234567890.dkr.ecr.us-east-1.amazonaws.com) |
| operator.image.repository | string | `"altinity/clickhouse-operator"` | image repository |
| operator.image.tag | string | `""` | image tag (chart's appVersion value will be used if not set) |
| operator.livenessProbe | string | `nil` | optional liveness probe for the clickhouse-operator container check `kubectl explain pod.spec.containers.livenessProbe` for details example:   httpGet:     path: /metrics     port: op-metrics   initialDelaySeconds: 10   periodSeconds: 10 |
| operator.logVerbosity | string | `""` | log verbosity level (glog `-v`) of the clickhouse-operator container. Rendered as `CHOP_LOGGER_V` env var, which overrides `logger.v` of the operator configuration for the clickhouse-operator only. Empty value keeps `logger.v` from the operator configuration. |
| operator.metricsPortName | string | `"op-metrics"` | name of the operator metrics port (9999). Use a unique IANA service name and update references in custom probes and monitors when renaming it. |
| operator.priorityClassName | string | "" | priority class name for the clickhouse-operator deployment, check `kubectl explain pod.spec.priorityClassName` for details |
| operator.readinessProbe | string | `nil` | optional readiness probe for the clickhouse-operator container check `kubectl explain pod.spec.containers.readinessProbe` for details example:   httpGet:     path: /metrics     port: op-metrics   initialDelaySeconds: 5   periodSeconds: 5 |
| operator.resources | object | `{}` | custom resource configuration, check `kubectl explain pod.spec.containers.resources` for details |
| podAnnotations | object | check the `values.yaml` file | annotations to add to the clickhouse-operator pod, check `kubectl explain pod.spec.annotations` for details |
| podLabels | object | `{}` | labels to add to the clickhouse-operator pod |
| podSecurityContext | object | `{"runAsGroup":65534,"runAsNonRoot":true,"runAsUser":65534,"seccompProfile":{"type":"RuntimeDefault"}}` | operator deployment SecurityContext, check `kubectl explain pod.spec.securityContext` for details. The default meets the restricted Pod Security Standard. Both images run as `nobody` (uid and gid 65534); the user is set by number because the kubelet can only verify `runAsNonRoot` against a numeric user. Set a key to `null` to drop that default. On OpenShift, the restricted-v2 SCC rejects a uid outside the namespace range, so set `runAsUser` and `runAsGroup` to `null` here and in `crdHook.podSecurityContext` to let it assign one. |
| rbac.aggregate.enabled | bool | `false` | opt-in: create ClusterRoles aggregated into the builtin `view`, `edit` and `admin` roles for the operator CRDs (requires rbac.create, skipped when rbac.namespaceScoped). `view` gets read on ClickHouseKeeperInstallation only; `edit`/`admin` read ClickHouseInstallation, ClickHouseInstallationTemplate and ClickHouseOperatorConfiguration and write all but ClickHouseOperatorConfiguration |
| rbac.create | bool | `true` | specifies whether rbac resources should be created |
| rbac.namespaceScoped | bool | `false` | specifies whether to create roles and rolebindings at the cluster level or namespace level. WARNING: when `true`, deleting a CRD also deletes the PVCs of its CRs (unless their reclaim policy is `Retain`), set `rbac.namespaceScopedCRDRead` to prevent this |
| rbac.namespaceScopedCRDRead | bool | `false` | with `rbac.namespaceScoped`, grant `get` on the operator's own CRDs by a ClusterRole and a ClusterRoleBinding. Without it, deleting a CRD also deletes the PVCs of its CRs |
| secret.create | bool | `true` | create a secret with operator credentials |
| secret.password | string | `"clickhouse_operator_password"` | operator credentials password |
| secret.username | string | `"clickhouse_operator"` | operator credentials username |
| serviceAccount.annotations | object | `{}` | annotations to add to the service account |
| serviceAccount.create | bool | `true` | specifies whether a service account should be created |
| serviceAccount.name | string | `nil` | the name of the service account to use; if not set and create is true, a name is generated using the fullname template |
| serviceMonitor.additionalLabels | object | `{}` | additional labels for service monitor |
| serviceMonitor.clickhouseMetrics.interval | string | `"30s"` |  |
| serviceMonitor.clickhouseMetrics.metricRelabelings | list | `[]` |  |
| serviceMonitor.clickhouseMetrics.relabelings | list | `[]` |  |
| serviceMonitor.clickhouseMetrics.scrapeTimeout | string | `""` |  |
| serviceMonitor.enabled | bool | `false` | ServiceMonitor Custom resource is created for a [prometheus-operator](https://github.com/prometheus-operator/prometheus-operator) Endpoints use `operator.metricsPortName` (9999) and, when the exporter is enabled, `metrics.portName` (8888). A separate Keeper ServiceMonitor is created when `serviceMonitor.keeperMetrics.enabled` is also set. You can specify interval, scrapeTimeout, relabelings, and metricRelabelings for each endpoint below. |
| serviceMonitor.keeperMetrics.enabled | bool | `false` | create a separate ServiceMonitor scraping the native ClickHouse Keeper prometheus endpoint on the Keeper Services the operator manages. Unlike ClickHouse server metrics, Keeper metrics do not go through the operator's metrics-exporter - Keeper serves Prometheus itself. Off by default because it needs the CHK to opt in first: operator-generated Keeper Services publish only the `zk`/`zk-secure`/`raft` ports, so the CHK must both enable the endpoint via `prometheus/*` settings and name the port in `spec.templates.serviceTemplates` (a serviceTemplate REPLACES the default port list, so re-declare `zk` and `raft` there). Without that the ServiceMonitor matches no targets and reports nothing. |
| serviceMonitor.keeperMetrics.interval | string | `"30s"` | Prometheus scrape interval for the keeper-metrics endpoint |
| serviceMonitor.keeperMetrics.metricRelabelings | list | `[]` | Prometheus [MetricRelabelConfigs] to apply to samples before ingestion |
| serviceMonitor.keeperMetrics.namespaceSelector | object | `{"any":true}` | namespaces where prometheus-operator will discover keeper services, `any: true` means all namespaces. Entries under `matchNames` must be literal namespace names, not the regexps `watchNamespaces` accepts. Cluster-wide discovery also requires the Prometheus service account to hold cluster-scoped RBAC on services/endpoints, and Prometheus to select this ServiceMonitor (see `serviceMonitor.additionalLabels`) |
| serviceMonitor.keeperMetrics.port | string | `"prometheus"` | name of the Keeper Service port exposing the native prometheus endpoint. Must match the port name in the CHK serviceTemplate. `prometheus` follows this repo's own Keeper examples (port 7000); charts that name it `metrics` need this overridden |
| serviceMonitor.keeperMetrics.relabelings | list | `[]` | Prometheus [RelabelConfigs] to apply to samples before scraping |
| serviceMonitor.keeperMetrics.scrapeTimeout | string | `""` | Prometheus ServiceMonitor scrapeTimeout. If empty, Prometheus uses the global scrape timeout unless it is less than the target's scrape interval value in which the latter is used. |
| serviceMonitor.keeperMetrics.selector | object | check the `values.yaml` file | matchLabels selecting the Keeper Services to scrape. The default matches every Keeper Service the operator manages. Note the operator creates several Services per CHK (CR-scope plus per-host peer and client), all carrying this label, so if more than one of them names the metrics port the same pod is scraped more than once - narrow with `clickhouse-keeper.altinity.com/Service: chk` (CR-scope) or `: host` (per-host) to pick a single tier |
| serviceMonitor.operatorMetrics.interval | string | `"30s"` |  |
| serviceMonitor.operatorMetrics.metricRelabelings | list | `[]` |  |
| serviceMonitor.operatorMetrics.relabelings | list | `[]` |  |
| serviceMonitor.operatorMetrics.scrapeTimeout | string | `""` |  |
| tolerations | list | `[]` | tolerations for scheduler pod assignment, check `kubectl explain pod.spec.tolerations` for details |
| topologySpreadConstraints | list | `[]` |  |
| watchNamespaces | list | `[]` | namespaces where the operator watches for ClickHouseInstallation resources. Sets config.yaml watch.namespaces.include (the exclude list is not exposed here). If empty, the operator watches only its own namespace (or all namespaces when running in kube-system). Use [".*"] to watch all namespaces. Entries are regexps and are Helm-templated, so avoid a literal "{{" in a namespace/regexp. Example: watchNamespaces: ["clickhouse", "my-other-namespace"] |
