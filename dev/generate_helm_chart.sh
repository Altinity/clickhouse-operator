#!/usr/bin/env bash

function usage() {
  cat << EOT
 Script splits clickhouse-operator-install-bundle.yaml to separate files and adjusts them to conform the helm standards
 NOTE script requires some pre-installed tools:
 - yq ( https://mikefarah.gitbook.io/yq/ ) > v4.14.x
 - jq ( https://github.com/stedolan/jq )
 - helm-docs ( https://github.com/norwoodj/helm-docs )
 - perl ( https://learn.perl.org/installing/ )

 Usage: ./generate_helm_chart.sh
EOT
}

function check_required_tools() {
  for cmd in yq jq helm-docs perl; do
    if ! command -v "${cmd}" &> /dev/null; then
      echo "======================================"
      usage
      echo "======================================"
      echo "The following tool is missing: ${cmd}"
      echo "Please install it."
      echo "Abort."
      exit 1
    fi
  done
}

set -o errexit
set -o nounset
set -o pipefail

readonly script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" >/dev/null 2>&1 && pwd)"
readonly manifest_file_path="${script_dir}/../deploy/operator/clickhouse-operator-install-bundle.yaml"
readonly release_file_path="${script_dir}/../release"
readonly dashboards_path="${script_dir}/../grafana-dashboard"
readonly chart_path="${script_dir}/../deploy/helm/clickhouse-operator"
readonly values_yaml="${chart_path}/values.yaml"

function main() {
  echo "Generate HELM chart"
  # process manifests from install bundle
  local tmpdir
  tmpdir=$(mktemp -d)
  # shellcheck disable=SC2016
  readonly manifest_file_realpath="$(get_abs_filename "${manifest_file_path}")"
  (cd "${tmpdir}" && yq e --no-doc -s '$index' "${manifest_file_realpath}")
  for f in "${tmpdir}"/*.yml; do
    process "${f}"
  done

  # update version in Chart.yaml
  readonly detected_version=$(cat "${release_file_path}")
  readonly chart_yaml="${chart_path}/Chart.yaml"
  yq e '.version = "'"${detected_version}"'"' -i "${chart_yaml}"
  yq e '.appVersion = "'"${detected_version}"'"' -i "${chart_yaml}"

  # process grafana dashboards
  readonly prom_ds='{"current":{"selected":false,"text":"","value":""},"hide":0,"includeAll":false,"multi":false,"name":"ds_prometheus","options":[],"query":"prometheus","queryValue":"","refresh":1,"regex":"","skipUrlSync":false,"type":"datasource"}'
  readonly files_dir="${chart_path}/files"
  # Glob must be UNQUOTED to expand; quoting the `*` treats it as a literal
  # filename and leaves stale dashboards from a previous regen on disk.
  rm -f "${files_dir}"/*
  for dashboard in "${dashboards_path}"/*.json; do
    local dashboard_name
    dashboard_name=$(basename "${dashboard}")
    #echo "${dashboard_name}"
    jq '(.templating.list) |= ['"${prom_ds}"'] + .' "${dashboard}" >"${files_dir}/${dashboard_name}"
    perl -pi -e 's/"datasource": "\${DS_PROMETHEUS}"/"datasource": {"type":"prometheus","uid":"\${ds_prometheus}"}/g' "${files_dir}/${dashboard_name}"
    perl -pi -e 's/"datasource": "\$db"/"datasource": {"type":"vertamedia-clickhouse-datasource","uid":"\${db}"}/g' "${files_dir}/${dashboard_name}"
  done

  if [[ $(command -v helm-docs) ]]; then
    helm-docs --chart-search-root="${chart_path}" --log-level=warning
  else
    echo "WARNING"
    echo "helm-docs is not available, skip docs generation"
  fi

#  if [[ "0" == $(helm plugin list | grep -c schema) ]]; then
#    helm plugin install https://github.com/losisin/helm-values-schema-json.git
#  fi
#  helm schema --use-helm-docs -f "${values_yaml}" --output "${chart_path}/values.schema.json"
}

function process() {
  local file="${1}"
  local kind=$(yq e '.kind' "${file}")
  local name=$(yq e '.metadata.name' "${file}")

  local processed_file="${kind}-${name}.yaml"
  local copied_file="${processed_file}"
# crds folder use for `helm install` or `helm upgrade --install` to install CRD before deployment
  if [[ "${kind}" == "CustomResourceDefinition" ]]; then
# additional copy to templates for CRD, to fix `helm upgrade` wrong behavior
#    local templates_dir="${chart_path}/templates/generated"
#    copied_file="${templates_dir}/${processed_file}"
#    mkdir -p "$(dirname "${copied_file}")"
#    cp -f "${file}" "${copied_file}"

    local crds_dir="${chart_path}/crds"
    processed_file="${crds_dir}/${processed_file}"
  else
    local templates_dir="${chart_path}/templates/generated"
    processed_file="${templates_dir}/${processed_file}"
  fi
  #echo $(basename "${processed_file}")
  mkdir -p "$(dirname "${processed_file}")"
  mv -f "${file}" "${processed_file}"

  case ${kind} in
#  CustomResourceDefinition)
#    update_crd_resource "${copied_file}"
#    generate_crd_resource "${processed_file}"
#    ;;
  Service)
    update_service_resource "${processed_file}"
    ;;
  Deployment)
    update_deployment_resource "${processed_file}"
    ;;
  ConfigMap)
    update_configmap_resource "${processed_file}"
    ;;
  ClusterRoleBinding)
    update_clusterrolebinding_resource "${processed_file}"
    ;;
  ClusterRole)
    update_clusterrole_resource "${processed_file}"
    ;;
  RoleBinding)
    update_rolebinding_resource "${processed_file}"
    ;;
  Role)
    update_role_resource "${processed_file}"
    ;;
  ServiceAccount)
    update_serviceaccount_resource "${processed_file}"
    ;;
  Secret)
    update_secret_resource "${processed_file}"
    ;;
  CustomResourceDefinition) ;;

  *)
    echo "Do not know how to process resource kind: ${kind}"
    echo "Abort."
    exit 1
    ;;
  esac
}

function generate_crd_resource() {
  local file="${1}"
  version=$(yq e '.version' "${chart_path}/Chart.yaml") chart_name=$(yq e '.name' "${chart_path}/Chart.yaml") yq e -i '.metadata.labels."app.kubernetes.io/managed-by" = "Helm" | .metadata.labels."helm.sh/chart" = env(chart_name) + "-" + env(version) | .metadata.labels."app.kubernetes.io/name" = env(chart_name) | .metadata.labels."app.kubernetes.io/version"= env(version)' "${file}"
}


function update_crd_resource() {
  local file="${1}"
  yq e -i '.metadata.labels |= "{{ include \"altinity-clickhouse-operator.labels\" . | nindent 4 }}"' "${file}"

  perl -pi -e "s/'{/{/g" "${file}"
  perl -pi -e "s/}'/}/g" "${file}"
}

function update_service_resource() {
  readonly file="${1}"
  readonly name=$(yq e '.metadata.name' "${file}")

  if [ "${name}" != 'clickhouse-operator-metrics' ]; then
    echo "do not know how to process ${name} service"
    exit 1
  fi

  yq e -i '.metadata.name |= "{{ printf \"%s-metrics\" (include \"altinity-clickhouse-operator.fullname\" .) }}"' "${file}"
  yq e -i '.metadata.namespace |= "{{ include \"altinity-clickhouse-operator.namespace\" . }}"' "${file}"
  yq e -i '.metadata.labels |= "{{ include \"altinity-clickhouse-operator.labels\" . | nindent 4 }}"' "${file}"
  yq e -i '.metadata.annotations |= "{{ include \"altinity-clickhouse-operator.annotations\" . | nindent 4 }}"' "${file}"
  yq e -i '.spec.selector |= "{{ include \"altinity-clickhouse-operator.selectorLabels\" . | nindent 4 }}"' "${file}"

  perl -pi -e 's/(\s+- port: 8888)/{{ if .Values.metrics.enabled }}\n$1/g' "${file}"
  perl -pi -e 's/name: ch-metrics$/name: {{ include "altinity-clickhouse-operator.metrics.portName" . | toYaml }}\n{{ end }}/' "${file}"
  perl -pi -e 's/name: op-metrics$/name: {{ include "altinity-clickhouse-operator.operator.metricsPortName" . | toYaml }}/' "${file}"
  perl -pi -e "s/'//g" "${file}"
}

function update_deployment_resource() {
  readonly file="${1}"
  readonly name=$(yq e '.metadata.name' "${file}")

  if [ "${name}" != 'clickhouse-operator' ]; then
    echo "do not know how to process ${name} deployment"
    exit 1
  fi

  yq e -i '.metadata.name |= "{{ include \"altinity-clickhouse-operator.fullname\" . }}"' "${file}"
  yq e -i '.metadata.namespace |= "{{ include \"altinity-clickhouse-operator.namespace\" . }}"' "${file}"
  yq e -i '.metadata.labels |= "{{ include \"altinity-clickhouse-operator.labels\" . | nindent 4 }}"' "${file}"
  yq e -i '.metadata.annotations |= "{{ include \"altinity-clickhouse-operator.annotations\" . | nindent 4 }}"' "${file}"
  yq e -i '.spec.selector.matchLabels |= "{{ include \"altinity-clickhouse-operator.selectorLabels\" . | nindent 6 }}"' "${file}"
  yq e -i '.spec.strategy |= "{{ toYaml .Values.deployment.strategy | nindent 4 }}"' "${file}"

  readonly annotations=$(yq e '.spec.template.metadata.annotations' "${file}")
  a_data="${annotations}" yq e -i '.podAnnotations |= env(a_data)' "${values_yaml}"
  yq e -i '.spec.template.metadata.annotations = {}' "${file}"

  yq e -i '.spec.template.metadata.labels |= "{{ include \"altinity-clickhouse-operator.podTemplateLabels\" . | nindent 8 }}{{ if .Values.podLabels }}{{ toYaml .Values.podLabels | nindent 8 }}{{ end }}"' "${file}"
  yq e -i '.spec.template.metadata.annotations += {"{{ if .Values.podAnnotations }}{{ toYaml .Values.podAnnotations | nindent 8 }}{{ end }}": null}' "${file}"
  yq e -i '.spec.template.spec.imagePullSecrets |= "{{ toYaml .Values.imagePullSecrets | nindent 8 }}"' "${file}"
  yq e -i '.spec.template.spec.serviceAccountName |= "{{ include \"altinity-clickhouse-operator.serviceAccountName\" . }}"' "${file}"
  yq e -i '.spec.template.spec += {"{{ if .Values.operator.priorityClassName }}priorityClassName: {{ .Values.operator.priorityClassName | quote }}{{ end }}": null}' "${file}"
  yq e -i '.spec.template.spec.nodeSelector |= "{{ toYaml .Values.nodeSelector | nindent 8 }}"' "${file}"
  yq e -i '.spec.template.spec.affinity |= "{{ toYaml .Values.affinity | nindent 8 }}"' "${file}"
  yq e -i '.spec.template.spec.tolerations |= "{{ toYaml .Values.tolerations | nindent 8 }}"' "${file}"
  yq e -i '.spec.template.spec.securityContext |= "{{ toYaml .Values.podSecurityContext | nindent 8 }}"' "${file}"
  yq e -i '.spec.template.spec.topologySpreadConstraints |= "{{ toYaml .Values.topologySpreadConstraints | nindent 8 }}"' "${file}"

  # Iterate only over volumes that actually use a configMap source. The plain
  # `.volumes[].configMap.name` form yields a literal `null` for non-configMap
  # volumes (e.g. emptyDir for the IPC token share); processing that `null`
  # downstream produces a malformed volume entry with both source kinds set
  # and a checksum annotation referencing a non-existent ConfigMap-null.yaml.
  for cm in $(yq e '.spec.template.spec.volumes[] | select(.configMap != null) | .configMap.name' "${file}"); do
    local prefix='{{ include \"altinity-clickhouse-operator.fullname\" . }}'
    local newCm="${cm/etc-clickhouse-operator/$prefix}"
    newCm="${newCm/etc-keeper-operator/${prefix}-keeper}"
    # Filter at the volume level so `|=` does not auto-create `.configMap.name`
    # on non-configMap volumes (e.g. emptyDir for the IPC token share).
    yq e -i '(.spec.template.spec.volumes[] | select(.configMap != null) | .configMap.name | select(. == "'"${cm}"'")) |= "'"${newCm}"'"' "${file}"
    local cmName="${cm/etc-clickhouse-operator-/}"
    cmName="${cmName/etc-keeper-operator-/keeper-}"
    yq e -i '.spec.template.metadata.annotations += {"checksum/'"${cmName}"'": "{{ include \"altinity-clickhouse-operator.configMapContentHash\" (dict \"ctx\" . \"name\" \"/generated/ConfigMap-'"${cm}"'.yaml\") }}"}' "${file}"
  done
  
  yq e -i '.spec.template.spec.volumes += ["{{ with .Values.extraVolumes }}{{ toYaml . | nindent 8 }}{{ end }}"]' "${file}"
  yq e -i '.spec.template.spec += {"__EXTRA_INIT_CONTAINERS__": null}' "${file}"
  yq e -i '.spec.template.spec.containers[0].name |= "{{ .Chart.Name }}"' "${file}"
  yq e -i '.spec.template.spec.containers[0].image |= "{{ if .Values.operator.image.registry }}{{ .Values.operator.image.registry | trimSuffix \"/\" }}/{{ end }}{{ .Values.operator.image.repository }}:{{ include \"altinity-clickhouse-operator.operator.tag\" . }}"' "${file}"
  yq e -i '.spec.template.spec.containers[0].imagePullPolicy |= "{{ .Values.operator.image.pullPolicy }}"' "${file}"
  yq e -i '(.spec.template.spec.containers[0].ports[] | select(.containerPort == 9999) | .name) = "{{ include \"altinity-clickhouse-operator.operator.metricsPortName\" . | toYaml }}"' "${file}"
  yq e -i '.spec.template.spec.containers[0].resources |= "{{ toYaml .Values.operator.resources | nindent 12 }}"' "${file}"
  yq e -i '.spec.template.spec.containers[0].securityContext |= "{{ toYaml .Values.operator.containerSecurityContext | nindent 12 }}"' "${file}"
  yq e -i '(.spec.template.spec.containers[0].env[] | select(.valueFrom.resourceFieldRef.containerName == "clickhouse-operator") | .valueFrom.resourceFieldRef.containerName) = "{{ .Chart.Name }}"' "${file}"
  yq e -i '.spec.template.spec.containers[0].env += ["{{ include \"altinity-clickhouse-operator.operator.loggerEnv\" . | nindent 12 }}"]' "${file}"
  yq e -i '.spec.template.spec.containers[0].env += ["{{ with .Values.operator.env }}{{ toYaml . | nindent 12 }}{{ end }}"]' "${file}"
  yq e -i '.spec.template.spec.containers[0].volumeMounts += ["{{ with .Values.operator.extraVolumeMounts }}{{ toYaml . | nindent 12 }}{{ end }}"]' "${file}"
  yq e -i '.spec.template.spec.containers[0] += {"__OPERATOR_LIVENESS_PROBE__": null}' "${file}"
  yq e -i '.spec.template.spec.containers[0] += {"__OPERATOR_READINESS_PROBE__": null}' "${file}"

  yq e -i '.spec.template.spec.containers[1].image |= "{{ if .Values.metrics.image.registry }}{{ .Values.metrics.image.registry | trimSuffix \"/\" }}/{{ end }}{{ .Values.metrics.image.repository }}:{{ include \"altinity-clickhouse-operator.metrics.tag\" . }}"' "${file}"
  yq e -i '.spec.template.spec.containers[1].imagePullPolicy |= "{{ .Values.metrics.image.pullPolicy }}"' "${file}"
  yq e -i '(.spec.template.spec.containers[1].ports[] | select(.containerPort == 8888) | .name) = "{{ include \"altinity-clickhouse-operator.metrics.portName\" . | toYaml }}"' "${file}"
  yq e -i '.spec.template.spec.containers[1].resources |= "{{ toYaml .Values.metrics.resources | nindent 12 }}"' "${file}"
  yq e -i '.spec.template.spec.containers[1].securityContext |= "{{ toYaml .Values.metrics.containerSecurityContext | nindent 12 }}"' "${file}"
  yq e -i '(.spec.template.spec.containers[1].env[] | select(.valueFrom.resourceFieldRef.containerName == "clickhouse-operator") | .valueFrom.resourceFieldRef.containerName) = "{{ .Chart.Name }}"' "${file}"
  yq e -i '.spec.template.spec.containers[1].env += ["{{ include \"altinity-clickhouse-operator.metrics.loggerEnv\" . | nindent 12 }}"]' "${file}"
  yq e -i '.spec.template.spec.containers[1].env += ["{{ with .Values.metrics.env }}{{ toYaml . | nindent 12 }}{{ end }}"]' "${file}"
  yq e -i '.spec.template.spec.containers[1].volumeMounts += ["{{ with .Values.metrics.extraVolumeMounts }}{{ toYaml . | nindent 12 }}{{ end }}"]' "${file}"
  yq e -i '.spec.template.spec.containers[1] += {"__METRICS_LIVENESS_PROBE__": null}' "${file}"
  yq e -i '.spec.template.spec.containers[1] += {"__METRICS_READINESS_PROBE__": null}' "${file}"

  perl -pi -e "s/'{{ if .Values.podAnnotations }}{{ toYaml .Values.podAnnotations \| nindent 8 }}{{ end }}': null/{{ if .Values.podAnnotations }}{{ toYaml .Values.podAnnotations \| nindent 8 }}{{ end }}/g" "${file}"
  perl -pi -e "s/'{{ if .Values.operator.priorityClassName }}priorityClassName: {{ .Values.operator.priorityClassName \| quote }}{{ end }}': null/{{ if .Values.operator.priorityClassName }}priorityClassName: {{ .Values.operator.priorityClassName | quote }}{{ end }}/g" "${file}"
  perl -pi -e "s/- '({{ include \"altinity-clickhouse-operator.operator.loggerEnv\" . \| nindent 12 }})'/\$1/g" "${file}"
  perl -pi -e "s/- '{{ with .Values.operator.env }}{{ toYaml . \| nindent 12 }}{{ end }}'/{{ with .Values.operator.env }}{{ toYaml . \| nindent 12 }}{{ end }}/g" "${file}"
  perl -pi -e "s/- '({{ include \"altinity-clickhouse-operator.metrics.loggerEnv\" . \| nindent 12 }})'/\$1/g" "${file}"
  perl -pi -e "s/- '{{ with .Values.metrics.env }}{{ toYaml . \| nindent 12 }}{{ end }}'/{{ with .Values.metrics.env }}{{ toYaml . \| nindent 12 }}{{ end }}/g" "${file}"
  perl -pi -e "s/- '({{ with .Values.operator.extraVolumeMounts }}{{ toYaml . \| nindent 12 }}{{ end }})'/\$1/g" "${file}"
  perl -pi -e "s/- '({{ with .Values.metrics.extraVolumeMounts }}{{ toYaml . \| nindent 12 }}{{ end }})'/\$1/g" "${file}"
  perl -pi -e "s/- '({{ with .Values.extraVolumes }}{{ toYaml . \| nindent 8 }}{{ end }})'/\$1/g" "${file}"
  perl -0pi -e 's/\n\s*__OPERATOR_LIVENESS_PROBE__: null/\n          {{- with .Values.operator.livenessProbe }}\n          livenessProbe: {{- toYaml . | nindent 12 }}\n          {{- end }}/g' "${file}"
  perl -0pi -e 's/\n\s*__OPERATOR_READINESS_PROBE__: null/\n          {{- with .Values.operator.readinessProbe }}\n          readinessProbe: {{- toYaml . | nindent 12 }}\n          {{- end }}/g' "${file}"
  perl -0pi -e 's/\n\s*__METRICS_LIVENESS_PROBE__: null/\n          {{- with .Values.metrics.livenessProbe }}\n          livenessProbe: {{- toYaml . | nindent 12 }}\n          {{- end }}/g' "${file}"
  perl -0pi -e 's/\n\s*__METRICS_READINESS_PROBE__: null/\n          {{- with .Values.metrics.readinessProbe }}\n          readinessProbe: {{- toYaml . | nindent 12 }}\n          {{- end }}/g' "${file}"
  perl -pi -e 's/(\s+\- name: metrics-exporter)/{{ if .Values.metrics.enabled }}\n$1/g' "${file}"
  perl -pi -e "s/(\s+imagePullSecrets: '\{\{ toYaml \.Values\.imagePullSecrets \| nindent 8 \}\}')/{{ end }}\n\$1/g" "${file}"
  # extraContainers go after the metrics-exporter's closing {{ end }}, so metrics.enabled does not gate them.
  perl -0pi -e 's/\{\{ end \}\}\n(\s*imagePullSecrets:)/{{ end }}\n        {{ with .Values.extraContainers }}{{ toYaml . | nindent 8 }}{{ end }}\n$1/' "${file}"
  perl -0pi -e 's/\n\s*__EXTRA_INIT_CONTAINERS__: null/\n      {{- with .Values.extraInitContainers }}\n      initContainers: {{- toYaml . | nindent 8 }}\n      {{- end }}/g' "${file}"
  perl -pi -e "s/'//g" "${file}"
}

function update_configmap_resource() {
  readonly file="${1}"
  readonly name=$(yq e '.metadata.name' "${file}")
  local data
  data=$(yq e '.data' "${file}")
  
  local name_suffix="${name/etc-clickhouse-operator-/}"
  local name_suffix="${name_suffix/etc-keeper-operator-/keeper-}"
  local camel_cased_name
  camel_cased_name=$(to_camel_case "${name_suffix}")

  # The operator config ConfigMap gets special handling: fullname substitution,
  # config.yaml block-scalar → map conversion (so the configmap-files helper can
  # patch the nested watch.namespaces.include), and the configmap-files helper
  # (which wires in the top-level watchNamespaces value). Every other ConfigMap
  # uses the generic configmap-data helper.
  local data_helper
  if [ "${name}" = "etc-clickhouse-operator-files" ]; then
    local search='name: "clickhouse-operator"'
    local replace="name: '{{ include \"altinity-clickhouse-operator.fullname\" . }}'"
    data=${data/"${search}"/"${replace}"}

    search='config.yaml: |'
    replace='config.yaml:'
    data=${data/"${search}"/"${replace}"}

    data_helper='{{ include "altinity-clickhouse-operator.configmap-files" (list . .Values.configs.files .Values.watchNamespaces) | nindent 2 }}'
  else
    data_helper='{{ include "altinity-clickhouse-operator.configmap-data" (list . .Values.configs.'"${camel_cased_name}"') | nindent 2 }}'
  fi

  yq e -i '.metadata.name |= "{{ printf \"%s-'"${name_suffix}"'\" (include \"altinity-clickhouse-operator.fullname\" .) }}"' "${file}"
  yq e -i '.metadata.namespace |= "{{ include \"altinity-clickhouse-operator.namespace\" . }}"' "${file}"
  yq e -i '.metadata.labels |= "{{ include \"altinity-clickhouse-operator.labels\" . | nindent 4 }}"' "${file}"
  yq e -i '.metadata.annotations |= "{{ include \"altinity-clickhouse-operator.annotations\" . | nindent 4 }}"' "${file}"
  data_helper="${data_helper}" yq e -i '.data |= strenv(data_helper)' "${file}"

  if [ -z "${data}" ]; then
    yq e -i '.configs.'"${camel_cased_name}"' |= null' "${values_yaml}"
  else
    data_arg="${data}" yq e -i '.configs.'"${camel_cased_name}"' |= env(data_arg)' "${values_yaml}"
  fi

  perl -pi -e "s/'//g" "${file}"
}

function update_clusterrolebinding_resource() {
  readonly file="${1}"
  readonly name=$(yq e '.metadata.name' "${file}")

  if [ "${name}" != 'clickhouse-operator-kube-system' ]; then
    echo "do not know how to process ${name} cluster role binding"
    exit 1
  fi

  yq e -i '.metadata.name |= "{{ include \"altinity-clickhouse-operator.fullname\" . }}"' "${file}"
  yq e -i '.metadata.labels |= "{{ include \"altinity-clickhouse-operator.labels\" . | nindent 4 }}"' "${file}"
  yq e -i '.metadata.annotations |= "{{ include \"altinity-clickhouse-operator.annotations\" . | nindent 4 }}"' "${file}"
  yq e -i '.roleRef.name |= "{{ include \"altinity-clickhouse-operator.fullname\" . }}"' "${file}"
  yq e -i '(.subjects[] | select(.kind == "ServiceAccount")) |= with(. ; .name = "{{ include \"altinity-clickhouse-operator.serviceAccountName\" . }}" | .namespace = "{{ include \"altinity-clickhouse-operator.namespace\" . }}")' "${file}"

  printf '%s\n%s\n' '{{- if (and .Values.rbac.create (not .Values.rbac.namespaceScoped)) -}}' "$(cat "${file}")" >"${file}"
  printf '%s\n%s\n' "$(cat "${file}")" '{{- end }}' >"${file}"

  perl -pi -e "s/'//g" "${file}"
}

function update_clusterrole_resource() {
  readonly file="${1}"
  readonly name=$(yq e '.metadata.name' "${file}")

  if [ "${name}" != 'clickhouse-operator-kube-system' ]; then
    echo "do not know how to process ${name} cluster role"
    exit 1
  fi

  yq e -i '.metadata.name |= "{{ include \"altinity-clickhouse-operator.fullname\" . }}"' "${file}"
  yq e -i '.metadata.labels |= "{{ include \"altinity-clickhouse-operator.labels\" . | nindent 4 }}"' "${file}"
  yq e -i '.metadata.annotations |= "{{ include \"altinity-clickhouse-operator.annotations\" . | nindent 4 }}"' "${file}"
  yq e -i '(.rules[] | select(.resourceNames | contains(["clickhouse-operator"])) | .resourceNames) = ["{{ include \"altinity-clickhouse-operator.fullname\" . }}"]' "${file}"

  printf '%s\n%s\n' '{{- if (and .Values.rbac.create (not .Values.rbac.namespaceScoped)) -}}' "$(cat "${file}")" >"${file}"
  printf '%s\n%s\n' "$(cat "${file}")" '{{- end }}' >"${file}"

  perl -pi -e "s/'//g" "${file}"
}

function update_rolebinding_resource() {
  readonly file="${1}"
  readonly name=$(yq e '.metadata.name' "${file}")

  if [ "${name}" != 'clickhouse-operator' ]; then
    echo "do not know how to process ${name} role binding"
    exit 1
  fi

  yq e -i '.metadata.name |= "{{ include \"altinity-clickhouse-operator.fullname\" . }}"' "${file}"
  yq e -i '.metadata.namespace |= "{{ include \"altinity-clickhouse-operator.namespace\" . }}"' "${file}"
  yq e -i '.metadata.labels |= "{{ include \"altinity-clickhouse-operator.labels\" . | nindent 4 }}"' "${file}"
  yq e -i '.metadata.annotations |= "{{ include \"altinity-clickhouse-operator.annotations\" . | nindent 4 }}"' "${file}"
  yq e -i '.roleRef.name |= "{{ include \"altinity-clickhouse-operator.fullname\" . }}"' "${file}"
  yq e -i '(.subjects[] | select(.kind == "ServiceAccount")) |= with(. ; .name = "{{ include \"altinity-clickhouse-operator.serviceAccountName\" . }}" | .namespace = "{{ include \"altinity-clickhouse-operator.namespace\" . }}")' "${file}"

  printf '%s\n%s\n' '{{- if (and .Values.rbac.create .Values.rbac.namespaceScoped) -}}' "$(cat "${file}")" >"${file}"
  printf '%s\n%s\n' "$(cat "${file}")" '{{- end }}' >"${file}"

  perl -pi -e "s/'//g" "${file}"
}

function update_role_resource() {
  readonly file="${1}"
  readonly name=$(yq e '.metadata.name' "${file}")

  if [ "${name}" != 'clickhouse-operator' ]; then
    echo "do not know how to process ${name} role"
    exit 1
  fi

  yq e -i '.metadata.name |= "{{ include \"altinity-clickhouse-operator.fullname\" . }}"' "${file}"
  yq e -i '.metadata.namespace |= "{{ include \"altinity-clickhouse-operator.namespace\" . }}"' "${file}"
  yq e -i '.metadata.labels |= "{{ include \"altinity-clickhouse-operator.labels\" . | nindent 4 }}"' "${file}"
  yq e -i '.metadata.annotations |= "{{ include \"altinity-clickhouse-operator.annotations\" . | nindent 4 }}"' "${file}"
  yq e -i '(.rules[] | select(.resourceNames | contains(["clickhouse-operator"])) | .resourceNames) = ["{{ include \"altinity-clickhouse-operator.fullname\" . }}"]' "${file}"

  printf '%s\n%s\n' '{{- if (and .Values.rbac.create .Values.rbac.namespaceScoped) -}}' "$(cat "${file}")" >"${file}"
  printf '%s\n%s\n' "$(cat "${file}")" '{{- end }}' >"${file}"

  perl -pi -e "s/'//g" "${file}"
}

function update_serviceaccount_resource() {
  readonly file="${1}"
  readonly name=$(yq e '.metadata.name' "${file}")

  if [ "${name}" != 'clickhouse-operator' ]; then
    echo "do not know how to process ${name} service account"
    exit 1
  fi

  yq e -i '.metadata.name |= "{{ include \"altinity-clickhouse-operator.serviceAccountName\" . }}"' "${file}"
  yq e -i '.metadata.namespace |= "{{ include \"altinity-clickhouse-operator.namespace\" . }}"' "${file}"
  yq e -i '.metadata.labels |= "{{ include \"altinity-clickhouse-operator.labels\" . | nindent 4 }}"' "${file}"
  yq e -i '.metadata.annotations |= "{{ include \"altinity-clickhouse-operator.annotations\" . | nindent 4 }}{{ if .Values.serviceAccount.annotations }}{{ toYaml .Values.serviceAccount.annotations | nindent 4 }}{{ end }}"' "${file}"

  printf '%s\n%s\n' '{{- if .Values.serviceAccount.create -}}' "$(cat "${file}")" >"${file}"
  printf '%s\n%s\n' "$(cat "${file}")" '{{- end -}}' >"${file}"

  perl -pi -e "s/'//g" "${file}"
}

function update_secret_resource() {
  readonly file="${1}"
  readonly name=$(yq e '.metadata.name' "${file}")

  if [ "${name}" != 'clickhouse-operator' ]; then
    echo "do not know how to process ${name} secret"
    exit 1
  fi

  yq e -i '.metadata.name |= "{{ include \"altinity-clickhouse-operator.fullname\" . }}"' "${file}"
  yq e -i '.metadata.namespace |= "{{ include \"altinity-clickhouse-operator.namespace\" . }}"' "${file}"
  yq e -i '.metadata.labels |= "{{ include \"altinity-clickhouse-operator.labels\" . | nindent 4 }}"' "${file}"
  yq e -i '.metadata.annotations |= "{{ include \"altinity-clickhouse-operator.annotations\" . | nindent 4 }}"' "${file}"

  yq e -i '.data.username |= "{{ .Values.secret.username | b64enc }}"' "${file}"
  yq e -i '.data.password |= "{{ .Values.secret.password | b64enc }}"' "${file}"

  readonly username=$(yq e '.stringData.username' "${file}")
  yq e -i '.secret.username |= "'"${username}"'"' "${values_yaml}"

  readonly password=$(yq e '.stringData.password' "${file}")
  yq e -i '.secret.password |= "'"${password}"'"' "${values_yaml}"

  yq e -i 'del(.stringData)' "${file}"

  printf '%s\n%s\n' '{{- if .Values.secret.create -}}' "$(cat "${file}")" >"${file}"
  printf '%s\n%s\n' "$(cat "${file}")" '{{- end -}}' >"${file}"

  perl -pi -e "s/'//g" "${file}"
}

function to_camel_case() {
  readonly str="${1}"
  echo "${str}" | awk -F - '{printf "%s", $1; for(i=2; i<=NF; i++) printf "%s", toupper(substr($i,1,1)) substr($i,2); print"";}'
}

function get_abs_filename() {
  readonly filename="${1}"
  echo "$(cd "$(dirname "${filename}")" && pwd)/$(basename "${filename}")"
}

check_required_tools
main
