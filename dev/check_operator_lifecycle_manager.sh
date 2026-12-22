#!/usr/bin/env bash
# OLM (OpenShift / OperatorHub) install check of the operator bundle, built from the local source tree.
#
# Runs against the current kubectl context (minikube in CI, OrbStack or minikube locally):
#   1. builds operator and metrics-exporter images from the working tree
#   2. renders the OperatorHub bundle (CSV + CRDs) with deploy/builder/operatorhub.sh, pointed to the local images
#   3. pushes all images to a temporary plain-HTTP registry (registry:2 docker container on this host)
#   4. installs OLM with `operator-sdk olm install` (when missing) and the bundle with `operator-sdk run bundle`
#   5. checks that the init container created the default ConfigMaps and the Secret,
#      that both containers see them, that a CHI gets the default config files,
#      and that user edits of the ConfigMaps survive an operator pod restart
#
# Needs docker, kubectl, operator-sdk, yq (mikefarah v4), envsubst, rsync.
# The bundle image is pulled by operator-sdk on this host, by opm in a pod and by the node (bundle unpack job always
# pulls a tagged image), so all three must reach the registry by one address and the node must allow plain HTTP for it.
# For minikube (docker driver) the registry container gets a fixed IP in the minikube docker network:
#   minikube start --insecure-registry 192.168.49.100:5000
# OrbStack Kubernetes (orb start k8s) pulls with the OrbStack docker engine, which reaches the registry container
# by its OrbStack DNS name. Allow plain HTTP for it once in ~/.orbstack/config/docker.json and restart OrbStack:
#   { "insecure-registries": ["clickhouse-operator-olm-registry.orb.local:5000"] }
# On macOS the host can not reach container IPs, so for minikube under OrbStack use the same DNS name:
#   minikube start --insecure-registry clickhouse-operator-olm-registry.orb.local:5000
#   REGISTRY_IN_CLUSTER=clickhouse-operator-olm-registry.orb.local:5000 dev/check_operator_lifecycle_manager.sh
# For other clusters run your own registry reachable by that address and set REGISTRY_IN_CLUSTER.
#
#   REGISTRY_IP          fixed IP of the registry container in the minikube docker network, default 192.168.49.100
#   REGISTRY_IN_CLUSTER  registry address as this host, the node and pods reach it,
#                        default ${REGISTRY_IP}:5000 for minikube, clickhouse-operator-olm-registry.orb.local:5000 for orbstack
#
# Usage: dev/check_operator_lifecycle_manager.sh
#   KEEP=yes             keep the installed operator, the registry and OLM after the check, for debugging
#   SKIP_BUILD=yes       do not build images, use already built altinity/clickhouse-operator:<release> and altinity/metrics-exporter:<release>

set -euo pipefail

SRC_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
VERSION="$(cat "${SRC_ROOT}/release")"
OLM_VERSION="${OLM_VERSION:-v0.46.0}"
KEEP="${KEEP:-no}"
SKIP_BUILD="${SKIP_BUILD:-no}"

NAMESPACE="clickhouse-operator-olm"
KUBE_CONTEXT="$(kubectl config current-context)"

# The host pushes by localhost:${REGISTRY_PORT}; port 5000 is taken by AirPlay Receiver on macOS
REGISTRY_CONTAINER="clickhouse-operator-olm-registry"
REGISTRY_PORT="5001"
REGISTRY_IP="${REGISTRY_IP:-192.168.49.100}"

OPERATOR_IMAGE="altinity/clickhouse-operator:${VERSION}"
METRICS_EXPORTER_IMAGE="altinity/metrics-exporter:${VERSION}"
BUNDLE_IMAGE="altinity/clickhouse-operator-bundle:${VERSION}"

WORK_DIR="$(mktemp -d)"
OLM_INSTALLED_HERE="no"

function dump_diagnostics() {
    echo "=== check failed, diagnostics ==="
    kubectl get csv,subscription,installplan,catalogsource,pods,cm,secret -n "${NAMESPACE}" -o wide || true
    kubectl get events -n "${NAMESPACE}" --sort-by=.lastTimestamp | tail -40 || true
    for pod in $(kubectl get pods -n "${NAMESPACE}" -o name 2>/dev/null); do
        echo "--- logs ${pod}"
        kubectl logs -n "${NAMESPACE}" "${pod}" --all-containers --prefix --tail=60 || true
    done
}

function cleanup() {
    local exit_code=$?
    if [[ "${exit_code}" != "0" ]]; then
        dump_diagnostics
    fi
    if [[ "${KEEP}" == "yes" ]]; then
        echo "KEEP=yes: keep namespace ${NAMESPACE}, registry container ${REGISTRY_CONTAINER} and OLM"
    else
        # Delete the CHI while the operator still runs, otherwise its finalizer blocks the namespace deletion
        kubectl delete chi --all -n "${NAMESPACE}" --timeout=180s || true
        # CRDs are cluster-wide and may serve other operator installations: keep them
        operator-sdk cleanup clickhouse --namespace "${NAMESPACE}" --delete-crds=false --timeout 2m || true
        kubectl delete namespace "${NAMESPACE}" --ignore-not-found --wait=false || true
        docker rm -f "${REGISTRY_CONTAINER}" >/dev/null 2>&1 || true
        if [[ "${OLM_INSTALLED_HERE}" == "yes" ]]; then
            operator-sdk olm uninstall --version "${OLM_VERSION}" || true
        fi
    fi
    rm -rf "${WORK_DIR}"
    exit "${exit_code}"
}
trap cleanup EXIT

echo "=== kubectl context: ${KUBE_CONTEXT}, $(operator-sdk version | cut -d, -f1)"

echo "=== Start the local registry ${REGISTRY_CONTAINER}"
docker rm -f "${REGISTRY_CONTAINER}" >/dev/null 2>&1 || true
if docker inspect "${KUBE_CONTEXT}" >/dev/null 2>&1; then
    # minikube docker driver: the node container is named after the profile (= context)
    MINIKUBE_NETWORK="$(docker inspect -f '{{range $name, $_ := .NetworkSettings.Networks}}{{$name}}{{end}}' "${KUBE_CONTEXT}")"
    docker run -d --name "${REGISTRY_CONTAINER}" --network "${MINIKUBE_NETWORK}" --ip "${REGISTRY_IP}" -p "${REGISTRY_PORT}:5000" registry:2 >/dev/null
    REGISTRY_IN_CLUSTER="${REGISTRY_IN_CLUSTER:-${REGISTRY_IP}:5000}"
else
    if [[ "${KUBE_CONTEXT}" == "orbstack" ]]; then
        REGISTRY_IN_CLUSTER="${REGISTRY_IN_CLUSTER:-${REGISTRY_CONTAINER}.orb.local:5000}"
        # OrbStack Kubernetes pulls with this docker engine: it must allow plain HTTP for the registry
        if ! docker info --format '{{json .RegistryConfig.IndexConfigs}}' | grep "\"${REGISTRY_IN_CLUSTER}\"" >/dev/null; then
            echo "Add \"insecure-registries\": [\"${REGISTRY_IN_CLUSTER}\"] to ~/.orbstack/config/docker.json and restart OrbStack" >&2
            exit 1
        fi
    fi
    docker run -d --name "${REGISTRY_CONTAINER}" -p "${REGISTRY_PORT}:5000" registry:2 >/dev/null
    : "${REGISTRY_IN_CLUSTER:?set REGISTRY_IN_CLUSTER to the address the cluster and this host reach the registry by}"
fi
echo "registry: localhost:${REGISTRY_PORT} from this host, ${REGISTRY_IN_CLUSTER} from the cluster"

if [[ "${SKIP_BUILD}" != "yes" ]]; then
    echo "=== Build operator and metrics-exporter images from the working tree"
    GO_VERSION="$(grep '^go ' "${SRC_ROOT}/go.mod" | awk '{print $2}')"
    GIT_SHA="$(git -C "${SRC_ROOT}" rev-parse --short HEAD)"
    docker build -f "${SRC_ROOT}/dockerfile/operator/Dockerfile" --build-arg GO_VERSION="${GO_VERSION}" --build-arg GIT_SHA="${GIT_SHA}" --build-arg GOFIPS140=v1.0.0 -t "${OPERATOR_IMAGE}" "${SRC_ROOT}"
    docker build -f "${SRC_ROOT}/dockerfile/metrics-exporter/Dockerfile" --build-arg GO_VERSION="${GO_VERSION}" --build-arg GIT_SHA="${GIT_SHA}" --build-arg GOFIPS140=v1.0.0 -t "${METRICS_EXPORTER_IMAGE}" "${SRC_ROOT}"
fi

echo "=== Render the OperatorHub bundle ${VERSION} from the working tree"
# operatorhub.sh writes into deploy/operatorhub/<version>, so render in a copy and keep the working tree clean
rsync -a --exclude .git --exclude vendor --exclude 'deploy/operatorhub/[0-9]*' "${SRC_ROOT}/" "${WORK_DIR}/src/"
(cd "${WORK_DIR}/src" && ./deploy/builder/operatorhub.sh >/dev/null)
mkdir -p "${WORK_DIR}/bundle/manifests" "${WORK_DIR}/bundle/metadata"
cp "${WORK_DIR}/src/deploy/operatorhub/${VERSION}/"*.yaml "${WORK_DIR}/bundle/manifests/"
cp "${WORK_DIR}/src/deploy/operatorhub/metadata/annotations.yaml" "${WORK_DIR}/bundle/metadata/"
CSV_FILE="${WORK_DIR}/bundle/manifests/clickhouse-operator.v${VERSION}.clusterserviceversion.yaml"
# Pull the images built here from the local registry instead of the released ones from Docker Hub.
# replaces/skips name older CSVs which are not in the one-bundle test catalog.
sed -i.bak \
    -e "s|docker.io/${OPERATOR_IMAGE}|${REGISTRY_IN_CLUSTER}/${OPERATOR_IMAGE}|g" \
    -e "s|docker.io/${METRICS_EXPORTER_IMAGE}|${REGISTRY_IN_CLUSTER}/${METRICS_EXPORTER_IMAGE}|g" \
    "${CSV_FILE}"
rm -f "${CSV_FILE}.bak"
yq -i 'del(.spec.replaces) | del(.spec.skips)' "${CSV_FILE}"
grep -n "image: " "${CSV_FILE}"
operator-sdk bundle validate "${WORK_DIR}/bundle"

echo "=== Build the bundle image"
{
    echo "FROM scratch"
    yq '.annotations | to_entries | .[] | "LABEL " + .key + "=" + (.value | @json)' "${WORK_DIR}/bundle/metadata/annotations.yaml"
    echo "COPY manifests /manifests/"
    echo "COPY metadata /metadata/"
} > "${WORK_DIR}/bundle/bundle.Dockerfile"
docker build -q -f "${WORK_DIR}/bundle/bundle.Dockerfile" -t "${BUNDLE_IMAGE}" "${WORK_DIR}/bundle"

echo "=== Push images to the local registry ${REGISTRY_CONTAINER}"
for image in "${OPERATOR_IMAGE}" "${METRICS_EXPORTER_IMAGE}" "${BUNDLE_IMAGE}"; do
    docker tag "${image}" "localhost:${REGISTRY_PORT}/${image}"
    docker push -q "localhost:${REGISTRY_PORT}/${image}"
done

echo "=== Install OLM ${OLM_VERSION} when missing"
if operator-sdk olm status >/dev/null 2>&1; then
    echo "OLM is already installed"
else
    operator-sdk olm install --version "${OLM_VERSION}" --timeout 5m
    OLM_INSTALLED_HERE="yes"
fi

echo "=== Install the bundle with OLM into namespace ${NAMESPACE}"
kubectl create namespace "${NAMESPACE}"
# Waits for the CSV to reach phase Succeeded, fails otherwise.
# operator-sdk unpacks the bundle into bundle-<random> in the current folder and leaves it on failure: run it in WORK_DIR
cd "${WORK_DIR}"
operator-sdk run bundle "${REGISTRY_IN_CLUSTER}/${BUNDLE_IMAGE}" \
    --namespace "${NAMESPACE}" \
    --install-mode OwnNamespace \
    --use-http \
    --skip-tls-verify \
    --timeout 5m
kubectl rollout status deployment/clickhouse-operator -n "${NAMESPACE}" --timeout=180s

echo "=== Check the init container created the default ConfigMaps and the Secret"
for configmap in \
    etc-clickhouse-operator-files \
    etc-clickhouse-operator-confd-files \
    etc-clickhouse-operator-configd-files \
    etc-clickhouse-operator-templatesd-files \
    etc-clickhouse-operator-usersd-files \
    etc-keeper-operator-confd-files \
    etc-keeper-operator-configd-files \
    etc-keeper-operator-templatesd-files \
    etc-keeper-operator-usersd-files; do
    kubectl get configmap "${configmap}" -n "${NAMESPACE}" -o name
done
kubectl get configmap etc-clickhouse-operator-files -n "${NAMESPACE}" -o jsonpath='{.data.config\.yaml}' | grep "clickhouse-operator" >/dev/null
kubectl get secret clickhouse-operator -n "${NAMESPACE}" -o jsonpath='{.data.password}' | grep . >/dev/null

echo "=== Check both containers see the ConfigMaps and the operator read config.yaml and the Secret"
OPERATOR_POD="$(kubectl get pod -n "${NAMESPACE}" -l app=clickhouse-operator -o name | head -1)"
for container in clickhouse-operator metrics-exporter; do
    kubectl exec -n "${NAMESPACE}" "${OPERATOR_POD}" -c "${container}" -- bash -c '
        test -f /etc/clickhouse-operator/config.yaml &&
        test -f /etc/clickhouse-operator/chi/config.d/01-clickhouse-01-listen.xml &&
        test -f /etc/clickhouse-operator/chi/users.d/01-clickhouse-operator-profile.xml &&
        test -f /etc/clickhouse-operator/chk/keeper_config.d/01-keeper-01-default-config.xml'
    echo "${container}: default config files are mounted"
done
# The operator reads the Secret a bit after start
for attempt in $(seq 1 12); do
    if kubectl logs -n "${NAMESPACE}" "${OPERATOR_POD}" -c clickhouse-operator | grep "Password read from the secret: '${NAMESPACE}/clickhouse-operator'" >/dev/null; then
        break
    fi
    if [[ "${attempt}" == "12" ]]; then
        echo "operator did not read Secret ${NAMESPACE}/clickhouse-operator"
        exit 1
    fi
    sleep 5
done

echo "=== Check a CHI gets the default config files"
kubectl apply -n "${NAMESPACE}" -f "${SRC_ROOT}/docs/chi-examples/01-simple-layout-01-1shard-1repl.yaml"
for attempt in $(seq 1 24); do
    if kubectl get configmap chi-simple-01-common-configd chi-simple-01-common-usersd -n "${NAMESPACE}" >/dev/null 2>&1; then
        break
    fi
    if [[ "${attempt}" == "24" ]]; then
        echo "CHI ConfigMaps chi-simple-01-common-configd and chi-simple-01-common-usersd were not created"
        exit 1
    fi
    sleep 5
done
kubectl get configmap chi-simple-01-common-configd -n "${NAMESPACE}" -o json | yq -e '.data | has("01-clickhouse-01-listen.xml")'
kubectl get configmap chi-simple-01-common-usersd -n "${NAMESPACE}" -o json | yq -e '.data | has("01-clickhouse-operator-profile.xml")'

echo "=== Check user edits of ConfigMaps and the Secret survive an operator pod restart"
PASSWORD_BEFORE="$(kubectl get secret clickhouse-operator -n "${NAMESPACE}" -o jsonpath='{.data.password}')"
kubectl patch configmap etc-clickhouse-operator-configd-files -n "${NAMESPACE}" --type merge \
    -p '{"data":{"99-check-olm.xml":"<clickhouse><max_connections>4097</max_connections></clickhouse>"}}'
kubectl delete -n "${NAMESPACE}" "${OPERATOR_POD}" --wait=true
kubectl rollout status deployment/clickhouse-operator -n "${NAMESPACE}" --timeout=180s
OPERATOR_POD="$(kubectl get pod -n "${NAMESPACE}" -l app=clickhouse-operator --field-selector=status.phase=Running -o name | head -1)"
kubectl logs -n "${NAMESPACE}" "${OPERATOR_POD}" -c create-default-configmaps-secret | grep "ConfigMap ${NAMESPACE}/etc-clickhouse-operator-configd-files already exists, keep it" >/dev/null
[[ "${PASSWORD_BEFORE}" == "$(kubectl get secret clickhouse-operator -n "${NAMESPACE}" -o jsonpath='{.data.password}')" ]]
kubectl exec -n "${NAMESPACE}" "${OPERATOR_POD}" -c clickhouse-operator -- bash -c 'test -f /etc/clickhouse-operator/chi/config.d/99-check-olm.xml'
for attempt in $(seq 1 30); do
    if kubectl get configmap chi-simple-01-common-configd -n "${NAMESPACE}" -o json | yq -e '.data | has("99-check-olm.xml")' >/dev/null 2>&1; then
        break
    fi
    if [[ "${attempt}" == "30" ]]; then
        echo "user edit 99-check-olm.xml did not reach CHI ConfigMap chi-simple-01-common-configd"
        exit 1
    fi
    sleep 5
done

echo "=== OLM bundle check passed"
