#!/bin/bash
# Go coverage plumbing for e2e runs. Needs only kubectl (+ `go` for collect), so it works against any
# kube context (orbstack locally, minikube in CI). Instrumented pods write counters into the node
# hostPath HOST_DIR (see util._inject_coverage_into_rendered_manifest).
#
#   coverage.sh reset            wipe HOST_DIR on the node and make it world-writable (operator runs as nobody), run before the tests
#   coverage.sh collect <out>    stop operators (SIGTERM flushes counters), fetch HOST_DIR,
#                                write <out>/covdata (merged) and <out>/e2e.out (text profile)
set -euo pipefail

KUBECTL=${KUBECTL_CMD:-kubectl}
HOST_DIR=/tmp/clickhouse-operator-coverage
HELPER_POD=clickhouse-operator-coverage-helper
HELPER_NAMESPACE=default
# Binaries the tests run directly on the host write here (GOCOVERDIR set by tests/e2e/settings.py).
HOST_RUN_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)/_coverage_/e2e-host"

# Short-lived root pod with HOST_DIR mounted at /coverage.
start_helper() {
  $KUBECTL delete pod "${HELPER_POD}" -n "${HELPER_NAMESPACE}" --ignore-not-found --wait >/dev/null
  $KUBECTL apply -n "${HELPER_NAMESPACE}" -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: ${HELPER_POD}
spec:
  terminationGracePeriodSeconds: 0
  containers:
    - name: helper
      image: busybox:1.36
      command: ["sleep", "3600"]
      volumeMounts:
        - name: coverage
          mountPath: /coverage
  volumes:
    - name: coverage
      hostPath:
        path: ${HOST_DIR}
        type: DirectoryOrCreate
YAML
  $KUBECTL wait pod "${HELPER_POD}" -n "${HELPER_NAMESPACE}" --for=condition=Ready --timeout=180s >/dev/null
}

stop_helper() {
  $KUBECTL delete pod "${HELPER_POD}" -n "${HELPER_NAMESPACE}" --ignore-not-found --wait=false >/dev/null
}

case "${1:-}" in
reset)
  start_helper
  trap stop_helper EXIT
  $KUBECTL exec "${HELPER_POD}" -n "${HELPER_NAMESPACE}" -- sh -c 'rm -rf /coverage/* /coverage/.[!.]* && chmod 1777 /coverage'
  rm -rf "${HOST_RUN_DIR}"
  ;;
collect)
  OUT_DIR=${2:?usage: coverage.sh collect <out_dir>}
  rm -rf "${OUT_DIR}"
  mkdir -p "${OUT_DIR}/raw" "${HOST_RUN_DIR}"

  # Counters are only written on clean exit and every few seconds, so stop the operators first.
  for ns in $($KUBECTL get deployment -A --field-selector metadata.name=clickhouse-operator \
      -o jsonpath='{range .items[*]}{.metadata.namespace}{"\n"}{end}'); do
    $KUBECTL scale deployment clickhouse-operator -n "${ns}" --replicas=0
  done
  $KUBECTL wait pod -A -l app=clickhouse-operator --for=delete --timeout=180s || true

  start_helper
  trap stop_helper EXIT
  $KUBECTL exec "${HELPER_POD}" -n "${HELPER_NAMESPACE}" -- tar -C /coverage -cf - . | tar -C "${OUT_DIR}/raw" -xf -

  # Leaf dirs holding a covmeta.* file are the per-pod, per-container GOCOVERDIRs.
  INPUT_DIRS=$(find "${OUT_DIR}/raw" "${HOST_RUN_DIR}" -name 'covmeta.*' 2>/dev/null -exec dirname {} \; | sort -u | paste -sd, -)
  if [[ -z "${INPUT_DIRS}" ]]; then
    echo "no e2e coverage data found in ${HOST_DIR} (images built without GO_COVER=yes or tests did not install the operator)" >&2
    exit 0
  fi
  mkdir -p "${OUT_DIR}/covdata"
  go tool covdata merge -i="${INPUT_DIRS}" -o="${OUT_DIR}/covdata"
  go tool covdata textfmt -i="${OUT_DIR}/covdata" -o="${OUT_DIR}/e2e.out"
  echo "e2e coverage profile: ${OUT_DIR}/e2e.out"
  ;;
*)
  echo "usage: $0 reset | collect <out_dir>" >&2
  exit 2
  ;;
esac
