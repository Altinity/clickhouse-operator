#!/bin/bash

# Exit immediately when a command fails
set -o errexit
# Error on unset variables
set -o nounset
# Only exit with zero if all commands of the pipeline exit successfully
set -o pipefail

# Source configuration
CUR_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" >/dev/null 2>&1 && pwd)"
source "${CUR_DIR}/go_build_config.sh"

# Prefer an explicit override or vendored copy. A normal module checkout
# needs neither a separate GOPATH clone nor a pre-populated module cache.
if [[ -z "${CODE_GENERATOR_DIR:-}" ]]; then
    GOPATH="${GOPATH:-$(go env GOPATH)}"
    if [[ -f "${SRC_ROOT}/vendor/k8s.io/code-generator/kube_codegen.sh" ]]; then
        CODE_GENERATOR_DIR="${SRC_ROOT}/vendor/k8s.io/code-generator"
    elif [[ -f "${GOPATH}/src/k8s.io/code-generator/kube_codegen.sh" ]]; then
        CODE_GENERATOR_DIR="${GOPATH}/src/k8s.io/code-generator"
    else
        go -C "${SRC_ROOT}" mod download k8s.io/code-generator
        CODE_GENERATOR_DIR="$(go -C "${SRC_ROOT}" list -m -f '{{.Dir}}' k8s.io/code-generator)"
    fi
fi

echo "Generating code with the following options:"
echo "      SRC_ROOT=${SRC_ROOT}"
echo "      CODE_GENERATOR_DIR=${CODE_GENERATOR_DIR}"

source "${CODE_GENERATOR_DIR}/kube_codegen.sh"

# v0.30's helpers cd here before running go install. Build the tools with
# the operator's go.mod so they use the same Go-compatible x/tools version.
# Both generators below pass an explicit boilerplate path.
KUBE_CODEGEN_ROOT="${SRC_ROOT}"
cd "${SRC_ROOT}"

# gengo v2's package parser logs "W parse.go:769] Making unsupported type entry"
# for every Go type alias it encounters in the package graph (the standard-library
# `any`/`reflect.uncommonType` aliases plus our HookTarget/HookFailurePolicy
# documentation aliases of types.String). The warnings are harmless — gengo doesn't
# need to emit deepcopy for these because no struct field uses them directly. Drop
# them on display so the script's output stays focused on actionable errors.
filter_gengo_noise() {
    grep -Ev '^W.*parse\.go:[0-9]+\] Making unsupported type entry' >&2 || true
}

echo ""
echo "Generate deepcopy helpers for pkg/apis"
kube::codegen::gen_helpers \
    --boilerplate "${SRC_ROOT}/hack/boilerplate.go.txt" \
    "${SRC_ROOT}/pkg/apis" \
    2> >(filter_gengo_noise)

echo ""
echo "Generate client code for clickhouse.altinity.com into ${SRC_ROOT}/pkg/client"
kube::codegen::gen_client \
    --with-watch \
    --one-input-api "clickhouse.altinity.com" \
    --output-dir "${SRC_ROOT}/pkg/client" \
    --output-pkg "${REPO}/pkg/client" \
    --boilerplate "${SRC_ROOT}/hack/boilerplate.go.txt" \
    "${SRC_ROOT}/pkg/apis" \
    2> >(filter_gengo_noise)
