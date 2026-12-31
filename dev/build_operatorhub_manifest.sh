#!/bin/bash
set -euo pipefail
#
# build_operatorhub_manifest.sh — Generates the OperatorHub bundle of the current release (CSV and CRDs)
# into deploy/operatorhub/<version>. Local only: commits and publishes nothing.
#
# Runs in .github/workflows/build_operatorhub_manifest.yaml on a PR from a release branch to master, which commits
# the result to the release branch. After the release, dev/create_pr_operatorhub.sh publishes it from master.
#
# Prerequisites: yq (mikefarah), envsubst

CUR_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" >/dev/null 2>&1 && pwd)"
SRC_ROOT="$(realpath "${CUR_DIR}/..")"
VERSION="$(cat "${SRC_ROOT}/release")"
BUNDLE="deploy/operatorhub/${VERSION}"
CSV="${BUNDLE}/clickhouse-operator.v${VERSION}.clusterserviceversion.yaml"

cd "${SRC_ROOT}"

COMMITTED_CREATED_AT="$(git show "HEAD:${CSV}" 2>/dev/null | yq '.metadata.annotations.createdAt // ""' || true)"

rm -rf "${BUNDLE}"
./deploy/builder/operatorhub.sh

# operatorhub.sh does not stop on errors, so check what it has built
if [[ "$(yq '.metadata.name' "${CSV}")" != "clickhouse-operator.v${VERSION}" ]]; then
    echo "ERROR: ${CSV} is not built correctly" >&2
    exit 1
fi

# createdAt is new on every build. Keep the committed one when nothing else has changed, so a rebuild is not a diff
if [[ -n "${COMMITTED_CREATED_AT}" ]]; then
    BUILT_CREATED_AT="$(yq '.metadata.annotations.createdAt' "${CSV}")"
    CREATED_AT="${COMMITTED_CREATED_AT}" yq -i '.metadata.annotations.createdAt = strenv(CREATED_AT)' "${CSV}"
    if [[ -n "$(git status --porcelain -- "${BUNDLE}")" ]]; then
        CREATED_AT="${BUILT_CREATED_AT}" yq -i '.metadata.annotations.createdAt = strenv(CREATED_AT)' "${CSV}"
    fi
fi

echo "Bundle is ready: ${BUNDLE}"
git status --short -- "${BUNDLE}"
