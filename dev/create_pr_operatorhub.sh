#!/bin/bash
set -euo pipefail
#
# create_pr_operatorhub.sh — Publishes a released version to OperatorHub.io and the OpenShift community catalog.
# Run it by hand after the release: locally, or with the create_pr_operatorhub workflow.
#
# It takes the bundle committed to master (see dev/build_operatorhub_manifest.sh) and, for each catalog repo:
#   1. Forks it into the account gh is logged in to, and resets main of the fork to the upstream
#   2. Pushes branch clickhouse-<version> with the bundle to the fork
#   3. Opens a PR to the upstream
# A catalog that already has the version, or an open PR with it, is skipped, so the script can be run again.
#
# Catalog bots merge such a PR within hours, so nothing is published before the GitHub release and its images exist.
#
# Prerequisites: gh, authenticated with scopes "repo" (or "public_repo") and "workflow"; git; curl.
# Locally git uses SSH, in GitHub Actions the token of gh.
#
# Environment:
#   DRY_RUN=1 — prepare the commits and show them, but do not touch forks and do not open PRs

SRC_REPO="Altinity/clickhouse-operator"
CATALOGS=(
    "k8s-operatorhub/community-operators"
    "redhat-openshift-ecosystem/community-operators-prod"
)
DRY_RUN="${DRY_RUN:-}"

CUR_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" >/dev/null 2>&1 && pwd)"
SRC_ROOT="$(realpath "${CUR_DIR}/..")"

WORK_DIR="$(mktemp -d)"
trap 'rm -rf "${WORK_DIR}"' EXIT

function fail() {
    echo "ERROR: $*" >&2
    exit 1
}

GIT=(git)
GITHUB_URL="git@github.com:"
if [[ -n "${GITHUB_ACTIONS:-}" ]]; then
    GIT=(git -c credential.helper= -c "credential.helper=!gh auth git-credential")
    GITHUB_URL="https://github.com/"
fi

# ---------------------------------------------------------------- what to publish

git -C "${SRC_ROOT}" fetch --quiet origin master
MASTER="$(git -C "${SRC_ROOT}" rev-parse FETCH_HEAD)"
VERSION="$(git -C "${SRC_ROOT}" show "${MASTER}:release")"
TITLE="operator clickhouse (${VERSION})"
BRANCH="clickhouse-${VERSION}"

git -C "${SRC_ROOT}" cat-file -e "${MASTER}:deploy/operatorhub/${VERSION}" 2>/dev/null \
    || fail "master has no deploy/operatorhub/${VERSION}, run dev/build_operatorhub_manifest.sh and merge the result"
git -C "${SRC_ROOT}" archive "${MASTER}" deploy/operatorhub | tar -x -C "${WORK_DIR}"
BUNDLE="${WORK_DIR}/deploy/operatorhub"

[[ "$(gh release view "release-${VERSION}" -R "${SRC_REPO}" --json isDraft --jq .isDraft 2>/dev/null)" == "false" ]] \
    || fail "release-${VERSION} is not published in ${SRC_REPO}"
for IMAGE in clickhouse-operator metrics-exporter; do
    curl -fsS -o /dev/null "https://hub.docker.com/v2/repositories/altinity/${IMAGE}/tags/${VERSION}" \
        || fail "image altinity/${IMAGE}:${VERSION} is not found"
done

# ---------------------------------------------------------------- on whose behalf

LOGIN="$(gh api user --jq .login)"
# The catalogs require a signed-off commit
AUTHOR_NAME="$(git config user.name || echo "${LOGIN}")"
AUTHOR_EMAIL="$(git config user.email || gh api user --jq '"\(.id)+\(.login)@users.noreply.github.com"')"

echo "Publish ${VERSION} from master ${MASTER:0:9} as ${LOGIN} (${AUTHOR_NAME} <${AUTHOR_EMAIL}>) to:"
printf '  https://github.com/%s\n' "${CATALOGS[@]}"
if [[ -z "${DRY_RUN}" && -t 0 ]]; then
    read -r -p "Press enter to create PRs, Ctrl-C to cancel "
fi

# ---------------------------------------------------------------- publish

# GitHub creates a fork in the background
function wait_for_fork() {
    local fork="$1"
    for _ in {1..60}; do
        if gh api "repos/${fork}/git/ref/heads/main" >/dev/null 2>&1; then
            return
        fi
        sleep 5
    done
    fail "fork ${fork} is not ready"
}

function publish() {
    local catalog="$1"
    local fork="${LOGIN}/${catalog#*/}"
    local clone="${WORK_DIR}/${catalog#*/}"
    local target="operators/clickhouse/${VERSION}"

    echo ""
    echo "== ${catalog}"

    if gh api "repos/${catalog}/contents/${target}" >/dev/null 2>&1; then
        echo "Skip: ${VERSION} is already published"
        return
    fi
    local open_pr
    open_pr="$(gh pr list -R "${catalog}" --state open --search "\"${TITLE}\" in:title" --json url --jq '.[0].url // empty')"
    if [[ -n "${open_pr}" ]]; then
        echo "Skip: PR is already open: ${open_pr}"
        return
    fi

    # The catalogs are large: take the history without files, and check out only what is needed
    "${GIT[@]}" clone --quiet --filter=blob:none --sparse --single-branch --branch main "${GITHUB_URL}${catalog}.git" "${clone}"
    "${GIT[@]}" -C "${clone}" sparse-checkout set operators/clickhouse docs
    "${GIT[@]}" -C "${clone}" checkout --quiet -b "${BRANCH}"

    mkdir -p "${clone}/${target}/manifests" "${clone}/${target}/metadata"
    cp "${BUNDLE}/${VERSION}/"*.yaml "${clone}/${target}/manifests/"
    cp "${BUNDLE}/metadata/"* "${clone}/${target}/metadata/"
    cp "${BUNDLE}/ci.yaml" "${clone}/operators/clickhouse/ci.yaml"
    git -C "${clone}" add operators/clickhouse
    git -C "${clone}" -c user.name="${AUTHOR_NAME}" -c user.email="${AUTHOR_EMAIL}" commit --quiet -s -m "${TITLE}"
    git -C "${clone}" show --stat --format='%h %an <%ae>%n%B' HEAD

    if [[ -n "${DRY_RUN}" ]]; then
        echo "Dry run: ${fork}:${BRANCH} is not pushed, PR is not created"
        return
    fi

    # With main of the fork up to date, only the new commit is left to push
    gh repo fork "${catalog}" --clone=false --default-branch-only
    wait_for_fork "${fork}"
    gh repo sync "${fork}" --branch main --force
    "${GIT[@]}" -C "${clone}" push --quiet --force "${GITHUB_URL}${fork}.git" "${BRANCH}"

    local body=(--body "https://github.com/${SRC_REPO}/releases/tag/release-${VERSION}")
    if [[ -f "${clone}/docs/pull_request_template.md" ]]; then
        body=(--body-file "${clone}/docs/pull_request_template.md")
    fi
    gh pr create -R "${catalog}" --base main --head "${LOGIN}:${BRANCH}" --title "${TITLE}" "${body[@]}"
}

for CATALOG in "${CATALOGS[@]}"; do
    publish "${CATALOG}"
done
