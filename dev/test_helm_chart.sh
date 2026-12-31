#!/usr/bin/env bash
# Rendering tests for the operator Helm chart.
#
# Every assertion is a `helm template` against the local chart, so no cluster, no CRDs and no
# prometheus-operator are needed - this runs in a couple of seconds locally and in CI. It covers
# the parts a `helm install` with default values never reaches: the ServiceMonitor templates are
# gated off by default, so without this they are shipped unrendered and untested.
#
# Usage: dev/test_helm_chart.sh [--skip-docs]
#
#   --skip-docs  Do not run the README drift check. That check regenerates README.md in place,
#                so callers which must not touch the working tree (the e2e suite) pass this.

set -u

skip_docs="no"
for arg in "$@"; do
    case "${arg}" in
        --skip-docs) skip_docs="yes" ;;
        *) echo "unknown argument: ${arg}" >&2; exit 2 ;;
    esac
done

CHART="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/deploy/helm/clickhouse-operator"
RELEASE="t"
NS="op"

failures=0
checks=0

# render prints the manifests for the given --set/-f arguments, or the helm error on failure.
render() {
    helm template "${RELEASE}" "${CHART}" -n "${NS}" "$@" 2>&1
}

report() {
    local name="$1" ok="$2" detail="${3:-}"
    checks=$((checks + 1))
    if [[ "${ok}" == "yes" ]]; then
        printf '  ok   %s\n' "${name}"
    else
        failures=$((failures + 1))
        printf '  FAIL %s\n' "${name}"
        [[ -n "${detail}" ]] && printf '       %s\n' "${detail}"
    fi
}

# count_kind <kind> -- <helm args...>
count_kind() {
    local kind="$1"; shift; shift
    render "$@" | grep -c "^kind: ${kind}$"
}

expect_count() {
    local name="$1" kind="$2" want="$3"; shift 3
    local got
    got="$(count_kind "${kind}" -- "$@")"
    if [[ "${got}" == "${want}" ]]; then report "${name}" yes; else report "${name}" no "expected ${want} ${kind}, got ${got}"; fi
}

expect_contains() {
    local name="$1" needle="$2"; shift 2
    if render "$@" | grep -qF -- "${needle}"; then report "${name}" yes; else report "${name}" no "missing: ${needle}"; fi
}

expect_absent() {
    local name="$1" needle="$2"; shift 2
    if render "$@" | grep -qF -- "${needle}"; then report "${name}" no "unexpected: ${needle}"; else report "${name}" yes; fi
}

expect_renders() {
    local name="$1"; shift
    local out
    out="$(render "$@")"
    if [[ $? -eq 0 ]] && ! grep -qE '^Error:' <<<"${out}"; then
        report "${name}" yes
    else
        report "${name}" no "$(grep -m1 -E '^Error:' <<<"${out}")"
    fi
}

echo "chart: ${CHART}"
echo

echo "gating"
expect_count "no ServiceMonitor by default" ServiceMonitor 0
expect_count "serviceMonitor.enabled alone does not enable keeper" ServiceMonitor 1 \
    --set serviceMonitor.enabled=true
expect_count "keeper ServiceMonitor is additive when opted in" ServiceMonitor 2 \
    --set serviceMonitor.enabled=true --set serviceMonitor.keeperMetrics.enabled=true
expect_count "keeperMetrics alone stays off - the outer gate holds" ServiceMonitor 0 \
    --set serviceMonitor.keeperMetrics.enabled=true

echo
echo "keeper ServiceMonitor content"
KEEPER_ON=(--set serviceMonitor.enabled=true --set serviceMonitor.keeperMetrics.enabled=true)
expect_contains "selects operator-managed Keeper Services" "clickhouse-keeper.altinity.com/app: chop" "${KEEPER_ON[@]}"
expect_contains "port name is quoted" 'port: "prometheus"' "${KEEPER_ON[@]}"
expect_contains "namespaceSelector is emitted" "any: true" "${KEEPER_ON[@]}"
expect_contains "named after the release" "-keeper-metrics" "${KEEPER_ON[@]}"
expect_contains "selector is overridable" "clickhouse-keeper.altinity.com/Service: chk" \
    "${KEEPER_ON[@]}" --set 'serviceMonitor.keeperMetrics.selector.clickhouse-keeper\.altinity\.com/Service=chk'

echo
echo "metrics port names"
expect_metrics_ports() {
    local label="$1" operator_port="$2" exporter_port="$3"; shift 3
    local rendered deployment service monitor
    if ! rendered="$(render --set serviceMonitor.enabled=true "$@")"; then
        report "${label} metrics ports render" no "${rendered}"
        return
    fi
    printf -v deployment '["altinity-clickhouse-operator","%s",9999]' "${operator_port}"
    printf -v service '["%s",9999]' "${operator_port}"
    printf -v monitor '["%s"]' "${operator_port}"
    if [[ -n "${exporter_port}" ]]; then
        printf -v deployment '%s\n["metrics-exporter","%s",8888]' "${deployment}" "${exporter_port}"
        printf -v service '["%s",8888]\n%s' "${exporter_port}" "${service}"
        printf -v monitor '["%s"]\n%s' "${exporter_port}" "${monitor}"
    fi

    local got
    got="$(yq -N -o=json -I=0 'select(.kind == "Deployment") | .spec.template.spec.containers[] | .name as $container | .ports[] | [$container, .name, .containerPort] | select(length > 0)' <<<"${rendered}")"
    if [[ "${got}" == "${deployment}" ]]; then
        report "${label} Deployment ports" yes
    else
        report "${label} Deployment ports" no "${got}"
    fi
    got="$(yq -N -o=json -I=0 'select(.kind == "Service") | .spec.ports[] | [.name, .port] | select(length > 0)' <<<"${rendered}")"
    if [[ "${got}" == "${service}" ]]; then
        report "${label} Service ports" yes
    else
        report "${label} Service ports" no "${got}"
    fi
    got="$(yq -N -o=json -I=0 'select(.kind == "ServiceMonitor") | .spec.endpoints[] | [.port] | select(length > 0)' <<<"${rendered}")"
    if [[ "${got}" == "${monitor}" ]]; then
        report "${label} ServiceMonitor endpoints" yes
    else
        report "${label} ServiceMonitor endpoints" no "${got}"
    fi
}

expect_metrics_ports "default" op-metrics ch-metrics
# Upgrades with --reuse-values can omit both new keys.
expect_metrics_ports "legacy values" op-metrics ch-metrics --set operator.metricsPortName=null --set metrics.portName=null
# "true" is a valid port name and must be rendered as a YAML string.
metrics_names=(--set-string operator.metricsPortName=true --set-string metrics.portName=https-metrics-1)
expect_metrics_ports "custom" true https-metrics-1 "${metrics_names[@]}"
expect_metrics_ports "exporter disabled" true "" "${metrics_names[@]}" --set metrics.enabled=false

if ! duplicate="$(render --set metrics.portName=op-metrics)" && grep -qF 'must be different' <<<"${duplicate}"; then
    report "reject duplicate metrics port names" yes
else
    report "reject duplicate metrics port names" no "expected duplicate port name error"
fi
expect_metrics_ports "no collision without exporter" op-metrics "" --set metrics.enabled=false --set metrics.portName=op-metrics

echo
echo "regressions"
# A numeric port NAME is a valid string in values.schema.json, but prometheus-operator declares
# endpoints[].port as a string: rendering it bare makes it a YAML integer and the apiserver
# rejects the whole release. It must survive as a quoted string.
expect_contains "numeric port name stays a string" 'port: "9363"' \
    "${KEEPER_ON[@]}" --set-string serviceMonitor.keeperMetrics.port=9363
# An explicitly nulled sub-block must not panic the template.
expect_renders "explicit null keeperMetrics does not panic" \
    --set serviceMonitor.enabled=true --set serviceMonitor.keeperMetrics=null
# The pre-existing endpoints must keep their gating.
expect_contains "op-metrics survives metrics.enabled=false" "port: op-metrics" \
    --set serviceMonitor.enabled=true --set metrics.enabled=false
if render --set serviceMonitor.enabled=true --set metrics.enabled=false | grep -qF "port: ch-metrics"; then
    report "ch-metrics is gated on metrics.enabled" no "ch-metrics rendered while metrics.enabled=false"
else
    report "ch-metrics is gated on metrics.enabled" yes
fi

# The operator reads its configuration once at startup and has no file watcher, so a missed
# restart strands stale confd/configd/templatesd/usersd config. These two assertions are the
# contract: nothing version-derived may sit in the pod template, and a real data change must
# still move the matching checksum. Chart version is not settable via --set, so the first one
# renders a copy of the chart with Chart.yaml edited.
pod_template() {
    render "$@" | awk '/^  template:/{t=1} t{print} t&&/^      containers:/{exit}'
}

tmp_chart="$(mktemp -d)"
cp -R "${CHART}" "${tmp_chart}/chart"
pinned=(--set operator.image.tag=pinned --set metrics.image.tag=pinned)
before="$(pod_template "${pinned[@]}")"
yq e -i '.version = "99.99.99" | .appVersion = "99.99.99"' "${tmp_chart}/chart/Chart.yaml"
after="$(helm template "${RELEASE}" "${tmp_chart}/chart" -n "${NS}" "${pinned[@]}" 2>&1 | awk '/^  template:/{t=1} t{print} t&&/^      containers:/{exit}')"
rm -rf "${tmp_chart}"
if [[ "${before}" == "${after}" ]]; then
    report "pod template is unchanged by a version bump" yes
else
    report "pod template is unchanged by a version bump" no \
        "$(diff <(printf '%s\n' "${before}") <(printf '%s\n' "${after}") | head -6 | tr '\n' ' ')"
fi

# ... but a real change to the mounted data must still roll the pods.
# watchNamespaces is rendered into config.yaml, so it must move checksum/files. Both renders must
# succeed and carry the annotation: a failed render yields an empty value, which differs from any hash.
base_files="$(render | grep -E '^[[:space:]]+checksum/files:')"
changed_out="$(render --set 'watchNamespaces={ns1,ns2}')"
changed_files="$(grep -E '^[[:space:]]+checksum/files:' <<<"${changed_out}")"
if grep -qE '^Error:' <<<"${changed_out}"; then
    report "checksum/files tracks a data change" no "$(grep -E '^Error:' <<<"${changed_out}" | head -1)"
elif [[ -n "${base_files}" && -n "${changed_files}" && "${base_files}" != "${changed_files}" ]]; then
    report "checksum/files tracks a data change" yes
else
    report "checksum/files tracks a data change" no "checksum/files did not move when the mounted data changed"
fi

echo
echo "security context"
# The defaults meet the restricted Pod Security Standard. Both images run as `nobody`, a non-numeric
# user, so runAsNonRoot is only verifiable by the kubelet when runAsUser is set by number.
expect_contains "pod runs as non-root uid 65534 by default" "runAsUser: 65534"
expect_contains "pod uses the RuntimeDefault seccomp profile" "type: RuntimeDefault"
restricted_containers="$(render | awk '/Deployment-clickhouse-operator.yaml/{f=1} /^---/{f=0} f' | grep -c "allowPrivilegeEscalation: false")"
if [[ "${restricted_containers}" == "2" ]]; then
    report "both containers get the restricted container defaults" yes
else
    report "both containers get the restricted container defaults" no "expected 2 containers with allowPrivilegeEscalation false, got ${restricted_containers}"
fi
# A user with an image that needs another uid drops a single default by nulling it.
if render --set podSecurityContext.runAsUser=null | awk '/Deployment-clickhouse-operator.yaml/{f=1} /^---/{f=0} f' | grep -qF "runAsUser: 65534"; then
    report "podSecurityContext.runAsUser=null drops the uid" no "operator Deployment still sets runAsUser: 65534"
else
    report "podSecurityContext.runAsUser=null drops the uid" yes
fi
expect_renders "an empty podSecurityContext still renders" --set-json 'podSecurityContext={}'
# The CRD hook runs at pre-install in the release namespace, so a hook pod the namespace rejects
# fails the whole install. The kubectl image runs as root, so the non-root uid is set explicitly.
hook="$(render | awk '/crd-install-job.yaml/{f=1} f')"
if grep -qF "runAsUser: 65534" <<<"${hook}" && grep -qF "allowPrivilegeEscalation: false" <<<"${hook}"; then
    report "crd-install hook gets the restricted defaults" yes
else
    report "crd-install hook gets the restricted defaults" no "hook pod is missing runAsUser 65534 or allowPrivilegeEscalation false"
fi

echo
echo "crd-install hook"
# The hook runs at pre-install/pre-upgrade, so anything wrong here fails the whole release with
# only a Helm timeout to show for it. It shipped broken once (#2065): registry.k8s.io/kubectl
# publishes no `latest` tag, and the image is distroless, so a floating tag or a shell wrapper
# both make every install hang until --timeout and then fail.
expect_absent "hook image is pinned, not :latest" "kubectl:latest"
expect_contains "hook execs kubectl directly, without a shell" "- kubectl"
# `apply -f <dir>` is non-recursive by design here: kubelet keeps `..data` and `..<timestamp>`
# entries beside the projected CRDs, and -R would descend into them and apply stale duplicates.
expect_absent "hook apply is not recursive" "- -R"
expect_count "crdHook.enabled=false emits no Job" Job 0 --set crdHook.enabled=false

# One CRD per ConfigMap. Grouping them pushed a single object past the 262144-byte
# metadata.annotations ceiling, which breaks client-side `kubectl apply` (ArgoCD,
# `helm template | kubectl apply`) while leaving `helm install` working - so it escapes CI.
crd_count=0
oversized=""
for crd in "${CHART}"/crds/*.yaml; do
    crd_count=$((crd_count + 1))
    size="$(wc -c < "${crd}")"
    if [[ "${size}" -gt 250000 ]]; then oversized="${oversized} $(basename "${crd}")=${size}"; fi
done
if [[ -z "${oversized}" ]]; then
    report "every CRD fits one ConfigMap under the 262144 limit" yes
else
    report "every CRD fits one ConfigMap under the 262144 limit" no "too big to pair 1:1:${oversized}"
fi

hook_render="$(render)"
cm_count="$(grep -cE '^  name: .*-crds-[0-9]+$' <<<"${hook_render}")"
src_count="$(grep -cE '^ {14}name: .*-crds-[0-9]+$' <<<"${hook_render}")"
if [[ "${cm_count}" == "${crd_count}" ]]; then
    report "one crds ConfigMap per CRD file" yes
else
    report "one crds ConfigMap per CRD file" no "${crd_count} CRD files, ${cm_count} ConfigMaps"
fi
if [[ "${src_count}" == "${cm_count}" ]]; then
    report "every crds ConfigMap is mounted by the Job" yes
else
    report "every crds ConfigMap is mounted by the Job" no "${cm_count} ConfigMaps, ${src_count} projected sources"
fi

echo
echo "namespace-scoped rbac"
# rbac.namespaceScoped grants the operator in the namespace of the operator and in every
# watchNamespaces entry, so that no ClusterRoleBinding is needed. The crd-install hook keeps its
# own cluster-scoped RBAC, as CRDs are cluster-scoped, and is left out here.
# rbac_objects <helm args...> prints "<kind> <namespace> <roleRef kind>" per operator RBAC object, sorted;
# expect_rbac compares it with an unordered want.
sorted_csv() {
    grep . | sort | tr '\n' ',' | sed 's/,$//'
}
rbac_objects() {
    render "$@" | yq e -N 'select((.kind == "*Role*") and (.metadata.name != "*-crd-install")) | [.kind, .metadata.namespace // "-", .roleRef.kind // "-"] | join(" ")' - | sorted_csv
}
expect_rbac() {
    local name="$1" want="$2"; shift 2
    local got
    got="$(rbac_objects "$@")"
    want="$(tr ',' '\n' <<<"${want}" | sorted_csv)"
    if [[ "${got}" == "${want}" ]]; then report "${name}" yes; else report "${name}" no "expected ${want}; got ${got}"; fi
}
# expect_fails <name> <message> <helm args...>
expect_fails() {
    local name="$1" message="$2"; shift 2
    local out
    out="$(render "$@")"
    if grep -qF -- "${message}" <<<"${out}"; then
        report "${name}" yes
    else
        report "${name}" no "rendered, or failed otherwise: $(grep -m1 -E '^Error:' <<<"${out}")"
    fi
}
SCOPED=(--set rbac.namespaceScoped=true --set 'watchNamespaces={team-a,team-b}')
# The leader-election Role and RoleBinding are always in the namespace of the operator.
LEADER_ELECTION_RBAC="Role op -,RoleBinding op Role"

expect_rbac "cluster-wide by default" "ClusterRole - -,ClusterRoleBinding - ClusterRole,${LEADER_ELECTION_RBAC}"
expect_rbac "namespaceScoped without watchNamespaces: the operator namespace" \
    "${LEADER_ELECTION_RBAC},Role op -,RoleBinding op Role" --set rbac.namespaceScoped=true
expect_rbac "namespaceScoped: a Role and RoleBinding per namespace" \
    "${LEADER_ELECTION_RBAC},Role op -,Role team-a -,Role team-b -,RoleBinding op Role,RoleBinding team-a Role,RoleBinding team-b Role" "${SCOPED[@]}"
expect_rbac "namespaceScoped: a namespace listed twice gets one Role" \
    "${LEADER_ELECTION_RBAC},Role op -,Role team-a -,RoleBinding op Role,RoleBinding team-a Role" \
    --set rbac.namespaceScoped=true --set "watchNamespaces={team-a,${NS},team-a}"
expect_rbac "namespaceScoped ClusterRole: a RoleBinding per namespace to one ClusterRole" \
    "ClusterRole - -,${LEADER_ELECTION_RBAC},RoleBinding op ClusterRole,RoleBinding team-a ClusterRole,RoleBinding team-b ClusterRole" \
    "${SCOPED[@]}" --set rbac.namespaceScopedRoleKind=ClusterRole
expect_rbac "rbac.create=false: none" "" "${SCOPED[@]}" --set rbac.create=false
# The Lease the backup controllers are leader-elected by is in the namespace of the operator only.
leases_in="$(render "${SCOPED[@]}" | yq e -N 'select(.kind == "Role" and (.rules[].resources[] == "leases")) | .metadata.namespace' - | sort -u | tr '\n' ' ')"
if [[ "${leases_in}" == "${NS} " ]]; then
    report "namespaceScoped: leases only in the operator namespace" yes
else
    report "namespaceScoped: leases only in the operator namespace" no "leases granted in: ${leases_in}"
fi
expect_contains "namespaceScoped: watchNamespaces entries are templated" "namespace: ${NS}-extra" \
    --set rbac.namespaceScoped=true --set-json 'watchNamespaces=["{{ .Release.Namespace }}-extra"]'
for bad in 'team-.*' 'Team-A' '.*'; do
    expect_fails "namespaceScoped: rejects ${bad}" \
        'rbac.namespaceScoped needs every watchNamespaces entry to be a namespace name' \
        --set rbac.namespaceScoped=true --set "watchNamespaces={${bad}}"
done
expect_fails "namespaceScoped: rejects no watchNamespaces in kube-system" \
    'rbac.namespaceScoped needs watchNamespaces in kube-system' \
    --set rbac.namespaceScoped=true --set namespaceOverride=kube-system
expect_renders "cluster-wide rbac still accepts a regexp" --set 'watchNamespaces={team-.*}'
if helm template "${RELEASE}" "${CHART}" -n "${NS}" --set rbac.namespaceScopedRoleKind=Foo >/dev/null 2>&1; then
    report "values.schema.json rejects an unknown namespaceScopedRoleKind" no "Foo was accepted"
else
    report "values.schema.json rejects an unknown namespaceScopedRoleKind" yes
fi

echo "namespace-scoped CRD read"
# On CHI/CHK deletion the operator gets its own CRD to tell a deleted CR from a deleted CRD. CRDs are
# cluster-scoped, so with rbac.namespaceScoped only a ClusterRoleBinding can grant the read. The crd-install
# hook has its own ClusterRole and ClusterRoleBinding, so it is off in the counts.
NS_SCOPED=(--set rbac.namespaceScoped=true --set crdHook.enabled=false)
CRD_READ=("${NS_SCOPED[@]}" --set rbac.namespaceScopedCRDRead=true)
CRD_READ_ONLY=(--show-only templates/crd-read-rbac.yaml "${CRD_READ[@]}")
expect_count "namespaceScoped alone has no ClusterRole" ClusterRole 0 "${NS_SCOPED[@]}"
expect_count "namespaceScoped alone has no ClusterRoleBinding" ClusterRoleBinding 0 "${NS_SCOPED[@]}"
expect_count "namespaceScopedCRDRead adds one ClusterRole" ClusterRole 1 "${CRD_READ[@]}"
expect_count "namespaceScopedCRDRead adds one ClusterRoleBinding" ClusterRoleBinding 1 "${CRD_READ[@]}"
expect_absent "namespaceScopedCRDRead has no effect in cluster-wide mode" "-crd-read" \
    --set rbac.namespaceScopedCRDRead=true
expect_absent "namespaceScopedCRDRead has no effect without rbac.create" "-crd-read" \
    "${CRD_READ[@]}" --set rbac.create=false
expect_contains "grants get" "- get" "${CRD_READ_ONLY[@]}"
expect_absent "grants no list" "- list" "${CRD_READ_ONLY[@]}"
expect_absent "grants no write" "- update" "${CRD_READ_ONLY[@]}"
expect_contains "limited to the CHI CRD" "- clickhouseinstallations.clickhouse.altinity.com" "${CRD_READ_ONLY[@]}"
expect_contains "limited to the CHK CRD" "- clickhousekeeperinstallations.clickhouse-keeper.altinity.com" \
    "${CRD_READ_ONLY[@]}"
expect_contains "binds the operator ServiceAccount" "name: ${RELEASE}-altinity-clickhouse-operator" \
    "${CRD_READ_ONLY[@]}"
expect_contains "binds in the release namespace" "namespace: ${NS}" "${CRD_READ_ONLY[@]}"
expect_contains "binds a named ServiceAccount" "name: custom-sa" \
    "${CRD_READ_ONLY[@]}" --set serviceAccount.name=custom-sa
# Release names are unique per namespace, not per cluster. The cluster-scoped names must carry the namespace,
# or a release of the same name in another namespace takes over the binding.
# crd_read_names prints the ClusterRole name, the ClusterRoleBinding name and its roleRef name.
crd_read_names() {
    helm template "${RELEASE}" "${CHART}" -n "$1" "${CRD_READ_ONLY[@]}" 2>&1 | sed -n 's/^  name: //p'
}
names_a="$(crd_read_names team-a)"
names_b="$(crd_read_names team-b)"
if [[ "$(wc -l <<<"${names_a}")" -eq 3 && "$(sort -u <<<"${names_a}" | wc -l)" -eq 1 ]]; then
    report "the roleRef names the ClusterRole" yes
else
    report "the roleRef names the ClusterRole" no "names: $(tr '\n' ' ' <<<"${names_a}")"
fi
if [[ "$(sort -u <<<"${names_a}")" == *-team-a-crd-read ]]; then
    report "the names carry the release namespace" yes
else
    report "the names carry the release namespace" no "names: $(tr '\n' ' ' <<<"${names_a}")"
fi
if [[ -n "${names_a}" && "$(sort -u <<<"${names_a}")" != "$(sort -u <<<"${names_b}")" ]]; then
    report "same release name in two namespaces gives different names" yes
else
    report "same release name in two namespaces gives different names" no "team-a and team-b: $(sort -u <<<"${names_a}")"
fi

echo
echo "schema"
if helm template "${RELEASE}" "${CHART}" -n "${NS}" --set serviceMonitor.keeperMetrics.enabled=notabool >/dev/null 2>&1; then
    report "values.schema.json rejects a wrong type" no "notabool was accepted for a boolean"
else
    report "values.schema.json rejects a wrong type" yes
fi
for key in operator.metricsPortName metrics.portName; do
    for invalid in "" 123 12-34 Bad bad_name -bad bad- bad--name abcdefghijklmnop; do
        if ! invalid_out="$(render --set-string "${key}=${invalid}")" &&
            grep -qF 'schema(s)' <<<"${invalid_out}" && grep -qF "${key##*.}" <<<"${invalid_out}"; then
            report "${key} rejects '${invalid}'" yes
        else
            report "${key} rejects '${invalid}'" no "expected a validation error for ${key}"
        fi
    done
    if ! invalid_out="$(render --set "${key}=123")" &&
        grep -qF 'schema(s)' <<<"${invalid_out}" && grep -qF "${key##*.}" <<<"${invalid_out}"; then
        report "${key} requires a string" yes
    else
        report "${key} requires a string" no "expected a validation error for ${key}"
    fi
done

echo
echo "aggregated RBAC"
# CHI and CHIT may carry inline passwords and CHI status holds operator-written password hashes, so both stay
# out of view. CHOPConf configures the operator: edit/admin may read it, nobody may write it via builtin roles.
# The role documents are parsed with awk only: the yq on CI (mikefarah) and the one on developer
# machines (jq wrapper) share no expression syntax.
AGG_ON=(--set rbac.aggregate.enabled=true)
expect_absent "aggregate roles are opt-in" 'aggregate-to-'
expect_count "three aggregate ClusterRoles on top of the two operator ones" ClusterRole 5 "${AGG_ON[@]}"
expect_contains "view aggregation label" 'rbac.authorization.k8s.io/aggregate-to-view: "true"' "${AGG_ON[@]}"
expect_contains "edit aggregation label" 'rbac.authorization.k8s.io/aggregate-to-edit: "true"' "${AGG_ON[@]}"
expect_contains "admin aggregation label" 'rbac.authorization.k8s.io/aggregate-to-admin: "true"' "${AGG_ON[@]}"
expect_absent "rbac.create=false drops the aggregate roles" 'aggregate-to-' "${AGG_ON[@]}" --set rbac.create=false
expect_absent "rbac.namespaceScoped=true drops the aggregate roles" 'aggregate-to-' "${AGG_ON[@]}" --set rbac.namespaceScoped=true

# role_info <name-suffix|*> <label|*> <labels|verbs|resources>: for every aggregate ClusterRole whose
# name ends with <name-suffix> (or any) and which carries aggregate-to-<label> (or any), prints the
# sorted unique aggregate-to-* labels, verbs or resources as one space-separated line.
role_info() {
    render --show-only templates/aggregated-clusterroles.yaml "${AGG_ON[@]}" | awk -v suffix="$1" -v label="$2" -v what="$3" '
        function flush(   i, n, keys) {
            if (doc_kind == "ClusterRole" && (suffix == "*" || name ~ (suffix "$")) && (label == "*" || (label in labels))) {
                if (what == "labels") { for (k in labels) out[k] = 1 }
                if (what == "verbs") { for (k in verbs) out[k] = 1 }
                if (what == "resources") { for (k in resources) out[k] = 1 }
            }
            doc_kind = ""; name = ""; mode = ""; delete labels; delete verbs; delete resources
        }
        /^---$/ { flush(); next }
        /^kind: / { doc_kind = $2 }
        /^  name: / { name = $2 }
        /^    rbac.authorization.k8s.io\/aggregate-to-[a-z]+: "true"$/ { split($1, p, "aggregate-to-"); sub(/:$/, "", p[2]); labels[p[2]] = 1 }
        /^  (apiGroups|resources|verbs):$/ { mode = $1; sub(/:$/, "", mode); next }
        /^  - / { if (mode == "verbs") verbs[$2] = 1; if (mode == "resources") resources[$2] = 1; next }
        { if ($0 !~ /^  - /) mode = "" }
        END {
            flush()
            n = 0
            for (k in out) keys[++n] = k
            for (i = 1; i <= n; i++) for (j = i + 1; j <= n; j++) if (keys[j] < keys[i]) { t = keys[i]; keys[i] = keys[j]; keys[j] = t }
            line = ""
            for (i = 1; i <= n; i++) line = line (i > 1 ? " " : "") keys[i]
            print line
        }'
}

view_resources="$(role_info '*' view resources)"
edit_resources="$(role_info '*' edit resources)"
write_resources="$(role_info '-aggregate-edit' '*' resources)"
expect_eq() {
    local name="$1" want="$2" got="$3"
    if [[ "${got}" == "${want}" ]]; then report "${name}" yes; else report "${name}" no "want: ${want} got: ${got}"; fi
}
expect_eq "view reads ClickHouseKeeperInstallation only" "clickhousekeeperinstallations clickhousekeeperinstallations/status" "${view_resources}"
# the view role carries all three labels and read verbs only; the edit role carries edit+admin
expect_eq "view role is aggregated into view, edit and admin" "admin edit view" "$(role_info '-aggregate-view' '*' labels)"
expect_eq "view role has read verbs only" "get list watch" "$(role_info '-aggregate-view' '*' verbs)"
expect_eq "write role is aggregated into edit and admin only" "admin edit" "$(role_info '-aggregate-edit' '*' labels)"
expect_eq "write role has write verbs only" "create delete deletecollection patch update" "$(role_info '-aggregate-edit' '*' verbs)"
expect_eq "write role covers CHI, CHIT and CHK, not CHOPConf" "clickhouseinstallations clickhouseinstallationtemplates clickhousekeeperinstallations" "${write_resources}"
# the sensitive read role is deliberately not aggregated into view
expect_eq "view-sensitive role has no aggregate-to-view label" "admin edit" "$(role_info '-aggregate-view-sensitive' '*' labels)"
expect_eq "view-sensitive role has read verbs only" "get list watch" "$(role_info '-aggregate-view-sensitive' '*' verbs)"
expect_eq "view-sensitive role covers CHI, CHIT and CHOPConf" "clickhouseinstallations clickhouseinstallations/status clickhouseinstallationtemplates clickhouseinstallationtemplates/status clickhouseoperatorconfigurations" "$(role_info '-aggregate-view-sensitive' '*' resources)"
for want in clickhouseinstallations clickhouseinstallationtemplates clickhouseoperatorconfigurations clickhousekeeperinstallations; do
    if grep -qw -- "${want}" <<<"${edit_resources}"; then report "edit/admin role covers ${want}" yes; else report "edit/admin role covers ${want}" no "resources: ${edit_resources}"; fi
done

echo
echo "docs"
if [[ "${skip_docs}" == "yes" ]]; then
    echo "  skip README drift check - --skip-docs"
elif command -v helm-docs >/dev/null 2>&1; then
    readme="${CHART}/README.md"
    saved="$(mktemp)"
    cp "${readme}" "${saved}"
    helm-docs --chart-search-root="${CHART}" --log-level=warning >/dev/null 2>&1
    if diff -q "${saved}" "${readme}" >/dev/null; then
        report "README.md matches values.yaml (helm-docs)" yes
    else
        report "README.md matches values.yaml (helm-docs)" no "run: helm-docs --chart-search-root=${CHART}"
        cp "${saved}" "${readme}"
    fi
    rm -f "${saved}"
else
    echo "  skip README drift check - helm-docs not installed"
fi

echo
if [[ "${failures}" -eq 0 ]]; then
    echo "PASSED ${checks} checks"
    exit 0
fi
echo "FAILED ${failures} of ${checks} checks"
exit 1
