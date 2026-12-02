import os
import re
import time

import yaml

import e2e.clickhouse as clickhouse
import e2e.kubectl as kubectl
import e2e.settings as settings
import e2e.yaml_manifest as yaml_manifest
import e2e.util as util

from testflows.core import fail, Given, Then, But, current, message
from testflows.asserts import error


current_dir = os.path.dirname(os.path.abspath(__file__))
operator_label = "-l app=clickhouse-operator"


def get_full_path(test_file, lookup_in_host=True):
    # this must be substituted if ran in docker
    if current().context.native or lookup_in_host:
        return os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), test_file))
    else:
        return os.path.abspath(f"/home/master/clickhouse-operator/tests/e2e/{test_file}")


def set_operator_version(version, ns=None, timeout=600, shell=None):
    if ns is None:
        ns = current().context.operator_namespace
    if current().context.operator_install != "yes":
        return
    operator_image = f"{current().context.operator_docker_repo}:{version}"
    metrics_exporter_image = f"{current().context.metrics_exporter_docker_repo}:{version}"

    kubectl.launch(
        f"set image deployment.v1.apps/clickhouse-operator clickhouse-operator={operator_image}",
        ns=ns,
        shell=shell
    )
    kubectl.launch(
        f"set image deployment.v1.apps/clickhouse-operator metrics-exporter={metrics_exporter_image}",
        ns=ns,
        shell=shell
    )
    kubectl.launch("rollout status deployment.v1.apps/clickhouse-operator", ns=ns, timeout=timeout, shell=shell)
    if kubectl.get_count("pod", ns=ns, label=operator_label, shell=shell) == 0:
        fail("invalid clickhouse-operator pod count")


def set_metrics_exporter_version(version, ns=None):
    if ns is None:
        ns = current().context.operator_namespace
    kubectl.launch(
        f"set image deployment.v1.apps/clickhouse-operator metrics-exporter=altinity/metrics-exporter:{version}",
        ns=ns,
    )
    kubectl.launch("rollout status deployment.v1.apps/clickhouse-operator", ns=ns)


def restart_operator(ns=None, timeout=600, shell=None):
    if ns is None:
        ns = current().context.operator_namespace
    if current().context.operator_install != "yes":
        return
    pod = kubectl.get("pod", name="", ns=ns, label=operator_label, shell=shell)["items"][0]
    old_pod_name = pod["metadata"]["name"]
    old_pod_ip = pod["status"]["podIP"]
    # --ignore-not-found: when called via apply_operator_config(), the just-applied
    # chopconf makes the operator self-restart (watch.configuration.onChange=restart),
    # replacing this pod before we delete it -> `delete pod <old>` would hit NotFound.
    # That is the desired end state (the restart already happened), so a missing pod is
    # success. Using --ignore-not-found rather than ok_to_fail tolerates ONLY that race
    # while still surfacing a genuine delete failure (RBAC, wrong namespace) as an error.
    # The rollout-status wait below remains the real readiness gate.
    kubectl.launch(f"delete pod {old_pod_name} --ignore-not-found", ns=ns, timeout=timeout, shell=shell)
    kubectl.wait_object("pod", name="", ns=ns, label=operator_label, shell=shell)
    pod = kubectl.get("pod", name="", ns=ns, label=operator_label, shell=shell)["items"][0]
    new_pod_name = pod["metadata"]["name"]
    kubectl.wait_pod_status(new_pod_name, "Running", ns=ns, shell=shell)
    # Running != Ready != reconciling. Wait for the Deployment to report the
    # replacement pod fully rolled out (Ready) so the operator's informers have
    # synced and it is actually reconciling before the caller applies any CR.
    # Without this, a CR applied during the post-Running/pre-sync window has its
    # create event missed and never gets a .status written -- the test_030008
    # soak flake where test-074-non-fips sat at .status.status=<none> for the
    # entire retry budget and never recovered.
    kubectl.launch(
        "rollout status deployment.v1.apps/clickhouse-operator",
        ns=ns,
        timeout=timeout,
        shell=shell,
    )
    pod = kubectl.get("pod", name="", ns=ns, label=operator_label, shell=shell)["items"][0]
    new_pod_ip = pod["status"]["podIP"]
    print(f"old operator pod: {old_pod_name} ip: {old_pod_ip}")
    print(f"new operator pod: {new_pod_name} ip: {new_pod_ip}")


def require_keeper(keeper_manifest="", keeper_type=settings.keeper_type, force_install=False, backoff=2):
    if force_install or kubectl.get_count("service", name=keeper_type) == 0:

        if keeper_type == "zookeeper":
            keeper_manifest = "zookeeper-1-node-1GB-for-tests-only.yaml" if keeper_manifest == "" else keeper_manifest
            keeper_manifest = f"../../deploy/zookeeper/zookeeper-manually/quick-start-persistent-volume/{keeper_manifest}"
        if keeper_type == "clickhouse-keeper":
            keeper_manifest = "clickhouse-keeper-1-node-256M-for-test-only.yaml" if keeper_manifest == "" else keeper_manifest
            keeper_manifest = f"../../deploy/clickhouse-keeper/clickhouse-keeper-manually/{keeper_manifest}"
        if keeper_type == "chk":
            keeper_manifest = (
                "clickhouse-keeper-1-node-for-test-only.yaml" if keeper_manifest == "" else keeper_manifest
            )
            keeper_manifest = f"../../deploy/clickhouse-keeper/clickhouse-keeper-with-CHK-resource/{keeper_manifest}"
        if keeper_type == "zookeeper-operator":
            keeper_manifest = "zookeeper-operator-1-node.yaml" if keeper_manifest == "" else keeper_manifest
            keeper_manifest = f"../../deploy/zookeeper/zookeeper-with-zookeeper-operator/{keeper_manifest}"

        multi_doc = yaml_manifest.get_multidoc_manifest_data(get_full_path(keeper_manifest, lookup_in_host=True))
        keeper_nodes = 1
        docs_count = 0
        for doc in multi_doc:
            docs_count += 1
            if doc["kind"] in ("StatefulSet", "ZookeeperCluster"):
                keeper_nodes = doc["spec"]["replicas"]
        expected_docs = {
            "zookeeper": 5 if "scaleout-pvc" in keeper_manifest else 6 if "manual-teardown" in keeper_manifest else 4,
            "clickhouse-keeper": 7,
            "chk": 2,
            "zookeeper-operator": 3 if "probes" in keeper_manifest else 1,
        }
        expected_pod_prefix = {
            "zookeeper": "zookeeper",
            "zookeeper-operator": "zookeeper",
            "clickhouse-keeper": "clickhouse-keeper",
            "chk": "chk-clickhouse-keeper-test-0"
        }
        assert (
            docs_count == expected_docs[keeper_type]
        ), f"invalid {keeper_type} manifest, expected {expected_docs[keeper_type]}, actual {docs_count} documents in {keeper_manifest} file"
        with Given(f"Install {keeper_type} {keeper_nodes} nodes"):
            kubectl.apply(get_full_path(keeper_manifest, lookup_in_host=False))
            for pod_num in range(keeper_nodes):
                if keeper_type == "chk":
                    pod_name = f"{expected_pod_prefix[keeper_type]}-{pod_num}-0"
                else:
                    pod_name = f"{expected_pod_prefix[keeper_type]}-{pod_num}"
                kubectl.wait_object("pod", pod_name, retries=10, backoff=backoff)

            for pod_num in range(keeper_nodes):
                kubectl.wait_pod_status(pod_name, "Running", backoff=backoff)
                kubectl.wait_container_status(pod_name, "true", backoff=backoff)

            if keeper_type == "chk":
                kubectl.wait_chk_status("clickhouse-keeper", 'Completed', backoff=backoff)


def install_clickhouse_and_keeper(
    chi_file,
    chi_template_file,
    chi_name,
    keeper_type="zookeeper",
    keeper_manifest="",
    force_keeper_install=False,
    clean_ns=True,
    keeper_install_first=True,
    make_object_count=True,
):
    if keeper_manifest == "":
        if keeper_type == "zookeeper":
            keeper_manifest = "zookeeper-1-node-1GB-for-tests-only.yaml"
        if keeper_type == "clickhouse-keeper":
            keeper_manifest = "clickhouse-keeper-1-node-256M-for-test.yaml"
        if keeper_type == "chk":
            keeper_manifest = "clickhouse-keeper-1-node-for-test.yaml"
        if keeper_type == "zookeeper-operator":
            keeper_manifest = "zookeeper-operator-1-node.yaml"

    with Given("install zookeeper/clickhouse-keeper + clickhouse"):
        if clean_ns:
            kubectl.delete_all_chi(current().context.test_namespace)
            kubectl.delete_all_keeper(current().context.test_namespace)

        # when create clickhouse, need install ZK before CH
        if keeper_install_first:
            require_keeper(
                keeper_type=keeper_type,
                keeper_manifest=keeper_manifest,
                force_install=force_keeper_install,
            )

        chi_manifest_data = yaml_manifest.get_manifest_data(get_full_path(chi_file))
        layout = chi_manifest_data["spec"]["configuration"]["clusters"][0]["layout"]
        expected_nodes = 1 * layout["replicasCount"] if ("clickhouse-keeper" in keeper_type) else 1 * layout["shardsCount"] * layout["replicasCount"]
        check = {
            "apply_templates": [
                chi_template_file,
                "manifests/chit/tpl-persistent-volume-100Mi.yaml",
            ],
            "do_not_delete": 1,
        }
        if make_object_count:
            check["object_counts"] = {
                "statefulset": expected_nodes,
                "pod": expected_nodes,
                "service": expected_nodes + 1,
            }
        kubectl.create_and_check(
            manifest=chi_file,
            check=check,
        )
        clickhouse_operator_spec = kubectl.get(
            "pod",
            name="",
            ns=current().context.operator_namespace,
            label="-l app=clickhouse-operator",
        )
        chi = kubectl.get("chi", ns=current().context.test_namespace, name=chi_name)

        # when re-scale clickhouse, need install Keeper after CH to follow ACM logic
        if not keeper_install_first:
            require_keeper(
                keeper_type=keeper_type,
                keeper_manifest=keeper_manifest,
                force_install=force_keeper_install,
            )

        return clickhouse_operator_spec, chi


def clean_namespace(delete_chi=False, delete_keeper=False, namespace=None):
    if namespace is None:
        namespace = current().context.test_namespace
    with Given(f"Clean namespace {namespace}"):
        if delete_keeper:
            kubectl.delete_all_keeper(namespace)
        if delete_chi:
            kubectl.delete_all_chi(namespace)
        kubectl.delete_ns(namespace, ok_to_fail=True)
        kubectl.create_ns(namespace)


def delete_namespace(namespace, delete_chi=False):
    kubectl.delete_ns(namespace, delete_chi, ok_to_fail=True)


def create_namespace(namespace):
    kubectl.create_ns(namespace)


def make_http_get_request(host, port, path):
    # thanks to https://github.com/falzm/burl
    # return f"wget -O- -q http://{host}:{port}{path}"
    cmd = "export LC_ALL=C; unset headers_read; "
    cmd += f"exec 3<>/dev/tcp/{host}/{port} ; "
    # HTTP/1.0 on purpose: the reader below does no transfer-decoding, and Go's net/http
    # answers an HTTP/1.1 request for /metrics with Transfer-Encoding: chunked. The chunk
    # size markers then land mid-body and split whichever metric line straddles a 2048-byte
    # boundary, which silently defeats the anchored ^...$ patterns in check_metrics_monitoring.
    # Chunked encoding is 1.1-only, so under 1.0 the server delimits the body by closing the
    # connection - the read loop also ends on EOF instead of stalling on `read -t 1`.
    cmd += f'printf "GET {path} HTTP/1.0\\r\\nHost: {host}\\r\\nUser-Agent: bash\\r\\n\\r\\n" >&3 ; '
    cmd += "IFS=; while read -r -t 1 line 0<&3; do "
    cmd += "line=${line//$'\"'\"'\\r'\"'\"'}; "
    cmd += "if [[ ! -v headers_read ]]; then if [[ -z $line ]]; then headers_read=yes; fi; continue; fi; "
    cmd += 'echo "$line"; done; '
    cmd += "exec 3<&- ;"
    return f"bash -c '{cmd}'"


def get_metrics(operator_pod=None, operator_namespace=None, container="metrics-exporter", port="8888"):
    if operator_pod is None:
        operator_pod = kubectl.get_operator_pod()
    if operator_namespace is None:
        operator_namespace = current().context.operator_namespace

    url_cmd = make_http_get_request("127.0.0.1", port, "/metrics")
    out = kubectl.launch(
        f"exec {operator_pod} -c {container} -- {url_cmd}",
        ns=operator_namespace,
    )
    # A bare hex-only line is a chunked transfer-encoding size marker leaking into the body
    # (see make_http_get_request). It splits metric lines, so anchored patterns stop matching
    # and the caller retries against corrupt input until it times out. Fail loudly instead.
    # No false positives: every real Prometheus line carries a space-separated value.
    chunk_markers = [line for line in out.splitlines() if re.fullmatch(r"[0-9a-fA-F]{1,6}", line)]
    assert not chunk_markers, error(f"chunked encoding leaked into /metrics: {chunk_markers[:5]}")
    return out

def _operator_install_envsubst_cmd(source_cmd, ns, version=None):
    """Build `source | envsubst` for the operator install template.

    source_cmd is e.g. ``cat /path/to.yaml`` or ``curl -sfL <url>``.
    """
    if version is None:
        version = current().context.operator_version
    return (
        f"{source_cmd} | "
        f'OPERATOR_NAMESPACE="{ns}" '
        f'OPERATOR_IMAGE="{current().context.operator_docker_repo}:{version}" '
        f'OPERATOR_IMAGE_PULL_POLICY="{current().context.image_pull_policy}" '
        f'METRICS_EXPORTER_NAMESPACE="{ns}" '
        f'METRICS_EXPORTER_IMAGE="{current().context.metrics_exporter_docker_repo}:{version}" '
        f'METRICS_EXPORTER_IMAGE_PULL_POLICY="{current().context.image_pull_policy}" '
        f"envsubst"
    )


def _operator_godebug_value():
    """Return e2e FIPS GODEBUG value, or None if unset/skipped."""
    if hasattr(current().context, "skip_fips"):
        return None
    mode = getattr(current().context, "fips140_mode", None)
    if not mode:
        return None
    return f"fips140={mode}"


def _inject_godebug_into_rendered_manifest(rendered, godebug):
    """Insert GODEBUG as the first entry under each container ``env:`` block.

    Matches the install-template Deployment indent (``          env:``). Avoids
    parsing multi-megabyte CRD YAML just to add two env entries.
    """
    entry = (
        "            - name: GODEBUG\n"
        f'              value: "{godebug}"\n'
    )
    out, n = re.subn(r"(?m)^(          env:\n)", r"\1" + entry, rendered)
    assert n > 0, error("failed to inject GODEBUG: no container env: sections found")
    return out


def _operator_coverage_enabled(version=None):
    """True when e2e Go coverage is on and `version` is the local (instrumented) build."""
    ctx = current().context
    if not getattr(ctx, "e2e_coverage", False):
        return False
    return (version or ctx.operator_version) == ctx.e2e_coverage_version


def _inject_coverage_into_rendered_manifest(rendered):
    """Mount a node hostPath into the operator Deployment and point GOCOVERDIR at it.

    Each container writes into /coverage/<namespace>-<pod>/<container>; tests/e2e/coverage.sh
    collects /tmp/clickhouse-operator-coverage from the node. `coverage.sh reset` must run first: it
    creates that directory world-writable, since the operator containers run as nobody.
    Only the Deployment document is parsed, avoiding multi-megabyte CRD YAML.
    """
    docs = re.split(r"(?m)^---[ \t]*\n", rendered)
    found = 0
    for i, doc in enumerate(docs):
        if not re.search(r"(?m)^kind: Deployment$", doc):
            continue
        deployment = yaml.safe_load(doc)
        if deployment["metadata"]["name"] != "clickhouse-operator":
            continue
        found += 1
        pod_spec = deployment["spec"]["template"]["spec"]
        pod_spec.setdefault("volumes", []).append(
            {"name": "coverage", "hostPath": {"path": "/tmp/clickhouse-operator-coverage", "type": "DirectoryOrCreate"}}
        )
        subdirs = {"clickhouse-operator": "operator", "metrics-exporter": "metrics-exporter"}
        for container in pod_spec["containers"]:
            container.setdefault("volumeMounts", []).append({"name": "coverage", "mountPath": "/coverage"})
            # $(VAR) expansion only sees variables defined earlier in the list, so these go first.
            container["env"] = [
                {"name": "COVER_POD_NAMESPACE", "valueFrom": {"fieldRef": {"fieldPath": "metadata.namespace"}}},
                {"name": "COVER_POD_NAME", "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}}},
                {"name": "GOCOVERDIR", "value": f"/coverage/$(COVER_POD_NAMESPACE)-$(COVER_POD_NAME)/{subdirs[container['name']]}"},
            ] + container.get("env", [])
        docs[i] = yaml.safe_dump(deployment, sort_keys=False)
    assert found == 1, error(f"failed to inject coverage: found {found} clickhouse-operator Deployments")
    return "---\n".join(docs)


def _apply_operator_install_manifest(source_cmd, ns, shell=None, version=None):
    """Apply install manifest, baking e2e FIPS GODEBUG and coverage into the first revision.

    kubectl set env after apply always creates a second ReplicaSet; inject before
    apply so installs roll out once. Install templates stay unchanged.
    """
    import tempfile

    envsubst_cmd = _operator_install_envsubst_cmd(source_cmd, ns, version=version)
    godebug = _operator_godebug_value()
    coverage = _operator_coverage_enabled(version)
    if not godebug and not coverage:
        kubectl.apply(ns=ns, manifest=envsubst_cmd, validate=False, shell=shell)
    else:
        rendered = kubectl.run_shell(envsubst_cmd, timeout=600, shell=shell)
        if godebug:
            rendered = _inject_godebug_into_rendered_manifest(rendered, godebug)
        if coverage:
            rendered = _inject_coverage_into_rendered_manifest(rendered)
        with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as f:
            f.write(rendered)
            rendered_path = f.name
        try:
            kubectl.apply(ns=ns, manifest=rendered_path, validate=False, shell=shell)
        finally:
            os.unlink(rendered_path)

    kubectl.launch(
        "rollout status deployment.v1.apps/clickhouse-operator",
        ns=ns,
        timeout=600,
        shell=shell,
    )
    if kubectl.get_count("pod", ns=ns, label=operator_label, shell=shell) == 0:
        fail("clickhouse-operator pod did not start")


def install_operator_if_not_exist(reinstall=False, manifest=None, shell=None):
    if current().context.operator_install != "yes":
        return

    with Given(f"clickhouse-operator version {current().context.operator_version} is installed"):
        # Always apply via install manifest (images + optional FIPS GODEBUG in one
        # revision). Do not kubectl set image / set env afterwards — each forces
        # another ReplicaSet.
        # Default path uses install_operator_version so public tags curl the
        # matching release template while "dev"/current use the local manifest.
        # An explicit manifest (e.g. test_010031 tempfile) is applied as-is.
        if manifest is not None:
            _apply_operator_install_manifest(
                f"cat {manifest}",
                current().context.operator_namespace,
                shell=shell,
            )
        else:
            install_operator_version(current().context.operator_version, shell=shell)


def install_operator_version(version, shell=None):
    """Install a specific operator version (local tip or public release template)."""
    ns = current().context.operator_namespace
    if version == current().context.operator_version or version == "dev":
        # Local tip / same as context: use the workspace install template.
        # "dev" always means the local build even when context was temporarily
        # set to an older tag (operator upgrade tests).
        source_cmd = f"cat {get_full_path(current().context.clickhouse_operator_install_manifest)}"
    else:
        # Public release: fetch that version's install template from GitHub.
        source_cmd = (
            "curl -sfL "
            f"https://github.com/Altinity/clickhouse-operator/raw/{version}/"
            "deploy/operator/clickhouse-operator-install-template.yaml"
        )

    _apply_operator_install_manifest(source_cmd, ns, shell=shell, version=version)


def apply_operator_config(chopconf):
    kubectl.apply(util.get_full_path(chopconf, lookup_in_host=False), current().context.operator_namespace)
    util.restart_operator()


def wait_clickhouse_no_readonly_replicas(chi, retries=20):
    expected_replicas = 1
    layout = chi["spec"]["configuration"]["clusters"][0]["layout"]

    if "replicasCount" in layout:
        expected_replicas = layout["replicasCount"]
    if "shardsCount" in layout:
        expected_replicas = expected_replicas * layout["shardsCount"]

    expected_replicas = "[" + ",".join(["0"] * expected_replicas) + "]"
    for i in range(retries):
        readonly_replicas = clickhouse.query(
            chi["metadata"]["name"],
            "SYSTEM DROP DNS CACHE; SELECT groupArray(if(value<0,0,value)) FROM cluster('all-sharded',system.metrics) WHERE metric='ReadonlyReplica'",
        )
        if readonly_replicas == expected_replicas:
            message(f"OK ReadonlyReplica actual={readonly_replicas}, expected={expected_replicas}")
            break
        else:
            with But(
                    f"CHECK ReadonlyReplica actual={readonly_replicas}, expected={expected_replicas}, Wait for {i * 3} seconds"
            ):
                time.sleep(i * 3)
        if i >= (retries - 1):
            raise RuntimeError(f"FAIL ReadonlyReplica failed, actual={readonly_replicas}, expected={expected_replicas}")

def require_expandable_storage_class():
    with Given("Default storage class is expandable"):
        default_storage_class = kubectl.get_default_storage_class()
        assert default_storage_class is not None
        assert len(default_storage_class) > 0
        allow_volume_expansion = kubectl.get_field("storageclass", default_storage_class, ".allowVolumeExpansion")
        if allow_volume_expansion != "true":
            kubectl.launch(f"patch storageclass {default_storage_class} -p '{{\"allowVolumeExpansion\":true}}'")

def check_query_log(chi_name, log, do_not_log, since = '1970-01-01', flags = None):
    # system.query_log is written on a timer (about 7.5 s), flush it on every host first
    clickhouse.query(chi_name, "SYSTEM FLUSH LOGS ON CLUSTER 'all-sharded'")
    out = clickhouse.query(chi_name, f"select query, substring(hostname, 1, locate('.', hostname)-1) from cluster('all-sharded', system.query_log) where user = 'clickhouse_operator' and event_time>='{since}'")
    for q in log:
        found = 0
        with Then(f"system.query_log should contain {q} statements", flags = flags):
            for l in out.splitlines():
                if l.lower().startswith(q.lower()):
                    found = 1
                    print(l)
            assert found, error(out)
    for q in do_not_log:
        found = 0
        with Then(f"system.query_log should NOT contain {q} statements", flags = flags):
            for l in out.splitlines():
                if l.lower().startswith(q.lower()):
                    found = 1
                    print(l)
            assert not found, error(out)
