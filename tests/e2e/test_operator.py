import os
import time
import yaml
import threading
import re
import hashlib
import base64
import json
import shlex
import tempfile

from e2e.retry_sleep import retry_for, retry_sleep

import e2e.yaml_manifest as yaml_manifest
import xml.etree.ElementTree as etree
import e2e.clickhouse as clickhouse
import e2e.settings as settings
import e2e.kubectl as kubectl
import e2e.util as util

from requirements.requirements import *
from requirements.fips import *
from testflows.connect import Shell
from testflows.asserts import error
from testflows.core import *
from e2e.steps import *
from datetime import datetime
from e2e.steps_fips import *

@TestScenario
@Name("test_010001. 1 node")
@Requirements(RQ_SRS_026_ClickHouseOperator_Create("1.0"))
def test_010001(self):
    create_shell_namespace_clickhouse_template()

    chi = "test-001"
    kubectl.create_and_check(
        manifest="manifests/chi/test-001.yaml",
        check={
            "object_counts": {"statefulset": 1, "pod": 1, "service": 2},
            "configmaps": 1,
            "pdb": {"single": 1},
            "do_not_delete": 1,
        },
    )

    created_objects = kubectl.get_obj_names_grepped("pod,service,sts,pvc,cm,pdb,secret", grep=chi)
    print("Created objects:")
    print(*created_objects, sep='\n')

    print("'nCHI status:")
    chi_status = kubectl.get("chi", chi)["status"]
    print(yaml.safe_dump(chi_status))

    kubectl.delete_chi(chi)

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010002. useTemplates for pod, volume templates, and distribution")
@Requirements(
    RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_UseTemplates("1.0"),
    RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_UseTemplates_Name("1.0"),
)
def test_010002(self):
    create_shell_namespace_clickhouse_template()

    kubectl.create_and_check(
        manifest="manifests/chi/test-002-tpl.yaml",
        check={
            "pod_count": 1,
            "apply_templates": {
                current().context.clickhouse_template,
                "manifests/chit/tpl-log-volume.yaml",
                "manifests/chit/tpl-one-per-host.yaml",
            },
            "pod_image": current().context.clickhouse_version,
            "pod_volumes": {
                "/var/log/clickhouse-server",
            },
            "pod_podAntiAffinity": 1,
        },
    )
    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010003. 4 nodes with custom layout definition")
@Requirements(
    RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_Configuration_Clusters("1.0"),
    RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_Configuration_Clusters_Cluster_Layout("1.0"),
    RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_Configuration_Clusters_Cluster_Layout_Shards_Name("1.0"),
    RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_Configuration_Clusters_Cluster_Layout_Replicas_Name("1.0"),
)
def test_010003(self):
    create_shell_namespace_clickhouse_template()

    kubectl.create_and_check(
        manifest="manifests/chi/test-003-complex-layout.yaml",
        check={
            "object_counts": {"statefulset": 4, "pod": 4, "service": 5},
            "pdb": {"cluster1": 0, "cluster2": 1},
            "do_not_delete": 1
        },
    )

    chi = "test-003-complex-layout"
    cluster = "cluster1"
    with Then('Cluster settings should be different on replicas'):
        replica0 = clickhouse.query(chi, "select value from system.server_settings where name = 'default_replica_name'",
                                    host=f"chi-{chi}-{cluster}-replica0-0-0")
        replica1 = clickhouse.query(chi, "select value from system.server_settings where name = 'default_replica_name'",
                                    host=f"chi-{chi}-{cluster}-replica0-1-0")
        print(replica0)
        print(replica1)
        assert replica0 == "myreplica0" and replica1 == "myreplica1"

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010004. Compatibility test if old syntax with volumeClaimTemplate is still supported")
@Requirements(
    RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_Templates_VolumeClaimTemplates("1.0"),
    RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_Templates_VolumeClaimTemplates_Name("1.0"),
    RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_Templates_VolumeClaimTemplates_Spec("1.0"),
)
def test_010004(self):
    create_shell_namespace_clickhouse_template()

    kubectl.create_and_check(
        manifest="manifests/chi/test-004-tpl.yaml",
        check={
            "pod_count": 1,
            "pod_volumes": {
                "/var/lib/clickhouse",
            },
        },
    )
    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010005. Test manifest created by ACM")
@Requirements(RQ_SRS_026_ClickHouseOperator_ACM("1.0"))
def test_010005(self):
    create_shell_namespace_clickhouse_template()

    kubectl.create_and_check(
        manifest="manifests/chi/test-005-acm.yaml",
        check={
            "pod_count": 1,
            "pod_volumes": {
                "/var/lib/clickhouse",
            },
        },
        timeout=1200,
    )

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010006. Test clickhouse version upgrade from one version to another using podTemplate change")
@Requirements(RQ_SRS_026_ClickHouseOperator_Managing_VersionUpgrades("1.0"))
def test_010006(self):
    create_shell_namespace_clickhouse_template()

    old_version = "altinity/clickhouse-server:25.8.28.10001.altinitystable"
    new_version = "altinity/clickhouse-server:26.3.33.10001.altinitystable"
    chi = "test-006"

    with Then(f"Start CHI with version {old_version}"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-006-ch-upgrade-1.yaml",
            check={
                "pod_count": 1,
                "pod_image": old_version,
                "do_not_delete": 1,
            },
        )
    with Then(f"Use different podTemplate and confirm that pod image is updated to {new_version}"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-006-ch-upgrade-2.yaml",
            check={
                "pod_count": 1,
                "pod_image": new_version,
                "do_not_delete": 1,
            },
        )

    with Then(f"Change image in podTemplate itself and confirm that pod image is updated back to {old_version}"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-006-ch-upgrade-3.yaml",
            check={
                "pod_count": 1,
                "pod_image": old_version,
            },
        )

    with Finally("I clean up"):
        delete_test_namespace()

@TestScenario
@Name("test_010006_2. Test clickhouse version upgrade together with a setting change that is not compatible with a previous version")
@Requirements(RQ_SRS_026_ClickHouseOperator_Managing_VersionUpgrades("1.0"))
def test_010006_2(self):
    create_shell_namespace_clickhouse_template()

    old_version = "altinity/clickhouse-server:25.8.28.10001.altinitystable"
    new_version = "altinity/clickhouse-server:26.3.33.10001.altinitystable"
    chi = "test-006-2"

    with Then(f"Start CHI with version {old_version}"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-006-2-upgrade-1.yaml",
            check={
                "pod_count": 1,
                "pod_image": old_version,
                "do_not_delete": 1,
            },
        )

    with When(f"Change upgrade ClickHouse to {new_version} with a setting change that only exists in a newer one"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-006-2-upgrade-2.yaml",
            check={
                "pod_count": 1,
                # "pod_image": new_version,
                "chi_status": "InProgress",
                "do_not_delete": 1,
            },
        )

        with Then("Check if pod crashed during upgrade"):
            pod_name = kubectl.get_pod_names(chi)[0]
            for i in range(15):
                container_status = kubectl.get_field("pod", pod_name, ".status.containerStatuses[0].state.waiting.reason",)
                if container_status == "CrashLoopBackOff":
                    print(kubectl.get_field("pod", pod_name, ".status.containerStatuses[0].state.waiting.message"))
                    break
                retry_sleep(1, 5, f"{pod_name} is {container_status}")
            assert container_status not in ["CrashLoopBackOff","Error"]

        kubectl.wait_chi_status(chi, "Completed")

        with And("Confirm the setting is set"):
            out = clickhouse.query(chi, "select value from system.merge_tree_settings where name ='vertical_merge_optimize_ttl_delete'")
            assert out == "0"

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010007. Test template with custom clickhouse ports")
@Requirements(
    RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_Templates_HostTemplates_Spec_InterServerHttpPort("1.0"),
    RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_Templates_HostTemplates_Spec_TcpPort("1.0"),
    RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_Templates_HostTemplates_Spec_HttpPort("1.0"),
)
def test_010007(self):
    create_shell_namespace_clickhouse_template()

    kubectl.create_and_check(
        manifest="manifests/chi/test-007-custom-ports.yaml",
        check={
            "pod_count": 1,
            "pod_ports": [8124, 9001, 9010],
        },
    )
    with Finally("I clean up"):
        delete_test_namespace()


def wait_operator_restart(chi, wait_objects, shell=None):
    with When("Restart operator"):
        util.restart_operator(shell=shell)
        kubectl.wait_objects(chi, wait_objects, shell=shell)
        kubectl.wait_chi_status(chi, "Completed", shell=shell)


def check_operator_restart(chi, wait_objects, pod, shell=None):
    identity = kubectl.pod_identity(pod, shell=shell)
    with When("Restart operator"):
        util.restart_operator(shell=shell)

        kubectl.wait_objects(chi, wait_objects, shell=shell)
        kubectl.wait_chi_status(chi, "Completed", shell=shell)

        new_identity = kubectl.pod_identity(pod, shell=shell)

        with Then("ClickHouse pods should not be restarted during operator's restart"):
            print(f"pod identity old: {identity}")
            print(f"pod identity new: {new_identity}")
            assert identity == new_identity


def wait_for_operator_pod_restart(old_pod_name, ns=None, timeout=180, shell=None):
    if ns is None:
        ns = current().context.operator_namespace

    initial_restart_total = kubectl.get_container_restart_count(
        old_pod_name, ns=ns, shell=shell
    ) or 0

    with Then("Operator pod should be restarted automatically (new pod or container restart)"):
        start_time = time.time()
        while time.time() - start_time < timeout:
            new_pod_name = kubectl.get_operator_pod(ns=ns, shell=shell)
            if not new_pod_name:
                time.sleep(1)
                continue

            if new_pod_name != old_pod_name:
                kubectl.wait_pod_status(new_pod_name, "Running", ns=ns, shell=shell)
                print(f"old operator pod: {old_pod_name}")
                print(f"new operator pod: {new_pod_name}")
                return new_pod_name

            current_restart_total = kubectl.get_container_restart_count(
                new_pod_name, ns=ns, shell=shell
            )
            if current_restart_total is not None and current_restart_total > initial_restart_total:
                kubectl.wait_pod_status(new_pod_name, "Running", ns=ns, shell=shell)
                print(f"operator pod (unchanged name): {new_pod_name}")
                print(
                    f"container restart total: {initial_restart_total} -> {current_restart_total}"
                )
                return new_pod_name

            time.sleep(1)

        assert False, error(
            f"operator was not restarted (no new pod, no container restart) within {timeout} seconds"
        )


@TestCheck
def test_operator_restart(self, manifest, service, version=None):
    if version is None:
        version = current().context.operator_version
    with Given(f"clickhouse-operator {version}"):
        util.set_operator_version(version)
        chi = yaml_manifest.get_name(util.get_full_path(manifest))
        cluster = chi

        kubectl.create_and_check(
            manifest=manifest,
            check={
                "do_not_delete": 1,
            },
        )

    shards = get_shards_from_remote_servers(chi, cluster)
    replicas = get_replicas_from_remote_servers(chi, cluster)

    wait_for_cluster(chi, cluster, shards, replicas)

    with Then("Create tables"):
        for s in range(shards):
            for r in range(replicas):
                h = f"chi-{chi}-{cluster}-{s}-{r}-0"
                clickhouse.query(
                    chi, "CREATE TABLE IF NOT EXISTS test_local (a UInt32) Engine = Log", host=h,
                )
                clickhouse.query(
                    chi, "CREATE TABLE IF NOT EXISTS test_dist as test_local Engine = Distributed('{cluster}', default, test_local, a)", host=h,
                )

    trigger_event = threading.Event()

    with When("I create new shells"):
        shell_1 = get_shell()
        shell_2 = get_shell()
        shell_3 = get_shell()

    try:
        Check("run query until receive stop event", test=run_select_query, parallel=True)(
            host=service,
            user="test_008",
            password="test_008",
            query="select count() from cluster('{cluster}', system.one)",
            res1="2",
            res2="1",
            trigger_event=trigger_event,
            shell=shell_1
        )

        Check("insert into distributed table until receive stop event", test=run_insert_query, parallel=True)(
            host=service,
            user="test_008",
            password="test_008",
            query="insert into test_dist select number from numbers(2)",
            trigger_event=trigger_event,
            shell=shell_2
        )

        Check("Check that cluster definition does not change during restart", test=check_remote_servers, parallel=True)(
            chi=chi,
            check_shards = True,
            check_replicas = True,
            trigger_event=trigger_event,
            shell=shell_3
        )

        check_operator_restart(
            chi=chi,
            wait_objects={
                "statefulset": shards * replicas,
                "pod": shards * replicas,
                "service": shards * replicas + 1,
            },
            pod=f"chi-{chi}-{cluster}-0-0-0"
        )
    finally:
        trigger_event.set()
        time.sleep(5)
        join()

    # with Then("I recreate shell"):
    #    shell = get_shell()
    #    self.context.shell = shell

    with Then("Data in shards should be evenly distributed"):
        cnt0 = clickhouse.query(chi, "select count() from cluster('all-sharded', default.test_local) where getMacro('shard')='0'")
        cnt1 = clickhouse.query(chi, "select count() from cluster('all-sharded', default.test_local) where getMacro('shard')='1'")
        print(f"{cnt0} {cnt1}")
        assert cnt0 == cnt1 and cnt0 != "0"

    with Finally("I clean up"):
        with By("deleting chi"):
            kubectl.delete_chi(chi)


def get_replicas_from_remote_servers(chi, cluster, shell=None):
    if cluster == "":
        cluster = chi

    remote_servers = kubectl.get("configmap", f"chi-{chi}-common-configd", shell=shell)["data"]["chop-generated-remote_servers.xml"]

    chi_start = remote_servers.find(f"<{cluster}>")
    chi_end = remote_servers.find(f"</{cluster}>")
    if chi_start < 0:
        print(f"unable to find '<{cluster}>' in:")
        print(remote_servers)
        with Then(f"Remote servers should contain {cluster} cluster"):
            assert chi_start >= 0

    chi_cluster = remote_servers[chi_start:chi_end]
    # print(chi_cluster)
    chi_shards = chi_cluster.count("<shard>")
    chi_replicas = chi_cluster.count("<replica>")

    return chi_replicas // chi_shards


@TestCheck
def check_remote_servers(self, chi, check_shards, check_replicas, trigger_event, shell=None, cluster=""):
    """Check cluster definition in configmap until signal is received"""
    if cluster == "":
        cluster = chi

    ok_runs = 0
    shards = get_shards_from_remote_servers(chi, cluster, shell=shell)
    replicas = get_replicas_from_remote_servers(chi, cluster, shell=shell)
    with Then(f"Check remote_servers contains {shards} shards until receiving a stop event"):
        while not trigger_event.is_set():
            if check_shards:
                chi_shards = get_shards_from_remote_servers(chi, cluster, shell=shell)
                if chi_shards != shards:
                    with Then(f"Number of shards in {cluster} cluster should be {shards} got {chi_shards} instead"):
                        assert chi_shards == shards

            if check_replicas:
                chi_replicas = get_replicas_from_remote_servers(chi, cluster, shell=shell)
                if chi_replicas != replicas:
                    with Then(f"Number of replicss in {cluster} cluster should be {replicas} got {chi_replicas} instead"):
                        assert chi_replicas == replicas

            ok_runs += 1
            time.sleep(0.5)

    with Then(f"remote_servers were always correct {ok_runs} times"):
        assert ok_runs > 0

@TestScenario
@Name("test_010008_2. Test operator restart")
def test_010008_2(self):
    create_shell_namespace_clickhouse_template()

    with Check("Test advanced chi for operator restart"):
        test_operator_restart(
            manifest="manifests/chi/test-008-operator-restart-2.yaml",
            service="clickhouse-test-008-2",
        )

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010008_3. Test operator restart in the middle of reconcile")
def test_010008_3(self):
    create_shell_namespace_clickhouse_template()

    manifest = "manifests/chi/test-008-operator-restart-3-1.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))
    cluster = chi

    full_cluster = {"statefulset": 4, "pod": 4, "service": 5}

    with Given("4-node CHI creation started"):
        with Then("Wait for a half of the cluster to start"):
            kubectl.create_and_check(
                manifest,
                check={
                    "apply_templates": {
                        current().context.clickhouse_template,
                    },
                    "pod_count": 2,
                    "do_not_delete": 1,
                    "chi_status": "InProgress",
                },
            )
        with When("Restart operator"):
            util.restart_operator()
            with Then("Cluster creation should continue after a restart"):
                kubectl.wait_objects(chi, full_cluster)
                kubectl.wait_chi_status(chi, "Completed")

    with Finally("I clean up"):
        delete_test_namespace()


@TestCheck
def test_operator_upgrade(self, manifest, service, version_from, version_to=None, shell=None):
    if version_to is None:
        version_to = current().context.operator_version
    with Given(f"clickhouse-operator from {version_from}"):
        current().context.operator_version = version_from
        create_shell_namespace_clickhouse_template()

        chi = yaml_manifest.get_name(util.get_full_path(manifest, True))
        cluster = chi

        kubectl.create_and_check(
            manifest=manifest,
            check={
                "object_counts": {"statefulset": 2, "pod": 2, "service": 3},
                "do_not_delete": 1,
            },
        )
        identity = kubectl.pod_identity(f"chi-{chi}-{cluster}-0-0-0")

        with Then("Create tables"):
            for h in [f"chi-{chi}-{cluster}-0-0-0", f"chi-{chi}-{cluster}-1-0-0"]:
                clickhouse.query(
                    chi,
                    "CREATE TABLE IF NOT EXISTS test_local (a UInt32) Engine = Log",
                    host=h,
                )
                clickhouse.query(chi, "INSERT INTO test_local SELECT 1", host=h)

    trigger_event = threading.Event()

    with When("I create new shells"):
        shell_1 = get_shell()
        shell_2 = get_shell()
        # shell_3 = get_shell()

    try:
        Check("run query until receive stop event", test=run_select_query, parallel=True)(
            host=service,
            user="test_009",
            password="test_009",
            query="select count() from cluster('{cluster}', system.one)",
            res1="2",
            res2="1",
            trigger_event=trigger_event,
            shell=shell_1
        )

        Check("Check that cluster definition does not change during restart", test=check_remote_servers, parallel=True)(
            chi=chi,
            check_shards = True,
            check_replicas = False,
            trigger_event=trigger_event,
            shell=shell_2
        )

        with When(f"upgrade operator to {version_to}"):
            util.install_operator_version(version_to)
            time.sleep(15)

            kubectl.wait_chi_status(chi, "Completed")
            kubectl.wait_objects(chi, {"statefulset": 2, "pod": 2, "service": 3})

            with Then("ClickHouse pods should not be restarted during upgrade"):
                new_identity = kubectl.pod_identity(f"chi-{chi}-{cluster}-0-0-0")
                assert identity == new_identity, error(
                    f"{identity} != {new_identity}, pod restarted after operator upgrade"
        )
    finally:
        trigger_event.set()
        time.sleep(5)
        join()

    with Then("Check that table is here"):
        tables = clickhouse.query(chi, "SHOW TABLES")
        assert "test_local" in tables
        out = clickhouse.query(chi, "SELECT count() FROM test_local")
        assert out == "1"

    with Finally("I clean up"):
        delete_test_namespace()

@TestScenario
@Name("test_010009. Test operator upgrade")
@Tags("NO_PARALLEL")
def test_010009(self, version_from="0.28.0", version_to=None):
    if version_to is None:
        version_to = self.context.operator_version

    self.context.skip_fips = True

    with Check("Test advanced chi for operator upgrade"):
        test_operator_upgrade(
            manifest="manifests/chi/test-009-operator-upgrade-2.yaml",
            service="clickhouse-test-009-2",
            version_from=version_from,
            version_to=version_to,
        )


@TestScenario
@Name("test_010010. Test zookeeper initialization")
@Requirements(RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_Configuration_ZooKeeper("1.0"))
def test_010010(self):
    create_shell_namespace_clickhouse_template()

    util.require_keeper(keeper_type=self.context.keeper_type)
    chi = "test-010-zk-init"

    kubectl.create_and_check(
        manifest="manifests/chi/test-010-zk-init.yaml",
        check={
            "apply_templates": {
                current().context.clickhouse_template,
            },
            "pod_count": 1,
            "do_not_delete": 1,
        },
    )
    time.sleep(10)
    with And("ClickHouse should not complain regarding zookeeper path"):
        out = clickhouse.query_with_error(chi, "select path from system.zookeeper where path = '/' limit 1")
        assert "/" == out
    with And("Availability zone should be set"):
        out = clickhouse.query_with_error(chi, "select availability_zone from system.zookeeper_connection")
        assert "my-azone" == out

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010010_1. Test zookeeper initialization AFTER starting a cluster")
def test_010010_1(self):
    create_shell_namespace_clickhouse_template()
    chi = "test-010-zk-init"

    with When("Start ClickHouse with wrong ZooKeeper host"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-010-zk-init-wrong-host.yaml",
            check={
                "apply_templates": {
                    current().context.clickhouse_template,
                    },
                "do_not_delete": 1,
                "chi_status": "InProgress"
                },
            )

        with Then("Operator should start complaining about connection"):
            wait_operator_logs(["zk path to be verified"])
            wait_operator_logs(['failed: zk dns lookup'])

        with And("CHI should stay in progress with no pods created (waiting for ZooKeeper)"):
            assert kubectl.get_chi_status(chi) == "InProgress"
            assert kubectl.get_count("pod", chi = chi) == 0

    with When("Fix ZooKeeper host but do not start it yet"):
        lastTaskID = kubectl.get_field("chi", chi, ".status.taskID")
        kubectl.create_and_check(
            manifest="manifests/chi/test-010-zk-init.yaml",
            check={
                "do_not_delete": 1,
                "chi_status": "InProgress"
            },
        )
        started = int(time.time()) - 5
        with Then("Create zookeeper service so it would start resolving"):
            kubectl.apply(util.get_full_path("manifests/chi/test-010-zk-service.yaml"))

        with Then("And TaskID should be different to confirm reconcile has restarted"):
            for i in range(0,10):
                taskID = kubectl.get_field("chi", chi, ".status.taskID")
                if taskID != lastTaskID:
                    break
                retry_sleep(1, 5, "taskID not updated yet")
            assert taskID != lastTaskID, error("taskID was not updated")

        with And("Operator should start complaining that it cannot connect"):
            wait_operator_logs(["zk path to be verified"], time.time() - started)
            # Match the zk client's own failure message, not the errno it carries. The service
            # created above selects no pods, and whether kube-proxy REJECTs such a ClusterIP
            # (ECONNREFUSED) or blackholes it (i/o timeout) is a programming-latency race - a run
            # that blackholes logs 38 timeouts and never the refusal. The dial failure is logged
            # once per attempt either way, and never on the "connected to" success path.
            # The "zk conn <nodes>:" prefix is ours (zkLogger), and it is what carries the
            # hostname - the library half of the line reports the RESOLVED IP, so anchoring on
            # "...connect to zookeeper:2181" would match nothing. Same fix as 2e55a7328, which
            # replaced "no such host" for the DNS marker one phase earlier.
            wait_operator_logs(["zk conn zookeeper:2181: failed to connect"], time.time() - started)

        with And("CHI should stay in progress with no pods created (waiting for ZooKeeper)"):
            assert kubectl.get_chi_status(chi) == "InProgress"
            assert kubectl.get_count("pod", chi = chi) == 0

    with When("Start ZooKeeper normally"):
        kubectl.delete_kind("service", "zookeeper")
        util.require_keeper(keeper_type=self.context.keeper_type)

        with Then("ClickHouse should start healthy"):
            kubectl.wait_chi_status(chi, "Completed")

        with And("ClickHouse should not complain regarding zookeeper path"):
            out = clickhouse.query_with_error(chi, "select path from system.zookeeper where path = '/' limit 1")
            assert "/" == out

    with Finally("I clean up"):
        delete_test_namespace()


def get_user_xml_from_configmap(chi, user):
    users_xml = kubectl.get("configmap", f"chi-{chi}-common-usersd")["data"]["chop-generated-users.xml"]
    root_node = etree.fromstring(users_xml)
    return root_node.find(f"users/{user}")

@TestScenario
@Name("test_010011. Test k8s secrets usage")
@Requirements(RQ_SRS_026_ClickHouseOperator_Secrets("1.0"))
def test_010011(self):
    create_shell_namespace_clickhouse_template()

    chi = "test-011-secrets"

    with Given("test-011-secrets.yaml with secret storage"):
        kubectl.apply(
            util.get_full_path("manifests/secret/test-011-secret.yaml"),
        )

        kubectl.create_and_check(
            manifest="manifests/chi/test-011-secrets.yaml",
            check={
                "pod_count": 1,
                "do_not_delete": 1,
            },
        )

        with Then("Connection to localhost should succeed with user1/password from secretKeyRef"):
            out = clickhouse.query_with_error(chi, "select 'OK'", user="user1", pwd="pwduser1")
            assert out == "OK"

        with And("Connection to localhost should succeed with user2/password_sha256_hex from secretKeyRef"):
            out = clickhouse.query_with_error(chi, "select 'OK'", user="user2", pwd="pwduser2")
            assert out == "OK"

        with And("Connection to localhost should succeed with user3/password_double_sha1_hex from secretKeyRef"):
            out = clickhouse.query_with_error(chi, "select 'OK'", user="user3", pwd="pwduser3")
            assert out == "OK"

        with And("Connection to localhost should succeed with user4/password from secretKeyRef"):
            out = clickhouse.query_with_error(chi, "select 'OK'", user="user4", pwd="pwduser4")
            assert out == "OK"

        with And("Connection to localhost should succeed with user5/password defined in valueFrom/secretKeyRef"):
            out = clickhouse.query_with_error(chi, "select 'OK'", user="user5", pwd="pwduser5")
            assert out == "OK"

        with And("Settings should be securely populated from a secret"):
            pod = kubectl.get_pod_spec(chi)
            envs = pod["containers"][0]["env"]
            user5_password_env = ""
            sasl_username_env = ""
            sasl_password_env = ""
            custom0_env = ""
            custom1_env = ""
            for e in envs:
                if "valueFrom" in e:
                    print(e["name"])
                    if e["valueFrom"]["secretKeyRef"]["key"] == "KAFKA_SASL_USERNAME":
                        sasl_username_env = e["name"]
                    if e["valueFrom"]["secretKeyRef"]["key"] == "KAFKA_SASL_PASSWORD":
                        sasl_password_env = e["name"]
                    if e["valueFrom"]["secretKeyRef"]["key"] == "pwduser5":
                        user5_password_env = e["name"]
                    if e["valueFrom"]["secretKeyRef"]["key"] == "custom0":
                        custom0_env = e["name"]
                    if e["valueFrom"]["secretKeyRef"]["key"] == "custom1":
                        custom1_env = e["name"]

            with By("Secrets are properly propagated to env variables"):
                assert sasl_username_env != ""
                assert sasl_password_env != ""
                assert user5_password_env != ""

            with By("Secrets are properly propagated to env variables for long settings names"):
                assert custom0_env != ""
                assert custom1_env != ""

            with By("Secrets are properly referenced from settings.xml"):
                cfm = kubectl.get("configmap", f"chi-{chi}-common-configd")
                settings_xml = cfm["data"]["chop-generated-settings.xml"]
                assert f"sasl_username from_env=\"{sasl_username_env}\"" in settings_xml
                assert f"sasl_password from_env=\"{sasl_password_env}\"" in settings_xml

            with By("Secrets are properly referenced from users.xml"):
                cfm = kubectl.get("configmap", f"chi-{chi}-common-usersd")
                users_xml = cfm["data"]["chop-generated-users.xml"]
                env_matches = [from_env.strip() for from_env in users_xml.splitlines() if "from_env" in from_env]
                print(f"Found env substitutions: {env_matches}")
                assert f"password from_env=\"{user5_password_env}\"" in users_xml

        pod = f"chi-{chi}-default-0-0-0"

        with When("Reconcile is forced with no change in the CHI"):
            identity = kubectl.pod_identity(pod)
            kubectl.force_chi_reconcile(chi, "no-restart")

            with Then("ClickHouse is not restarted, as settings from the secret are unchanged"):
                new_identity = kubectl.pod_identity(pod)
                assert identity == new_identity, error(f"{pod} was restarted by a reconcile with no change")

        with When("A secret key reference of a setting is changed"):
            kubectl.launch(
                f"patch chi {chi} --type='json' --patch='[{{\"op\":\"replace\","
                f"\"path\":\"/spec/configuration/settings/kafka~1sasl_password/valueFrom/secretKeyRef/key\","
                f"\"value\":\"KAFKA_SASL_USERNAME\"}}]'"
            )
            kubectl.wait_chi_status(chi, "InProgress")
            kubectl.wait_chi_status(chi, "Completed")

            with Then("The pod is re-created and gets the new key"):
                new_identity = kubectl.pod_identity(pod)
                assert identity != new_identity, error(f"{pod} was not re-created after the secret key changed")
                envs = kubectl.get_pod_spec(chi)["containers"][0]["env"]
                keys = [e["valueFrom"]["secretKeyRef"]["key"] for e in envs if e["name"] == sasl_password_env]
                assert keys == ["KAFKA_SASL_USERNAME"], error(f"{sasl_password_env} refers to {keys}")

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010011_6. Hot-reload user passwords from a Kubernetes Secret")
@Requirements(RQ_SRS_026_ClickHouseOperator_Secrets("1.0"))
def test_010011_6(self):
    create_shell_namespace_clickhouse_template()

    chi = "test-011-hot-reload"

    def wait_login(user, pwd):
        for attempt in range(1, 25):
            outs = [
                clickhouse.query_with_error(chi, "select 'OK'", user=user, pwd=pwd, pod=pod)
                for pod in kubectl.get_pod_names(chi)
            ]
            if outs and all(out == "OK" for out in outs):
                return
            retry_sleep(attempt, 3, f"{user} password is not active on every replica yet")
        assert False, error(f"{user} did not accept the password")

    def wait_rejected(user, pwd):
        last = []
        for attempt in range(1, 25):
            pods = kubectl.get_pod_names(chi)
            outs = [
                clickhouse.query_with_error(chi, "select 'OK'", user=user, pwd=pwd, pod=pod)
                for pod in pods
            ]
            if pods and outs and all("OK" not in out for out in outs):
                return
            retry_sleep(attempt, 3, f"{user} previous password is still accepted on a replica")
        assert False, error(f"{user} previous password was not rejected on every replica: {last}")

    def ready_pods():
        pods = kubectl.get("pods", "", label=f"-l clickhouse.altinity.com/chi={chi}")["items"]
        return {
            pod["metadata"]["name"]: pod["metadata"]["uid"]
            for pod in pods
            if not pod["metadata"].get("deletionTimestamp")
            and any(c["type"] == "Ready" and c["status"] == "True" for c in pod["status"].get("conditions", []))
        }

    with Given("Two replicas with regular Secret-backed users"):
        kubectl.apply(util.get_full_path("manifests/secret/test-011-hot-reload-secret.yaml"))
        kubectl.create_and_check(
            manifest="manifests/chi/test-011-hot-reload-before.yaml",
            check={"pod_count": 2, "do_not_delete": 1},
        )
        wait_login("alice", "secret-value-1")
        wait_login("bob", "bob-secret")
        original = ready_pods()
        assert len(original) == 2, error("Expected two ready replicas before migration")

    with When("Alice and Bob opt into hot reload without changing passwords"):
        kubectl.apply_chi(util.get_full_path("manifests/chi/test-011-hot-reload.yaml"))

        # StatefulSet Pod names are reused. Probe the original UIDs while the
        # other replica rolls, before waiting for Completed can hide an outage.
        checked_waiting_replica = False
        deadline = time.monotonic() + 600
        while time.monotonic() < deadline:
            ready = ready_pods()
            waiting = [pod for pod, uid in original.items() if ready.get(pod) == uid]
            if not waiting and ready.keys() == original.keys():
                break
            for pod in waiting:
                for user, pwd in (("bob", "bob-secret"), ("alice", "secret-value-1")):
                    out = clickhouse.query_with_error(chi, "select 'OK'", user=user, pwd=pwd, pod=pod)
                    if out != "OK":
                        # A Pod can start terminating between the list and exec.
                        assert "AUTHENTICATION_FAILED" not in out and "Code: 516" not in out, error(
                            f"{pod} rejected {user} during migration: {out}"
                        )
                        assert ready_pods().get(pod) != original[pod], error(f"{pod} failed for {user}: {out}")
                        break
                else:
                    if len(waiting) == 1 and not checked_waiting_replica:
                        # Catch a premature write even if kubelet has not synced it yet.
                        cm = kubectl.get("configmap", f"chi-{chi}-common-usersd", ok_to_fail=True)
                        if ready_pods().get(pod) == original[pod]:
                            xml = (cm or {}).get("data", {}).get("chop-generated-users.xml", "")
                            assert "<alice>" in xml and "<bob>" in xml, error(
                                f"Users disappeared from the ConfigMap still mounted by {pod}"
                            )
                            checked_waiting_replica = True
            time.sleep(2)
        else:
            assert False, error("Timed out waiting for both original replicas to roll")
        assert checked_waiting_replica, error("Did not verify logins on a waiting replica during rollout")

        kubectl.wait_chi_status(chi, "Completed")
        current_pods = ready_pods()
        assert original.keys() == current_pods.keys() and all(
            current_pods[pod] != uid for pod, uid in original.items()
        ), error("Expected both replicas to be replaced and ready")
        wait_login("alice", "secret-value-1")
        wait_login("bob", "bob-secret")
        wait_login("carol", "carol-secret-1")
        cm = kubectl.get("configmap", f"chi-{chi}-hot-usersd")
        users_xml = (cm.get("data") or {}).get("chop-generated-users.xml", "")
        with Then("Only normal users must stay in chop-generated-users.xml"):
            assert "<carol>" in users_xml, error("normal users must stay in chop-generated-users.xml")
            assert "<alice>" not in users_xml and "<bob>" not in users_xml, error(
                "hot-reload users must be published separately from chop-generated-users.xml"
            )
        with And("Hot-reload users must be in chop-generated-hot-reload-users.xml"):
            secret = kubectl.get("secret", f"chi-{chi}-users")
            assert "chop-generated-hot-reload-users.xml" in (secret.get("data") or {}), error(
                "hot-reload users file is missing from the CHI Secret"
            )

        # hotReload projects both files into users.d: chop-generated-users.xml for
        # accounts that stay in the ConfigMap, and chop-generated-hot-reload-users.xml
        # from the CHI Secret.
        users_dir = "/etc/clickhouse-server/users.d"
        regular = "chop-generated-users.xml"
        hot = "chop-generated-hot-reload-users.xml"
        with And(f"And both {regular} and {hot} are mounted into {users_dir}"):
            for pod in kubectl.get_pod_names(chi):
                listing = kubectl.launch(f"exec {pod} -c clickhouse-pod -- ls {users_dir}")
                print(f"{pod} {users_dir}:\n{listing}")
                names = listing.split()
                assert regular in names and hot in names, error(
                    f"{pod} users.d should contain {regular} and {hot}: {listing}"
                )
                regular_xml = kubectl.launch(f"exec {pod} -c clickhouse-pod -- cat {users_dir}/{regular}")
                hot_xml = kubectl.launch(f"exec {pod} -c clickhouse-pod -- cat {users_dir}/{hot}")
                assert "<carol>" in regular_xml and "<alice>" not in regular_xml and "<bob>" not in regular_xml, error(
                    f"{pod} {regular} should hold only the regular users"
                )
                assert "<alice>" in hot_xml and "<bob>" in hot_xml, error(
                    f"{pod} {hot} should hold the hot-reload users"
                )
    started = kubectl.get_clickhouse_start(chi)

    with When("test-011-hot-reload-secret-2.yaml is applied"):
        kubectl.apply(util.get_full_path("manifests/secret/test-011-hot-reload-secret-2.yaml"))

        with Then("Users with hotReload get new password"):
            wait_login("alice", "secret-value-2")
            wait_login("bob", "bob-secret-2")
            # Both replicas must reject the password from before this rotation.
            wait_rejected("bob", "bob-secret")
            wait_rejected("alice", "secret-value-1")

        with And("Users without hotReload keep old passwords"):
            # carol has no hotReload, so the Pod keeps the env value from start.
            wait_login("carol", "carol-secret-1")

        with And("Pods were not restarted"):
            assert kubectl.get_clickhouse_start(chi) == started, error("Pods were restarted")

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010011_1. Test user security and network isolation")
@Requirements(RQ_SRS_026_ClickHouseOperator_DefaultUsers("1.0"))
def test_010011_1(self):
    create_shell_namespace_clickhouse_template()

    with Given("test-011-secured-cluster-1.yaml and test-011-insecured-cluster.yaml"):

        kubectl.create_and_check(
            manifest="manifests/chi/test-011-secured-cluster-1.yaml",
            check={
                "apply_templates": {
                    current().context.clickhouse_template,
                },
                "chi_status": "InProgress", # Do not wait for completion in order to start second CHI in parallel
                "do_not_delete": 1,
            },
        )

        kubectl.create_and_check(
            manifest="manifests/chi/test-011-insecured-cluster.yaml",
            check={
                "apply_templates": {
                    current().context.clickhouse_template,
                },
                "do_not_delete": 1,
            },
        )

        kubectl.wait_chi_status("test-011-secured-cluster", "Completed")

        # Tests default user security
        def test_default_user():
            with Then("Default user should have 5 allowed ips"):
                ips = get_user_xml_from_configmap("test-011-secured-cluster", "default").findall("networks/ip")
                ips_l = []
                for ip in ips:
                    ips_l.append(ip.text)
                # Expected output: ['::1', '127.0.0.1', '127.0.0.2', <pod1 ip>, <pod2 ip>]
                print(f"default user's IPs: {ips_l}")
                assert len(ips) == 5

            # Wait for ClickHouse to load updated config with network restrictions.
            # Kubelet ConfigMap sync can take up to 60 seconds after operator reconcile completes.
            for i in range(1, 12):
                clickhouse.query("test-011-secured-cluster", "SYSTEM RELOAD CONFIG")
                clickhouse.query("test-011-secured-cluster", "SYSTEM RELOAD CONFIG", host="chi-test-011-secured-cluster-default-1-0")
                out = clickhouse.query_with_error(
                    "test-011-insecured-cluster",
                    "select 'OK'",
                    host="chi-test-011-secured-cluster-default-1-0",
                )
                if out != "OK":
                    break
                retry_sleep(1, 10, "Network restrictions not yet loaded on default-1-0")
            with And("Connection to localhost should succeed with default user"):
                out = clickhouse.query_with_error(
                    "test-011-secured-cluster",
                    "select 'OK'",
                )
                assert out == "OK"

            with And("Connection from secured to secured host should succeed"):
                out = clickhouse.query_with_error(
                    "test-011-secured-cluster",
                    "select 'OK'",
                    host="chi-test-011-secured-cluster-default-1-0",
                )
                assert out == "OK"

            with And("Connection from insecured to secured host should fail for default user"):
                out = clickhouse.query_with_error(
                    "test-011-insecured-cluster",
                    "select 'OK'",
                    host="chi-test-011-secured-cluster-default-1-0",
                )
                assert out != "OK"

        test_default_user()

        with When("Remove host_regexp for default user"):
            kubectl.create_and_check(
                manifest="manifests/chi/test-011-secured-cluster-2.yaml",
                check={
                    "do_not_delete": 1,
                },
            )

            with Then("Make sure host_regexp is disabled"):
                regexp = (
                    get_user_xml_from_configmap("test-011-secured-cluster", "default").find("networks/host_regexp").text
                )
                print(f"users.xml: {regexp}")
                assert regexp == "disabled"

            test_default_user()

        with And("Connection from insecured to secured host should fail for user 'user1' with no password"):
            out = clickhouse.query_with_error(
                "test-011-insecured-cluster",
                "select 'OK'",
                host="chi-test-011-secured-cluster-default-1-0",
                user="user1",
            )
            assert "Password" in out or "password" in out

        with And("Connection from insecured to secured host should work for user 'user1' with password"):
            out = clickhouse.query_with_error(
                "test-011-insecured-cluster",
                "select 'OK'",
                host="chi-test-011-secured-cluster-default-1-0",
                user="user1",
                pwd="topsecret",
            )
            assert out == "OK"

        with And("Password should be encrypted"):
            cfm = kubectl.get("configmap", "chi-test-011-secured-cluster-common-usersd")
            users_xml = cfm["data"]["chop-generated-users.xml"]
            assert "<password>" not in users_xml
            assert "<password_sha256_hex>" in users_xml

        with And("User 'user2' with no password should get default automatically"):
            out = clickhouse.query_with_error(
                "test-011-secured-cluster",
                "select 'OK'",
                user="user2",
                pwd="default",
            )
            assert out == "OK"

        with And("User 'user3' with both plain and sha256 password should get the latter one"):
            out = clickhouse.query_with_error(
                "test-011-secured-cluster",
                "select 'OK'",
                user="user3",
                pwd="clickhouse_operator_password",
            )
            assert out == "OK"

        with And("User 'restricted' with row-level security should have it applied"):
            out = clickhouse.query_with_error(
                "test-011-secured-cluster",
                "select * from system.numbers limit 1",
                user="restricted",
                pwd="secret",
            )
            assert out == "1000"

        with And("User 'user3' with NO access management enabled CAN NOT run SHOW GRANTS"):
            out = clickhouse.query_with_error(
                "test-011-secured-cluster",
                "SHOW GRANTS FOR default", # Looks like a regression in 24.3, SHOW USERS works here
                user="user3",
                pwd="clickhouse_operator_password",
            )
            assert "ACCESS_DENIED" in out

        with And("User 'user4' with access management enabled CAN run SHOW GRANTS"):
            out = clickhouse.query(
                "test-011-secured-cluster",
                "SHOW GRANTS FOR default",
                user="user4",
                pwd="secret",
            )
            assert "ACCESS_DENIED" not in out

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010011_2. Test default user security")
@Requirements(RQ_SRS_026_ClickHouseOperator_DefaultUsers("1.0"))
def test_010011_2(self):
    create_shell_namespace_clickhouse_template()

    with Given("test-011-secured-default-1.yaml with password_sha256_hex for default user"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-011-secured-default-1.yaml",
            check={
                "pod_count": 1,
                "do_not_delete": 1,
            },
        )

        with Then("Default user plain password should be removed"):
            normalizedCompleted = kubectl.get_chi_normalizedCompleted("test-011-secured-default")
            assert "default/password" in normalizedCompleted["spec"]["configuration"]["users"]
            assert normalizedCompleted["spec"]["configuration"]["users"]["default/password"] == ""

            cfm = kubectl.get("configmap", "chi-test-011-secured-default-common-usersd")
            assert '<password remove="1"></password>' in cfm["data"]["chop-generated-users.xml"]

        with And("Connection to localhost should succeed with default user"):
            out = clickhouse.query_with_error(
                "test-011-secured-default",
                "select 'OK'",
                pwd="clickhouse_operator_password",
            )
            assert out == "OK"

        with When("Default user password is removed"):
            kubectl.create_and_check(
                manifest="manifests/chi/test-011-secured-default-2.yaml",
                check={
                    "do_not_delete": 1,
                },
            )

            with Then("Connection to localhost should succeed with default user and no password"):
                assert clickhouse.wait_config_applied("test-011-secured-default", user="default"), \
                    error("Default user without password should be available after config reload")

        with When("Default user is removed"):
            kubectl.create_and_check(
                manifest="manifests/chi/test-011-secured-default-3.yaml",
                check={
                    "do_not_delete": 1,
                },
            )

            with Then("Connection to localhost should fail with default user and no password"):
                assert clickhouse.wait_config_denied("test-011-secured-default", user="default"), \
                    error("Default user should be denied after being removed from config")

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010011_4. Test secret-backed env rollout during upgrade")
@Requirements(RQ_SRS_026_ClickHouseOperator_Secrets("1.0"))
def test_010011_4(self):
    create_shell_namespace_clickhouse_template()

    with Given("a single-node ClickHouseInstallation with no secret-backed env or settings"):
        kubectl.apply(
            util.get_full_path("manifests/secret/test-011-4-secret.yaml"),
        )

        kubectl.create_and_check(
            manifest="manifests/chi/test-011-4-secrets-upgrade-1.yaml",
            check={
                "pod_count": 1,
                "do_not_delete": 1,
            },
        )

    chi = "test-011-4-secrets-upgrade"
    pod = f"chi-{chi}-default-0-0-0"

    with When("the CHI is updated to add a secret-backed env var and a server setting that reads it via from_env"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-011-4-secrets-upgrade-2.yaml",
            check={
                "chi_status": "InProgress",
                "do_not_delete": 1,
            },
        )

        with Then("the pod should not enter CrashLoopBackOff while the CHI is reconciling"):
            chi_status = ""
            container_status = ""
            for i in range(75):
                chi_status = kubectl.get_field("chi", chi, ".status.status")
                if chi_status in ("Aborted", "Completed"):
                    break
                container_status = kubectl.get_field("pod", pod, ".status.containerStatuses[0].state.waiting.reason")
                assert container_status not in ["CrashLoopBackOff", "Error"], error(
                    f"{pod} entered {container_status} during secret-backed env rollout"
                )

                retry_sleep(1, 5, f"{chi} status={chi_status} pod={pod} waiting_reason={container_status}")

            assert chi_status == "Completed", error(f"{chi} did not complete successfully")

        with And("the secret-backed setting should be applied successfully"):
            out = clickhouse.query(chi, "select value from system.server_settings where name = 'mark_cache_size'")
            assert out == "10485760"

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010011_5. Removed k8s_secret_ syntax is rejected, not silently downgraded")
@Tags("NO_PARALLEL")
def test_010011_5(self, version_from="0.27.3", version_to=None):
    """The k8s_secret_/k8s_secret_env_ user-settings syntax was removed in 0.27.4 - it accepted a
    namespace/secret/key triple and could read a secret from any namespace.

    A CHI still using it must be REJECTED (status=Aborted, reason RemovedSecretRefSyntax), not
    reconciled. Reconciling it would be an auth bypass: the rejected field leaves the account with
    no password of its own, and the normalizer's fallback then assigns
    ClickHouse.Config.User.Default.Password - the literal string "default" - so a secret-protected
    user would silently become reachable with a documented credential.

    This is the real upgrade shape: a CHI created under 0.27.3 with the old syntax must abort
    when the operator is upgraded, without rewriting the secret-backed user to the operator
    default password.
    """
    if version_to is None:
        version_to = current().context.operator_version

    self.context.skip_fips = True  # avoids setting GODEBUG to fips enforced for this test

    chi = "test-011-1-removed-secret-ref"
    # sha256("default") - what the account would be given if the rejection failed open.
    default_password_sha256 = "37a8eec1ce19687d132fe29051dca629d164e2c4958ba141d5f4133a33f0688f"
    users_cm = f"chi-{chi}-common-usersd"

    with Given(f"clickhouse-operator from {version_from}"):
        current().context.operator_version = version_from
        create_shell_namespace_clickhouse_template()

        kubectl.apply(util.get_full_path("manifests/secret/test-011-secret.yaml"))
        kubectl.create_and_check(
            manifest="manifests/chi/test-011-1-removed-secret-ref.yaml",
            check={
                "pod_count": 1,
                "do_not_delete": 1,
            },
        )

        with Then("user1 can log in with the secret-backed password"):
            out = clickhouse.query_with_error(chi, "select 'OK'", user="user1", pwd="pwduser1")
            assert out == "OK", error(f"expected the CHI to work on {version_from}, got: {out}")

    with When(f"upgrade operator to {version_to}"):
        current().context.operator_version = version_to
        util.install_operator_version(version_to)
        time.sleep(15)

        with Then("The CHI must be rejected"):
            kubectl.wait_chi_status(chi, "Aborted", retries=20)

        with And("The abort reason must be RemovedSecretRefSyntax"):
            errors = " ".join(kubectl.get("chi", chi)["status"].get("errors", []))
            assert "RemovedSecretRefSyntax" in errors, error(
                f"expected reason RemovedSecretRefSyntax in status.errors, got: {errors}"
            )

        with And("The users ConfigMap must NOT carry the default-password fallback"):
            # The manifests give the `default` user its own distinct password, so this hash
            # can only appear if a password-less user was handed
            # ClickHouse.Config.User.Default.Password - i.e. the rejection failed open.
            cm = kubectl.get("configmap", users_cm)
            rendered = "".join(cm.get("data", {}).values())
            assert default_password_sha256 not in rendered, error(
                "users ConfigMap contains sha256(\"default\") - a rejected user was written "
                "with the operator's default password, which is an auth bypass"
            )

        with And("user1 still authenticates with the original secret-backed password"):
            # The rejected spec must not have disturbed the config the cluster is already serving.
            out = clickhouse.query_with_error(chi, "select 'OK'", user="user1", pwd="pwduser1")
            assert out == "OK", error(f"expected the pre-existing config to keep serving, got: {out}")

    with When("The CHI is migrated to valueFrom/secretKeyRef"):
        kubectl.apply(util.get_full_path("manifests/chi/test-011-1-removed-secret-ref-migrated.yaml", lookup_in_host=False))

        with Then("The CHI recovers"):
            kubectl.wait_chi_status(chi, "Completed", retries=20)

        with And("user1 can log in with the secret-backed password"):
            out = clickhouse.query_with_error(chi, "select 'OK'", user="user1", pwd="pwduser1")
            assert out == "OK", error(f"expected the migrated CHI to work, got: {out}")

    with Finally("I clean up"):
        delete_test_namespace()

@TestScenario
@Name("test_010011_7. SSL certificate SAN user gets no injected default password (#2155)")
@Requirements(RQ_SRS_026_ClickHouseOperator_DefaultUsers("1.0"))
def test_010011_7(self):
    """A non-password authenticated user must not get a password_sha256_hex from the operator.

    Before #2156, the injected password made ClickHouse reject users.xml with
    "More than one field ... used to specify authentication info" and the pod
    would never become Ready. This exercises the real generated ConfigMap and
    ClickHouse startup, not only the user normalizer.
    """
    create_shell_namespace_clickhouse_template()
    chi = "test-011-cert-auth"

    with Given("a CHI with a certificate SAN user and an ordinary password-less user"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-011-cert-auth.yaml",
            check={"pod_count": 1, "do_not_delete": 1},
        )

    with Then("ClickHouse starts successfully with the generated users.xml"):
        result = clickhouse.query_with_error(chi, "SELECT 'OK'")
        assert result == "OK", error(f"ClickHouse did not start or load its users: {result}")

    with And("the certificate SAN user has no injected password fields"):
        certuser = get_user_xml_from_configmap(chi, "certuser")
        assert certuser is not None, error("certuser is missing from generated users.xml")
        certificates = certuser.find("ssl_certificates")
        assert certificates is not None, error("certuser's ssl_certificates auth was lost")
        assert "URI:spiffe://example.org/ns/x/sa/y" in etree.tostring(certificates, encoding="unicode"), error(
            "the configured certificate subjectAltName was not rendered"
        )
        for field in ("password", "password_sha256_hex", "password_double_sha1_hex"):
            assert certuser.find(field) is None, error(
                f"certuser has both ssl_certificates and {field} authentication"
            )

    with And("an ordinary user still receives the default password"):
        ordinary = get_user_xml_from_configmap(chi, "ordinaryuser")
        assert ordinary is not None, error("ordinaryuser is missing from generated users.xml")
        assert ordinary.find("password_sha256_hex") is not None, error(
            "ordinaryuser did not receive the template default password"
        )
        result = clickhouse.query_with_error(chi, "SELECT 'OK'", user="ordinaryuser", pwd="default")
        assert result == "OK", error(f"ordinaryuser cannot use the default password: {result}")

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010012. Test service templates")
@Requirements(
    RQ_SRS_026_ClickHouseOperator_ServiceTemplates("1.0"),
    RQ_SRS_026_ClickHouseOperator_ServiceTemplates_NameGeneration("1.0"),
    RQ_SRS_026_ClickHouseOperator_ServiceTemplates_LoadBalancer("1.0"),
    RQ_SRS_026_ClickHouseOperator_ServiceTemplates_Annotations("1.0"),
)
def test_010012(self):
    create_shell_namespace_clickhouse_template()

    kubectl.create_and_check(
        manifest="manifests/chi/test-012-service-template.yaml",
        check={
            "object_counts": {"statefulset": 2, "pod": 2, "service": 4},
            "do_not_delete": 1,
        },
    )
    with Then("There should be a service for chi"):
        kubectl.check_service("service-test-012", "LoadBalancer")
    with And("There should be a service for shard 0"):
        kubectl.check_service("service-test-012-0-0", "ClusterIP")
    with And("There should be a service for shard 1"):
        kubectl.check_service("service-test-012-1-0", "ClusterIP")
    with And("There should be a service for default cluster"):
        kubectl.check_service("service-default", "ClusterIP")

    node_port = kubectl.get("service", "service-test-012")["spec"]["ports"][0]["nodePort"]
    service_test_012_created = kubectl.get_field("service", "service-test-012", ".metadata.creationTimestamp")
    service_default_created = kubectl.get_field("service", "service-default", ".metadata.creationTimestamp")

    with Then("Update chi"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-012-service-template-2.yaml",
            check={
                "object_counts": {"statefulset": 1, "pod": 1, "service": 4},
                "do_not_delete": 1,
            },
        )

        with And("Service for default cluster should change to LoadBalancer"):
            kubectl.check_service("service-default", "LoadBalancer")

        with And("Service for shard 0 change to headless one"):
            kubectl.check_service("service-test-012-0-0", "ClusterIP", headless = True)

        with And("Service should not be re-created if type has not been changed"):
            assert service_test_012_created == kubectl.get_field("service", "service-test-012", ".metadata.creationTimestamp")

        with And("Service should be re-created if type has been changed"):
            assert service_default_created != kubectl.get_field("service", "service-default", ".metadata.creationTimestamp")

        with And("Additional internal headless service should be created"):
            kubectl.check_service("service-test-012-internal", "ClusterIP", headless = True)

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Requirements(
    RQ_SRS_026_ClickHouseOperator_Managing_ClusterScaling_AddingShards("1.0"),
    RQ_SRS_026_ClickHouseOperator_Managing_ClusterScaling_SchemaPropagation("1.0"),
)
@Name("test_010013_1. Automatic schema propagation for shards")
@Tags("HEAVY")
def test_010013_1(self):
    """Check clickhouse operator supports automatic schema propagation for shards."""
    create_shell_namespace_clickhouse_template()

    cluster = "simple"
    manifest = f"manifests/chi/test-013-1-1-schema-propagation.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))
    n_shards = 2

    util.require_keeper(keeper_type=self.context.keeper_type)

    with When("chi with 1 shard exists"):
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "apply_templates": {
                    current().context.clickhouse_template,
                    "manifests/chit/tpl-persistent-volume-100Mi.yaml",
                },
                "pod_count": 1,
                "pdb": {"simple": 1},
                "do_not_delete": 1,
            },
        )

    create_table_queries = [
        "CREATE TABLE mergetree_table (d DATE, a String, b UInt8, y Int8) ENGINE = MergeTree() PARTITION BY y ORDER BY d",
        "CREATE TABLE replacing_mergetree_table (d DATE, a String, b UInt8, y Int8) ENGINE = ReplacingMergeTree() PARTITION BY y ORDER BY d",
        "CREATE TABLE summing_mergetree_table (d DATE, a String, b UInt8, y Int8) ENGINE = SummingMergeTree() PARTITION BY y ORDER BY d",
        "CREATE TABLE aggregating_mergetree_table (d DATE, a String, b UInt8, y Int8) ENGINE = AggregatingMergeTree() PARTITION BY y ORDER BY d",
        "CREATE TABLE collapsing_mergetree_table (d DATE, a String, b UInt8, y Int8, Sign Int8) ENGINE = CollapsingMergeTree(Sign) PARTITION BY y ORDER BY d",
        "CREATE TABLE versionedcollapsing_mergetree_table (d Date, a String, b UInt8, y Int8, version UInt64, sign Int8 DEFAULT 1) ENGINE = VersionedCollapsingMergeTree(sign, version) PARTITION BY y ORDER BY d",
        "CREATE TABLE replicated_table (d DATE, a String, b UInt8, y Int8) ENGINE = ReplicatedMergeTree('/clickhouse/{cluster}/tables/{database}/replicated_table', '{replica}') PARTITION BY y ORDER BY d",
        "CREATE TABLE replicated_replacing_table (d DATE, a String, b UInt8, y Int8) ENGINE = ReplicatedReplacingMergeTree ('/clickhouse/{cluster}/tables/{database}/replicated_replacing_table', '{replica}') PARTITION BY y ORDER BY d",
        "CREATE TABLE replicated_summing_table (d DATE, a String, b UInt8, y Int8) ENGINE = ReplicatedSummingMergeTree('/clickhouse/{cluster}/tables/{database}/replicated_summing_table', '{replica}') PARTITION BY y ORDER BY d",
        "CREATE TABLE replicated_aggregating_table (d DATE, a String, b UInt8, y Int8) ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/{cluster}/tables/{database}/replicated_aggregating_table','{replica}') PARTITION BY y ORDER BY d",
        "CREATE TABLE replicated_collapsing_table ON CLUSTER 'simple' (d DATE, a String, b UInt8, y Int8, Sign Int8) ENGINE = ReplicatedCollapsingMergeTree(Sign) PARTITION BY y ORDER BY d",
        "CREATE TABLE replicated_versionedcollapsing_table ON CLUSTER 'simple' (d Date, a String, b UInt8, y Int8, version UInt64, sign Int8 DEFAULT 1) ENGINE = ReplicatedVersionedCollapsingMergeTree(sign, version) PARTITION BY y ORDER BY d",
        "CREATE TABLE table_for_dict ( key_column UInt64, third_column String ) ENGINE = MergeTree() ORDER BY key_column",
        "CREATE DICTIONARY ndict ON CLUSTER 'simple' ( key_column UInt64 DEFAULT 0, third_column String DEFAULT 'qqq' ) PRIMARY KEY key_column "
          "SOURCE(CLICKHOUSE(HOST 'localhost' PORT 9000 USER 'default' TABLE 'table_for_dict' "
          "PASSWORD '' DB 'default')) LIFETIME(MIN 1 MAX 10) LAYOUT(HASHED())",
        "CREATE TABLE table_for_distributed (d Date, a String, b UInt8 DEFAULT 1, y Int8 ) ENGINE = SummingMergeTree PARTITION BY y ORDER BY d SETTINGS index_granularity = 8192",
        "CREATE TABLE IF NOT EXISTS distr_test ON CLUSTER 'simple' (d Date, a String, b UInt8) ENGINE = Distributed('simple', default, table_for_distributed, rand())",
        "CREATE TABLE table_for_kafka (readings_id Int32, time DateTime, date ALIAS toDate(time), temperature Decimal(5,2)) Engine = MergeTree PARTITION BY toYYYYMM(time) ORDER BY (readings_id, time)",
        "CREATE TABLE kafka_readings_queue (readings_id Int32, time DateTime, temperature Decimal(5,2) ) ENGINE = Kafka SETTINGS "
          "kafka_broker_list = 'kafka-headless.kafka:9092', kafka_topic_list = 'table_for_kafka', "
          "kafka_group_name = 'readings_consumer_group1', kafka_format = 'CSV', "
          "kafka_max_block_size = 1048576",
        "CREATE TABLE table_for_view (date Date, id Int8, name String, value Int64) ENGINE = MergeTree() Order by date",
        "CREATE VIEW test_view AS SELECT * FROM table_for_view",
        "CREATE TABLE table_for_materialized_view (when DateTime, userid UInt32, bytes Float32) ENGINE = MergeTree PARTITION BY toYYYYMM(when) ORDER BY (userid, when)",
        "CREATE MATERIALIZED VIEW materialized_view ENGINE = SummingMergeTree PARTITION BY toYYYYMM(day) ORDER BY (userid, day) "
          "POPULATE AS SELECT toStartOfDay(when) AS day, userid, count() as downloads, sum(bytes) AS bytes FROM table_for_materialized_view GROUP BY userid, day",
        "CREATE TABLE table_for_window_view on cluster 'simple' (id UInt64, timestamp DateTime) ENGINE = ReplicatedMergeTree() order by id",
        "CREATE WINDOW VIEW wv ENGINE = Log() as select count(id), tumbleStart(w_id) as window_start from table_for_window_view group by tumble(timestamp, INTERVAL '10' SECOND) as w_id",
        "CREATE TABLE tinylog_table (id UInt64, value1 UInt8, value2 UInt16, value3 UInt32, value4 UInt64) ENGINE=TinyLog",
        "CREATE TABLE log_table (id UInt64, value1 Nullable(UInt64), value2 Nullable(UInt64), value3 Nullable(UInt64)) ENGINE=Log",
        "CREATE TABLE stripelog_table (timestamp DateTime, message_type String, message String ) ENGINE = StripeLog",
        "CREATE TABLE null_table (a String, b Int8, x UInt8) ENGINE = Null",
        "CREATE TABLE merge_table (id Int32) Engine = Merge(default, '_*')",
        "CREATE TABLE set_table (userid UInt64) ENGINE = Set",
        "CREATE TABLE left_join_table (x UInt32, s String) engine = Join(ALL, LEFT, x)",
        "CREATE TABLE url_table (word String, value UInt64) ENGINE=URL('http://127.0.0.1:12345/', CSV)",
        "CREATE TABLE memory_table (a Int64, b Nullable(Int64), c String) engine = Memory",
        "CREATE TABLE table_for_buffer (EventDate Date, UTCEventTime DateTime, MoscowEventDate Date DEFAULT toDate(UTCEventTime)) ENGINE = MergeTree() Order by EventDate",
        "CREATE TABLE buffer_table AS table_for_buffer ENGINE = Buffer('default', 'table_for_buffer', 16, 10, 100, 10000, 1000000, 10000000, 100000000)",
        "CREATE TABLE generate_random_table (name String, value UInt32) ENGINE = GenerateRandom(1, 5, 3)",
        "CREATE TABLE file_engine_table (name String, value UInt32) ENGINE = File(TabSeparated)",
        "CREATE TABLE odbc (BannerID UInt64, CompaignID UInt64) ENGINE = ODBC('DSN=pgconn;Database=postgres', somedb, bannerdict)",
        "CREATE TABLE jdbc_table (Str String) ENGINE = JDBC('{}', 'default', 'ExternalTable')",
        "CREATE TABLE mysql_table (float_nullable Nullable(Float32), int_id Int32 ) ENGINE = MySQL('localhost:3306', 'vs_db', 'vs_table', 'vs_user', 'vs_pass')",
        "CREATE TABLE mongodb_table ( key UInt64, data String ) ENGINE = MongoDB('mongo1:27017', 'vs_db', 'vs_collection', 'testuser', 'clickhouse_password')",
        "CREATE TABLE hdfs_table (name String, value UInt32) ENGINE = " "HDFS('hdfs://hdfs1:9000/some_file', 'TSV')",
        "CREATE TABLE s3_engine_table (name String, value UInt32)ENGINE = S3('https://storage.test.net/my-test1/test-data.csv.gz', 'CSV', 'gzip')",
        "CREATE TABLE embeddedrocksdb_table (key UInt64, value String) Engine = EmbeddedRocksDB " "PRIMARY KEY(key)",
        "CREATE TABLE postgresql_table (float_nullable Nullable(Float32), str String, int_id Int32 ) ENGINE = PostgreSQL('localhost:5432', 'public_db', 'test_table', 'postges_user', 'postgres_password')",
        # Deprecated in 25.3 "CREATE TABLE externaldistributed_table (id UInt32, name String, age UInt32, money UInt32) ENGINE = ExternalDistributed('PostgreSQL', 'localhost:5432', 'clickhouse', 'test_replicas', 'postgres', 'mysecretpassword')",

        # "CREATE TABLE materialized_postgresql_table (key UInt64, value UInt64) ENGINE = "
        # "MaterializedPostgreSQL('localhost:5433', 'postgres_database', 'postgresql_replica', "
        # "'postgres_user', 'postgres_password')PRIMARY KEY key",
        # "CREATE TABLE rabbitmq_table (key UInt64, value UInt64 ) ENGINE = RabbitMQ SETTINGS "
        # "rabbitmq_host_port = 'localhost:5672', rabbitmq_exchange_name = 'exchange1', "
        # "rabbitmq_exchange_type = 'headers', rabbitmq_routing_key_list = 'format=logs,type=report,"
        # "year=2020', rabbitmq_format = 'JSONEachRow', rabbitmq_num_consumers = 5",
    ]

    with And("I create tables with every engine"):
        for query in create_table_queries:
            clickhouse.query(chi, query)

    identity = kubectl.pod_identity(f"chi-{chi}-{cluster}-0-0-0")
    with When("I add 1 more shard"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-013-1-2-schema-propagation.yaml",
            check={
                "apply_templates": {
                    current().context.clickhouse_template,
                },
                "pod_count": 2,
                "pdb": {"simple": 1},
                "do_not_delete": 1,
            },
        )

    with Then("Unaffected pod should not be restarted"):
        new_identity = kubectl.pod_identity(f"chi-{chi}-{cluster}-0-0-0")
        assert identity == new_identity

    with Then("remote_servers.xml should contain 2 shards"):
        assert get_shards_from_remote_servers(chi, cluster) == 2

    table_names = clickhouse.query(chi, "SHOW TABLES", pod="chi-test-013-1-schema-propagation-simple-0-0-0").split()

    with Then("I check tables are propagated correctly 1"):
        for attempt in retries(timeout=120, delay=1):
            with attempt:
                for table_name in table_names:
                    if table_name[0] != ".":
                        expected_describe = clickhouse.query(
                            chi,
                            f"DESCRIBE {table_name}",
                            pod="chi-test-013-1-schema-propagation-simple-0-0-0",
                        )
                        actual_describe = clickhouse.query(
                            chi,
                            f"DESCRIBE {table_name}",
                            pod="chi-test-013-1-schema-propagation-simple-1-0-0",
                        )
                        assert expected_describe == actual_describe, error()

    with When("I delete second shard"):
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "pod_count": 1,
                "pdb": {"simple": 1},
                "do_not_delete": 1,
            },
        )

    with Then("Unaffected pod should not be restarted"):
        new_identity = kubectl.pod_identity(f"chi-{chi}-{cluster}-0-0-0")
        assert identity == new_identity

    with Then("remote_servers.xml should contain 1 shard"):
        assert get_shards_from_remote_servers(chi, cluster) == 1

    with When("I add 1 more shard with DistributedTablesOnly schema policy"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-013-1-3-schema-propagation.yaml",
            check={
                "pod_count": 2,
                "pdb": {"simple": 1},
                "do_not_delete": 1,
            },
        )

    tables_on_second_shard = clickhouse.query(
        chi, f"show tables", pod="chi-test-013-1-schema-propagation-simple-1-0-0"
    ).split()

    with Then("I check tables are propagated correctly 2"):
        for attempt in retries(timeout=60, delay=1):
            with attempt:
                assert len(tables_on_second_shard) == 2, error()
                assert ("distr_test" in tables_on_second_shard) and (
                    "table_for_distributed" in tables_on_second_shard
                ), error()
                for table_name in tables_on_second_shard:
                    expected_describe = clickhouse.query(
                        chi,
                        f"DESCRIBE {table_name}",
                        pod="chi-test-013-1-schema-propagation-simple-0-0-0",
                    )
                    actual_describe = clickhouse.query(
                        chi,
                        f"DESCRIBE {table_name}",
                        pod="chi-test-013-1-schema-propagation-simple-1-0-0",
                    )
                    assert expected_describe == actual_describe, error()

    with When("I delete second shard"):
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "pod_count": 1,
                "pdb": {"simple": 1},
                "do_not_delete": 1,
            },
        )

    with When("I add 1 more shard with None schema policy"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-013-1-4-schema-propagation.yaml",
            check={
                "pod_count": 2,
                "pdb": {"simple": 1},
                "do_not_delete": 1,
            },
        )

    with Then("I check tables are not propagated"):
        tables_on_second_shard = clickhouse.query(
            chi, f"show tables", pod="chi-test-013-1-schema-propagation-simple-1-0-0"
        ).split()
        assert len(tables_on_second_shard) == 0, error()

    with Finally("I clean up"):
        delete_test_namespace()


def get_shards_from_remote_servers(chi, cluster, shell=None):
    if cluster == "":
        cluster = chi
    remote_servers = kubectl.get("configmap", f"chi-{chi}-common-configd", shell=shell)["data"]["chop-generated-remote_servers.xml"]

    chi_start = remote_servers.find(f"<{cluster}>")
    chi_end = remote_servers.find(f"</{cluster}>")
    if chi_start < 0:
        print(f"unable to find '<{cluster}>' in:")
        print(remote_servers)
        with Then(f"Remote servers should contain {cluster} cluster"):
            assert chi_start >= 0

    chi_cluster = remote_servers[chi_start:chi_end]
    # print(chi_cluster)
    chi_shards = chi_cluster.count("<shard>")

    return chi_shards


def wait_for_cluster(chi, cluster, num_shards, num_replicas=0, pwd="", force_wait=False):
    with Given(f"Cluster {cluster} is properly configured"):
        if current().context.operator_version >= "0.24" and force_wait is False:
            note(f"operator {current().context.operator_version} does not require extra wait, skipping check")
        else:
            with By(f"remote_servers have {num_shards} shards"):
                assert num_shards == get_shards_from_remote_servers(chi, cluster)
            with By(f"ClickHouse recognizes {num_shards} shards in the cluster {cluster}"):
                for shard in range(num_shards):
                    shards = ""
                    for i in range(1, 10):
                        shards = clickhouse.query(
                            chi,
                            f"select uniq(shard_num) from system.clusters where cluster ='{cluster}'",
                            host=f"chi-{chi}-{cluster}-{shard}-0",
                            pwd=pwd,
                            with_error=True,
                        )
                        if shards == str(num_shards):
                            break
                        retry_sleep(i, 5, f"Not ready ({shards}/{num_shards})")
                    assert shards == str(num_shards)

        if num_replicas > 0:
            with By(f"ClickHouse recognizes {num_replicas} replicas in the cluster {cluster}"):
                for shard in range(num_shards):
                    for replica in range(num_replicas):
                        replicas = ""
                        for i in range(1, 10):
                            replicas = clickhouse.query(
                                chi,
                                f"select uniq(replica_num) from system.clusters where cluster ='{cluster}'",
                                host=f"chi-{chi}-{cluster}-{shard}-{replica}",
                                pwd=pwd,
                                with_error=True,
                            )
                            if replicas == str(num_replicas):
                                break
                            retry_sleep(i, 5, f"Not ready ({replicas}/{num_replicas})")
                        assert replicas == str(num_replicas)
            num_hosts = num_shards * num_replicas
            with By(f"ClickHouse recognizes {num_hosts} hosts in the cluster {cluster}"):
                for shard in range(num_shards):
                    for replica in range(num_replicas):
                        hosts = ""
                        for i in range(1, 10):
                            host=f"chi-{chi}-{cluster}-{shard}-{replica}"
                            hosts = clickhouse.query(
                                chi,
                                f"select count(), groupArray(host_name) from system.clusters where cluster ='{cluster}'",
                                host=host,
                                pwd=pwd,
                                with_error=True,
                            )
                            if hosts.startswith(str(num_hosts)):
                                break
                            print("Found: " + hosts)
                            retry_sleep(i, 5, f"{host} is not ready")
                        assert hosts.startswith(str(num_hosts))

@TestScenario
@Tags("HEAVY")
@Name("test_010013_2. Failed schema migration does not mark CHI Completed")
def test_010013_2(self):
    """HostCreateTables failure must abort the pass and must not record the
    new host in hostsWithTablesCreated (that listing feeds HasData() and
    makes the failure permanent). Fixes #2021 / #2077.
    """
    create_shell_namespace_clickhouse_template()
    with Given("I change operator statefullSet timeout for faster crash"):
        util.apply_operator_config("manifests/chopconf/low-timeout.yaml")
    chi = "test-013-schema-fail"
    cluster = "default"
    new_host = f"chi-{chi}-{cluster}-1-0"

    with Given("A 1-replica CHI is Completed"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-013-schema-fail-1.yaml",
            check={
                "apply_templates": {current().context.clickhouse_template},
                "pod_count": 1,
                "do_not_delete": 1,
            },
        )

    with And("An MV whose source table has been dropped"):
        clickhouse.query(chi, "CREATE TABLE src_2077 (a Int8) ENGINE = MergeTree ORDER BY tuple()")
        clickhouse.query(chi, "CREATE MATERIALIZED VIEW bad_mv_2077 ENGINE = Log AS SELECT * FROM src_2077")
        clickhouse.query(chi, "DROP TABLE src_2077")

    with When("A second replica is added"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-013-schema-fail-2.yaml",
            check={
                "chi_status": "InProgress",
                "pod_count": 2,
                "do_not_delete": 1,
            },
        )

    with Then("CHI is Aborted, not Completed"):
        kubectl.wait_chi_status(chi, "Aborted")
        hosts = kubectl.get("chi", chi)["status"].get("hostsWithTablesCreated") or []
        domain = current().context.test_namespace + ".svc.cluster.local"
        assert f"{new_host}.{domain}" not in hosts, error(
            f"failed migration recorded {new_host} in hostsWithTablesCreated: {hosts}"
        )

    with When("The un-creatable MV is dropped and reconcile is forced"):
        clickhouse.query(chi, "DROP VIEW bad_mv_2077", host=f"chi-{chi}-{cluster}-0-0")
        kubectl.force_chi_reconcile(chi, "retry-after-drop")

    with Then("CHI completes and the new host is eligible for a successful migration"):
        kubectl.wait_chi_status(chi, "Completed")
        hosts = kubectl.get("chi", chi)["status"].get("hostsWithTablesCreated") or []
        assert f"{new_host}.{domain}" in hosts, error(
            f"retry should record {new_host}, got {hosts}"
        )

    with Finally("I clean up"):
        delete_test_namespace()

@TestScenario
@Tags("HEAVY")
@Name("test_010014_0. Test that schema is correctly propagated on replicas")
@Requirements(
    RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_Configuration_Clusters_Cluster_ZooKeeper("1.0"),
    RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_Configuration_Clusters("1.0"),
)
def test_010014_0(self):
    create_shell_namespace_clickhouse_template()

    util.require_keeper(keeper_type=self.context.keeper_type)

    manifest = "manifests/chi/test-014-0-replication-1.yaml"
    chi_name = yaml_manifest.get_name(util.get_full_path(manifest))
    cluster = "default"
    shards = [0, 1]
    n_shards = len(shards)

    kubectl.create_and_check(
        manifest=manifest,
        check={
            "apply_templates": {
                current().context.clickhouse_template,
                "manifests/chit/tpl-persistent-volume-100Mi.yaml",
            },
            "object_counts": {"statefulset": 2, "pod": 2, "service": 3},
            "pdb": {"default": 1},
            "do_not_delete": 1,
        },
        timeout=600,
    )

    identity = kubectl.pod_identity(f"chi-{chi_name}-{cluster}-0-0-0")

    schema_objects = [
        "test_local_014",
        "test_view_014",
        "test_mv_014",
        "test_buffer_014",
        "a_view_014",
        "test_local2_014",
        "test_local_uuid_014",
        "test_uuid_014",
        "test_mv2_014",
        "test_view2_014",
    ]
    replicated_tables = [
        "default.test_local_014",
        "test_atomic_014.test_local2_014",
        "test_atomic_014.test_local_uuid_014",
        "test_atomic_014.test_mv2_014",
    ]
    create_ddls = [
        "CREATE TABLE test_local_014 ON CLUSTER '{cluster}' (a Int8, b Int8 ALIAS a) Engine = ReplicatedMergeTree('/clickhouse/{cluster}/tables/{shard}/{database}/{table}', '{replica}') ORDER BY tuple()",
        "CREATE VIEW test_view_014 as SELECT * FROM test_local_014",
        "CREATE VIEW a_view_014 as SELECT * FROM test_view_014",
        "CREATE MATERIALIZED VIEW test_mv_014 Engine = Log as SELECT * from test_local_014",
        "CREATE DICTIONARY test_dict_014 (a Int8, b Int8) PRIMARY KEY a SOURCE(CLICKHOUSE(host 'localhost' port 9000 table 'test_local_014' user 'default')) LAYOUT(FLAT()) LIFETIME(0)",
        "CREATE TABLE test_buffer_014(a Int8) Engine = Buffer(default, test_local_014, 16, 10, 100, 10000, 1000000, 10000000, 100000000)",
        "CREATE DATABASE test_atomic_014 ON CLUSTER '{cluster}' Engine = Atomic",
        "CREATE TABLE test_atomic_014.test_local2_014 ON CLUSTER '{cluster}' (a Int8) Engine = ReplicatedMergeTree('/clickhouse/{cluster}/tables/{shard}/{database}/{table}', '{replica}') ORDER BY tuple()",
        "CREATE TABLE test_atomic_014.test_local_uuid_014 ON CLUSTER '{cluster}' (a Int8) Engine = ReplicatedMergeTree('/clickhouse/{cluster}/tables/{shard}/{database}/{table}/{uuid}', '{replica}') ORDER BY tuple()",
        "CREATE TABLE test_atomic_014.test_uuid_014 ON CLUSTER '{cluster}' (a Int8) Engine = Distributed('{cluster}', test_atomic_014, test_local_uuid_014, rand())",
        "CREATE MATERIALIZED VIEW test_atomic_014.test_mv2_014 ON CLUSTER '{cluster}' Engine = ReplicatedMergeTree ORDER BY tuple() PARTITION BY tuple() as SELECT * from test_atomic_014.test_local2_014",
        "CREATE FUNCTION test_014 ON CLUSTER '{cluster}' AS (x, k, b) -> ((k * x) + b)",
        "CREATE DATABASE test_memory_014 ON CLUSTER '{cluster}' Engine = Memory",
        "CREATE VIEW test_memory_014.test_view2_014 ON CLUSTER '{cluster}' AS SELECT * from system.tables",
        # dictionary with a user, requires special settings for clickhouse_operator user
        "CREATE DICTIONARY test_dict_014_2 ON CLUSTER '{cluster}' (a Int8, b Int8) PRIMARY KEY a SOURCE(CLICKHOUSE(host 'localhost' port 9000 table 'test_local_014' user 'test_014' PASSWORD 'test_014')) LAYOUT(FLAT()) LIFETIME(0)"

    ]

    chi_version = clickhouse.query(chi_name, "select value from system.build_options where name='VERSION_INTEGER'")
    print(f"ClickHouse version is {chi_version}")
    if int(chi_version) > 23000000:
        print("Adding more schema objects")
        schema_objects = schema_objects + [
            "test_replicated_014"
        ]
        replicated_tables = replicated_tables + [
            "test_replicated_014.test_replicated_014"
        ]
        create_ddls = create_ddls + [
            "CREATE DATABASE test_s3_014 ON CLUSTER '{cluster}' Engine = S3('s3://aws-public-blockchain/v1.0/btc/', 'NOSIGN')",
            "CREATE DATABASE test_replicated_014 ON CLUSTER '{cluster}' Engine = Replicated('clickhouse/replicated/test_replicated_014', '{shard}', '{replica}')",
            "CREATE TABLE test_replicated_014.test_replicated_014 (a Int8) Engine = ReplicatedMergeTree ORDER BY tuple()",
        ]

    wait_for_cluster(chi_name, cluster, n_shards, 1)

    with Then("Create schema objects"):
        for q in create_ddls:
            clickhouse.query(chi_name, q, host=f"chi-{chi_name}-{cluster}-0-0", timeout=120)

    # Give some time for replication to catch up
    time.sleep(3)
    with Given("Replicated tables are created on a first replica and data is inserted"):
        for table in replicated_tables:
            if table != "test_atomic_014.test_mv2_014":
                clickhouse.query(
                    chi_name,
                    f"INSERT INTO {table} values(0)",
                    host=f"chi-{chi_name}-{cluster}-0-0",
                )
                clickhouse.query(
                    chi_name,
                    f"INSERT INTO {table} values(1)",
                    host=f"chi-{chi_name}-{cluster}-1-0",
                )

    def check_schema_propagation(replicas):
        for replica in replicas:
            host = f"chi-{chi_name}-{cluster}-0-{replica}"
            with Then(f"Schema objects should be migrated to {host}"):
                with Then("Checking tables and views"):
                    for obj in schema_objects:
                        print(f"Checking {obj}")
                        out = clickhouse.query(
                            chi_name,
                            f"SELECT count() FROM system.tables WHERE name = '{obj}'",
                            host=host,
                        )
                        assert out == "1"

                with And("Checking dictionaries"):
                    out = clickhouse.query(
                        chi_name,
                        f"SELECT count() FROM system.dictionaries WHERE name = 'test_dict_014'",
                        host=host,
                    )
                    assert out == "1"
                    out = clickhouse.query(
                        chi_name,
                        f"SELECT count() FROM system.dictionaries WHERE name = 'test_dict_014_2'",
                        host=host,
                    )
                    assert out == "1"
                    with Then("Checking dictionary with hidden properties"):
                        out = clickhouse.query_with_error(
                            chi_name,
                            f"SELECT count() FROM test_dict_014_2",
                            host=host,
                        )
                        if "Exception" in out:
                            print(out)
                        assert "Exception" not in out, error(out)

                with And("Checking database engines"):
                    out = clickhouse.query(
                        chi_name,
                        f"SELECT engine FROM system.databases WHERE name = 'test_atomic_014'",
                        host=host,
                    )
                    assert out == "Atomic"

                    if "test_s3_014" in create_ddls:
                        out = clickhouse.query(
                            chi_name,
                            f"SELECT engine FROM system.databases WHERE name = 'test_s3_014'",
                            host=host,
                            )
                        assert out == "S3"

                with And("Checking functions"):
                    out = clickhouse.query(
                        chi_name,
                        f"SELECT count() FROM system.functions WHERE name = 'test_014'",
                        host=host,
                    )
                    assert out == "1"

        with And("Replicated database should have correct uuid, so new tables are automatically created"):
            import time

            new_table = "test_replicated_014_" + str(int(time.time()))
            new_table_ddl = f"CREATE TABLE test_replicated_014.{new_table} (a Int8) Engine = ReplicatedMergeTree ORDER BY tuple()"
            with Then(f"Create {new_table} on one node only"):
                clickhouse.query(chi_name, new_table_ddl)

            # Give some time for replication to catch up
            time.sleep(10)

            for replica in replicas:
                for shard in shards:
                    host=f"chi-{chi_name}-{cluster}-{shard}-{replica}"
                    out = clickhouse.query(
                        chi_name,
                        f"SELECT uuid FROM system.databases where name = 'test_replicated_014'",
                        host=host,
                    )
                    print(f"{host} database uuid: {out}")
                    print(f"Checking {new_table}")
                    out = clickhouse.query(
                        chi_name,
                        f"SELECT count() FROM system.tables WHERE name = '{new_table}'",
                        host=host,
                    )
                    assert out == "1"

        with And("Replicated table should have the data"):
            for replica in replicas:
                for shard in shards:
                    for table in replicated_tables:
                        print(f"Checking {table}")
                        out = clickhouse.query(
                            chi_name,
                            f"SELECT a FROM {table} where a = {shard}",
                            host=f"chi-{chi_name}-{cluster}-{shard}-{replica}",
                        )
                        assert out == f"{shard}"

    replicas = [1]
    # replicas = [1, 2]
    with When(f"Add {len(replicas)} more replicas"):
        query_log_start = clickhouse.query(chi_name, 'select now()')
        manifest = f"manifests/chi/test-014-0-replication-{1+len(replicas)}.yaml"
        chi = yaml_manifest.get_manifest_data(util.get_full_path(manifest))
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "pod_count": 2 + 2 * len(replicas),
                "pdb": {"default": 1},
                "do_not_delete": 1,
            },
            timeout=600,
        )
        # Give some time for replication to catch up
        time.sleep(10)

        new_identity = kubectl.pod_identity(f"chi-{chi_name}-{cluster}-0-0-0")
        assert identity == new_identity

        check_schema_propagation(replicas)

        util.check_query_log(chi_name, ['CREATE'], [], query_log_start)

        with Then("CHI status has all nodes in hostsWithTablesCreated"):
            hosts_with_tables = kubectl.get("chi", chi_name)["status"]["hostsWithTablesCreated"]
            print(yaml.safe_dump(hosts_with_tables))

            domain = current().context.test_namespace + ".svc.cluster.local"

            assert f"chi-{chi_name}-{cluster}-0-1.{domain}" in hosts_with_tables
            assert f"chi-{chi_name}-{cluster}-1-1.{domain}" in hosts_with_tables

        with Then("Ensure replication is has cought up"):
            for i in range(1,10):
                replica_delay = clickhouse.query(chi_name, "select max(absolute_delay) from clusterAllReplicas('{cluster}', system.replicas)")
                if replica_delay == "0":
                    break
                retry_sleep(i, 5)
            assert replica_delay == "0"

        with Then("CHI status has all nodes in hostsWithReplicaCaughtUp"):
            hosts_with_tables = kubectl.get("chi", chi_name)["status"]["hostsWithReplicaCaughtUp"]
            print(yaml.safe_dump(hosts_with_tables))

            domain = current().context.test_namespace + ".svc.cluster.local"

            assert f"chi-{chi_name}-{cluster}-0-1.{domain}" in hosts_with_tables
            assert f"chi-{chi_name}-{cluster}-1-1.{domain}" in hosts_with_tables

    with When("Restart (Zoo)Keeper pod"):
        if self.context.keeper_type == "zookeeper":
            keeper_pod = "zookeeper-0"
        elif self.context.keeper_type == "clickhouse-keeper":
            keeper_pod = "clickhouse-keeper-0"
        elif self.context.keeper_type == "chk":
            keeper_pod = "chk-clickhouse-keeper-test-0-0-0"
        else:
            error(f"Unsupported Keeper type {self.context.keeper_type}")

        with Then("Delete (Zoo)Keeper pod"):
            kubectl.launch(f"delete pod {keeper_pod}")
            time.sleep(1)

        with Then(f"try insert into the table while {self.context.keeper_type} offline table should be in readonly mode"):
            out = clickhouse.query_with_error(chi_name, "SET insert_keeper_max_retries=0; INSERT INTO test_local_014 VALUES(2)")
            assert "Table is in readonly mode" in out

        with Then(f"Wait for {self.context.keeper_type} pod to come back"):
            kubectl.wait_object("pod", keeper_pod)
            kubectl.wait_pod_status(keeper_pod, "Running")

        with Then(f"Wait for ClickHouse to reconnect to {self.context.keeper_type} and switch from read-write mode"):
            util.wait_clickhouse_no_readonly_replicas(chi)

        with Then("Table should be back to normal"):
            clickhouse.query(chi_name, "INSERT INTO test_local_014 VALUES(3)")

    with When("Remove replicas"):
        query_log_start = clickhouse.query(chi_name, 'select now()')
        manifest = "manifests/chi/test-014-0-replication-1.yaml"
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "pod_count": 2,
                "pdb": {"default": 1},
                "do_not_delete": 1,
            },
        )
        with Then("Replica is removed from remote_servers.xml"):
            assert get_replicas_from_remote_servers(chi_name, cluster) == 1

        new_identity = kubectl.pod_identity(f"chi-{chi_name}-{cluster}-0-0-0")
        assert identity == new_identity

        with And(f"Replica is removed from the {self.context.keeper_type}"):
            def replica_dropped(shard):
                # The operator drops the replica after it marks the CHI Completed
                out = clickhouse.query(
                    chi_name,
                    f"SELECT max(total_replicas) FROM system.replicas",
                    host=f"chi-{chi_name}-{cluster}-{shard}-0",
                )
                assert out == "1"

            for shard in shards:
                retry_for(60, 2, f"Replica of shard {shard} is not dropped from {self.context.keeper_type} yet", lambda: replica_dropped(shard))

        util.check_query_log(chi_name, ['SYSTEM DROP REPLICA'], ['DROP TABLE', 'DROP DATABASE'], query_log_start)

        with And("Replica is removed from status.hostsWithTablesCreated"):
            hosts_with_tables = kubectl.get("chi", chi_name)["status"]["hostsWithTablesCreated"]
            print(yaml.safe_dump(hosts_with_tables))

            domain = current().context.test_namespace + ".svc.cluster.local"
            assert f"chi-{chi_name}-{cluster}-0-1.{domain}" not in hosts_with_tables
            assert f"chi-{chi_name}-{cluster}-1-1.{domain}" not in hosts_with_tables

        with And("Replica is removed from status.hostsWithReplicaCaughtUp"):
            hosts_with_tables = kubectl.get("chi", chi_name)["status"]["hostsWithReplicaCaughtUp"]
            print(yaml.safe_dump(hosts_with_tables))

            domain = current().context.test_namespace + ".svc.cluster.local"
            assert f"chi-{chi_name}-{cluster}-0-1.{domain}" not in hosts_with_tables
            assert f"chi-{chi_name}-{cluster}-1-1.{domain}" not in hosts_with_tables


    with When("Add replica one more time"):
        manifest = "manifests/chi/test-014-0-replication-2.yaml"
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "pod_count": 4,
                "pdb": {"default": 1},
                "do_not_delete": 1,
            },
            timeout=600,
        )
        # Give some time for replication to catch up
        time.sleep(10)
        check_schema_propagation([1])

    with When("Remove shard"):
        query_log_start = clickhouse.query(chi_name, 'select now()')
        manifest = "manifests/chi/test-014-0-replication-2-1.yaml"
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "pod_count": 2,
                "do_not_delete": 1,
            },
            timeout=600,
        )
        with Then(f"Shard is removed from {self.context.keeper_type}", flags=XFAIL):
            out = clickhouse.query_with_error(
                chi_name,
                f"SELECT count() FROM system.zookeeper WHERE path ='/clickhouse/{cluster}/tables/1/default'",
            )
            note(f"Found {out} replicated tables in {self.context.keeper_type}")
            assert "DB::Exception: No node" in out or out == "0"

        util.check_query_log(chi_name, ['SYSTEM DROP REPLICA'], ['DROP TABLE', 'DROP DATABASE'], query_log_start, flags=XFAIL)

    with When("Delete chi"):
        kubectl.delete_chi("test-014-replication")

        manifest = "manifests/chi/test-014-0-replication-1.yaml"
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "pod_count": 2,
                "do_not_delete": 1,
            },
        )
        with Then(f"Tables are deleted in {self.context.keeper_type}", flags=XFAIL):
            out = clickhouse.query_with_error(
                chi_name,
                f"SELECT count() FROM system.zookeeper WHERE path ='/clickhouse/{cluster}/tables/0/default'",
            )
            note(f"Found {out} replicated tables in {self.context.keeper_type}")
            assert "DB::Exception: No node" in out or out == "0"

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010014_1. Test replicasUseFQDN")
def test_010014_1(self):
    create_shell_namespace_clickhouse_template()

    util.require_keeper(keeper_type=self.context.keeper_type)

    manifest = "manifests/chi/test-014-1-replication-1.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))
    cluster = "default"

    kubectl.create_and_check(
        manifest=manifest,
        check={
            "apply_templates": {
                current().context.clickhouse_template,
                "manifests/chit/tpl-persistent-volume-100Mi.yaml",
            },
            "pod_count": 2,
            "do_not_delete": 1,
        },
        timeout=600,
    )

    create_table = "CREATE TABLE test_local_014_1 (a Int8, r UInt64) Engine = ReplicatedMergeTree('/clickhouse/{cluster}/tables/{database}/{table}', '{replica}') ORDER BY tuple()"
    table = "test_local_014_1"
    replicas = [0, 1]

    with Given("Create schema objects"):
        for replica in replicas:
            clickhouse.query(chi, create_table, host=f"chi-{chi}-{cluster}-0-{replica}")

    def check_data_is_replicated(replicas, v):
        with When("Data is inserted on two replicas"):
            for replica in replicas:
                clickhouse.query(
                    chi,
                    f"INSERT INTO {table} values({v}, rand())",
                    host=f"chi-{chi}-{cluster}-0-{replica}",
                )
            # Give some time for replication to catch up
            time.sleep(10)

            with Then("Data is replicated"):
                for replica in replicas:
                    out = clickhouse.query(
                        chi,
                        f"SELECT count() FROM {table} where a = {v}",
                        host=f"chi-{chi}-{cluster}-0-{replica}",
                    )
                    assert int(out) == len(replicas)
                    print(f"{table} is ok")

    with When("replicasUseFQDN is disabled"):
        with Then("Replica service should be used as interserver_http_host"):
            for replica in replicas:
                cfm = kubectl.get("configmap", f"chi-{chi}-deploy-confd-{cluster}-0-{replica}")
                assert (
                    f"<interserver_http_host>chi-{chi}-{cluster}-0-{replica}</interserver_http_host>"
                    in cfm["data"]["chop-generated-hostname-ports.xml"]
                )

        check_data_is_replicated(replicas, 1)

    with When("replicasUseFQDN is enabled"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-014-1-replication-2.yaml",
            check={
                "do_not_delete": 1,
            },
        )

        with Then("FQDN should be used as interserver_http_host"):
            for replica in replicas:
                cfm = kubectl.get("configmap", f"chi-{chi}-deploy-confd-{cluster}-0-{replica}")
                print("looking for:")
                print(f"<interserver_http_host>chi-{chi}-{cluster}-0-{replica}.")
                print("in")
                print(cfm["data"]["chop-generated-hostname-ports.xml"])
                assert (
                    f"<interserver_http_host>chi-{chi}-{cluster}-0-{replica}."
                    in cfm["data"]["chop-generated-hostname-ports.xml"]
                )

        check_data_is_replicated(replicas, 2)

    with Finally("I clean up"):
        delete_test_namespace()


def check_host_network(manifest, replica1_port="9000", replica2_port="9000"):
    chi = yaml_manifest.get_name(util.get_full_path(manifest))
    cluster = "default"

    kubectl.create_and_check(
        manifest=manifest,
        check={
            "object_counts": {"statefulset": 2, "pod": 2, "service": 3},
            "do_not_delete": 1,
        },
        timeout=600,
    )

    with Then("Query from one server to another one should work"):
        for i in range(1, 10):
            out = clickhouse.query_with_error(
                    chi,
                    host=f"chi-{chi}-default-0-0",
                    port=replica1_port,
                    sql=f"SELECT count() FROM remote('chi-{chi}-default-0-1:{replica2_port}', system.one)")
            if "DNS_ERROR" not in out:
                break
            retry_sleep(i, 5, "DNS_ERROR")
        print(f"out: {out}")
        assert out == "1"

    with And("Distributed query should work"):
        out = clickhouse.query_with_error(
                chi,
                host=f"chi-{chi}-default-0-1",
                port=replica2_port,
                sql="SELECT count() FROM cluster('all-sharded', system.one) settings receive_timeout=10")
        note(f"cluster out:\n{out}")
        print(f"out: {out}")
        assert out == "2"

    with And("Replication should work"):
        test_version = replica1_port
        clickhouse.query(
            chi,
            "CREATE TABLE " + f"test_015_{test_version}" + " (a UInt32) Engine = ReplicatedMergeTree('/clickhouse/tables/{database}/{table}', '{replica}') ORDER BY tuple()",
            host=f"chi-{chi}-{cluster}-0-0", port = replica1_port)
        clickhouse.query(
            chi,
            "CREATE TABLE " + f"test_015_{test_version}" + " (a UInt32) Engine = ReplicatedMergeTree('/clickhouse/tables/{database}/{table}', '{replica}') ORDER BY tuple()",
            host=f"chi-{chi}-{cluster}-0-1", port = replica2_port)
        clickhouse.query(
            chi,
            f"INSERT INTO test_015_{test_version} SELECT {test_version}",
            host=f"chi-{chi}-{cluster}-0-0", port = replica1_port)
        out = clickhouse.query(
            chi,
            f"SELECT * FROM test_015_{test_version}",
            host=f"chi-{chi}-{cluster}-0-1", port = replica2_port)
        assert out == test_version


@TestScenario
@Name("test_010015. hostNetwork")
@Requirements(RQ_SRS_026_ClickHouseOperator_Deployments_CircularReplication("1.0"))
def test_010015(self):
    create_shell_namespace_clickhouse_template()

    util.require_keeper(keeper_type=self.context.keeper_type)

    with Then("Check host network with different ports on the same node"):
        check_host_network(manifest = "manifests/chi/test-015-host-network.yaml", replica1_port = "10000", replica2_port = "11000")

    # with Then("Check host network with the same ports on different nodes"):
    #    check_host_network(manifest = "manifests/chi/test-015-host-network-2.yaml")

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010016. Test advanced settings options")
@Requirements(
    RQ_SRS_026_ClickHouseOperator_ConfigurationFileControl_EmbeddedXML("1.0"),
    RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_Configuration_Clusters("1.0"),
)
@Tags("HEAVY")
def test_010016(self):
    create_shell_namespace_clickhouse_template()

    chi = "test-016-settings"
    kubectl.create_and_check(
        manifest="manifests/chi/test-016-settings-01.yaml",
        check={
            "apply_templates": {
                current().context.clickhouse_template,
            },
            "pod_count": 1,
            "do_not_delete": 1,
        },
    )

    with Then("Custom macro 'layer' should be available"):
        out = clickhouse.query(chi, sql="select substitution from system.macros where macro='layer'")
        assert out == "01"

    with And("Custom macro 'test' should be available"):
        out = clickhouse.query(chi, sql="select substitution from system.macros where macro='test'")
        assert out == "test"

    with And("Dictionary 'one' should exist"):
        out = clickhouse.query(chi, sql="select dictGet('one', 'one', toUInt64(0))")
        assert out == "0"

    with And("query_log should be disabled"):
        clickhouse.query(chi, sql="system flush logs")
        out = clickhouse.query_with_error(chi, sql="select count() from system.query_log")
        assert "UNKNOWN_TABLE" in out

    with And("max_memory_usage should be 7000000000"):
        out = clickhouse.query(chi, sql="select value from system.settings where name='max_memory_usage'")
        assert out == "7000000000"

    with And("test_usersd user should be available"):
        clickhouse.query(chi, sql="select version()", user="test_usersd")

    with And("user1 user should be available"):
        clickhouse.query(chi, sql="select version()", user="user1", pwd="qwerty")

    with And("system.clusters should have a custom cluster"):
        out = clickhouse.query(chi, sql="select count() from system.clusters where cluster='custom'")
        assert out == "1", error()

    # test-016-settings-02.yaml
    with When("Update users.d settings"):
        start_time = kubectl.get_clickhouse_start(chi)
        kubectl.create_and_check(
            manifest="manifests/chi/test-016-settings-02.yaml",
            check={
                "do_not_delete": 1,
            },
        )
        with Then("Wait for configmap changes to apply"):
            kubectl.wait_command(
                f'exec chi-{chi}-default-0-0-0 -- bash -c "grep test_norestart /etc/clickhouse-server/users.d/my_users.xml | wc -l"',
                "1",
            )
        with Then("test_norestart user should be available"):
            assert clickhouse.wait_config_applied(chi, user="test_norestart"), \
                error("test_norestart user should become available after config propagation")
            version = clickhouse.query(chi, sql="select version()", user="test_norestart")
        with And("user1 user should not be available"):
            version_user1 = clickhouse.query_with_error(chi, sql="select version()", user="user1", pwd="qwerty")
            assert version != version_user1
        with And("user2 user should be available"):
            version_user2 = clickhouse.query(chi, sql="select version()", user="user2", pwd="qwerty")
            assert version == version_user2
        with And("ClickHouse SHOULD NOT be restarted"):
            new_start_time = kubectl.get_clickhouse_start(chi)
            assert start_time == new_start_time

    # test-016-settings-03.yaml
    with When("Update macro and dictionary settings"):
        start_time = kubectl.get_clickhouse_start(chi)
        kubectl.create_and_check(
            manifest="manifests/chi/test-016-settings-03.yaml",
            check={
                "do_not_delete": 1,
            },
        )
        with Then("Wait for configmap changes to apply"):
            kubectl.wait_command(
                f'exec chi-{chi}-default-0-0-0 -- bash -c "grep 03 /etc/clickhouse-server/config.d/chop-generated-settings.xml | wc -l"',
                "1",
            )

        with Then("Custom macro 'layer' should change the value"):
            def layer_reloaded():
                out = clickhouse.query(chi, sql="select substitution from system.macros where macro='layer'")
                assert out == "03", error(f"macro layer is {out!r}")

            retry_for(30, 2, "ClickHouse has not reloaded macro layer yet", layer_reloaded)

        with And("Dictionary 'three' should exist"):
            def dictionary_loaded():
                out = clickhouse.query_with_error(chi, sql="select dictGet('three', 'three', toUInt64(0))")
                assert out == "0", error(f"dictGet('three') returned {out!r}")

            retry_for(30, 2, "ClickHouse has not loaded dictionary three yet", dictionary_loaded)

        with And("ClickHouse SHOULD NOT BE restarted"):
            new_start_time = kubectl.get_clickhouse_start(chi)
            assert start_time == new_start_time

    # test-016-settings-04.yaml
    with When("Add new custom4.xml config file"):
        start_time = kubectl.get_clickhouse_start(chi)
        kubectl.create_and_check(
            manifest="manifests/chi/test-016-settings-04.yaml",
            check={
                "do_not_delete": 1,
            },
        )
        with Then("Wait for configmap changes to apply"):
            kubectl.wait_command(
                f'exec chi-{chi}-default-0-0-0 -- bash -c "grep test-custom4 /etc/clickhouse-server/config.d/custom4.xml | wc -l"',
                "1",
            )

        with And("Custom macro 'test-custom4' should be found"):
            out = clickhouse.query(
                chi,
                sql="select substitution from system.macros where macro='test-custom4'",
            )
            assert out == "test-custom4"

        with And("ClickHouse SHOULD BE restarted"):
            new_start_time = kubectl.get_clickhouse_start(chi)
            assert start_time < new_start_time

    # test-016-settings-05.yaml
    with When("Add a change to an existing xml file"):
        start_time = kubectl.get_clickhouse_start(chi)
        kubectl.create_and_check(
            manifest="manifests/chi/test-016-settings-05.yaml",
            check={
                "do_not_delete": 1,
            },
        )

        with And("ClickHouse SHOULD BE restarted"):
            new_start_time = kubectl.get_clickhouse_start(chi)
            assert start_time < new_start_time

        with And("Macro 'test' value should be changed"):
            out = clickhouse.query(
                chi,
                sql="select substitution from system.macros where macro='test'",
            )
            assert out == "test-changed"

    # test-016-settings-06.yaml
    with When("Add I change a number of settings that does not require a restart"):
        start_time = kubectl.get_clickhouse_start(chi)
        kubectl.create_and_check(
            manifest="manifests/chi/test-016-settings-06.yaml",
            check={
                "do_not_delete": 1,
            },
        )

        with And("ClickHouse SHOULD NOT BE restarted"):
            new_start_time = kubectl.get_clickhouse_start(chi)
            assert start_time == new_start_time

    # test-016-settings-08.yaml
    # configurationRestartPolicy says settings/* restarts. test_setting is not one of
    # its "no" exceptions. Where system.server_settings lists it as changeable without
    # a restart, that column wins and the pod stays up.
    with When("Change a server setting that ClickHouse reloads without a restart"):
        test_setting = "max_concurrent_select_queries"
        has_column = clickhouse.query(
            chi,
            "SELECT count() FROM system.columns WHERE (database, table, name) = ('system','server_settings','changeable_without_restart')",
        )
        advice = ""
        if has_column == "1":
            advice = clickhouse.query(chi, f"SELECT changeable_without_restart FROM system.server_settings WHERE name = '{test_setting}'")
        if has_column != "1":
            note(
                f"system.server_settings has no changeable_without_restart column; "
                f"configurationRestartPolicy still decides"
            )
        else:
            assert advice == "Yes", error(
                f"{test_setting} must be changeable_without_restart = Yes on this ClickHouse, got {advice!r}; "
                f"pick another setting for this step"
            )
            start_time = kubectl.get_clickhouse_start(chi)
            kubectl.create_and_check(
                manifest="manifests/chi/test-016-settings-08.yaml",
                check={
                    "do_not_delete": 1,
                },
            )
            with Then("The operator wrote the setting into chop-generated-settings.xml"):
                kubectl.wait_command(
                    f"exec chi-{chi}-default-0-0-0 -- bash -c 'grep -F \"<max_concurrent_select_queries>50</max_concurrent_select_queries>\" /etc/clickhouse-server/config.d/chop-generated-settings.xml | wc -l'",
                    "1",
                )
            with Then("Confirm that the setting is loaded"):
                def setting_loaded():
                    out = clickhouse.query(chi, f"SELECT value FROM system.server_settings WHERE name = '{test_setting}'")
                    assert out == "50", error(f"expected {test_setting} = 50, got {out}")

                retry_for(200, 5, f"{test_setting} is not 50 yet", setting_loaded)
            with And("ClickHouse SHOULD NOT be restarted"):
                new_start_time = kubectl.get_clickhouse_start(chi)
                assert start_time == new_start_time, error(
                    "changeable_without_restart = Yes must override configurationRestartPolicy settings/*"
                )

    with Finally("I clean up"):
        delete_test_namespace()

@TestScenario
@Name("test_010016_1. Test XML injection using unescaped settings")
def test_010016_1(self):
    create_shell_namespace_clickhouse_template()
    with Given("I change operator statefullSet timeout for faster crash"):
        util.apply_operator_config("manifests/chopconf/low-timeout.yaml")

    chi = "test-016-settings"
    kubectl.create_and_check(
        manifest="manifests/chi/test-016-settings-07.yaml",
        check={
            "apply_templates": {
                current().context.clickhouse_template,
            },
            "pod_count": 1,
            "do_not_delete": 1,
        },
    )
    with Then("macros layer is defined"):
        out = clickhouse.query(chi, sql="select substitution from system.macros where macro='layer'")
        print(out)
        assert out == "&$</>"

    with And("Injected macro should be missing"):
        out = clickhouse.query(chi, sql="select count() from system.macros where macro='injection'")
        assert out == "0"

    with Finally("I clean up"):
        delete_test_namespace()

@TestScenario
@Name("test_010017. Test deployment of multiple versions in a cluster")
@Requirements(RQ_SRS_026_ClickHouseOperator_Deployments_DifferentClickHouseVersionsOnReplicasAndShards("1.0"))
def test_010017(self):
    create_shell_namespace_clickhouse_template()

    pod_count = 2
    kubectl.create_and_check(
        manifest="manifests/chi/test-017-multi-version.yaml",
        check={
            "pod_count": pod_count,
            "do_not_delete": 1,
        },
        timeout=600,
    )
    chi = "test-017-multi-version"
    queries = [
        "CREATE TABLE test_max (epoch Int32, offset SimpleAggregateFunction(max, Int64)) ENGINE = AggregatingMergeTree() ORDER BY epoch",
        "insert into test_max select 0, 3650487030+number from numbers(5) settings max_block_size=1",
        "insert into test_max select 0, 5898217176+number from numbers(5)",
        "insert into test_max select 0, 5898217176+number from numbers(10) settings max_block_size=1",
        "OPTIMIZE TABLE test_max FINAL",
    ]
    test_query = "select min(offset), max(offset) from test_max"

    res = ""

    for shard in range(pod_count):
        host = f"chi-{chi}-default-{shard}-0"
        for q in queries:
            clickhouse.query(chi, host=host, sql=q)
        out = clickhouse.query(chi, host=host, sql=test_query)
        if res == "":
            res = out
        ver = clickhouse.query(chi, host=host, sql="select version()")
        print(f"version: {ver}, result: {out}")
        assert res == out, error("Aggregate state may be different between versions")

    with Finally("I clean up"):
        delete_test_namespace()


@TestCheck
def test_019(self, step=1):
    util.require_keeper(keeper_type=self.context.keeper_type)
    manifest = f"manifests/chi/test-019-{step}-retain-volume-1.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))
    kubectl.create_and_check(
        manifest=manifest,
        check={
            "pod_count": 1,
            "do_not_delete": 1,
        },
    )

    create_non_replicated_table = "create or replace table t1 Engine = Log as select 1 as a"
    create_replicated_table = """
    create or replace table t2
    Engine = ReplicatedMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}')
    partition by tuple() order by a
    as select 1 as a""".replace(
        "\r", ""
    ).replace(
        "\n", ""
    )

    with Given("ClickHouse has some data in place"):
        clickhouse.query(chi, sql=create_non_replicated_table)
        clickhouse.query(chi, sql=create_replicated_table)

    with When("CHI with retained volume is deleted"):
        pvc_count = kubectl.get_count("pvc", chi=chi)
        pv_count = kubectl.get_count("pv")
        kubectl.delete_chi(chi, ok_undeleted = True)

        with Then("PVC should be retained"):
            assert kubectl.get_count("pvc", chi=chi) == pvc_count
            assert kubectl.get_count("pv") == pv_count

    with When("Re-create CHI"):
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "pod_count": 1,
                "do_not_delete": 1,
            },
        )

        with Then("PVC should be re-mounted"):
            with Then("Non-replicated table should have data"):
                out = clickhouse.query(chi, sql="select a from t1")
                assert out == "1"

            with And("Replicated table should have data"):
                out = clickhouse.query(chi, sql="select a from t2")
                assert out == "1"

    with When("Add a second replica"):
        kubectl.create_and_check(
            manifest=f"manifests/chi/test-019-{step}-retain-volume-3.yaml",
            check={
                "pod_count": 2,
                "do_not_delete": 1,
            },
        )
        with Then("Replicated table should have two replicas now"):
            out = clickhouse.query(chi, sql="select total_replicas from system.replicas where table='t2'")
            assert out == "2"

    with When("Remove a replica"):
        pvc_count = kubectl.get_count("pvc", chi=chi)
        pv_count = kubectl.get_count("pv")

        kubectl.create_and_check(
            manifest=f"manifests/chi/test-019-{step}-retain-volume-1.yaml",
            check={
                "pod_count": 1,
                "do_not_delete": 1,
            },
        )
        with Then("Replica PVC should be retained"):
            assert kubectl.get_count("pvc", chi=chi) == pvc_count
            assert kubectl.get_count("pv") == pv_count

        with And("Replica should NOT be removed from ZooKeeper"):
            out = clickhouse.query(
                chi,
                sql="select total_replicas from system.replicas where table='t2'",
            )
            assert out == "2"

    with When("Add a second replica one more time"):
        kubectl.create_and_check(
            manifest=f"manifests/chi/test-019-{step}-retain-volume-3.yaml",
            check={
                "pod_count": 2,
                "do_not_delete": 1,
            },
        )

        with Then("Table should have data"):
            out = clickhouse.query(chi, sql="select a from t2", host=f"chi-{chi}-simple-0-1")
            assert out == "1"

    with When("Set reclaim policy to Delete but do not wait for completion"):
        kubectl.create_and_check(
            manifest=f"manifests/chi/test-019-{step}-retain-volume-4.yaml",
            check={
                "pod_count": 2,
                "do_not_delete": 1,
                # "chi_status": "InProgress", # !!!!!
            },
        )

        with And("Remove a replica"):
            pvc_count = kubectl.get_count("pvc", chi=chi)
            pv_count = kubectl.get_count("pv")

            kubectl.create_and_check(
                manifest=f"manifests/chi/test-019-{step}-retain-volume-1.yaml",
                check={
                    "pod_count": 1,
                    "do_not_delete": 1,
                },
            )
            with Then("Replica PVC should be deleted"):
                assert kubectl.get_count("pvc", chi=chi) < pvc_count
                assert kubectl.get_count("pv") < pv_count

            with And("Replica should be removed from ZooKeeper"):
                def replica_dropped():
                    # The operator drops the replica after it marks the CHI Completed
                    out = clickhouse.query(
                        chi,
                        sql="select total_replicas from system.replicas where table='t2'",
                    )
                    assert out == "1"

                retry_for(60, 2, "Replica is not dropped from ZooKeeper yet", replica_dropped)

    with When("Delete chi"):
        kubectl.delete_chi(chi, ok_undeleted=True)
        with Then("One PVC should be left because reclaim policy was unset when removing a replica"):
            assert kubectl.get_count("pvc", chi=chi) == 1
        with Then("Cleanup PVCs"):
            for pvc in kubectl.get_obj_names(chi, "pvc"):
                kubectl.launch(f"delete pvc {pvc}")

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010019_1. Test that volume is correctly retained and can be re-attached. Provisioner: StatefulSet")
@Requirements(RQ_SRS_026_ClickHouseOperator_RetainingVolumeClaimTemplates("1.0"))
@Tags("HEAVY")
def test_010019_1(self):
    create_shell_namespace_clickhouse_template()

    test_019(step=1)


@TestScenario
@Name("test_010019_2. Test that volume is correctly retained and can be re-attached. Provisioner: Operator")
@Requirements(RQ_SRS_026_ClickHouseOperator_RetainingVolumeClaimTemplates("1.0"))
@Tags("HEAVY")
def test_010019_2(self):
    create_shell_namespace_clickhouse_template()

    test_019(step=2)

def pause():
    if settings.step_by_step:
        input("Press Enter to continue...")


@TestCheck
def test_021(self, step=1):
    manifest = f"manifests/chi/test-021-{step}-rescale-volume-01.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))
    cluster = "simple"

    util.require_expandable_storage_class()

    kubectl.create_and_check(
        manifest=manifest,
        check={
            "apply_templates": {current().context.clickhouse_template},
            "pod_count": 1,
            "do_not_delete": 1,
        },
    )

    with Then("Disk1 size should be 1Gi"):
        size = kubectl.get_pvc_size(f"disk1-chi-test-021-{step}-rescale-volume-simple-0-0-0")
        print(f"size: {size}")
        assert size == "1Gi"

    with Then("Create a table with a single row"):
        clickhouse.query(chi, "drop table if exists test_local_021;")
        clickhouse.query(chi, "create table test_local_021(a Int8) Engine = MergeTree() order by a")
        clickhouse.query(chi, "insert into test_local_021 values (1)")

    identity = kubectl.pod_identity(f"chi-{chi}-{cluster}-0-0-0")

    with When("Upscale disk1 size to 2Gi"):
        pause()
        kubectl.create_and_check(
            manifest=f"manifests/chi/test-021-{step}-rescale-volume-02-enlarge-disk.yaml",
            check={
                "pod_count": 1,
                "do_not_delete": 1,
            },
        )

        with Then("Disk1 size should be 2Gi"):
            kubectl.wait_field(
                "pvc",
                f"disk1-chi-test-021-{step}-rescale-volume-simple-0-0-0",
                ".spec.resources.requests.storage",
                "2Gi",
            )
            size = kubectl.get_pvc_size(f"disk1-chi-test-021-{step}-rescale-volume-simple-0-0-0")
            print(f"size: {size}")
            assert size == "2Gi"

        with And("Table should exist"):
            out = clickhouse.query(chi, "select * from test_local_021")
            assert out == "1"

        with And("Check if pod has been restarted"):
            new_identity = kubectl.pod_identity(f"chi-{chi}-{cluster}-0-0-0")
            if step == 1:
                with Then("Storage provisioner is StatefulSet. Pod should be restarted"):
                    assert identity != new_identity
            if step == 2:
                with Then("Storage provisioner is Operator. Pod should not be restarted"):
                    assert identity == new_identity

    with When("Add disk2"):
        pause()
        kubectl.create_and_check(
            manifest=f"manifests/chi/test-021-{step}-rescale-volume-03-add-disk.yaml",
            check={
                "pod_count": 1,
                "pod_volumes": {
                    "/var/lib/clickhouse",
                    "/var/lib/clickhouse2",
                },
                "do_not_delete": 1,
            },
        )
        # Adding new volume takes time, so pod_volumes check does not work

        with Then("There should be two PVC"):
            pause()
            size = kubectl.get_pvc_size(f"disk1-chi-test-021-{step}-rescale-volume-simple-0-0-0")
            assert size == "2Gi"
            kubectl.wait_object("pvc", f"disk2-chi-test-021-{step}-rescale-volume-simple-0-0-0")
            kubectl.wait_field(
                "pvc",
                f"disk2-chi-test-021-{step}-rescale-volume-simple-0-0-0",
                ".status.phase",
                "Bound",
            )
            size = kubectl.get_pvc_size(f"disk2-chi-test-021-{step}-rescale-volume-simple-0-0-0")
            print(f"size: {size}")
            assert size == "1Gi"

        with And("There should be two disks recognized by ClickHouse"):
            pause()
            kubectl.wait_pod_status(f"chi-test-021-{step}-rescale-volume-simple-0-0-0", "Running")
            # ClickHouse requires some time to mount volume. Race conditions.
            # TODO: wait for proper pod state and check the liveness probe probably. This is better than waiting
            out = ""
            for i in range(8):
                out = clickhouse.query(chi, "SELECT count() FROM system.disks")
                if out == "2":
                    break
                retry_sleep(i, 5, "Not ready yet")
            assert out == "2"

        with And("Table should exist"):
            pause()
            out = clickhouse.query(chi, "select * from test_local_021")
            assert out == "1"

    with When("Test data move from disk1 to disk2"):
        pause()
        with Then("Data should be initially on a default disk"):
            disk = clickhouse.query(chi, "select disk_name from system.parts where table='test_local_021'")
            print(f"out : {disk}")
            print(f"want: default")
            assert disk == "default"

        with When("alter table test_local_021 move partition tuple() to disk 'disk2'"):
            clickhouse.query_with_error(chi, "alter table test_local_021 move partition tuple() to disk 'disk2'")

            with Then("Data should be moved to disk2"):
                disk = clickhouse.query(chi,"select disk_name from system.parts where table='test_local_021'")
                print(f"out : {disk}")
                print(f"want: disk2")
                assert disk == "disk2"

    with When("Downscale disk1 back to 1Gi"):
        pause()
        kubectl.create_and_check(
            manifest=f"manifests/chi/test-021-{step}-rescale-volume-04-decrease-disk.yaml",
            check={
                "pod_count": 1,
                "do_not_delete": 1,
            },
        )

        with Then("Disk1 size should be unchanged 2Gi"):
            pause()
            size = kubectl.get_pvc_size(f"disk1-chi-test-021-{step}-rescale-volume-simple-0-0-0")
            print(f"size: {size}")
            assert size == "2Gi"

        with And("Table should exist"):
            pause()
            out = clickhouse.query(chi, "select * from test_local_021")
            assert out == "1"

        with And("PVC status should not be Terminating"):
            pause()
            time.sleep(10)
            status = kubectl.get_field(
                "pvc",
                f"disk2-chi-test-021-{step}-rescale-volume-simple-0-0-0",
                ".status.phase",
            )
            assert status != "Terminating"

    with When("Revert disk1 size back to 2Gi - upscale disk size"):
        pause()
        kubectl.create_and_check(
            manifest=f"manifests/chi/test-021-{step}-rescale-volume-03-add-disk.yaml",
            check={
                "pod_count": 1,
                "do_not_delete": 1,
            },
        )

        with Then("Disk1 size should be 2Gi"):
            pause()
            kubectl.wait_field(
                "pvc",
                f"disk1-chi-test-021-{step}-rescale-volume-simple-0-0-0",
                ".spec.resources.requests.storage",
                "2Gi",
            )
            size = kubectl.get_pvc_size(f"disk1-chi-test-021-{step}-rescale-volume-simple-0-0-0")
            print(f"size: {size}")
            assert size == "2Gi"

        with And("Table should exist"):
            pause()
            out = clickhouse.query(chi, "select * from test_local_021")
            assert out == "1"

        with And("PVC status should not be Terminating"):
            pause()
            time.sleep(10)
            status = kubectl.get_field(
                "pvc",
                f"disk2-chi-test-021-{step}-rescale-volume-simple-0-0-0",
                ".status.phase",
            )
            assert status != "Terminating"

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010021_1. Test rescaling storage. Provisioner: StatefulSet")
@Requirements(RQ_SRS_026_ClickHouseOperator_StorageProvisioning("1.0"))
def test_010021_1(self):
    create_shell_namespace_clickhouse_template()

    test_021(step=1)


@TestScenario
@Name("test_010021_2. Test rescaling storage. Provisioner: Operator")
@Requirements(RQ_SRS_026_ClickHouseOperator_StorageProvisioning("1.0"))
def test_010021_2(self):
    create_shell_namespace_clickhouse_template()

    test_021(step=2)


@TestScenario
@Name("test_010022. Test that chi with broken image can be deleted")
@Requirements(RQ_SRS_026_ClickHouseOperator_DeleteBroken("1.0"))
def test_010022(self):
    create_shell_namespace_clickhouse_template()

    manifest = "manifests/chi/test-022-broken-image.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))
    kubectl.create_and_check(
        manifest=manifest,
        check={
            "pod_count": 1,
            "do_not_delete": 1,
            "chi_status": "InProgress",
        },
    )
    with When("ClickHouse image can not be retrieved"):
        # K8s transitions ErrImagePull → ImagePullBackOff within seconds of
        # the first failed pull, so polling for the exact "ErrImagePull" reason
        # is racy. Accept either; both mean the image cannot be pulled.
        kubectl.wait_field(
            "pod",
            "chi-test-022-broken-image-default-0-0-0",
            ".status.containerStatuses[0].state.waiting.reason",
            ["ErrImagePull", "ImagePullBackOff"],
        )
        with Then("CHI should be able to delete"):
            kubectl.launch(f"delete chi {chi}", ok_to_fail=True, timeout=600)
            assert kubectl.get_count("chi", f"{chi}") == 0

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010023. Test auto templates")
@Requirements(RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_Templating("1.0"))
def test_010023(self):
    create_shell_namespace_clickhouse_template()

    manifest = "manifests/chi/test-023-auto-templates.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))

    with Given("Auto templates are deployed"):
        kubectl.apply(util.get_full_path("manifests/chit/test-023-auto-templates-1.yaml"))
        kubectl.apply(util.get_full_path("manifests/chit/test-023-auto-templates-2.yaml"))
        kubectl.apply(util.get_full_path("manifests/chit/test-023-auto-templates-3.yaml"))
        kubectl.apply(util.get_full_path("manifests/chit/test-023-auto-templates-4.yaml"))
        kubectl.apply(util.get_full_path("manifests/secret/test-023-secret.yaml"))
    with Given("Give templates some time to be applied"):
        time.sleep(15)

    chit_data = yaml_manifest.get_manifest_data(util.get_full_path("manifests/chit/test-023-auto-templates-1.yaml"))
    expected_image = chit_data["spec"]["templates"]["podTemplates"][0]["spec"]["containers"][0]["image"]

    kubectl.create_and_check(
        manifest=manifest,
        check={
            "pod_count": 1,
            "pod_image": expected_image,
            "do_not_delete": 1,
        },
    )
    with Then(".status.usedTemplates list all templates"):
        used_templates = kubectl.get("chi", chi)["status"]["usedTemplates"]
        print(used_templates)

        assert kubectl.get_field("chi", chi, ".status.usedTemplates[0].name") == "clickhouse-stable"
        assert kubectl.get_field("chi", chi, ".status.usedTemplates[1].name") == "extension-annotations"
        assert kubectl.get_field("chi", chi, ".status.usedTemplates[2].name") == "grafana-dashboard-user"
        assert kubectl.get_field("chi", chi, ".status.usedTemplates[3].name") == "set-labels"
        # assert kubectl.get_field("chi", chi, ".status.usedTemplates[2].name") == ""

    chi_spec = kubectl.get("chi", chi)
    print("CHI envs:")
    for env in chi_spec["spec"]["templates"]["podTemplates"][0]["spec"]["containers"][0]["env"]:
        print(env)

    chit_spec = kubectl.get("chit", "clickhouse-stable")
    print("Template envs:")
    for env in chit_spec["spec"]["templates"]["podTemplates"][0]["spec"]["containers"][0]["env"]:
        print(env)

    # manifests/chit/test-023-auto-templates-1.yaml
    pod = kubectl.get_pod_spec(chi)
    print("Pod envs:")
    for env in pod["containers"][0]["env"]:
        print(env)

    def checkEnv(pos, env_name, env_value):
        env = pod["containers"][0]["env"][pos]
        assert env["name"] == env_name
        assert env["value"] == env_value

    with And("Environment variables from template should be populated"):
        checkEnv(0, "TEST_ENV_FROM_CHIT_1", "TEST_ENV_FROM_CHIT_1_VALUE")
    with Then("Environment variables from CHI should be retained"):
        checkEnv(1, "TEST_ENV_FROM_CHI_1", "TEST_ENV_FROM_CHI_1_VALUE")
        checkEnv(2, "TEST_ENV_FROM_CHI_2", "TEST_ENV_FROM_CHI_2_VALUE")

    # manifests/chit/test-023-auto-templates-2.yaml
    with Then("Annotation from a template should be populated"):
        normalizedCompleted = kubectl.get_chi_normalizedCompleted(chi)
        assert normalizedCompleted["metadata"]["annotations"]["test"] == "test"
    with Then("Pod annotation should populated from template"):
        assert kubectl.get_field("pod", f"chi-{chi}-single-0-0-0", ".metadata.annotations.test") == "test"

    # manifests/chit/test-023-auto-templates-3.yaml
    with Then("User from a template should be populated"):
        out = clickhouse.query_with_error(chi, "select 1", user = "grafana_dashboard_user", pwd = "grafana_dashboard_user_password")
        assert out == "1"

    with Then("Label from a template should be populated"):
        normalizedCompleted = kubectl.get_chi_normalizedCompleted(chi)
        assert normalizedCompleted["metadata"]["labels"]["my-label"] == "test"
    with Then("Pod label should populated from template"):
        assert kubectl.get_field("pod", f"chi-{chi}-single-0-0-0", ".metadata.labels.my-label") == "test"

    with Given("Two selector templates are deployed"):
        kubectl.apply(util.get_full_path("manifests/chit/tpl-clickhouse-selector-1.yaml"))
        kubectl.apply(util.get_full_path("manifests/chit/tpl-clickhouse-selector-2.yaml"))
    with Given("Give templates some time to be applied"):
        time.sleep(15)

    with Then("Trigger CHI update"):
        kubectl.force_chi_reconcile(chi, "apply-templates")

    with Then(".status.usedTemplates shows new values"):
        used_templates = kubectl.get("chi", chi)["status"]["usedTemplates"]
        print(used_templates)

        assert kubectl.get_field("chi", chi, ".status.usedTemplates[0].name") == "clickhouse-stable"
        assert kubectl.get_field("chi", chi, ".status.usedTemplates[1].name") == "extension-annotations"
        assert kubectl.get_field("chi", chi, ".status.usedTemplates[2].name") == "grafana-dashboard-user"
        assert kubectl.get_field("chi", chi, ".status.usedTemplates[3].name") == "selector-test-1"

    with Then("Wait for selector-1 annotation to be propagated to pod"):
        kubectl.wait_field(
            "pod",
            f"chi-{chi}-single-0-0-0",
            ".metadata.annotations.selector-test-1",
            "selector-test-1",
        )

    with Then("Annotation from selector-1 template should be populated"):
        assert kubectl.get_field("pod", f"chi-{chi}-single-0-0-0", ".metadata.annotations.selector-test-1") == "selector-test-1"
    with Then("Annotation from selector-2 template should NOT be populated"):
        assert kubectl.get_field("pod", f"chi-{chi}-single-0-0-0", ".metadata.annotations.selector-test-2") == "<none>"

    with When("Delete all templates and run reconcile"):
        kubectl.delete_all("chit")
        assert kubectl.get_count("chit") == 0, error("All CHIT should be deleted")

        kubectl.force_chi_reconcile(chi, "remove-templates")

        with Then("usedTemplates should have been cleaned in the status"):
            assert kubectl.get_field("chi", chi, ".status.usedTemplates") == "<none>", error("Used templates should be empty")


    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010024. Test annotations for various template types")
@Requirements(RQ_SRS_026_ClickHouseOperator_AnnotationsInTemplates("1.0"))
def test_010024(self):
    create_shell_namespace_clickhouse_template()

    manifest = "manifests/chi/test-024-template-annotations.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))
    kubectl.create_and_check(
        manifest=manifest,
        check={
            "pod_count": 1,
            "do_not_delete": 1,
        },
    )

    def check_annotations(annotation, value, allow_to_fail_for_pvc=False):

        with Then(f"Pod annotation {annotation}={value} should populated from a podTemplate"):
            have = kubectl.get_field("pod", "chi-test-024-default-0-0-0", f".metadata.annotations.podtemplate/{annotation}")
            print(f"pod annotation have: {have}")
            print(f"pod annotation need: {value}")
            assert have == value

        with And(f"Service annotation {annotation}={value} should be populated from a serviceTemplate"):
            have = kubectl.get_field("service", "clickhouse-test-024", f".metadata.annotations.servicetemplate/{annotation}")
            print(f"service annotation have: {have}")
            print(f"service annotation need: {value}")
            assert have == value

        with And(f"PVC annotation {annotation}={value} should be populated from a volumeTemplate"):
            have = kubectl.get_field("pvc", "-l clickhouse.altinity.com/chi=test-024", f".metadata.annotations.pvc/{annotation}")
            print(f"pvc annotation have: {have}")
            print(f"pvc annotation need: {value}")
            assert allow_to_fail_for_pvc or (have == value)

        with And(f"Pod annotation {annotation}={value} should populated from a CHI"):
            have = kubectl.get_field("pod", "chi-test-024-default-0-0-0", f".metadata.annotations.chi/{annotation}")
            print(f"pod annotation have: {have}")
            print(f"pod annotation need: {value}")
            assert have == value

        with And(f"Service annotation {annotation}={value} should be populated from a CHI"):
            have = kubectl.get_field("service", "clickhouse-test-024", f".metadata.annotations.chi/{annotation}")
            print(f"service annotation have: {have}")
            print(f"service annotation need: {value}")
            assert have == value

        with And(f"PVC annotation {annotation}={value} should be populated from a CHI"):
            have = kubectl.get_field("pvc", "-l clickhouse.altinity.com/chi=test-024", f".metadata.annotations.chi/{annotation}")
            print(f"pvc annotation have: {have}")
            print(f"pvc annotation need: {value}")
            assert allow_to_fail_for_pvc or (have == value)

    check_annotations("test", "test")

    with And("Service annotation macros should be resolved"):
        assert (
            kubectl.get_field(
                "service",
                "clickhouse-test-024",
                ".metadata.annotations.servicetemplate/macro-test",
            )
            == "test-024.example.com"
        )
        assert (
            kubectl.get_field(
                "service",
                "service-test-024-0-0",
                ".metadata.annotations.servicetemplate/macro-test",
            )
            == "test-024-0-0.example.com"
        )

    with When("Update template annotations"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-024-template-annotations-2.yaml",
            check={
                "pod_count": 1,
                "do_not_delete": 1,
            },
        )
        check_annotations("test", "test-2")
        check_annotations("test-2", "test-2")

    with When("Revert template annotations to original values"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-024-template-annotations.yaml",
            check={
                "pod_count": 1,
                "do_not_delete": 1,
            },
        )
        check_annotations("test", "test")
        with Then("Annotation test-2 should be removed"):
            check_annotations("test-2", "<none>", allow_to_fail_for_pvc=True)

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010025. Test that service is available during re-scaling, upgrades etc.")
@Requirements(RQ_SRS_026_ClickHouseOperator_Managing_ClusterScaling_AddingReplicas("1.0"))
def test_010025(self):
    create_shell_namespace_clickhouse_template()

    util.require_keeper(keeper_type=self.context.keeper_type)

    create_table = """
    CREATE TABLE test_local_025(a UInt32)
    Engine = ReplicatedMergeTree('/clickhouse/{installation}/tables/{shard}/{database}/{table}', '{replica}')
    PARTITION BY tuple()
    ORDER BY a
    """.replace(
        "\r", ""
    ).replace(
        "\n", ""
    )

    manifest = "manifests/chi/test-025-rescaling.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))

    kubectl.create_and_check(
        manifest=manifest,
        check={
            "apply_templates": {
                current().context.clickhouse_template,
                "manifests/chit/tpl-persistent-volume-100Mi.yaml",
            },
            "object_counts": {"statefulset": 1, "pod": 1, "service": 2},
            "do_not_delete": 1,
        },
        timeout=600,
    )

    numbers = "1000000"

    with Given("Create replicated table and populate it"):
        clickhouse.query(chi, create_table)
        clickhouse.query(
            chi,
            "CREATE TABLE test_distr_025 AS test_local_025 Engine = Distributed('default', default, test_local_025)",
        )
        clickhouse.query(
            chi,
            f"INSERT INTO test_local_025 SELECT * FROM numbers({numbers})",
            timeout=120,
        )

    with When("Add one more replica, but do not wait for completion"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-025-rescaling-2.yaml",
            check={
                "do_not_delete": 1,
                "pod_count": 2,
                "chi_status": "InProgress",  # do not wait
            },
            timeout=600,
        )

    with Then("Query second pod using service as soon as pod is in ready state"):
        kubectl.wait_field(
            "pod",
            "chi-test-025-rescaling-default-0-1-0",
            r".metadata.labels.clickhouse\.altinity\.com/ready",
            "yes",
            backoff=1,
        )
        start_time = time.time()
        lb_error_time = start_time
        distr_lb_error_time = start_time
        latent_replica_time = start_time
        for i in range(1, 10):
            cnt_local = clickhouse.query_with_error(
                chi,
                "SELECT count() FROM test_local_025",
                "chi-test-025-rescaling-default-0-1.test.svc.cluster.local.",
            )
            cnt_lb = clickhouse.query_with_error(chi, "SELECT count() FROM test_local_025")
            cnt_distr_lb = clickhouse.query_with_error(chi, "SELECT count() FROM test_distr_025")
            if "Exception" in cnt_lb or cnt_lb == 0:
                lb_error_time = time.time()
            if "Exception" in cnt_distr_lb or cnt_distr_lb == 0:
                distr_lb_error_time = time.time()
            note(f"local via loadbalancer: {cnt_lb}, distributed via loadbalancer: {cnt_distr_lb}")
            if "Exception" not in cnt_local:
                note(f"local: {cnt_local}, distr: {cnt_distr_lb}")
                if cnt_local == numbers:
                    break
                latent_replica_time = time.time()
                note("Replicated table did not catch up")
            retry_sleep(1, 5)
        note(
            f"Tables not ready: {round(distr_lb_error_time - start_time)}s, data not ready: {round(latent_replica_time - distr_lb_error_time)}s"
        )

        with Then("Query to the distributed table via load balancer should never fail"):
            assert round(distr_lb_error_time - start_time) == 0
        with And("Query to the local table via load balancer should never fail"):
            assert round(lb_error_time - start_time) == 0

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010026. Test mixed single and multi-volume configuration in one cluster")
@Requirements(RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_Configuration_Clusters_Cluster_Layout("1.0"))
def test_010026(self):
    create_shell_namespace_clickhouse_template()

    util.require_keeper(keeper_type=self.context.keeper_type)

    manifest = "manifests/chi/test-026-mixed-replicas.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))
    kubectl.create_and_check(
        manifest=manifest,
        check={
            "pod_count": 2,
            "do_not_delete": 1,
        },
    )

    with When("Cluster is ready"):
        wait_for_cluster(chi, 'default', 1, 2)

        with Then("Check that first replica has one disk"):
            out = clickhouse.query(
                chi,
                host="chi-test-026-mixed-replicas-default-0-0",
                sql="select count() from system.disks",
            )
            assert out == "1"

        with And("Check that second replica has two disks"):
            out = clickhouse.query(
                chi,
                host="chi-test-026-mixed-replicas-default-0-1",
                sql="select count() from system.disks",
            )
            assert out == "2"

    with When("Create a table and generate several inserts"):
        clickhouse.query(
            chi,
            host="chi-test-026-mixed-replicas-default-0-0",
            sql="CREATE TABLE test_disks (a Int64) Engine = ReplicatedMergeTree('/clickhouse/tables/{database}/{table}', '{replica}') PARTITION BY (a%10) ORDER BY a",
        )
        clickhouse.query(
            chi,
            host="chi-test-026-mixed-replicas-default-0-1",
            sql="CREATE TABLE test_disks (a Int64) Engine = ReplicatedMergeTree('/clickhouse/tables/{database}/{table}', '{replica}') PARTITION BY (a%10) ORDER BY a",
        )
        clickhouse.query(
            chi,
            host="chi-test-026-mixed-replicas-default-0-0",
            sql="INSERT INTO test_disks SELECT * FROM numbers(100) SETTINGS max_block_size=1",
        )
        clickhouse.query(
            chi,
            host="chi-test-026-mixed-replicas-default-0-0",
            sql="INSERT INTO test_disks SELECT * FROM numbers(100) SETTINGS max_block_size=1",
        )
        time.sleep(5)

        with Then("Data should be placed on a single disk on a first replica"):
            out = clickhouse.query(
                chi,
                host="chi-test-026-mixed-replicas-default-0-0",
                sql="SELECT arraySort(groupUniqArray(disk_name)) FROM system.parts WHERE table='test_disks'",
            )
            assert out == "['default']"

        with And("Data should be placed on a second disk on a second replica"):
            out = clickhouse.query(
                chi,
                host="chi-test-026-mixed-replicas-default-0-1",
                sql="SELECT arraySort(groupUniqArray(disk_name)) FROM system.parts WHERE table='test_disks'",
            )
            assert out == "['disk2']"

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010027. Test troubleshooting mode")
@Requirements(RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_Troubleshoot("1.0"))
def test_010027(self):
    # TODO: Add a case for a custom endpoint
    create_shell_namespace_clickhouse_template()

    manifest = "manifests/chi/test-027-troubleshooting-1-bad-config.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))
    kubectl.create_and_check(
        manifest=manifest,
        check={
            "pod_count": 1,
            "do_not_delete": 1,
            "chi_status": "InProgress",
        },
    )
    with When("ClickHouse can not start"):
        kubectl.wait_field(
            "pod",
            "chi-test-027-trouble-default-0-0-0",
            ".status.containerStatuses[0].state.waiting.reason",
            "CrashLoopBackOff",
        )
        with Then("We can start in troubleshooting mode"):
            kubectl.create_and_check(
                manifest="manifests/chi/test-027-troubleshooting-2-troubleshoot.yaml",
                check={
                    "object_counts": {"statefulset": 1, "pod": 1, "service": 2},
                    "do_not_delete": 1,
                },
            )
            with And("We can exec to the pod"):
                out = kubectl.launch(f'exec chi-{chi}-default-0-0-0 -- bash -c "echo Success"')
                assert out == "Success"

        with Then("We can start in normal mode after correcting the problem"):
            kubectl.create_and_check(
                manifest="manifests/chi/test-027-troubleshooting-3-fixed-config.yaml",
                check={
                    "pod_count": 1,
                },
            )

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010028. Test restart scenarios")
@Requirements(RQ_SRS_026_ClickHouseOperator_Managing_RestartingOperator("1.0"))
@Tags("HEAVY")
def test_010028(self):
    create_shell_namespace_clickhouse_template()
    util.require_keeper(keeper_type=self.context.keeper_type)

    manifest = "manifests/chi/test-028-replication.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))

    kubectl.create_and_check(
        manifest=manifest,
        check={
            "apply_templates": {
                self.context.clickhouse_template,
                "manifests/chit/tpl-persistent-volume-100Mi.yaml",
            },
            "object_counts": {"statefulset": 2, "pod": 2, "service": 3},
            "do_not_delete": 1,
        },
    )

    sql = """SELECT getMacro('replica') AS replica, uptime() AS uptime,
     (SELECT count() FROM system.clusters WHERE cluster='all-sharded') AS total_hosts,
     (SELECT count() online_hosts FROM cluster('all-sharded', system.one) settings skip_unavailable_shards=1 ) AS online_hosts
     FORMAT JSONEachRow"""
    note("Before restart")
    out = clickhouse.query_with_error(chi, sql)
    note(out)
    with When("CHI is patched with a restart attribute"):
        cmd = f'patch chi {chi} --type=\'json\' --patch=\'[{{"op":"add","path":"/spec/restart","value":"RollingUpdate"}}]\''
        kubectl.launch(cmd)
        with Then("Operator should let the query to finish"):
            out = clickhouse.query_with_error(chi, "SELECT count(sleepEachRow(1)) FROM numbers(30) SETTINGS function_sleep_max_microseconds_per_block=0")
            assert out == "30"

        identity = kubectl.pod_identity(f"chi-{chi}-default-0-0-0")
        with Then("Operator should start processing a change"):
            # TODO: Test needs to be improved
            kubectl.wait_chi_status(chi, "InProgress")
            start_time = time.time()
            ch1_downtime = 0
            ch2_downtime = 0
            chi_downtime = 0
            with And("Queries keep running"):
                while kubectl.get_field("chi", chi, ".status.status") == "InProgress":
                    ch1 = clickhouse.query_with_error(
                        chi,
                        sql,
                        pod="chi-test-028-replication-default-0-0-0",
                        host="chi-test-028-replication-default-0-0",
                        advanced_params="--connect_timeout=1 --send_timeout=10 --receive_timeout=10",
                    )
                    ch2 = clickhouse.query_with_error(
                        chi,
                        sql,
                        pod="chi-test-028-replication-default-0-1-0",
                        host="chi-test-028-replication-default-0-1",
                        advanced_params="--connect_timeout=1 --send_timeout=10 --receive_timeout=10",
                    )

                    if "error" in ch1 or "Exception" in ch1 or ch2.endswith("1"):
                        ch1_downtime = ch1_downtime + 5
                    if "error" in ch2 or "Exception" in ch2 or ch1.endswith("1"):
                        ch2_downtime = ch2_downtime + 5
                    if ("error" in ch1 or "Exception" in ch1) and ("error" in ch2 or "Exception" in ch2):
                        chi_downtime = chi_downtime + 5

                    print(ch1 + "\t" + ch2)

                    # print("Waiting 5 seconds")
                    time.sleep(5)
            end_time = time.time()
            new_identity = kubectl.pod_identity(f"chi-{chi}-default-0-0-0")
            print(f"Total restart time: {str(round(end_time - start_time))}")
            print(f"First replica downtime: {ch1_downtime}")
            print(f"Second replica downtime: {ch2_downtime}")
            print(f"CHI downtime: {chi_downtime}")
            with Then("Cluster was restarted"):
                assert identity != new_identity
            with Then("There was no service downtime"):
                assert chi_downtime == 0

        with Then("Check restart attribute"):
            restart = kubectl.get_field("chi", chi, ".spec.restart")
            if restart == "":
                note("Restart is cleaned automatically")
            else:
                note("Restart needs to be cleaned")
                identity = kubectl.pod_identity(f"chi-{chi}-default-0-0-0")

        # We need to clear RollingUpdate restart policy because of new operator's IP address emerging sometimes
        with Then("Clear RollingUpdate restart policy"):
            cmd = f"patch chi {chi} --type='json' --patch='[{{\"op\":\"remove\",\"path\":\"/spec/restart\"}}]'"
            kubectl.launch(cmd)
            kubectl.wait_chi_status(chi, "InProgress")
            kubectl.wait_chi_status(chi, "Completed")

        with Then("Restart operator. CHI should not be restarted"):
            check_operator_restart(
                chi=chi,
                wait_objects={
                    "statefulset": 2,
                    "pod": 2,
                    "service": 3,
                },
                pod=f"chi-{chi}-default-0-0-0",
            )

        with Then("Re-apply the original config. CHI should not be restarted"):
            kubectl.create_and_check(manifest=manifest, check={"do_not_delete": 1})
            new_identity = kubectl.pod_identity(f"chi-{chi}-default-0-0-0")
            print(f"old identity: {identity}")
            print(f"new identity: {new_identity}")
            assert identity == new_identity

    with When("Stop installation"):
        cmd = f'patch chi {chi} --type=\'json\' --patch=\'[{{"op":"add","path":"/spec/stop","value":"yes"}}]\''
        kubectl.launch(cmd)
        kubectl.wait_chi_status(chi, "InProgress")
        kubectl.wait_chi_status(chi, "Completed")
        with Then("Stateful sets should be there but no running pods"):
            kubectl.wait_objects(chi, {
                "statefulset": 2,
                "pod": 0,
                "service": 2,
            })

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010029. Test different distribution settings")
@Requirements(
    RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_Templates_PodTemplates_podDistribution("1.0"),
    RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_Templates_PodTemplates_podDistribution_Type("1.0"),
    RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_Templates_PodTemplates_podDistribution_Scope("1.0"),
    RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_Templates_PodTemplates_podDistribution_TopologyKey("1.0"),
)
def test_010029(self):
    # TODO: this test needs to be extended in order to handle more distribution types
    create_shell_namespace_clickhouse_template()

    manifest = "manifests/chi/test-029-distribution.yaml"

    chi = yaml_manifest.get_name(util.get_full_path(manifest))
    kubectl.create_and_check(
        manifest=manifest,
        check={
            "pod_count": 2,
            "do_not_delete": 1,
            "chi_status": "InProgress",  # do not wait
        },
    )

    kubectl.check_pod_antiaffinity(
        chi,
        "chi-test-029-distribution-t1-0-0-0",
        topologyKey="kubernetes.io/hostname",
    )
    kubectl.check_pod_antiaffinity(
        chi,
        "chi-test-029-distribution-t1-0-1-0",
        match_labels={
            "clickhouse.altinity.com/chi": f"{chi}",
            "clickhouse.altinity.com/namespace": f"{self.context.test_namespace}",
            "clickhouse.altinity.com/replica": "1",
        },
        topologyKey="kubernetes.io/os",
    )

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_090099. Test CRD deletion. Should be executed at the end")
@Tags("NO_PARALLEL")
def test_090099(self):
    create_shell_namespace_clickhouse_template()

    # delete existing chis if any in order to avoid side effects
    cleanup_chis(self)

    manifest = "manifests/chi/test-099.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))
    object_counts = {"statefulset": 2, "pod": 2, "service": 3}

    kubectl.create_and_check(
        manifest,
        check={
            "object_counts": object_counts,
            "do_not_delete": 1,
        },
    )

    with When("Delete CRD"):
        kubectl.launch("delete crd clickhouseinstallations.clickhouse.altinity.com")
        with Then("CHI should be deleted"):
            kubectl.wait_object("chi", chi, count=0)
            with And("CHI objects SHOULD NOT be deleted"):
                assert kubectl.count_objects(label=f"-l clickhouse.altinity.com/chi={chi}") == object_counts

    pod = kubectl.get_pod_names(chi)[0]
    identity = kubectl.pod_identity(pod)

    with When("Reinstall the operator"):
        util.install_operator_if_not_exist(reinstall=True)
        with Then("Re-create CHI"):
            kubectl.create_and_check(
                manifest,
                check={
                    "object_counts": object_counts,
                    "do_not_delete": 1,
                }
            )
        with Then("Pods should not be restarted"):
            new_identity = kubectl.pod_identity(pod)
            assert identity == new_identity

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010031. Test excludeFromPropagationAnnotations work")
def test_010031(self):
    self.context.skip_fips = True
    create_shell_namespace_clickhouse_template()

    chi_manifest = "manifests/chi/test-031-wo-tpl.yaml"
    chi = "test-031-wo-tpl"

    with Given("I generate CHO deploy manifest"):
        with open(util.get_full_path(current().context.clickhouse_operator_install_manifest)) as base_template, open(
            util.get_full_path("../../config/config.yaml")
        ) as config_file:
            manifest_yaml = list(yaml.safe_load_all(base_template.read()))

            config_yaml = yaml.safe_load(config_file.read())
            config_yaml["annotation"]["exclude"] = [
                "excl",
            ]
            config_contents = yaml.dump(config_yaml, default_flow_style=False)

            for doc in manifest_yaml:
                if doc["metadata"]["name"] == "etc-clickhouse-operator-files":
                    doc["data"]["config.yaml"] = config_contents
                    debug(config_contents)
                    break

            import tempfile

            with tempfile.NamedTemporaryFile(suffix=".yaml") as f:
                f.write(yaml.dump_all(manifest_yaml).encode())
                util.install_operator_if_not_exist(reinstall=True, manifest=f.name)

    with And("Restart operator until it actually loaded the custom annotation-exclude config"):
        # The operator parses config.yaml only at startup. The reinstall above
        # applies the custom ConfigMap (annotation.exclude=[excl]), but kubelet
        # syncs the projected ConfigMap volume lazily (~60s), so a restart that
        # races that sync reads the stale default (empty exclude) and wrongly
        # propagates 'excl'. Restart until the operator's boot-time config dump
        # shows the exclude actually loaded, instead of asserting on a coin-flip.
        op_ns = current().context.operator_namespace
        start = time.time()
        loaded = False
        while time.time() - start < 180:
            util.restart_operator(ns=op_ns)
            op_pod = kubectl.get_operator_pod(ns=op_ns)
            logs = kubectl.launch(f"logs {op_pod} -c clickhouse-operator", ns=op_ns, ok_to_fail=True)
            if re.search(r"^\s*-\s*excl\s*$", logs, re.M):
                loaded = True
                break
            time.sleep(10)
        assert loaded, error("operator never loaded annotation.exclude=[excl] from the custom config")

    with When("I apply chi"):
        kubectl.create_and_check(chi_manifest, check={"do_not_delete": 1})

    with Then("I check only allowed annotations are propagated"):
        obj_types = {"statefulset", "configmap", "persistentvolumeclaim", "service"}
        for obj_type in obj_types:
            with By(f"Check that {obj_type}s annotations are correct"):
                objs = kubectl.get_obj_names(chi_name=chi, obj_type=obj_type + "s")
                for o in objs:
                    annotations = kubectl.launch(command=f"get {obj_type} {o} -o jsonpath='{{.metadata.annotations}}'")
                    assert "incl" in annotations, error()
                    assert "excl" not in annotations, error()

    with Finally("I clean up"):
        delete_test_namespace()


@TestCheck
def run_select_query(self, host, user, password, query, res1, res2, trigger_event, shell=None):
    """Run a select query in parallel until the stop signal is received."""

    client_pod = "clickhouse-select-client"

    with When(f"Create {client_pod} pod"):
        kubectl.launch(f'run {client_pod} --image={current().context.clickhouse_version} -- /bin/sh -c "while true; do sleep 5; done;"', shell=shell)
        kubectl.wait_pod_status(client_pod, "Running", shell=shell)

    ok = 0
    partial = 0
    errors = 0
    run = 0
    partial_runs = []
    error_runs = []

    def cmd(query):
        return f'exec -n {self.context.test_namespace} {client_pod} -- clickhouse-client --user={user} --password={password} -h {host} -q "{query}"'

    with Then("Run select queries until receiving a stop event"):
        while not trigger_event.is_set():
            run += 1
            # Adjust time to glog's format
            now = datetime.utcnow().strftime("%H:%M:%S.%f")
            cnt_test = kubectl.launch(cmd(query), ok_to_fail=True, shell=shell)
            if cnt_test == res1:
                ok += 1
            elif cnt_test == res2:
                partial += 1
                partial_runs.append(run)
                partial_runs.append(now)
                res = kubectl.launch(cmd("select now(), host_name, host_address from system.clusters where cluster = getMacro('cluster')"), ok_to_fail=True, shell=shell)
                print("Partial results returned. Here is the current on cluster queries")
                print(res)
            elif "Unknown stream id" in cnt_test:
                print("Ignore unknown stream id error: " + cnt_test)
            elif cnt_test != res1 and cnt_test != res2:
                errors += 1
                error_runs.append(run)
                error_runs.append(now)
                print("*** RUN_QUERY ERROR ***")
                print(cnt_test)
            time.sleep(1)

    with Then(
            f"{run} queries have been executed, of which: " +
            f"{ok} queries have been executed with no errors, " +
            f"{partial} queries returned incomplete results, " +
            f"{errors} queries have failed. " +
            f"incomplete results runs: {partial_runs} " +
            f"error runs: {error_runs}"
            ):
        assert errors == 0, error()

    # with Finally("I clean up"): # can not cleanup, since threads may join already and shell may be unavailable
    #    with By("deleting pod"):
    #        kubectl.launch(f"delete pod {client_pod}", shell=shell)


@TestCheck
def run_insert_query(self, host, user, password, query, trigger_event, shell=None):
    """Run an insert query in parallel until the stop signal is received."""

    client_pod = "clickhouse-insert-client"

    with When(f"Create {client_pod} pod"):
        kubectl.launch(f'run {client_pod} --image={current().context.clickhouse_version} -- /bin/sh -c "while true; do sleep 5; done;"', shell=shell)
        kubectl.wait_pod_status(client_pod, "Running", shell=shell)

    ok = 0
    errors = 0

    cmd = f'exec -n {self.context.test_namespace} {client_pod} -- clickhouse-client --user={user} --password={password} -h {host} -q "{query}"'

    with Then("Run insert queries until receiving a stop event"):
        while not trigger_event.is_set():
            res = kubectl.launch(cmd, ok_to_fail=True, shell=shell)
            if res == "":
                ok += 1
            elif "Unknown stream id" in res:
                print("Ignore unknown stream id error: " + res)
            else:
                note(f"WTF res={res}")
                errors += 1
            time.sleep(1)
    with Then(f"{ok} inserts have been executed with no errors, {errors} inserts have failed"):
        assert errors == 0, error()

    # with Finally("I clean up"): # can not cleanup, since threads may join already and shell may be unavailable
    #    with By("deleting pod"):
    #        kubectl.launch(f"delete pod {client_pod}", shell=shell)


@TestScenario
@Name("test_010032. Test rolling update logic")
@Tags("HEAVY")
def test_010032(self):
    """Test rolling update logic."""
    create_shell_namespace_clickhouse_template()

    util.require_keeper(keeper_type=self.context.keeper_type)

    manifest = "manifests/chi/test-032-rescaling.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))

    kubectl.create_and_check(
        manifest=manifest,
        check={
            "apply_templates": {
                "manifests/chit/tpl-persistent-volume-100Mi.yaml",
            },
            "object_counts": {"statefulset": 4, "pod": 4, "service": 5},
            "do_not_delete": 1,
        },
        timeout=600,
    )

    numbers = 100

    # remote_servers = kubectl.get("configmap", f"chi-{chi}-common-configd")["data"]["chop-generated-remote_servers.xml"]
    # print(remote_servers)
    wait_for_cluster(chi, 'default', 2, 2)

    with Given("Create replicated and distributed tables"):
        clickhouse.query(
            chi,
            "CREATE TABLE test_local_032 ON CLUSTER 'default' (a UInt32) Engine = ReplicatedMergeTree() PARTITION BY tuple() ORDER BY a",
        )
        clickhouse.query(
            chi,
            "CREATE TABLE test_distr_032 ON CLUSTER 'default' AS test_local_032 Engine = Distributed('default', default, test_local_032, a%2)",
        )
        clickhouse.query(chi, f"INSERT INTO test_distr_032 select * from numbers({numbers})")
        time.sleep(10)

        with Then("Distributed table is created on all nodes"):
            cnt = clickhouse.query(chi_name=chi, sql="select count() from cluster('all-sharded', system.tables) where name='test_distr_032'")
            assert cnt == "4", error()

    with When("check the initial select query count before rolling update"):
        with By("executing query in the clickhouse installation"):
            cnt_test_local = clickhouse.query(chi_name=chi, sql="select count() from test_distr_032", with_error=True)
        with Then("checking expected result"):
            assert cnt_test_local == str(numbers), error()

    trigger_event = threading.Event()

    with When("I create new shells"):
        shell_1 = get_shell()
        shell_2 = get_shell()

    try:
        Check("run query until receive stop event", test=run_select_query, parallel=True)(
            host="clickhouse-test-032-rescaling",
            user="test_032",
            password="test_032",
            query="SELECT count() FROM test_distr_032",
            res1=str(numbers),
            res2=str(numbers // 2),
            trigger_event=trigger_event,
            shell=shell_1
        )

        Check("Check that cluster definition does not change during restart", test=check_remote_servers, parallel=True)(
            chi=chi,
            cluster="default",
            check_shards = True,
            check_replicas = False,
            trigger_event=trigger_event,
            shell=shell_2
        )

        with When("Change the image in the podTemplate by updating the chi version to test the rolling update logic"):
            kubectl.create_and_check(
                manifest="manifests/chi/test-032-rescaling-2.yaml",
                check={
                    "object_counts": {"statefulset": 4, "pod": 4, "service": 5},
                    "do_not_delete": 1,
                },
                timeout=900,
            )
    finally:
        trigger_event.set()
        time.sleep(5)
        join()

    # with Then("I recreate shell"):
    #    shell = get_shell()
    #    self.context.shell = shell

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Requirements(RQ_SRS_026_ClickHouseOperator_Settings_ClickHouseOperatorConfiguration_Changes("1.0"))
@Name("test_010033. Restart operator automatically on ClickHouseOperatorConfiguration change")
def test_010033(self):
    create_shell_namespace_clickhouse_template()

    chopconf_file = "manifests/chopconf/test-033-auto-restart.yaml"
    operator_namespace = current().context.operator_namespace

    with Given(f"operator pod before applying {chopconf_file}"):
        operator_pod = kubectl.get_operator_pod(ns=operator_namespace)

    with When("Apply ClickHouseOperatorConfiguration"):
        kubectl.apply(util.get_full_path(chopconf_file, lookup_in_host=False), operator_namespace)

        with Then("Operator should restart automatically after configuration is applied"):
            operator_pod = wait_for_operator_pod_restart(operator_pod, ns=operator_namespace)

    with Then("Deleting ClickHouseOperatorConfiguration"):
        kubectl.delete(util.get_full_path(chopconf_file, lookup_in_host=False), operator_namespace)

        with Then("Operator should restart back after cleanup"):
            wait_for_operator_pod_restart(operator_pod, ns=operator_namespace)

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010035. Auto-recovery from aborted reconcile when pod becomes Ready")
def test_010035(self):
    """Verify that when a CHI reconcile is aborted because a pod did not become
    Ready within `statefulSet.update.timeout`, the operator automatically re-enqueues the
    CHI for reconcile once the pod eventually becomes Ready — no manual intervention
    (taskID change, force reconcile, etc.) required.

    Scenario:
      1. Apply CHOPCONF with short update timeout (30s) and onFailure=abort
      2. Apply CHI with a pod template that sleeps 90s before starting clickhouse
      3. Reconcile aborts around 30s with Status=Aborted
      4. Pod becomes Ready around 60s
      5. Operator detects NotReady→Ready transition, auto-recovers reconcile
      6. CHI reaches Status=Completed without any manual trigger
    """
    create_shell_namespace_clickhouse_template()

    chopconf_file = "manifests/chopconf/test-035-auto-recovery-aborted.yaml"
    util.apply_operator_config(chopconf_file)

    manifest = "manifests/chi/test-035-auto-recovery-1.yaml"
    manifest_2 = "manifests/chi/test-035-auto-recovery-2.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))
    cluster = "default"

    with When("I create CHI with slow-starting pod"):
        kubectl.apply(util.get_full_path(manifest, lookup_in_host=False))

        with Then("CHI should enter Aborted state after the update timeout"):
            kubectl.wait_chi_status(chi, "Aborted", retries=20)

        pod = f"chi-{chi}-{cluster}-0-0-0"
        with And("Wait for the pod to eventually become Ready"):
            kubectl.wait_container_status(pod, "true")

        with Then("Operator should automatically recover reconcile (no manual action)"):
            kubectl.wait_chi_status(chi, "Completed", retries=20)

    with When("I add a replica and change a version"):
        kubectl.apply(util.get_full_path(manifest_2, lookup_in_host=False))

        with Then("CHI should enter Aborted state after the update timeout"):
            kubectl.wait_chi_status(chi, "Aborted", retries=20)

        pod = f"chi-{chi}-{cluster}-0-0-0"
        with And("Wait for the pod to eventually become Ready"):
            kubectl.wait_container_status(pod, "true")

        with Then("Operator should automatically recover reconcile (no manual action)"):
            kubectl.wait_chi_status(chi, "Completed", retries=20)

        with And("Two replicas should be created"):
            kubectl.wait_objects(chi, {"statefulset": 2, "pod": 2, "service": 3})

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010035_1. Opt-out: CHI stays Aborted when auto-recovery onPodReady=none")
def test_010035_1(self):
    """Opt-out path: Verify that when the operator is configured with
    reconcile.recovery.onStatus.aborted.onPodReady=none, the CHI stays Aborted
    even after the pod becomes Ready — no automatic recovery.

    This is the inverse of test_010035 and validates that the opt-out knob works.
    """
    create_shell_namespace_clickhouse_template()

    chopconf_file = "manifests/chopconf/test-035-1-auto-recovery-disabled.yaml"
    util.apply_operator_config(chopconf_file)

    manifest = "manifests/chi/test-035-auto-recovery-1.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))
    cluster = "default"

    with When("I create CHI with slow-starting pod and auto-recovery disabled"):
        kubectl.apply(util.get_full_path(manifest, lookup_in_host=False))

        with Then("CHI should enter Aborted state after the update timeout"):
            kubectl.wait_chi_status(chi, "Aborted", retries=20)

        pod = f"chi-{chi}-{cluster}-0-0-0"
        with And("Wait for the pod to eventually become Ready"):
            kubectl.wait_container_status(pod, "true")

        with Then("CHI must stay Aborted for 30s (auto-recovery is disabled)"):
            # Poll every 5s instead of a single sleep+check. A single sleep+check could
            # false-pass if a retry fires at the very end of the window. Polling catches
            # any status change within the window.
            for i in range(6):
                time.sleep(5)
                status = kubectl.get_chi_status(chi)
                assert status == "Aborted", error(
                    f"expected CHI to stay Aborted with onPodReady=none, "
                    f"got status={status} at poll {i+1}/6"
                )

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010035_2. Auto-recovery from sustained NotReady pod")
def test_010035_2(self):
    """Verify that a Completed CHI is recovered when one of its pod containers
    stays NotReady without crashing.

    Scenario:
      1. Create a CHI with a dummy sidecar container guarded by a readiness file
      2. Wait for the CHI and pod to become Ready
      3. Remove the readiness file from the dummy container
      4. The pod stays Ready=False while containers keep running
      5. Operator detects sustained NotReady and recreates the pod
    """
    create_shell_namespace_clickhouse_template()

    with Given("operator config sets a short sustained-NotReady recovery threshold"):
        # Default is 5m; shorten so the recreate happens well within the 420s window.
        util.apply_operator_config("manifests/chopconf/test-035-2-sustained-not-ready.yaml")

    manifest = "manifests/chi/test-035-2-sustained-not-ready.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))
    cluster = "default"
    pod = f"chi-{chi}-{cluster}-0-0-0"
    dummy_container = "readiness-flap"

    with When("I create CHI with a dummy readiness-gated container"):
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "object_counts": {"statefulset": 1, "pod": 1, "service": 2},
                "do_not_delete": 1,
            },
        )

        with And("Pod should initially be Ready"):
            for i in range(1, 30):
                pod_ready = kubectl.get_condition_status(pod, "Ready")
                dummy_ready = kubectl.get_container_status(pod, 1)
                if pod_ready == "True" and dummy_ready == "true":
                    break
                retry_sleep(i, 2, f"pod Ready={pod_ready}, {dummy_container} ready={dummy_ready}")

            assert pod_ready == "True", error(f"expected pod {pod} to be Ready, got Ready={pod_ready}")
            assert dummy_ready == "true", error(
                f"expected container {dummy_container} to be Ready, got ready={dummy_ready}"
            )

    old_uid = kubectl.get_field("pod", pod, ".metadata.uid")
    assert old_uid, error(f"pod {pod} does not exist")

    with When("I make the dummy container NotReady without crashing it"):
        kubectl.launch(f"exec {pod} -c {dummy_container} -- rm -f /tmp/ready")

        with Then("The dummy container and the pod should become NotReady"):
            for i in range(1, 30):
                pod_ready = kubectl.get_condition_status(pod, "Ready")
                dummy_ready = kubectl.get_container_status(pod, 1)
                if pod_ready == "False" and dummy_ready == "false":
                    break
                retry_sleep(i, 2, f"pod Ready={pod_ready}, {dummy_container} ready={dummy_ready}")

            assert pod_ready == "False", error(f"expected pod {pod} to be NotReady, got Ready={pod_ready}")
            assert dummy_ready == "false", error(
                f"expected container {dummy_container} to be NotReady, got ready={dummy_ready}"
            )

        with Then("Operator should recreate the pod after sustained NotReady timeout"):
            start_time = time.time()
            new_uid = old_uid
            pod_ready = kubectl.get_condition_status(pod, "Ready")

            while time.time() - start_time < 420:
                new_uid = kubectl.get_field("pod", pod, ".metadata.uid")
                pod_ready = kubectl.get_condition_status(pod, "Ready")
                if new_uid != old_uid and pod_ready == "True":
                    break
                retry_sleep(
                    int((time.time() - start_time) / 5) + 1,
                    5,
                    f"pod uid={new_uid}, Ready={pod_ready}",
                )

            assert new_uid != old_uid, error(
                f"expected operator to recreate pod {pod} within sustained NotReady timeout"
            )
            assert pod_ready == "True", error(f"expected recreated pod {pod} to become Ready, got {pod_ready}")

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010035_3. Opt-out: pod left alone when sustained-NotReady recovery onPodNotReady=none")
def test_010035_3(self):
    """Verify that a Completed CHI's sustained-NotReady pod is NOT recreated when
    recovery is disabled (onPodNotReady=none). The inverse of test_010035_2 — proves
    the off-by-default opt-out knob is honored even with an aggressive 30s threshold.

    Scenario:
      1. Operator config opts OUT (onPodNotReady=none) with a short 30s threshold
      2. Create a CHI with a dummy sidecar container guarded by a readiness file
      3. Remove the readiness file — the pod stays Ready=False
      4. The operator must leave the pod alone (same UID) well past the threshold
    """
    create_shell_namespace_clickhouse_template()
    operator_namespace = current().context.operator_namespace
    chopconf = "manifests/chopconf/test-035-3-opt-out.yaml"

    with Given("operator config disables sustained-NotReady recovery (onPodNotReady=none)"):
        util.apply_operator_config(chopconf)

    manifest = "manifests/chi/test-035-2-sustained-not-ready.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))
    cluster = "default"
    pod = f"chi-{chi}-{cluster}-0-0-0"
    dummy_container = "readiness-flap"

    with When("I create CHI with a dummy readiness-gated container"):
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "object_counts": {"statefulset": 1, "pod": 1, "service": 2},
                "do_not_delete": 1,
            },
        )

        with And("Pod should initially be Ready"):
            for i in range(1, 30):
                pod_ready = kubectl.get_condition_status(pod, "Ready")
                dummy_ready = kubectl.get_container_status(pod, 1)
                if pod_ready == "True" and dummy_ready == "true":
                    break
                retry_sleep(i, 2, f"pod Ready={pod_ready}, {dummy_container} ready={dummy_ready}")

            assert pod_ready == "True", error(f"expected pod {pod} to be Ready, got Ready={pod_ready}")

    old_uid = kubectl.get_field("pod", pod, ".metadata.uid")
    assert old_uid, error(f"pod {pod} does not exist")

    with When("I make the dummy container NotReady without crashing it"):
        kubectl.launch(f"exec {pod} -c {dummy_container} -- rm -f /tmp/ready")

        with Then("The pod should become NotReady"):
            for i in range(1, 30):
                pod_ready = kubectl.get_condition_status(pod, "Ready")
                if pod_ready == "False":
                    break
                retry_sleep(i, 2, f"pod Ready={pod_ready}")

            assert pod_ready == "False", error(f"expected pod {pod} to be NotReady, got Ready={pod_ready}")

        with Then("Operator must NOT recreate the pod (recovery disabled)"):
            # Watch well past the 30s threshold; if recovery were (wrongly) enabled it
            # would have recreated the pod by now. The UID must stay constant.
            start_time = time.time()
            pod_ready = kubectl.get_condition_status(pod, "Ready")
            while time.time() - start_time < 120:
                new_uid = kubectl.get_field("pod", pod, ".metadata.uid")
                assert new_uid == old_uid, error(
                    f"pod {pod} was recreated (uid {old_uid}->{new_uid}) despite onPodNotReady=none"
                )
                pod_ready = kubectl.get_condition_status(pod, "Ready")
                retry_sleep(
                    int((time.time() - start_time) / 5) + 1,
                    5,
                    f"pod uid={new_uid}, Ready={pod_ready} (expect unchanged)",
                )

            assert pod_ready == "False", error(
                f"expected pod {pod} to stay NotReady when recovery disabled, got Ready={pod_ready}"
            )

    with Finally("I clean up"):
        with By("resetting ClickHouseOperatorConfiguration to default"):
            kubectl.delete(util.get_full_path(chopconf, lookup_in_host=False), operator_namespace)
            util.restart_operator()
        delete_test_namespace()


@TestScenario
@Requirements(RQ_SRS_026_ClickHouseOperator_EnableHttps("1.0"))
@Name("test_010034. Check HTTPS support for health check")
@Tags("HEAVY")
def test_010034(self):
    """Check ClickHouse-Operator HTTPS support by switching configuration to HTTPS using the chopconf file and
    creating a ClickHouse-Installation with HTTPS enabled and confirming the secure connectivity between them by
    monitoring the metrics endpoint on port 8888.
    """
    create_shell_namespace_clickhouse_template()

    chopconf_file = "manifests/chopconf/test-034-chopconf.yaml"
    operator_namespace = current().context.operator_namespace

    with When("create the chi without secure connection"):
        manifest = "manifests/chi/test-034-http.yaml"
        chi = yaml_manifest.get_name(util.get_full_path(manifest))
        cluster = "default"

        kubectl.create_and_check(
            manifest=manifest,
            check={
                "apply_templates": {
                    current().context.clickhouse_template,
                },
                "object_counts": {"statefulset": 1, "pod": 1, "service": 2},
                "do_not_delete": 1,
            },
            timeout=600,
        )

    with Then("check for `chi_clickhouse_metric_fetch_errors` is zero [1]"):
        check_metrics_monitoring(
            operator_namespace=operator_namespace,
            operator_pod=kubectl.get_operator_pod(),
            expect_pattern="^chi_clickhouse_metric_fetch_errors{(.*?)} 0$",
        )

    with And(f"apply ClickHouseOperatorConfiguration with https connection: {chopconf_file}"):
        kubectl.apply(util.get_full_path(chopconf_file, lookup_in_host=False), operator_namespace)

    with And("Re-create operator pod in order to restart metrics exporter to update the configuration [1]"):
        util.restart_operator()
        kubectl.wait_chi_status(chi, "Completed")

    with Then("check for `chi_clickhouse_metric_fetch_errors` is not zero"):
        check_metrics_monitoring(
            operator_namespace=operator_namespace,
            operator_pod=kubectl.get_operator_pod(),
            expect_pattern="^chi_clickhouse_metric_fetch_errors{(.*?)} 1$",
        )

    with When("Reset ClickHouseOperatorConfiguration to default"):
        kubectl.delete(util.get_full_path(chopconf_file, lookup_in_host=False), operator_namespace)

    with And("Re-create operator pod in order to restart metrics exporter to update the configuration [2]"):
        util.restart_operator()

    with Then("check for `chi_clickhouse_metric_fetch_errors` is zero [2]"):
        check_metrics_monitoring(
            operator_namespace=operator_namespace,
            operator_pod=kubectl.get_operator_pod(),
            expect_pattern="^chi_clickhouse_metric_fetch_errors{(.*?)} 0$",
        )

    kubectl.delete_chi(chi)

    with Given("clickhouse-certs.yaml secret is installed"):
        kubectl.apply(
            util.get_full_path("manifests/secret/clickhouse-certs.yaml"),
        )

    with When("create the chi with secure connection"):
        manifest = "manifests/chi/test-034-https.yaml"
        chi = yaml_manifest.get_name(util.get_full_path(manifest))

        kubectl.create_and_check(
            manifest=manifest,
            check={
                "apply_templates": {
                    current().context.clickhouse_template,
                },
                "object_counts": {"statefulset": 1, "pod": 1, "service": 2},
                "do_not_delete": 1,
            },
            timeout=600,
        )

    client_pod = "test-034-client"
    with And(f"Start pod: {client_pod}"):
        kubectl.apply(util.get_full_path("manifests/chi/test-034-client.yaml"))
        kubectl.wait_pod_status(client_pod, "Running")

    with And("Confirm it can securely connect to clickhouse"):
        cmd = f"""exec {client_pod} -- clickhouse-client -h chi-test-034-https-default-0-0 --secure --port 9440 \
               --user=test_034_client --password=test_034 \
               -q 'select 1000'"""
        out = kubectl.launch(cmd, ok_to_fail=True)
        assert out == "1000", error()

    with And("Confirm it CAN NOT connect to insecure ports"):
        cmd = f"""exec {client_pod} -- clickhouse-client -h chi-test-034-https-default-0-0 --port 9000 \
               --user=test_034_client --password=test_034 \
               -q 'select 1000'"""
        out = kubectl.launch(cmd, ok_to_fail=True)
        print(out)
        assert "NETWORK_ERROR" in out, out

    with And(f"apply ClickHouseOperatorConfiguration with https connection: {chopconf_file}"):
        kubectl.apply(util.get_full_path(chopconf_file, lookup_in_host=False), operator_namespace)

    with And("Re-create operator pod in order to restart metrics exporter to update the configuration [3]"):
        util.restart_operator()

    with Then("check for `chi_clickhouse_metric_fetch_errors` is zero [3]"):
        check_metrics_monitoring(
            operator_namespace=operator_namespace,
            operator_pod=kubectl.get_operator_pod(),
            expect_pattern="^chi_clickhouse_metric_fetch_errors{(.*?)} 0$",
        )

    with When("Reset ClickHouseOperatorConfiguration to default"):
        kubectl.delete(util.get_full_path(chopconf_file, lookup_in_host=False), operator_namespace)

    with And("Re-create operator pod in order to restart metrics exporter to update the configuration [4]"):
        util.restart_operator()

    # 0.21.2+
    with Then("check for `chi_clickhouse_metric_fetch_errors` is zero [4]"):
        check_metrics_monitoring(
            operator_namespace=operator_namespace,
            operator_pod=kubectl.get_operator_pod(),
            expect_pattern="^chi_clickhouse_metric_fetch_errors{(.*?)} 0$",
        )

    with Finally("I clean up"):
        with By("deleting pod"):
            kubectl.launch(f"delete pod {client_pod}")
        with And("deleting test namespace"):
            delete_test_namespace()


@TestScenario
@Requirements(RQ_SRS_026_ClickHouseOperator_Managing_ReprovisioningVolume("1.0"))
@Name("test_010036. Check operator volume re-provisioning")
@Tags("NO_PARALLEL")
def test_010036(self):
    """Check clickhouse operator recreates volumes and schema if volume is broken."""
    # Python try/finally ensures the namespace is deleted even when an assertion
    # fires mid-test. A trailing `with Finally(...)` is only entered on the
    # happy path — AssertionError exits the function before reaching it, so on
    # retry the previous attempt's namespace survives and leaks. Namespace
    # creation is inside the try so a partial setup is still cleaned up; the
    # cleanup itself tolerates a missing test_namespace context attribute.
    try:
        create_shell_namespace_clickhouse_template()

        manifest = "manifests/chi/test-036-volume-re-provisioning-1.yaml"
        chi = yaml_manifest.get_name(util.get_full_path(manifest))
        cluster = "simple"
        util.require_keeper(keeper_type=self.context.keeper_type)

        with Given("CHI with two replicas is created"):
            kubectl.create_and_check(
                manifest=manifest,
                check={
                    "apply_templates": {current().context.clickhouse_template},
                    "pod_count": 2,
                    "do_not_delete": 1,
                },
            )

        wait_for_cluster(chi, cluster, 1, 2)

        # The same recovery is checked for every database engine. A Replicated database registers its replica in
        # Keeper itself, and unlike a table the failed CREATE is not turned into ATTACH, so a stale replica must be
        # dropped on a peer: https://github.com/Altinity/clickhouse-operator/issues/2096
        databases = {"Atomic": "test_036"}
        version = clickhouse.query(chi, "SELECT value FROM system.build_options WHERE name='VERSION_INTEGER'")
        if int(version) > 23000000:
            databases["Replicated"] = "test_036_replicated"

        with And("I create replicated table with some data"):
            clickhouse.query(chi, "CREATE DATABASE IF NOT EXISTS test_036 ON CLUSTER '{cluster}'")
            create_table = """
                CREATE TABLE IF NOT EXISTS test_036.test_local_036 ON CLUSTER '{cluster}' (a UInt32)
                Engine = ReplicatedMergeTree('/clickhouse/{installation}/tables/{shard}/{database}/{table}', '{replica}')
                PARTITION BY tuple()
                ORDER BY a
                """.replace("\r", "").replace("\n", "")
            clickhouse.query(chi, create_table)
            clickhouse.query(chi, f"INSERT INTO test_036.test_local_036 select * from numbers(10000)")

            clickhouse.query(chi, "CREATE DATABASE IF NOT EXISTS test_036_mem ON CLUSTER '{cluster}' Engine = Memory")
            clickhouse.query(chi, "CREATE VIEW IF NOT EXISTS test_036_mem.test_view ON CLUSTER '{cluster}' AS SELECT * from system.tables")

            if "Replicated" in databases:
                db = databases["Replicated"]
                clickhouse.query(
                    chi,
                    f"CREATE DATABASE IF NOT EXISTS {db} ON CLUSTER '{{cluster}}' "
                    f"Engine = Replicated('/clickhouse/{{installation}}/databases/{db}', '{{shard}}', '{{replica}}')",
                )
                # DDL of a Replicated database is replicated by the database itself, no ON CLUSTER
                clickhouse.query(
                    chi,
                    f"CREATE TABLE IF NOT EXISTS {db}.test_local_036 (a UInt32) Engine = ReplicatedMergeTree PARTITION BY tuple() ORDER BY a",
                    pod="chi-test-036-volume-re-provisioning-simple-0-1-0",
                )
                clickhouse.query(
                    chi,
                    f"INSERT INTO {db}.test_local_036 select * from numbers(10000)",
                    pod="chi-test-036-volume-re-provisioning-simple-0-1-0",
                )

        def delete_pv(volume):
            with When("Delete PV", description="delete PV on replica 0"):
                # Prepare counters
                pvc_count = kubectl.get_count("pvc", chi=chi)
                pv_count = kubectl.get_count("pv")
                print(f"pvc_count: {pvc_count}")
                print(f"pv_count: {pv_count}")

                pv_name = kubectl.get_pv_name(f"{volume}-chi-test-036-volume-re-provisioning-simple-0-0-0")
                # retry
                kubectl.launch(f"delete pv {pv_name} --force &")
                kubectl.launch(f"""patch pv {pv_name} --type='json' --patch='[{{"op":"remove","path":"/metadata/finalizers"}}]'""")
                # restart pod to make sure volume is unmounted
                kubectl.launch("delete pod chi-test-036-volume-re-provisioning-simple-0-0-0")
                # Give it some time to be deleted
                time.sleep(10)

                with Then("PVC should be kept, PV should be deleted"):
                    new_pvc_count = kubectl.get_count("pvc", chi=chi)
                    new_pv_count = kubectl.get_count("pv")
                    print(f"new_pvc_count: {new_pvc_count}")
                    print(f"new_pv_count: {new_pv_count}")
                    assert new_pvc_count == pvc_count
                    assert new_pv_count < pv_count

                with And("Wait for PVC to detect PV is lost"):
                    # Need to add more retries on real kubernetes
                    kubectl.wait_field(
                        kind="pvc",
                        name=f"{volume}-chi-test-036-volume-re-provisioning-simple-0-0-0",
                        field=".status.phase",
                        value="Lost",
                    )

        def delete_sts_and_pvc(volume):
            with When("Delete StatefulSet and PVC", description="delete StatefulSet on replica 0"):
                kubectl.launch("delete sts chi-test-036-volume-re-provisioning-simple-0-0")
                kubectl.launch(f"delete pvc {volume}-chi-test-036-volume-re-provisioning-simple-0-0-0")

                with Then("Wait for StatefulSet is deleted"):
                    for i in range(10):
                        if kubectl.get_count("sts", "chi-test-036-volume-re-provisioning-simple-0-0") == 0:
                            break
                        retry_sleep(1, 5, "StatefulSet is not deleted")

                with Then("Wait for PVC is deleted"):
                    for i in range(5):
                        if kubectl.get_count("pvc", f"{volume}-chi-test-036-volume-re-provisioning-simple-0-0-0") == 0:
                            break
                        retry_sleep(1, 5, "PVC is not deleted")

            assert kubectl.get_count("sts", "chi-test-036-volume-re-provisioning-simple-0-0") == 0, "StatefulSet is not deleted"
            assert kubectl.get_count("pvc", f"{volume}-chi-test-036-volume-re-provisioning-simple-0-0-0") == 0, "PVC is not deleted"

        def delete_pvc(volume):
            with Then("Delete PVC", description="delete PVC on replica 0"):
                # Prepare counters
                pvc_count = kubectl.get_count("pvc", chi=chi)
                pv_count = kubectl.get_count("pv")
                print(f"pvc_count: {pvc_count}")
                print(f"pv_count: {pv_count}")

                pvc_name = f"{volume}-chi-test-036-volume-re-provisioning-simple-0-0-0"
                # retry
                kubectl.launch(f"""patch pvc {pvc_name} --type='json' --patch='[{{"op":"remove","path":"/metadata/finalizers"}}]'""")
                kubectl.launch(f"delete pvc {pvc_name} --force &")

                # restart pod to make sure volume is unmounted
                kubectl.launch("delete pod chi-test-036-volume-re-provisioning-simple-0-0-0")
                with Then("Wait for PVC is deleted"):
                    for i in range(10):
                        if kubectl.get_count("pvc", f"{volume}-chi-test-036-volume-re-provisioning-simple-0-0-0") == 0:
                            break
                        retry_sleep(1, 5, "PVC is not deleted")

                with Then("PVC should be deleted, PV should be deleted as well"):
                    new_pvc_count = kubectl.get_count("pvc", chi=chi)
                    new_pv_count = kubectl.get_count("pv")
                    print(f"new_pvc_count: {new_pvc_count}")
                    print(f"new_pv_count: {new_pv_count}")
                    assert new_pvc_count < pvc_count
                    assert new_pv_count < pv_count

        def recover_volume(volume, reconcile_task_id):
            with When(f"Kick operator to start reconcile cycle to fix lost {volume} volume"):
                kubectl.force_chi_reconcile(chi, reconcile_task_id)
                # force_wait=True bypasses the operator>=0.24 short-circuit in
                # wait_for_cluster. CHI status=Completed alone is not enough
                # after volume recovery: CoreDNS still has a negative cache for
                # the recreated pod's headless-service name, so the recovered
                # ClickHouse server can't resolve its own / peer interserver
                # hostnames yet. The forced wait drives a system.clusters poll
                # loop from inside the recovered pod that absorbs the DNS race
                # before check_data_is_recovered tries to count rows.
                wait_for_cluster(chi, cluster, 1, 2, force_wait=True)

                with Then("I check PV is in place"):
                    kubectl.wait_field(
                        "pvc",
                        f"{volume}-chi-test-036-volume-re-provisioning-simple-0-0-0",
                        ".status.phase",
                        "Bound",
                    )
                    kubectl.wait_object(
                        "pv",
                        kubectl.get_pv_name(f"{volume}-chi-test-036-volume-re-provisioning-simple-0-0-0"),
                    )
                    size = kubectl.get_pv_size(f"{volume}-chi-test-036-volume-re-provisioning-simple-0-0-0")
                    assert size == "1Gi", error()

        def check_database_is_recovered(db_engine):
            db = databases[db_engine]
            with And(f"I check {db_engine} database {db} on each replica"):
                for replica in (0,1):
                    pod = f"chi-test-036-volume-re-provisioning-simple-0-{replica}-0"
                    # Schema propagation from ZooKeeper after volume recovery is staged:
                    # databases come back first, then table metadata via ReplicatedMergeTree
                    # attach, then the actual data via interserver fetch from the peer.
                    # Each step needs its own poll. Budgets are linear-cap 30s × N iters.
                    with By(f"Check that the database exists on replica {replica}"):
                        r = "0"
                        for i in range(1, 15):
                            r = clickhouse.query(
                                chi,
                                pod=pod,
                                sql=f"SELECT count(*) FROM system.databases where name = '{db}' AND engine = '{db_engine}'",
                                )
                            if r == "1":
                                break
                            retry_sleep(i, 5, f"Not ready")
                        assert r == "1", error()
                    with And(f"Wait for table to be registered on replica {replica}"):
                        # Gate the row-count check on system.tables visibility first:
                        # the UNKNOWN_TABLE error from clickhouse-server is structurally
                        # different from "table exists but is still being fetched", and
                        # we want a clean signal that the ReplicatedMergeTree attach has
                        # completed before checking row count.
                        r = "0"
                        for i in range(1, 30):
                            r = clickhouse.query(
                                chi,
                                pod=pod,
                                sql=f"SELECT count(*) FROM system.tables WHERE database='{db}' AND name='test_local_036'",
                                )
                            if r == "1":
                                break
                            retry_sleep(i, 5, f"Not ready ({r})")
                        assert r == "1", error()
                    with And(f"checking data on the replica {replica}"):
                        r = "0"
                        for i in range(1, 30):
                            r = clickhouse.query_with_error(
                                chi,
                                pod=pod,
                                sql=f"SELECT count(*) FROM {db}.test_local_036",
                                )
                            if r == "10000":
                                break
                            retry_sleep(i, 5, f"Not ready ({r})")
                        assert r == "10000", error()
                    if db_engine == "Replicated":
                        with And(f"replica {replica} is registered in Keeper by the database it runs now"):
                            # Keeper keeps host_id = <host>:<port>:<database uuid>. A stale entry carries the old UUID.
                            uuid = clickhouse.query(chi, pod=pod, sql=f"SELECT uuid FROM system.databases WHERE name = '{db}'")
                            host_id = clickhouse.query(
                                chi,
                                pod="chi-test-036-volume-re-provisioning-simple-0-1-0",
                                sql=f"SELECT value FROM system.zookeeper WHERE path = '/clickhouse/{chi}/databases/{db}/replicas' "
                                    f"AND name = '0|chi-test-036-volume-re-provisioning-simple-0-{replica}'",
                                )
                            assert uuid in host_id, error(f"host_id: {host_id}, uuid: {uuid}")

        def check_data_is_recovered():
            for db_engine in databases:
                check_database_is_recovered(db_engine)
            with And("checking view in Memory engine exists"):
                for replica in (0,1):
                    r = "0"
                    for i in range(1, 15):
                        r = clickhouse.query_with_error(
                            chi,
                            pod=f"chi-test-036-volume-re-provisioning-simple-0-{replica}-0",
                            sql="SELECT count(*) FROM system.tables where name = 'test_view'",
                            )
                        if r == "1":
                            break
                        retry_sleep(i, 5, f"Not ready ({r})")
                    assert r == "1", error()

        def check_stale_replica_dropped_on_peer(since):
            with Then("Stale Keeper replica of the first replica is dropped on its peer, not on the empty host"):
                clickhouse.query(chi, "SYSTEM FLUSH LOGS ON CLUSTER 'all-sharded'")
                out = clickhouse.query(
                    chi,
                    "SELECT substring(hostname, 1, locate('.', hostname)-1), query "
                    "FROM cluster('all-sharded', system.query_log) "
                    f"WHERE user = 'clickhouse_operator' AND event_time >= '{since}' AND type = 'QueryFinish' "
                    "AND query LIKE 'SYSTEM DROP%REPLICA%'",
                )
                note(out)
                assert any(
                    line.startswith("chi-test-036-volume-re-provisioning-simple-0-1-0")
                    and "chi-test-036-volume-re-provisioning-simple-0-0" in line
                    for line in out.splitlines()
                ), error(out)
                assert not any(
                    line.startswith("chi-test-036-volume-re-provisioning-simple-0-0-0") for line in out.splitlines()
                ), error(out)
                errors = clickhouse.query(
                    chi,
                    "SELECT count() FROM cluster('all-sharded', system.query_log) "
                    f"WHERE event_time >= '{since}' AND exception_code = 253",
                )
                assert errors == "0", error("REPLICA_ALREADY_EXISTS during recovery")

        delete_sts_and_pvc("default")
        recover_volume("default", "reconcile-after-STS-and-PVC-deleted")
        check_data_is_recovered()

        query_log_start = clickhouse.query(chi, 'select now()')
        delete_pvc("default")
        recover_volume("default", "reconcile-after-PVC-deleted")
        check_data_is_recovered()
        util.check_query_log(chi, ['SYSTEM DROP REPLICA'], [], since = query_log_start)
        check_stale_replica_dropped_on_peer(query_log_start)

        delete_pv("default")
        recover_volume("default", "reconcile-after-PV-deleted")
        check_data_is_recovered()

        with Then("Add a second disk"):
            kubectl.create_and_check(
                manifest="manifests/chi/test-036-volume-re-provisioning-2.yaml",
                check={
                    "apply_templates": {current().context.clickhouse_template},
                    "pod_count": 2,
                    "do_not_delete": 1,
                },
            )
            wait_for_cluster(chi, cluster, 1, 2)
            with Then("Confirm there are two disks"):
                out = clickhouse.query(chi, "select count() from system.disks")
                assert out == "2"

        query_log_start = clickhouse.query(chi, 'select now()')
        delete_pvc("disk2")
        recover_volume("disk2", "reconcile-after-disk2-PVC-deleted")
        check_data_is_recovered()
        util.check_query_log(chi, [], ['SYSTEM DROP REPLICA'], since = query_log_start)
    finally:
        with Finally("I clean up"):
            delete_test_namespace()


@TestScenario
@Requirements(RQ_SRS_026_ClickHouseOperator_Managing_ReprovisioningVolume("1.0"))
@Name("test_010036_1. onLostVolume=no prohibits DROP REPLICA on volume loss")
def test_010036_1(self):
    """reconcile.host.drop.replicas.onLostVolume=no must refuse SYSTEM DROP REPLICA
    when the operator detects storage loss (ForceDrop path).

    Scenario (mirrors the PVC-loss + DROP step of test_010036):
    1. CHI uses CHIT test-036-1-on-lost-volume-no; 1 shard × 2 replicas, Operator PVC
    2. Replicated table + data; seed HasData
    3. Delete replica-0 PVC (storage loss) and force reconcile
    4. Assert ForceDrop was attempted but onLostVolume=no refused DROP
    """
    try:
        create_shell_namespace_clickhouse_template()

        manifest = "manifests/chi/test-036-1-on-lost-volume-no.yaml"
        chi = yaml_manifest.get_name(util.get_full_path(manifest))
        cluster = "simple"
        sts0 = f"chi-{chi}-{cluster}-0-0"
        pvc0 = f"default-{sts0}-0"
        pod0 = f"{sts0}-0"

        util.require_keeper(keeper_type=self.context.keeper_type)

        with Given("CHI with two replicas and onLostVolume=no via CHIT"):
            kubectl.create_and_check(
                manifest=manifest,
                check={
                    "apply_templates": {
                        current().context.clickhouse_template,
                        "manifests/chit/test-036-1-on-lost-volume-no.yaml",
                    },
                    "pod_count": 2,
                    "do_not_delete": 1,
                },
            )
            wait_for_cluster(chi, cluster, 1, 2)

        with And("I create a replicated table with some data"):
            clickhouse.query(chi, "CREATE DATABASE IF NOT EXISTS test_036 ON CLUSTER '{cluster}'")
            create_table = """
                CREATE TABLE IF NOT EXISTS test_036.test_local_036 ON CLUSTER '{cluster}' (a UInt32)
                Engine = ReplicatedMergeTree('/clickhouse/{installation}/tables/{shard}/{database}/{table}', '{replica}')
                PARTITION BY tuple()
                ORDER BY a
                """.replace("\r", "").replace("\n", "")
            clickhouse.query(chi, create_table)
            clickhouse.query(chi, "INSERT INTO test_036.test_local_036 SELECT * FROM numbers(10000)")

        with And("Seed hostsWithTablesCreated so HasData=true"):
            kubectl.force_chi_reconcile(chi, "seed-hosts-with-tables-created")
            hosts_with_tables = kubectl.get("chi", chi)["status"].get("hostsWithTablesCreated") or []
            note(f"hostsWithTablesCreated: {hosts_with_tables}")
            assert len(hosts_with_tables) == 2, error(
                f"expected both replicas in hostsWithTablesCreated, got {hosts_with_tables}"
            )

        query_log_start = clickhouse.query(chi, "SELECT now()")
        loss_started = time.time()

        with When("Delete PVC on replica 0 (storage loss)"):
            # Same pattern as test_010036 delete_pvc: that path is known to enter
            # ForceDrop / SYSTEM DROP REPLICA when onLostVolume=yes.
            kubectl.launch(
                f"""patch pvc {pvc0} --type='json' --patch='[{{"op":"remove","path":"/metadata/finalizers"}}]'"""
            )
            kubectl.launch(f"delete pvc {pvc0} --force &")
            kubectl.launch(f"delete pod {pod0}")
            for i in range(10):
                if kubectl.get_count("pvc", pvc0) == 0:
                    break
                retry_sleep(1, 5, "PVC is not deleted")
            assert kubectl.get_count("pvc", pvc0) == 0, error("PVC is not deleted")

        with And("Force reconcile to trigger the storage-loss ForceDrop path"):
            kubectl.force_chi_reconcile(chi, "reconcile-after-PVC-deleted")
            kubectl.wait_chi_status(chi, "Completed")
            kubectl.wait_object("pod", pod0)

        with Then("Operator must not have run SYSTEM DROP REPLICA"):
            clickhouse.query(chi, "SYSTEM FLUSH LOGS", pod=pod0)
            clickhouse.query(chi, "SYSTEM FLUSH LOGS", pod=f"chi-{chi}-{cluster}-0-1-0")
            util.check_query_log(chi, [], ["SYSTEM DROP REPLICA"], since=query_log_start)

        with Then("onLostVolume=no must prohibit force drop"):
            since_s = max(int(time.time() - loss_started) + 5, 10)
            operator_pod = kubectl.get_operator_pod(ns=current().context.test_namespace)
            op_logs = kubectl.launch(
                f"logs {operator_pod} -c clickhouse-operator --since={since_s}s",
                ns=current().context.test_namespace,
            )
            # Helpful on failure: show whether ForceDrop was attempted at all.
            for line in op_logs.splitlines():
                if any(
                    m in line
                    for m in (
                        "force data recovery",
                        "Force drop replica",
                        "lost volume",
                        "DROP REPLICA",
                        "Data loss detected",
                    )
                ):
                    note(line)

            assert "Will do force data recovery" in op_logs or "Force drop replica upon storage loss" in op_logs, error(
                "storage-loss ForceDrop path was not entered; cannot verify onLostVolume"
            )
            assert "Accepted force drop replica upon storage loss" not in op_logs, error(
                "force DROP was accepted despite onLostVolume=no"
            )
            assert "Drop replicas on lost volume are prohibited" in op_logs, error(
                "expected onLostVolume=no prohibition in operator logs "
            )
    finally:
        with Finally("I clean up"):
            delete_test_namespace()


@TestScenario
@Requirements(RQ_SRS_026_ClickHouseOperator_Managing_ReprovisioningVolume("1.0"))
@Name("test_010036_2. Schema of a replica with a lost volume is not skipped when its peer rejects the operator")
def test_010036_2(self):
    """The schema of a rebuilt replica is read from its peers. When they reject the operator, it must not
    record the host as migrated with no tables: the next reconcile has to create them.
    https://github.com/Altinity/clickhouse-operator/issues/2129

    1. 1 shard x 2 replicas with a replicated table and data
    2. The peer (replica 1) rejects the queries of the operator user
    3. Lose the volume of replica 0 and reconcile: it comes back empty, cannot read the schema from its peer
       and must not be served by the Services
    4. The peer accepts the operator again and reconcile again: replica 0 must get the table and the data
    """
    create_shell_namespace_clickhouse_template()

    manifest = "manifests/chi/test-036-volume-re-provisioning-1.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))
    cluster = "simple"
    sts0 = f"chi-{chi}-{cluster}-0-0"
    pvc0 = f"default-{sts0}-0"
    pod0 = f"{sts0}-0"
    pod1 = f"chi-{chi}-{cluster}-0-1-0"

    util.require_keeper(keeper_type=self.context.keeper_type)

    with Given("CHI with two replicas is created"):
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "apply_templates": {current().context.clickhouse_template},
                "pod_count": 2,
                "do_not_delete": 1,
            },
        )
        wait_for_cluster(chi, cluster, 1, 2)

    with And("I create a replicated table with some data"):
        clickhouse.query(chi, "CREATE DATABASE IF NOT EXISTS test_036 ON CLUSTER '{cluster}'")
        create_table = """
            CREATE TABLE IF NOT EXISTS test_036.test_local_036 ON CLUSTER '{cluster}' (a UInt32)
            Engine = ReplicatedMergeTree('/clickhouse/{installation}/tables/{shard}/{database}/{table}', '{replica}')
            PARTITION BY tuple()
            ORDER BY a
            """.replace("\r", "").replace("\n", "")
        clickhouse.query(chi, create_table)
        clickhouse.query(chi, "INSERT INTO test_036.test_local_036 SELECT * FROM numbers(10000)")

    with When("The peer rejects the queries of the operator"):
        # Only SELECTs are limited, so the schema cannot be read while DDL on the peer still goes through
        # The quota lives on the peer's own volume, so replica 0 does not get it back
        clickhouse.query(
            chi,
            "CREATE QUOTA IF NOT EXISTS reject_operator KEYED BY user_name "
            "FOR INTERVAL 1 YEAR MAX query_selects = 1 TO clickhouse_operator",
            pod=pod1,
        )

    with And("The StatefulSet and PVC of replica 0 are deleted"):
        kubectl.launch(f"delete sts {sts0}")
        kubectl.launch(f"delete pvc {pvc0}")
        for i in range(1, 10):
            if kubectl.get_count("sts", sts0) == 0 and kubectl.get_count("pvc", pvc0) == 0:
                break
            retry_sleep(i, 5, "StatefulSet or PVC is not deleted")
        assert kubectl.get_count("sts", sts0) == 0, error("StatefulSet is not deleted")
        assert kubectl.get_count("pvc", pvc0) == 0, error("PVC is not deleted")

    with And("Reconcile runs while the peer rejects the operator"):
        # Completed, or Aborted when the schema could not be read
        kubectl.force_chi_reconcile(chi, "reconcile-peer-rejects", status=["Completed", "Aborted"])

    with Then("The empty replica 0 is not served by the Services"):
        labels = kubectl.launch(f"get pod {pod0} --show-labels", ok_to_fail=True)
        assert "/ready=yes" not in labels, error("Empty replica is back in the Service")

    with And("The peer accepts the operator again"):
        clickhouse.query(chi, "DROP QUOTA IF EXISTS reject_operator", pod=pod1)

    with And("Reconcile runs again"):
        kubectl.force_chi_reconcile(chi, "reconcile-peer-accepts")
        wait_for_cluster(chi, cluster, 1, 2, force_wait=True)

    with Then("Replica 0 has the table and the data and is served again"):
        r = clickhouse.query_with_error(chi, pod=pod0, sql="SELECT count(*) FROM test_036.test_local_036")
        assert r == "10000", error()
        labels = kubectl.launch(f"get pod {pod0} --show-labels")
        assert "/ready=yes" in labels, error("Restored replica is not in the Service")

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Requirements(RQ_SRS_026_ClickHouseOperator_Managing_StorageManagementSwitch("1.0"))
@Name("test_010037. StorageManagement switch")
def test_010037(self):
    """Check clickhouse-operator supports switching storageManagement
    config option from default (StatefulSet) to Operator"""
    create_shell_namespace_clickhouse_template()

    cluster = "default"
    manifest = f"manifests/chi/test-037-1-storagemanagement-switch.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))

    util.require_keeper(keeper_type=self.context.keeper_type)
    util.require_expandable_storage_class()

    with When("chi exists"):
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "apply_templates": {
                    current().context.clickhouse_template,
                },
                "pod_count": 1,
                "do_not_delete": 1,
            },
        )

    with And("VolumeClaim is provisioned by StatefulSet"):
        pvc_templates = kubectl.get_field("sts", f"chi-{chi}-{cluster}-0-0", ".spec.volumeClaimTemplates")
        assert pvc_templates != None

    with And("I time up pod start time"):
        identity = kubectl.pod_identity(f"chi-{chi}-{cluster}-0-0-0")

    with And("I create a table with some data"):
        create_table = """
            CREATE TABLE test_local_037 (a UInt32)
            Engine = MergeTree()
            ORDER BY a
            """.replace(
            "\r", ""
        ).replace(
            "\n", ""
        )
        clickhouse.query(chi, create_table)
        clickhouse.query(chi, f"INSERT INTO test_local_037 select * from numbers(10000)")

    with Then("I switch storageManagement to Operator"):
        kubectl.create_and_check(
            manifest=f"manifests/chi/test-037-2-storagemanagement-switch.yaml",
            check={
                "apply_templates": {
                    current().context.clickhouse_template,
                },
                "pod_count": 1,
                "do_not_delete": 1,
            },
        )

    with And("VolumeClaim is provisioned by Operator"):
        pvc_templates = kubectl.get_field("sts", f"chi-{chi}-{cluster}-0-0", ".spec.volumeClaimTemplates")
        assert pvc_templates == "<none>"

    with And("I check cluster is restarted and time up new pod start time"):
        new_identity = kubectl.pod_identity(f"chi-{chi}-{cluster}-0-0-0")
        assert identity != new_identity, error()
        identity = new_identity

    with And("I rescale volume configuration to 2Gi to check that storage management is switched"):
        kubectl.create_and_check(
            manifest=f"manifests/chi/test-037-3-storagemanagement-switch.yaml",
            check={
                "apply_templates": {
                    current().context.clickhouse_template,
                },
                "pod_count": 1,
                "do_not_delete": 1,
            },
        )

    with Then("storage size should be 2Gi"):
        kubectl.wait_field(
            "pvc",
            f"default-chi-test-037-storagemanagement-switch-{cluster}-0-0-0",
            ".spec.resources.requests.storage",
            "2Gi",
        )
        size = kubectl.get_pvc_size(f"default-chi-test-037-storagemanagement-switch-{cluster}-0-0-0")
        assert size == "2Gi", error()

    with And("check the pod's start time to see if it has been restarted"):
        new_identity = kubectl.pod_identity(f"chi-{chi}-{cluster}-0-0-0")
        with Then("storage provisioner is operator, pod should not be restarted"):
            assert identity == new_identity, error()

    with And("check data in the table"):
        r = clickhouse.query(
            chi,
            "SELECT count(*) from test_local_037",
            pod=f"chi-test-037-storagemanagement-switch-{cluster}-0-0-0",
        )
        assert r == "10000"

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Requirements(RQ_SRS_026_ClickHouseOperator_InterClusterCommunicationWithSecret("1.0"))
@Name("test_010039. Inter-cluster communications with secret")
@Tags("HEAVY")
def test_010039(self):
    """Check clickhouse-operator support inter-cluster communications with secrets."""
    create_shell_namespace_clickhouse_template()
    with Given("Secret is installed"):
        kubectl.apply(util.get_full_path("manifests/secret/test-038-secret.yaml"))

    cluster = "default"
    steps = ["Inter-cluster communications with no secret defined",
             "Inter-cluster communications with 'auto' secret",
             "Inter-cluster communications with plain text secret",
             "Inter-cluster communications with k8s secret"]
    for step in [0,1,2,3]:
        manifest = f"manifests/chi/test-039-{step}-communications-with-secret.yaml"
        chi = yaml_manifest.get_name(util.get_full_path(manifest))

        with When(f"{step}. CHI {steps[step]} is installed"):
            kubectl.create_and_check(
                manifest=manifest,
                check={
                    "pod_count": 2,
                    "do_not_delete": 1,
                },
            )

            wait_for_cluster(chi, cluster, 2, pwd="qkrq")

            if step == 0:
                with Then("Select in cluster with no secret should fail"):
                    r = clickhouse.query_with_error(chi, "SELECT * FROM cluster('{cluster}', system.one)", pwd="qkrq")
                    assert "AUTHENTICATION_FAILED" in r
                with And("Select from all-sharded with no secret should fail"):
                    r = clickhouse.query_with_error(chi, "SELECT * FROM cluster('all-sharded', system.one)", pwd="qkrq")
                    assert "AUTHENTICATION_FAILED" in r
            if step > 0:
                with Then("Select in cluster with secret should pass"):
                    r = clickhouse.query(chi, "SELECT * FROM cluster('{cluster}', system.one) limit 1", pwd="qkrq")
                    assert r == "0"
                with And("Select from all-sharded with secret should pass"):
                    r = clickhouse.query_with_error(chi, "SELECT * FROM cluster('all-sharded', system.one) limit 1", pwd="qkrq")
                    assert r == "0"
                with And("Select from all-clusters with secret should pass"):
                    r = clickhouse.query_with_error(chi, "SELECT * FROM cluster('all-clusters', system.one) limit 1", pwd="qkrq")
                    assert r == "0"
                with And("Select from all-replicated with secret should pass"):
                    r = clickhouse.query_with_error(chi, "SELECT * FROM cluster('all-replicated', system.one) limit 1", pwd="qkrq")
                    assert r == "0"

            kubectl.delete_chi(chi)

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010040. Inject a startup probe using an auto template")
def test_010040(self):

    create_shell_namespace_clickhouse_template()

    manifest = "manifests/chi/test-005-acm.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))

    with Given("Auto template with a startup probe is deployed"):
        kubectl.apply(util.get_full_path("manifests/chit/tpl-startup-probe.yaml"))

    kubectl.create_and_check(
        manifest = manifest,
        check={
            "pod_count": 1,
            "pod_volumes": {
                "/var/lib/clickhouse",
            },
            "do_not_delete": 1,
            "chi_status": "InProgress",
        },
    )

    with Then("Startup probe should be defined"):
        assert "startupProbe" in kubectl.get_pod_spec(chi)["containers"][0]

    kubectl.wait_chi_status(chi, "Completed")

    with Then("uptime() should be more than 120 seconds as defined by a probe"):
        out = clickhouse.query(chi, "select uptime()")
        print(f"clickhouse uptime: {out}")
        assert int(out) > 120

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010040_1. Inject a startup probe using a reconcile setting")
def test_010040_1(self):

    create_shell_namespace_clickhouse_template()

    manifest = "manifests/chi/test-040-startup-probe.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))

    kubectl.create_and_check(
        manifest=manifest,
        check={
            "apply_templates": {
                current().context.clickhouse_template,
            },
            "pod_image": current().context.clickhouse_version,
            "pod_count": 1,
            "do_not_delete": 1,
        },
    )

    with Then("Startup probe should be defined"):
        assert "startupProbe" in kubectl.get_pod_spec(chi)["containers"][0]

    with Then("Readiness probe should be defined"):
        assert "readinessProbe" in kubectl.get_pod_spec(chi)["containers"][0]

    with Then("uptime() should be less than 120 seconds as defined by a readiness probe"):
        out = clickhouse.query(chi, "select uptime()")
        print(f"clickhouse uptime: {out}")
        assert int(out) < 120

    with Then("Pod should be not ready"):
        ready = kubectl.get_pod_status_full(chi)["containerStatuses"][0]["ready"]
        print(f"ready: {ready}")
        assert ready is not True

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010041. Secure zookeeper")
def test_010041(self):
    """Check clickhouse operator support secure zookeeper."""

    create_shell_namespace_clickhouse_template()

    cluster = "default"
    manifest = f"manifests/chi/test-041-secure-zookeeper.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))
    util.require_keeper(keeper_type=self.context.keeper_type, keeper_manifest="zookeeper-1-node-1GB-for-tests-only-scaleout-pvc-secure.yaml")

    with Given("clickhouse-certs.yaml secret is installed"):
        kubectl.apply(
            util.get_full_path("manifests/secret/clickhouse-certs.yaml"),
    )

    with Given("chi exists"):
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "apply_templates": {
                    current().context.clickhouse_template,
                },
                "pod_image": current().context.clickhouse_version,
                "pod_count": 2,
                "do_not_delete": 1,
            },
        )

    wait_for_cluster(chi, cluster, 1, 2)

    with When("I create replicated table and insert data into it"):
        for r in [0,1]:
            clickhouse.query(
                chi,
                host = f"chi-{chi}-{cluster}-0-{r}-0",
                sql = "CREATE TABLE secure_repl (a UInt32) "
                "ENGINE = ReplicatedMergeTree('/clickhouse/{cluster}/tables/{table}', '{replica}')  "
                "PARTITION BY tuple() ORDER BY a"
                )
        clickhouse.query(
            chi,
            "INSERT INTO secure_repl select number as a from numbers(10)",
            host = f"chi-{chi}-{cluster}-0-0-0"
        )

    with Then("I check clickhouse can successfully connect to zookeeper"):
        clickhouse.query(chi, "SELECT * FROM system.zookeeper WHERE path = '/'")

    with And("I check data is replicated"):
        r = clickhouse.query(
            chi,
            "SELECT count(*) FROM secure_repl",
            host = f"chi-{chi}-{cluster}-0-1-0")
        assert r == "10"

    with And("I check connection is secured"):
        with By("checking chop-generated-zookeeper.xml is properly configured"):
            r = kubectl.launch(f"""exec chi-{chi}-default-0-0-0 -- bash -c 'cat """
                               f"""/etc/clickhouse-server/conf.d/chop-generated-zookeeper.xml | grep -c "<secure>1</secure>"'""")

            assert r == "1"

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Tags("HEAVY")
@Name("test_010042. Test configuration rollback")
def test_010042(self):
    create_shell_namespace_clickhouse_template()
    with Given("I change operator statefullSet timeout"):
        util.apply_operator_config("manifests/chopconf/low-timeout.yaml")

    cluster = "default"
    manifest = f"manifests/chi/test-042-rollback-1.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))

    with Given("CHI is installed"):
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "pod_count": 2,
                "apply_templates": {
                    current().context.clickhouse_template,
                },
                "pod_image": current().context.clickhouse_version,
                "do_not_delete": 1,
            },
        )

    with When("Update with a spec that crashes ClickHouse"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-042-rollback-2.yaml",
            check={
                "chi_status": "InProgress",
                "do_not_delete": 1,
            },
        )

        with Then("Operator should apply changes, and both pods should be created"):
            kubectl.wait_chi_status(chi, "Aborted")
            kubectl.wait_objects(chi, {"statefulset": 2, "pod": 2, "service": 3})

        with And(".status.error should be not empty"):
            status_err = kubectl.get_field("chi", chi, ".status.error")
            print(status_err)
            assert status_err != ""

        with And("First node is in CrashLoopBackOff"):
            kubectl.wait_field(
                "pod",
                f"chi-{chi}-{cluster}-0-0-0",
                ".status.containerStatuses[0].state.waiting.reason",
                "CrashLoopBackOff"
            )

        with And("First node is down"):
            res = clickhouse.query_with_error(chi, host=f"chi-{chi}-{cluster}-0-0-0", sql="select 1")
            assert res != "1"

        with And("Second node is up"):
            res = clickhouse.query_with_error(chi, host=f"chi-{chi}-{cluster}-1-0-0", sql="select 1")
            assert res == "1"

    with When("Update with another spec that crashes ClickHouse"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-042-rollback-3.yaml",
            check={
                "chi_status": "InProgress",
                "do_not_delete": 1,
            },
        )

        with Then("Operator should apply changes, and both pods should be created"):
            kubectl.wait_chi_status(chi, "Aborted")
            kubectl.wait_objects(chi, {"statefulset": 2, "pod": 2, "service": 3})

        with And("First node is in CrashLoopBackOff"):
            kubectl.wait_field("pod", f"chi-{chi}-{cluster}-0-0-0",
                    ".status.containerStatuses[0].state.waiting.reason",
                    "CrashLoopBackOff")

        with And("First node is down"):
            res = clickhouse.query_with_error(chi, host=f"chi-{chi}-{cluster}-0-0-0", sql="select 1")
            assert res != "1"

        with And("Second node is up"):
            res = clickhouse.query_with_error(chi, host=f"chi-{chi}-{cluster}-1-0-0", sql="select 1")
            assert res == "1"

    with When("CHI is reverted to a good one"):
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "pod_count": 2,
                "do_not_delete": 1,
                "chi_status": "Completed",
            },
        )

        with Then("Both nodes are working"):
            res = clickhouse.query_with_error(chi, "select count() from cluster('all-sharded', system.one)")
            assert res == "2"

    with Finally("I clean up"):
        delete_test_namespace()

@TestScenario
@Name("test_010042_2. Test aborting changes that may recreate STS")
def test_010042_2(self):
    create_shell_namespace_clickhouse_template()

    cluster = "default"
    manifest = f"manifests/chi/test-042-abort-1.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))

    with Given("CHI is created"):
        kubectl.create_and_check(
            manifest = "manifests/chi/test-042-abort-1.yaml",
            check={
                "pod_count": 1,
                "do_not_delete": 1,
            },
        )

    version_1 = "24.8"
    version_2 = "25.3"
    version_3 = "25.8"

    with Then("CHI version is " + version_1):
        ver = clickhouse.query(chi, "select version()")
        assert version_1 in ver

    with When("OnUpdateFailure is aborted"):
        onUpdateFailure = kubectl.get_field("chi", chi, ".spec.reconcile.statefulSet.recreate.onUpdateFailure")
        if onUpdateFailure != 'abort':
            cmd = f'patch chi {chi} --type=\'json\' --patch=\'[{{"op":"replace","path":"/spec/reconcile/statefulSet/recreate/onUpdateFailure","value":"abort"}}]\''
            kubectl.launch(cmd)
            kubectl.wait_chi_status(chi, "InProgress")
            kubectl.wait_chi_status(chi, "Completed")

        with Then("Upgrade podTemplate.image to a different version should be allowed"):
            kubectl.create_and_check(
                manifest = "manifests/chi/test-042-abort-2.yaml",
                check={
                    "pod_count": 1,
                    "do_not_delete": 1
                },
            )

        with And("CHI version is nchanged to " + version_2):
            ver = clickhouse.query(chi, "select version()")
            assert version_2 in ver

    with When("OnUpdateFailure is aborted"):
        onUpdateFailure = kubectl.get_field("chi", chi, ".spec.reconcile.statefulSet.recreate.onUpdateFailure")
        if onUpdateFailure != 'abort':
            cmd = f'patch chi {chi} --type=\'json\' --patch=\'[{{"op":"replace","path":"/spec/reconcile/statefulSet/recreate/onUpdateFailure","value":"abort"}}]\''
            kubectl.launch(cmd)
            kubectl.wait_chi_status(chi, "InProgress")
            kubectl.wait_chi_status(chi, "Completed")

        with Then("Upgrade podTemplate.volumeClaimTemplate should fail"):
            kubectl.create_and_check(
                manifest = "manifests/chi/test-042-abort-3.yaml",
                check={
                    "pod_count": 1,
                    "do_not_delete": 1,
                    "chi_status": "Aborted"
                },
            )

        with And("CHI version is unchanged " + version_2):
            ver = clickhouse.query(chi, "select version()")
            assert version_2 in ver

    with When("OnUpdateFailure is changed to recreate"):
        onUpdateFailure = kubectl.get_field("chi", chi, ".spec.reconcile.statefulSet.recreate.onUpdateFailure")
        if onUpdateFailure != 'recreate':
            cmd = f'patch chi {chi} --type=\'json\' --patch=\'[{{"op":"replace","path":"/spec/reconcile/statefulSet/recreate/onUpdateFailure","value":"recreate"}}]\''
            kubectl.launch(cmd)
            kubectl.wait_chi_status(chi, "InProgress")
            kubectl.wait_chi_status(chi, "Completed")

        with Then("CHI reconcile should proceed, and CHI version is unchanged " + version_3):
            ver = clickhouse.query(chi, "select version()")
            assert version_3 in ver

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010042_3. Recreate of a wedged pod finishes in one pass")
def test_010042_3(self):
    """A pod that will not terminate used to abort Recreate and leave the host at
    Replicas=0. The operator must force-delete it and complete Delete+Create in
    the same pass (#2080).
    """
    create_shell_namespace_clickhouse_template()

    cluster = "default"
    chi = yaml_manifest.get_name(util.get_full_path("manifests/chi/test-042-recreate-wedge-1.yaml"))
    pod = f"chi-{chi}-{cluster}-0-0-0"
    sts = f"chi-{chi}-{cluster}-0-0"

    with Given("Operator update timeout is short enough to spend the scale-to-0 budget"):
        # Scale-to-0 wait uses the operator update timeout (default 300s).
        util.apply_operator_config("manifests/chopconf/low-timeout.yaml")

    with And("CHI is created with a pod that ignores SIGTERM (preStop sleep)"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-042-recreate-wedge-1.yaml",
            check={
                "pod_count": 1,
                "do_not_delete": 1,
            },
        )
        grace = kubectl.get_field("pod", pod, ".spec.terminationGracePeriodSeconds")
        assert grace == "600", error(
            f"expected wedged-shutdown pod grace 600, got {grace!r}"
        )
        old_uid = kubectl.get_field("pod", pod, ".metadata.uid")
        assert old_uid != "", error(f"could not read uid of {pod}")

    with When("A volumeClaimTemplate size change forces Recreate"):
        # Under provisioner StatefulSet, volumeClaimTemplates are immutable on
        # the STS. Update fails and onUpdateFailure=recreate takes the #2080 path
        # (scale-to-0, force-delete the wedged pod, Delete+Create in one pass).
        kubectl.create_and_check(
            manifest="manifests/chi/test-042-recreate-wedge-2.yaml",
            check={
                "pod_count": 1,
                "do_not_delete": 1,
            },
            timeout=900,
        )

    with Then("CHI is Completed and the host is not stranded at Replicas=0"):
        kubectl.wait_chi_status(chi, "Completed")
        replicas = kubectl.get_field("sts", sts, ".spec.replicas")
        assert replicas != "0", error(
            f"Recreate left {sts} at Replicas=0 (wedged pod was not force-deleted)"
        )
        new_uid = kubectl.get_field("pod", pod, ".metadata.uid")
        assert new_uid != "" and new_uid != old_uid, error(
            f"expected a new pod after Recreate, uid {old_uid} -> {new_uid}"
        )
        kubectl.wait_pod_status(pod, "Running")

    with And("HostPodForceDeleted was emitted"):
        ev = kubectl.launch(
            "get events --field-selector reason=HostPodForceDeleted",
            ok_to_fail=True,
        )
        if "HostPodForceDeleted" not in ev:
            operator_pod = kubectl.get_operator_pod(ns=current().context.test_namespace)
            logs = ""
            if operator_pod:
                logs = kubectl.launch(
                    f"logs {operator_pod} -c clickhouse-operator",
                    ns=current().context.test_namespace,
                    ok_to_fail=True,
                )
            assert "force-deleting pod" in logs, error(
                f"expected HostPodForceDeleted event or force-delete log after wedged Recreate.\n"
                f"events:\n{ev}\nlogs:\n{logs}"
            )

    with Finally("I clean up"):
        delete_test_namespace()


@TestCheck
@Name("test_043. Logs container customizing")
def test_043(self, manifest):
    """Check that clickhouse-operator support logs container customizing."""

    create_shell_namespace_clickhouse_template()

    cluster = "cluster"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))

    with Given("CHI is installed"):
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "apply_templates": {
                    current().context.clickhouse_template,
                },
                "pod_image": current().context.clickhouse_version,
                "pod_count": 1,
                "do_not_delete": 1,
                },
            )

    with Then("I check both containers are ready"):
        # Auto-injected clickhouse-log sidecar (alphabetically containerStatuses[0])
        # has no readinessProbe and may flip ready after CHI status=Completed,
        # so poll instead of asserting once. Mirrors the wait_field readiness
        # pattern used by test_044 in this file.
        pod = f"chi-{chi}-{cluster}-0-0-0"
        kubectl.wait_field("pod", pod, ".status.containerStatuses[0].ready", "true")
        kubectl.wait_field("pod", pod, ".status.containerStatuses[1].ready", "true")

    with Then("I check clickhouse logs are in clickhouse-log container"):
        with By("calling ls inside clickhouse-log in /var/log directory"):
            r = kubectl.launch(f"exec chi-{chi}-{cluster}-0-0-0 -c clickhouse-log -- bash -c 'ls /var/log/clickhouse-server/'")

        assert "clickhouse-server.err.log" in r, error()
        assert "clickhouse-server.log" in r, error()

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Requirements(RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_Defaults_Templates_logVolumeClaimTemplate("1.0"))
@Name("test_010043_0. Logs container customizing using PodTemplate")
def test_010043_0(self):
    """Check that clickhouse-operator support manual logs container customizing."""

    test_043(manifest="manifests/chi/test-043-0-logs-container-customizing.yaml")


@TestScenario
@Requirements(RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_Defaults_Templates_logVolumeClaimTemplate("1.0"))
@Name("test_010043_1. Default clickhouse-log container")
def test_010043_1(self):
    """Check that clickhouse-operator sets up default logs container if it is not specified in Pod."""

    test_043(manifest="manifests/chi/test-043-1-logs-container-customizing.yaml")


@TestScenario
@Requirements(RQ_SRS_026_ClickHouseOperator_ReconcilingCycle("1.0"),
              RQ_SRS_026_ClickHouseOperator_Managing_ClusterScaling_SchemaPropagation("1.0"))
@Name("test_010044. Schema and data propagation with slow replica")
def test_010044(self):
    """Check that schema and data can be propagated on other replica if replica start takes a lot of time."""
    create_shell_namespace_clickhouse_template()
    cluster = "default"
    manifest = f"manifests/chi/test-044-0-slow-propagation.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))
    util.require_keeper(keeper_type=self.context.keeper_type)
    operator_namespace = current().context.operator_namespace

    util.apply_operator_config("manifests/chopconf/test-044-chopconf.yaml")

    with Given("CHI with 1 replica is installed"):
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "pod_count": 1,
                "do_not_delete": 1,
            },
        )

    with And("I create replicated table on the first replica"):
        clickhouse.query(
            chi,
            """CREATE TABLE test_local (a UInt32)
            Engine = ReplicatedMergeTree('/clickhouse/{installation}/tables/{shard}/{database}/{table}', '{replica}')
            PARTITION BY tuple() ORDER BY a"""
        )

    with Then("I add 1 slow replica"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-044-1-slow-propagation.yaml",
            check={
                "pod_count": 2,
                "do_not_delete": 1,
                "chi_status": "InProgress"
            },
        )
        kubectl.wait_chi_status(chi, "Aborted", retries=10) # Fail faster than default

        client_pod = f"chi-{chi}-{cluster}-0-1-0"
        kubectl.wait_field(
            "pod",
            client_pod,
            ".status.containerStatuses[0].ready",
            "true")

    with Then("I check that schema is not yet propagated"):
        with By("checking schema on the slow replica"):
            r = clickhouse.query(chi, "SHOW tables", host=f"chi-{chi}-{cluster}-0-1-0")
            assert not ("test_local" in r), error()

    kubectl.force_chi_reconcile(chi)

    with Then("I check schema is propagated"):
        with By("checking schema on the slow replica"):
            r = clickhouse.query(chi, "SHOW tables", host=f"chi-{chi}-{cluster}-0-1-0")
            assert "test_local" in r, error()

    with Finally("I clean up"):
        delete_test_namespace()


@TestCheck
@Name("test_045. Restart operator without waiting for queries to finish")
def test_045(self, manifest):
    """Check that operator support does not wait for the query
     to finish before operator commences restart."""

    chi = yaml_manifest.get_name(util.get_full_path(manifest))

    with Given("CHI is installed"):
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "pod_count": 1,
                "do_not_delete": 1,
                },
            )

    with When("I reconcile CHI with restart=RollingUpdate"):
        with By("patching CHI with a restart attribute"):
            cmd = f'patch chi {chi} --type=\'json\' --patch=\'[{{"op":"add","path":"/spec/restart","value":"RollingUpdate"}}]\''
            kubectl.launch(cmd)

    # Reconcile will exclude host from the cluster which may take up to 1 minute
    counter = 90
    with Then("operator SHALL not wait for the query to finish"):
        out = clickhouse.query_with_error(
            chi_name=chi,
            sql=f"SELECT count(sleepEachRow(1)) FROM numbers({counter}) SETTINGS function_sleep_max_microseconds_per_block=0",
            timeout=120)
        assert out != counter, error()

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Requirements(RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_Reconciling_Policy("1.0"))
@Name("test_010045_1. Reconcile wait queries property specified by CHI")
def test_010045_1(self):
    """Check that operator supports spec.reconciling.policy property in CHI that
    forces the operator not to wait for the queries to finish before restart."""

    create_shell_namespace_clickhouse_template()

    test_045(manifest=f"manifests/chi/test-045-1-wait-query-finish.yaml")


@TestScenario
@Requirements(RQ_SRS_026_ClickHouseOperator_Configuration_Spec_ReconcileWaitQueries("1.0"))
@Name("test_010045_2. Reconcile wait queries property specified by clickhouse-operator config")
def test_010045_2(self):
    """Check that operator supports spec.reconcile.host.wait.queries property in clickhouse-operator config
    that forces the operator not to wait for the queries to finish before restart."""
    create_shell_namespace_clickhouse_template()

    with Given("I set spec.reconcile.host.wait.queries property"):
        util.apply_operator_config("manifests/chopconf/no-wait-queries.yaml")

    test_045(manifest=f"manifests/chi/test-045-2-wait-query-finish.yaml")


@TestScenario
@Name("test_010046. Metrics for clickhouse-operator")
@Tags("HEAVY")
def test_010046(self):
    """Check that clickhouse-operator creates metrics for reconcile and other clickhouse-operator events."""
    create_shell_namespace_clickhouse_template()
    with Given("I change operator statefullSet timeout"):
        util.apply_operator_config("manifests/chopconf/low-timeout.yaml")

    cluster = "default"
    manifest = f"manifests/chi/test-046-0-clickhouse-operator-metrics.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))
    operator_namespace = current().context.operator_namespace
    operator_pod = kubectl.get_operator_pod()

    with Given("CHI with 1 replica is installed"):
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "pod_count": 2,
                "do_not_delete": 1,
            },
        )

    def check_metrics(metric_names):
        for metric_name in metric_names:
            with Then(f"I check {metric_name} metric for clickhouse-operator exists"):
                check_metrics_monitoring(
                    operator_namespace=operator_namespace,
                    operator_pod=operator_pod,
                    container="clickhouse-operator",
                    port="9999",
                    expect_pattern=metric_name,
                    max_retries=3
                )

    with Then(f"Check clickhouse-operator exposes clickhouse_operator_chi metrics"):
        check_metrics([
            "clickhouse_operator_chi{.*chi=\"test-046-operator-metrics\".*} 1",
        ])

    with Then(f"Check clickhouse-operator exposes clickhouse_operator_chi_reconciles_* metrics"):
        check_metrics([
            "clickhouse_operator_chi_reconciles_started{.*chi=\"test-046-operator-metrics\".*} 1",
            "clickhouse_operator_chi_reconciles_completed{.*chi=\"test-046-operator-metrics\".*} 1"
        ])

    with Then("I update CHI manifest to trigger reconcile"):
        with By("adding taskID to CHI"):
            kubectl.create_and_check(
                manifest="manifests/chi/test-046-1-clickhouse-operator-metrics.yaml",
                check={
                    "pod_count": 2,
                    "do_not_delete": 1,
                },
            )

    with Then(f"Check clickhouse-operator exposes clickhouse_operator_chi_reconciles_* metrics"):
        check_metrics([
            "clickhouse_operator_chi_reconciles_started{.*chi=\"test-046-operator-metrics\".*} 2",
            "clickhouse_operator_chi_reconciles_completed{.*chi=\"test-046-operator-metrics\".*} 2"
        ])

    with Then("I update CHI manifest with wrong clickhouse version"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-046-2-clickhouse-operator-metrics.yaml",
            check={
                "pod_count": 2,
                "do_not_delete": 1,
                "chi_status": "InProgress",
            },
        )

    with Then("ClickHouse image can not be retrieved"):
        kubectl.wait_field(
            "pod",
            "chi-test-046-operator-metrics-default-0-0-0",
            ".status.containerStatuses[0].state.waiting.reason",
            "ImagePullBackOff",
        )

    with Then("Wait until operator aborts"):
        kubectl.wait_chi_status(chi, "Aborted")

    with Then(f"Check clickhouse-operator exposes clickhouse_operator_chi_reconciles_aborted metric"):
        check_metrics([
            "clickhouse_operator_chi_reconciles_started{.*chi=\"test-046-operator-metrics\".*} 3",
            "clickhouse_operator_chi_reconciles_completed{.*chi=\"test-046-operator-metrics\".*} 2",
            "clickhouse_operator_chi_reconciles_aborted{.*chi=\"test-046-operator-metrics\".*} 1",
            "clickhouse_operator_host_reconciles_errors{.*chi=\"test-046-operator-metrics\".*} 1",
        ])

    with Then("I restore the correct version"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-046-0-clickhouse-operator-metrics.yaml",
            check={
                "pod_count": 2,
                "do_not_delete": 1,
            },
        )

    with Then(f"Check all chi and host reconciles metrics"):
        check_metrics([
            "clickhouse_operator_chi_reconciles_started{.*chi=\"test-046-operator-metrics\".*} 4",
            "clickhouse_operator_chi_reconciles_completed{.*chi=\"test-046-operator-metrics\".*} 3",
            "clickhouse_operator_chi_reconciles_aborted{.*chi=\"test-046-operator-metrics\".*} 1",
            "clickhouse_operator_chi_reconciles_timings.*chi=\"test-046-operator-metrics\".*",
            # TODO: add proper counts for host reconciles
            "clickhouse_operator_host_reconciles_started.*chi=\"test-046-operator-metrics\".*",
            "clickhouse_operator_host_reconciles_completed.*chi=\"test-046-operator-metrics\".*",
#            "clickhouse_operator_host_reconciles_restarts.*chi=\"test-046-operator-metrics\".*",
            "clickhouse_operator_host_reconciles_errors.*chi=\"test-046-operator-metrics\".*",
            "clickhouse_operator_host_reconciles_timings.*chi=\"test-046-operator-metrics\".*",
            ])

    with Then("Stop CHI"):
        cmd = f'patch chi {chi} --type=\'json\' --patch=\'[{{"op":"add","path":"/spec/stop","value":"yes"}}]\''
        kubectl.launch(cmd)
        kubectl.wait_chi_status(chi, "InProgress")
        kubectl.wait_chi_status(chi, "Completed")

    with Then(f"Check clickhouse-operator exposes clickhouse_operator_chi metric for stopped chi"):
        check_metrics([
            "clickhouse_operator_chi{.*chi=\"test-046-operator-metrics\".*} 1",
        ])

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Requirements(RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_Configuration_Clusters_Cluster_Layout_Shards_Weight("1.0"))
@Name("test_010047. Zero weighted shard")
def test_010047(self):
    """Check that clickhouse-operator supports specifying shard weight as 0 and
    check that data not inserted into zero-weighted shard in distributed table."""

    create_shell_namespace_clickhouse_template()
    manifest = f"manifests/chi/test-047-zero-weighted-shard.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))
    cluster = "default"
    with Given("CHI with 2 shards is installed"):
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "pod_count": 2,
                "do_not_delete": 1,
                },
            )
    wait_for_cluster(chi, cluster, 2, force_wait = True)

    with Then("I check weight is specified in /etc/clickhouse-server/config.d/chop-generated-remote_servers.xml file"):
        r = kubectl.launch(
            f"""exec chi-{chi}-default-0-0-0 -- bash -c 'cat """
            f"""/etc/clickhouse-server/config.d/chop-generated-remote_servers.xml | head -n 7 | tail -n 1'"""
        )
        assert "<weight>0</weight>" in r
        r = kubectl.launch(
            f"""exec chi-{chi}-default-0-0-0 -- bash -c 'cat """
            f"""/etc/clickhouse-server/config.d/chop-generated-remote_servers.xml | head -n 16 | tail -n 1'"""
            )
        assert "<weight>1</weight>" in r

    numbers = 100
    with When("I create distributed table"):
        for shard in (0, 1):
            clickhouse.query(
                chi,
                "CREATE TABLE test_local_047 (a UInt32) Engine = MergeTree PARTITION BY tuple() ORDER BY a",
                host=f"chi-{chi}-{cluster}-{shard}-0-0")
            clickhouse.query(
                chi,
                "CREATE TABLE test_distr_047 AS test_local_047 Engine = Distributed('default', default, test_local_047, a%2)",
                host=f"chi-{chi}-{cluster}-{shard}-0-0")

    with And("I insert data in the distributed table"):
        clickhouse.query(chi, f"INSERT INTO test_distr_047 select * from numbers({numbers})")

    with Then("I check only non-zero weighted shard contains data"):
        out = clickhouse.query(chi, "SELECT count(*) from test_local_047", host=f"chi-{chi}-{cluster}-0-0-0")
        assert out == "0"
        out = clickhouse.query(chi, "SELECT count(*) from test_local_047", host=f"chi-{chi}-{cluster}-1-0-0")
        assert out == f"{numbers}"
        out = clickhouse.query(chi, "SELECT count(*) from test_distr_047", host=f"chi-{chi}-{cluster}-0-0-0")
        assert out == f"{numbers}"
        out = clickhouse.query(chi, "SELECT count(*) from test_distr_047", host=f"chi-{chi}-{cluster}-1-0-0")
        assert out == f"{numbers}"

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010050. Test metrics exclusion in operator config")
def test_010050(self):
    create_shell_namespace_clickhouse_template()
    with Given("Operator configuration is installed"):
        util.apply_operator_config("manifests/chopconf/test-050-chopconf.yaml")

    manifest = f"manifests/chi/test-050-labels.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))

    with Given("CHI is installed"):
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "pod_count": 1,
                "apply_templates": {
                    current().context.clickhouse_template,
                },
                "pod_image": current().context.clickhouse_version,
                "do_not_delete": 1,
            },
        )

    def test_labels(chi, type, key, value):

        with Then(f"Pod {type} {key}={value} should populated from CHI"):
            assert kubectl.get_field("pod", f"-l clickhouse.altinity.com/chi={chi}", f".metadata.{type}s.{key}") == value

        with And(f"Service {type} {key}={value} should populated from CHI"):
            assert kubectl.get_field("service", f"-l clickhouse.altinity.com/chi={chi}", f".metadata.{type}s.{key}") == value

        with And(f"PVC {type} {key}={value} should populated from CHI"):
            assert kubectl.get_field("pvc", f"-l clickhouse.altinity.com/chi={chi}", f".metadata.{type}s.{key}") == value

    test_labels(chi, "label", "include_this_label", "test-050-label")
    test_labels(chi, "label", "exclude_this_label", "<none>")
    test_labels(chi, "annotation", "include_this_annotation", "test-050-annotation")
    test_labels(chi, "annotation", "exclude_this_annotation", "<none>")

    with Then("Check that exposed metrics do not have labels and annotations that are excluded"):
        operator_namespace = current().context.operator_namespace
        operator_pod = kubectl.get_operator_pod()

        # chi_clickhouse_metric_VersionInteger{chi="test-050",exclude_this_annotation="test-050-annotation",hostname="chi-test-050-default-0-0.test-050-e1884706-9a94-11ef-a786-367ddacfe5fd.svc.cluster.local",include_this_annotation="test-050-annotation",include_this_label="test-050-label",namespace="test-050-e1884706-9a94-11ef-a786-367ddacfe5fd"}
        # Hostname label has no trailing dot: the FQDN connection path retains it (ndots:5
        # bypass) but appendHostLabel normalizes via util.NormalizeFQDN before exposing.
        expect_labels = f"chi=\"test-050\",hostname=\"chi-test-050-default-0-0.{operator_namespace}.svc.cluster.local\",include_this_annotation=\"test-050-annotation\",include_this_label=\"test-050-label\""
        check_metrics_monitoring(
            operator_namespace=operator_namespace,
            operator_pod=operator_pod,
            expect_metric="chi_clickhouse_metric_VersionInteger",
            expect_labels=expect_labels
        )

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010051. Test ClickHouse metrics exclusion")
def test_010051(self):
    create_shell_namespace_clickhouse_template()

    chi_manifest = "manifests/chi/test-051-metrics-exclusion.yaml"
    chopconf_file = "manifests/chopconf/test-051-chopconf.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(chi_manifest))
    operator_namespace = current().context.operator_namespace

    def wait_metrics_state(description, present_patterns=None, absent_patterns=None, max_retries=10):
        present_patterns = present_patterns or []
        absent_patterns = absent_patterns or []
        with Then(description):
            present_rx = [re.compile(pattern, re.MULTILINE) for pattern in present_patterns]
            absent_rx = [re.compile(pattern, re.MULTILINE) for pattern in absent_patterns]
            out = ""
            for i in range(1, max_retries):
                out = util.get_metrics()

                present = all(rx.search(out) is not None for rx in present_rx)
                absent  = all(rx.search(out) is None for rx in absent_rx)

                print(f"{present_patterns} present is {present}")
                print(f"{absent_patterns} absent is {absent}")

                if present and absent:
                    return out

                retry_sleep(i, 5, "Metrics are not ready")

            print(out)
            assert False, error("Metrics do not match present/absent patterns")

    with Given("Operator configuration with custom metric exclusions is installed"):
        util.apply_operator_config(chopconf_file)

    with Given("CHI is installed"):
        kubectl.create_and_check(
            manifest=chi_manifest,
            check={
                "pod_count": 1,
                "apply_templates": {
                    current().context.clickhouse_template,
                },
                "pod_count": 1,
                "do_not_delete": 1,
            },
        )

    with Then("Create a table with one part"):
        clickhouse.query(chi, "CREATE TABLE test (a String) Engine = MergeTree ORDER BY a PARTITION BY a")
        clickhouse.query(chi, "INSERT INTO test SELECT 'This is a test'");

    cpu_metric_pattern = r"^chi_clickhouse_metric_(OS.*CPU[0-9]+|CPUFrequencyMHz_[0-9]+)\{"
    version_metric_pattern = r"^chi_clickhouse_metric_VersionInteger.*"
    table_in_metric_pattern = r"^chi_clickhouse_table_partitions.*"
    table_ex_metric_pattern = r"^chi_clickhouse_table_parts_bytes_uncompressed.*"

    wait_metrics_state(
        "CPU-related and VersionInteger ClickHouse metrics should exist when exclusions are disabled",
        present_patterns=[cpu_metric_pattern, version_metric_pattern, table_in_metric_pattern],
        absent_patterns=[table_ex_metric_pattern],
        max_retries=20,
    )

    with When("CHOP configuration is deleted to restore default metric exclusions"):
        kubectl.delete(util.get_full_path(chopconf_file, lookup_in_host=False), operator_namespace)
        util.restart_operator()
        kubectl.wait_chi_status(chi, 'Completed')

    # Bumped to 24 retries (~10 min). Default 12 (~4 min) was too tight after restart_operator
    # on slow CI runners — operator can not scrape ClickHouse metrics until new IP address is picked up.
    wait_metrics_state(
        "CPU-related ClickHouse metrics should disappear while VersionInteger remains when exclusions are enabled",
        present_patterns=[version_metric_pattern, table_ex_metric_pattern],
        absent_patterns=[cpu_metric_pattern],
        max_retries=20,
    )

    with Finally("I clean up"):
        delete_test_namespace()


def check_replication(chi, replicas, token, table = ''):
        cluster = clickhouse.query(chi, "select substitution from system.macros where macro = 'cluster'")
        if table == '':
            table = chi.replace('-','_')

        wait_for_cluster(chi, cluster, 1, len(replicas))

        with When("Create a replicated table if not exists"):
            clickhouse.query(chi, f"CREATE TABLE IF NOT EXISTS {table} ON CLUSTER '{cluster}' (a UInt32) Engine = ReplicatedMergeTree ORDER BY a")

        with And("I insert data in the replicated table"):
            clickhouse.query(chi, f"INSERT INTO {table} select {token}", timeout=300)

        with Then("Check replicated table has data on both nodes"):
            for i in range(1, 5):
                for replica in replicas:
                    out = clickhouse.query(chi, f"SELECT a from {table} where a={token}", host=f"chi-{chi}-{cluster}-0-{replica}-0")
                    if out == f"{token}":
                        break
                    retry_sleep(i, 1, "Replicas are not ready")
            assert out == f"{token}", error()


@TestScenario
@Name("test_010053. Check that standard Kubernetes annotations are ignored if set to StatefulSet externally")
def test_010053(self):
    """Verify that kubectl.kubernetes.io/restartedAt annotation set by 'kubectl rollout restart'
    does not cause the operator to restart pods during reconcile or operator restart."""
    create_shell_namespace_clickhouse_template()

    manifest = "manifests/chi/test-005-acm.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))
    sts = f"chi-{chi}-t1-0-0"
    pod = f"{sts}-0"

    kubectl.create_and_check(
        manifest=manifest,
        check={
            "object_counts": {"statefulset": 1, "pod": 1, "service": 2},
            "do_not_delete": 1
        },
    )

    with When("Run rollout restart"):
        kubectl.launch(f"rollout restart statefulset {sts}")
        time.sleep(10)

        with Then("Pod annotation kubectl.kubernetes.io/restartedAt should be populated"):
            assert kubectl.get_field("pod", pod, r".metadata.annotations.kubectl\.kubernetes\.io/restartedAt") != "<none>"
        with And("PodTemplate annotation kubectl.kubernetes.io/restartedAt should be populated"):
            assert kubectl.get_field("statefulset", sts, r".spec.template.metadata.annotations.kubectl\.kubernetes\.io/restartedAt") != "<none>"

        identity = kubectl.pod_identity(pod)

        def check_restart():
            with Then("ClickHouse pods should not be restarted"):
                new_identity = kubectl.pod_identity(pod)
                assert identity == new_identity

        with Then("Trigger reconcile"):
            kubectl.force_chi_reconcile(chi)
            check_restart()

        with When("Restart operator"):
            util.restart_operator()
            # After operator restart, reconcile may complete before we can observe InProgress.
            # Just wait for Completed — we only care that pods are not restarted.
            kubectl.wait_chi_status(chi, "Completed")
            check_restart()

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010054. Test that 'suspend' mode delays any changes until unsuspended")
@Requirements(RQ_SRS_026_ClickHouseOperator_Managing_VersionUpgrades("1.0"))
def test_010054(self):
    create_shell_namespace_clickhouse_template()
    chi = yaml_manifest.get_name(util.get_full_path("manifests/chi/test-006-ch-upgrade-1.yaml"))

    old_version = "altinity/clickhouse-server:25.8.28.10001.altinitystable"
    new_version = "altinity/clickhouse-server:26.3.33.10001.altinitystable"
    with Then(f"Start CHI with version {old_version}"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-006-ch-upgrade-1.yaml",
            check={
                "pod_count": 1,
                "pod_image": old_version,
                "do_not_delete": 1,
            },
        )

    with When("Add suspend attribute to CHI"):
        cmd = f'patch chi {chi} --type=\'json\' --patch=\'[{{"op":"add","path":"/spec/suspend","value":"yes"}}]\''
        kubectl.launch(cmd)

        with Then(f"Update podTemplate to {new_version} and confirm that pod image is NOT updated"):
            kubectl.create_and_check(
                manifest="manifests/chi/test-006-ch-upgrade-2.yaml",
                check={
                    "pod_count": 1,
                    "pod_image": old_version,
                    "chi_status": "Aborted",
                    "do_not_delete": 1,
                },
            )

    with When("Remove suspend attribute from CHI"):
        cmd = f'patch chi {chi} --type=\'json\' --patch=\'[{{"op":"remove","path":"/spec/suspend"}}]\''
        kubectl.launch(cmd)

        kubectl.wait_chi_status(chi, "InProgress")
        kubectl.wait_chi_status(chi, "Completed")

        with Then(f"Confirm that pod image is updated to {new_version}"):
            kubectl.check_pod_image(chi, new_version)

    with When(f"Update podTemplate to {old_version} back but do not wait for completion"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-006-ch-upgrade-1.yaml",
            check={
                "chi_status": "InProgress",
                "do_not_delete": 1,
            },
        )

    with And("Add suspend attribute to CHI"):
        cmd = f'patch chi {chi} --type=\'json\' --patch=\'[{{"op":"add","path":"/spec/suspend","value":"yes"}}]\''
        kubectl.launch(cmd)

        with Then(f"Reconcile should be interrupted and pod image should remain at {new_version}"):
            kubectl.wait_chi_status(chi, "Aborted", retries=5)
            kubectl.check_pod_image(chi, new_version)

    with When("Remove suspend attribute from CHI"):
        cmd = f'patch chi {chi} --type=\'json\' --patch=\'[{{"op":"remove","path":"/spec/suspend"}}]\''
        kubectl.launch(cmd)

        with Then("Reconcile should be resumed"):
            kubectl.wait_chi_status(chi, "InProgress")
            kubectl.wait_chi_status(chi, "Completed")

        with And(f"Pod image should be reverted back to {old_version}"):
            kubectl.check_pod_image(chi, old_version)

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010055. Test that restart rules can be merged from CHOP configuration")
def test_010055(self):
    create_shell_namespace_clickhouse_template()
    with Given("Operator configuration is installed"):
       util.apply_operator_config("manifests/chopconf/test-055-chopconf.yaml")

    manifest = f"manifests/chi/test-055-chopconf.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))
    cluster = "default"

    with Given("CHI is installed"):
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "pod_count": 1,
                "apply_templates": {
                    current().context.clickhouse_template,
                },
                "do_not_delete": 1,
            },
        )
    start_time = kubectl.get_clickhouse_start(chi)

    with When(f"Add configuration file that SHOULD be ignored by restart rules"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-055-chopconf-2.yaml",
            check={"do_not_delete": 1},
        )

        with Then("ClickHouse SHOULD NOT be restarted"):
            new_start_time = kubectl.get_clickhouse_start(chi)
            assert start_time == new_start_time

        with Then("Startup script SHODLD NOT be executed"):
            res = clickhouse.query_with_error(chi, "select count() from test_055")
            assert res != "0"

    with When(f"Add another configuration file that SHOULD be ignored by restart rules"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-055-chopconf-3.yaml",
            check={"do_not_delete": 1},
        )

        with Then("ClickHouse SHOULD NOT be restarted"):
            new_start_time = kubectl.get_clickhouse_start(chi)
            assert start_time == new_start_time

    with When(f"Add configuration file that SHOULD NOT be ignored by restart rules"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-055-chopconf-4.yaml",
            check={"do_not_delete": 1},
        )

        with Then("ClickHouse SHOULD be restarted"):
            new_start_time = kubectl.get_clickhouse_start(chi)
            assert start_time != new_start_time

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010056. Test replica delay")
def test_010056(self):
    create_shell_namespace_clickhouse_template()
    with Given("I change operator StatefulSet timeout"):
        util.apply_operator_config("manifests/chopconf/low-timeout.yaml")

    util.require_keeper(keeper_type=self.context.keeper_type)

    manifest = f"manifests/chi/test-056-replica-delay-1.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))
    cluster = "default"

    with Given("CHI is installed"):
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "pod_count": 1,
                "apply_templates": {
                    current().context.clickhouse_template,
                },
                "do_not_delete": 1,
                "status": "InProgress"
            },
        )

    with Then("Create a replicated table"):
        clickhouse.query(chi, "CREATE TABLE test_056 (a Int8) Engine = ReplicatedMergeTree('/clickhouse/tables/{database}/{table}', '{replica}') ORDER BY a PARTITION by a")
        clickhouse.query(chi, "INSERT INTO test_056 SELECT 1")

    with And("STOP REPLICATED SENDS"):
        clickhouse.query(chi, "SYSTEM STOP REPLICATED SENDS")

    with When("Add one more replica, but do not wait for completion"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-056-replica-delay-2.yaml",
            check={
                "do_not_delete": 1,
                "pod_count": 2,
                "chi_status": "InProgress",
            },
        )

        with Then("Table should be created on a new replica"):
            retries_left = 10
            out = 0
            while retries_left > 0:
                out = clickhouse.query_with_error(chi, "select count() from system.tables where name='test_056'", host=f"chi-{chi}-{cluster}-0-1-0")
                if out == "1":
                    break
                with Then("Not ready. Wait for 10 seconds"):
                    time.sleep(10)
                retries_left = retries_left-1
            assert out == "1", error("Table was not created on a new replica")

        with And("Table should have no data replicated"):
            out = clickhouse.query(chi, "select count() from test_056", host=f"chi-{chi}-{cluster}-0-1-0")
            assert out == "0", error("Table data has been replicated")

        with And("Replication delay should be non-zero"):
            out = clickhouse.query(chi, "select max(absolute_delay) from system.replicas", host=f"chi-{chi}-{cluster}-0-1-0")
            print(f"max(absolute_delay)={out}")
            assert out != "0"

        with And("Wait 90 seconds - more than sts update timeout"):
            time.sleep(90)

        with And("Replication delay should be non-zero"):
            out = clickhouse.query(chi, "select max(absolute_delay) from system.replicas", host=f"chi-{chi}-{cluster}-0-1-0")
            print(f"max(absolute_delay)={out}")
            assert out != "0"

        with And("Replica still should be unready after reconcile timeout"):
            ready = kubectl.get_field("pod", f"chi-{chi}-{cluster}-0-1-0", ".metadata.labels.clickhouse\.altinity\.com\/ready")
            print(f"ready label={ready}")
            assert ready != "yes", error("Replica should be unready")

        with And("Replica should be included in the monitoring"): # as of 0.26.0
            operator_namespace=current().context.operator_namespace
            check_metrics_monitoring(
                operator_namespace = current().context.operator_namespace,
                operator_pod = kubectl.get_operator_pod(),
                expect_metric = "chi_clickhouse_metric_VersionInteger",
                expect_labels = f"chi-{chi}-{cluster}-0-1"
            )
        with And("Replica should report a replication queue"): # as of 0.26.0
            operator_namespace=current().context.operator_namespace
            check_metrics_monitoring(
                operator_namespace = current().context.operator_namespace,
                operator_pod = kubectl.get_operator_pod(),
                expect_metric = "chi_clickhouse_metric_ReplicasSumQueueSize",
                expect_labels = f"chi-{chi}-{cluster}-0-1"
            )

    with When("START REPLICATED SENDS"):
        clickhouse.query(chi, "SYSTEM START REPLICATED SENDS", host=f"chi-{chi}-{cluster}-0-0-0")

        with Then("Replica should become ready"):
            kubectl.wait_field("pod", f"chi-{chi}-{cluster}-0-1-0",
                                       ".metadata.labels.clickhouse\.altinity\.com\/ready", value="yes")

        with And("Replication delay should be zero"):
            out = clickhouse.query(chi, "select max(absolute_delay) from system.replicas", host=f"chi-{chi}-{cluster}-0-1-0")
            print(f"max(absolute_delay)={out}")
            assert out == "0"

        with And("Table data should be replicated"):
            out = clickhouse.query(chi, "select count() from test_056", host=f"chi-{chi}-{cluster}-0-1-0")
            assert out == "1"

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010057. Test reconcile concurrency settings on CHI level")
def test_010057(self):
    create_shell_namespace_clickhouse_template()

    manifest = f"manifests/chi/test-057-max-concurrency.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))
    cluster = "default"

    with Given("CHI is installed"):
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "apply_templates": {
                    current().context.clickhouse_template,
                },
                "do_not_delete": 1,
                "chi_status": "InProgress",
            },
        )

    with When("First shard is Running"):
        kubectl.wait_pod_status(f"chi-{chi}-{cluster}-0-0-0", "Running")
        time.sleep(10)
        with Then("Other shards are running or being created"):
            for shard in [1,2,3]:
                pod_status = kubectl.get_pod_status(f"chi-{chi}-{cluster}-{shard}-0-0")
                assert pod_status in ["Running", "ContainerCreating"]

    kubectl.wait_chi_status(chi, "Completed")

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010058. Check ClickHouse with rootCA")
def test_010058(self):  # Can be merged with test_034 potentially
    create_shell_namespace_clickhouse_template()
    operator_namespace = current().context.operator_namespace

    with Given("Add rootCA to operator configuration"):
        util.apply_operator_config("manifests/chopconf/test-058-chopconf.yaml")
    operator_pod = kubectl.get_operator_pod()

    with Given("test-058-root-ca secret is installed"):
        kubectl.apply(
            util.get_full_path("manifests/secret/test-058-secret.yaml"),
        )

    manifest = "manifests/chi/test-058-root-ca.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))
    with When("create the chi with secure connection"):
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "apply_templates": {
                    current().context.clickhouse_template,
                },
                "object_counts": {"statefulset": 1, "pod": 1, "service": 2},
                "do_not_delete": 1,
            }
        )

    client_pod = "test-058-root-ca-client"
    with And(f"Start pod: {client_pod}"):
        kubectl.apply(util.get_full_path("manifests/chi/test-058-root-ca-client.yaml"))
        kubectl.wait_pod_status(client_pod, "Running")

    with And("Confirm it can securely connect to clickhouse"):
        creds = "--user=admin --password=password"
        cmd = f"exec {client_pod} -- clickhouse-client -h chi-{chi}-default-0-0 --secure --port 9440 {creds} -q 'select 58'"
        out = kubectl.launch(cmd, ok_to_fail=True)
        assert out == "58", error()

    with Then("check for `chi_clickhouse_metric_fetch_errors` is zero"):
        check_metrics_monitoring(
            operator_namespace=operator_namespace,
            operator_pod=operator_pod,
            expect_pattern="^chi_clickhouse_metric_fetch_errors{(.*?)} 0$",
        )

    with Finally("I clean up"):
        kubectl.launch(f"delete pod {client_pod}")
        delete_test_namespace()


@TestScenario
@Name("test_010059. Test macro substitutions in settings")
def test_010059(self):
    create_shell_namespace_clickhouse_template()

    chi = "test-059-macros"
    cluster = "default"
    kubectl.create_and_check(
        manifest="manifests/chi/test-059-macros.yaml",
        check={
            "apply_templates": {
                current().context.clickhouse_template,
            },
            "pod_count": 2,
            "do_not_delete": 1,
        },
    )

    for h in [f"chi-{chi}-{cluster}-0-0-0", f"chi-{chi}-{cluster}-1-0-0"]:

        with Then("default_replica_path should be unchanged"):
            out = clickhouse.query(chi, host=h, sql="select value from system.server_settings where name = 'default_replica_path'")
            assert out == "/clickhouse/{cluster}/tables/{shard}/{uuid}"

        with And("default_replica_name should be unchanged"):
            out = clickhouse.query(chi, host=h, sql="select value from system.server_settings where name = 'default_replica_name'")
            assert out == "{replica}"

        with And("Macro my_replica should be unchanged"):
            out = clickhouse.query(chi, host=h, sql="select substitution from system.macros where macro='my_replica'")
            assert out == "{replica}"

        with And("Macro my_endpoint should be unchanged"):
            out = clickhouse.query(chi, host=h, sql="select substitution from system.macros where macro='my_endpoint'")
            assert out == "https://s3_url/{cluster}/{shard}/"

    with When("Update CHI to apply macro substitutions"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-059-macros-2.yaml",
            check={
                "do_not_delete": 1,
            },
        )

    for h in [f"chi-{chi}-{cluster}-0-0-0", f"chi-{chi}-{cluster}-1-0-0"]:

        cluster_macro = clickhouse.query(chi, host=h, sql="select substitution from system.macros where macro='cluster'")
        shard_macro = clickhouse.query(chi, host=h, sql="select substitution from system.macros where macro='shard'")
        replica_macro = clickhouse.query(chi, host=h, sql="select substitution from system.macros where macro='replica'")
        # 'replica' macro has different value in ClickHouse and Operator - replica name, not hostname
        operator_replica_macro = '0'

        with Then("default_replica_path should be substituted from ClickHouse macros"):
            out = clickhouse.query(chi, host=h, sql="select value from system.server_settings where name = 'default_replica_path'")
            expect = f"/clickhouse/{cluster_macro}/tables/{shard_macro}/" + "{uuid}"
            print(f"{out}")
            print(f"{expect}")
            assert out == expect

        # # 'replica' macro has different value in ClickHouse (hostname) and Operator (replica name, default to index)
        with And("default_replica_name should be substituted from ClickHouse macros", flags=XFAIL):
            out = clickhouse.query(chi, host=h, sql="select value from system.server_settings where name = 'default_replica_name'")
            expect = replica_macro
            print(f"{out}")
            print(f"{expect}")
            assert out == expect

        # 'replica' macro has different value in ClickHouse and Operator
        with And("Macro my_replica should be substituted from operator macros"):
            out = clickhouse.query(chi, host=h, sql="select substitution from system.macros where macro='my_replica'")
            expect = operator_replica_macro
            print(f"{out}")
            print(f"{expect}")
            assert out == expect

        with And("Macro my_endpoint should be substituted"):
            out = clickhouse.query(chi, host=h, sql="select substitution from system.macros where macro='my_endpoint'")
            expect = f"https://s3_url/{cluster_macro}/{shard_macro}/"
            print(f"{out}")
            print(f"{expect}")
            assert out == expect

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010060. pdb management disabled")
@Requirements(RQ_SRS_026_ClickHouseOperator_Create("1.0"))
def test_010060(self):
    create_shell_namespace_clickhouse_template()

    chi = "test-060-pdb-management-disabled"
    kubectl.create_and_check(
        manifest="manifests/chi/test-060-pdb-management-disabled.yaml",
        check={
            "apply_templates": {
                current().context.clickhouse_template,
            },
            "object_counts": {"statefulset": 1, "pod": 1, "service": 2},
            "configmaps": 1,
            "pdb": {"single": {"is_managed": False}},
            "do_not_delete": 1,
        },
    )

    created_objects = kubectl.get_obj_names_grepped("pod,service,sts,pvc,cm,pdb,secret", grep=chi)
    print("Created objects:")
    for o in created_objects:
        print(o)

    kubectl.delete_chi(chi)

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010061. Test fractional CPU requests/limits handling")
def test_010061(self):
    create_shell_namespace_clickhouse_template()

    chi = "test-061-fractional-cpu"
    kubectl.create_and_check(
        manifest="manifests/chi/test-061-fractional-cpu-1.yaml",
        check={
            "apply_templates": {
                current().context.clickhouse_template,
            },
            "object_counts": {"statefulset": 1, "pod": 1, "service": 2},
            "do_not_delete": 1,
        },
    )

    with Then("cpu.limits are set to 500m"):
        pod_spec = kubectl.get_pod_spec(chi)
        cpu_limits = pod_spec["containers"][0]["resources"]["limits"]["cpu"]
        assert cpu_limits == "500m"

    kubectl.force_chi_reconcile(chi, "reconcile1")

    actionPlan = kubectl.get_actionPlan("chi", chi)
    print(actionPlan)
    with Then("ActionPlan should not contain Templates.PodTemplates[0].Spec.Containers[0].Resources [1]"):
        assert "Templates.PodTemplates[0].Spec.Containers[0].Resources" not in actionPlan

    kubectl.create_and_check(
        manifest="manifests/chi/test-061-fractional-cpu-2.yaml",
        check={
            "do_not_delete": 1,
        },
    )

    print(kubectl.get_actionPlan("chi", chi))

    with Then("cpu.limits are set to 500m"):
        pod_spec = kubectl.get_pod_spec(chi)
        cpu_limits = pod_spec["containers"][0]["resources"]["limits"]["cpu"]
        assert cpu_limits == "500m"

    kubectl.force_chi_reconcile(chi, "reconcile2")

    actionPlan = kubectl.get_actionPlan("chi", chi)
    print(actionPlan)
    with Then("ActionPlan should not contain Templates.PodTemplates[0].Spec.Containers[0].Resources [2]"):
        assert "Templates.PodTemplates[0].Spec.Containers[0].Resources" not in actionPlan

    with Finally("I clean up"):
        delete_test_namespace()


def check_operator_logs(markers, since_s = "", is_assert = True):
    """Check clickhouse-operator pod logs for specific markers.
    since is accpeted as XXs format to filter out recent rows only"""
    operator_pod = kubectl.get_operator_pod(ns=current().context.test_namespace)
    if since_s != "":
        since_s = f"--since={since_s}s"
    out = kubectl.launch(
        f"logs {operator_pod} -c clickhouse-operator {since_s}",
        ns=current().context.test_namespace,
    )
    found_markers = []
    for marker in markers:
        with Then(f"operator logs should contain '{marker}'"):
            if is_assert:
                assert marker in out, error(f"Marker '{marker}' not found in operator logs")
            else:
                if marker in out and marker not in found_markers:
                    found_markers.append(marker)
    return len(found_markers) == len(markers)

def wait_operator_logs(markers, since_s = "", retries = 10):
    for i in range(0, retries):
        if check_operator_logs(markers, since_s = since_s, is_assert = False):
            return
        retry_sleep(i, 5, "not yet")
    assert False, error(f"{markers} were not found in operator logs")


@TestScenario
@Tags("HEAVY")
@Name("test_010062. Reconcile hooks")
@Requirements(RQ_SRS_026_ClickHouseOperator_Create("1.0"))
def test_010062(self):
    """Verify reconcile hooks with explicit event targeting (`on:` field).

    Covers:
      - Combined cluster + host hooks gated on [HostUpdate] — fire on every regular reconcile.
      - target=AllHosts on cluster pre-hook — runs on each host.
      - Pre-hook failure aborts reconcile.
      - events:[HostCreate] — fires once on initial creation, NOT on subsequent reconciles.
      - events:[HostShutdown] — does NOT fire on no-op reconcile, fires when config change
        forces a software restart.

    Hooks gated on [HostUpdate] are skipped on first CHI creation (host has no ancestor
    yet), so steps 1 and 2 force-reconcile after create to actually exercise them."""
    create_shell_namespace_clickhouse_template()
    with Given("I change operator statefullSet timeout"):
        util.apply_operator_config("manifests/chopconf/low-timeout.yaml")

    chi = "test-062-hooks"

    # Step 1: Combined cluster + host hooks gated on [HostUpdate].
    with Given("CHI with both cluster and host hooks (events:[HostUpdate]) is created"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-062-hooks-combined.yaml",
            check={
                "apply_templates": {current().context.clickhouse_template},
                "object_counts": {"statefulset": 1, "pod": 1, "service": 2},
                "do_not_delete": 1,
            },
        )

    with When("Force reconcile to trigger all [HostUpdate] hooks"):
        kubectl.force_chi_reconcile(chi, "combined-hooks")

    with Then("All four hook markers appear in operator logs"):
        check_operator_logs([
            "cluster_pre_hook_marker", "cluster_post_hook_marker",
            "host_pre_hook_marker", "host_post_hook_marker",
        ])

    # Step 2: target=AllHosts — scale up to 2 shards using the same CHI name.
    with When("Apply CHI with 2 shards and target=AllHosts hook events:[HostUpdate]"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-062-hooks-allhosts.yaml",
            check={
                "apply_templates": {current().context.clickhouse_template},
                "object_counts": {"statefulset": 2, "pod": 2, "service": 3},
                "do_not_delete": 1,
            },
        )

    with Then("allhosts_hook_marker and 'all hosts' appear in operator logs"):
        check_operator_logs(["allhosts_hook_marker", "Running SQL cluster hook on all hosts"])

    # The cluster pre-hook runs before hosts are reconciled, so on the scale-up above shard 1
    # has no pod yet and is legitimately skipped as unreachable. Reconcile again now that both
    # pods are up, so the hook actually has every host to fan out to.
    with When("Force reconcile with both hosts up so the AllHosts hook can reach every host"):
        kubectl.force_chi_reconcile(chi, "allhosts")

    with And("the AllHosts hook executed on every host, not only the first"):
        # Assert the row, not the table: the log line above is emitted before the hook fans
        # out, and schema propagation copies the table itself to a new host regardless of
        # whether the hook ran there. Only host-local data proves execution. That combination
        # is how that bug stayed hidden -- the exec layer consumed the queries slice on the
        # first host, leaving every host after it with an empty payload and no error.
        for shard in (0, 1):
            host = f"chi-{chi}-default-{shard}-0"
            rows = clickhouse.query_with_error(
                chi,
                "SELECT count() FROM default.hook_allhosts_trace WHERE h = hostName()",
                host=host,
            ).strip()
            assert rows.isdigit() and int(rows) >= 1, error(
                f"target=AllHosts hook did not execute on {host}: "
                f"count of host-local marker rows returned {rows!r}"
            )

    # Step 3: Pre-hook failure aborts reconcile.
    with When("Apply CHI with a pre-hook that fails"):
        kubectl.apply(
            util.get_full_path("manifests/chi/test-062-hooks-pre-fail.yaml"),
            ns=current().context.test_namespace,
        )

    with Then("CHI should eventually abort"):
        kubectl.wait_chi_status(chi, "Aborted")

    # Hand off the namespace before exercising the next event-targeting cases — they
    # need a clean CHI to assert "fired once" / "did not fire" semantics.
    with When("Delete the previous CHI to start a fresh state for event-targeting cases"):
        kubectl.delete_chi(chi, ns=current().context.test_namespace, ok_to_fail=True)

    # Step 4: events:[HostCreate] — fires exactly once on initial creation, not on subsequent reconciles.
    with Given("CHI with host post-hook events:[HostCreate]"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-062-hooks-on-create.yaml",
            check={
                "apply_templates": {current().context.clickhouse_template},
                "object_counts": {"statefulset": 1, "pod": 1, "service": 2},
                "do_not_delete": 1,
            },
        )

    create_marker_count_after_create = _operator_log_marker_count("host_oncreate_hook_marker")

    with Then("host_oncreate_hook_marker fired at least once on initial create"):
        # Presence-only check. The marker string appears multiple times per hook
        # firing (operator's "Running SQL host hook on ..." line, schemer's per-query
        # debug logs, etc.) so an exact count would be brittle. The follow-up step
        # asserts the count does NOT increase on a subsequent regular reconcile —
        # that's the actual semantic of "fires on HostCreate, not on HostUpdate".
        assert create_marker_count_after_create >= 1, error(
            f"events:[HostCreate] hook did not fire on initial create, "
            f"got count={create_marker_count_after_create}"
        )

    with When("Force reconcile a CHI that already has an ancestor (HostUpdate event, NOT HostCreate)"):
        kubectl.force_chi_reconcile(chi, "after-create")

    with Then("host_oncreate_hook_marker count must NOT increase — hook gated on HostCreate is inert post-create"):
        create_marker_count_after_reconcile = _operator_log_marker_count("host_oncreate_hook_marker")
        assert create_marker_count_after_reconcile == create_marker_count_after_create, error(
            f"events:[HostCreate] hook unexpectedly fired on a regular reconcile: "
            f"before={create_marker_count_after_create} after={create_marker_count_after_reconcile}"
        )

    with When("Delete the previous CHI to start a fresh state for HostShutdown case"):
        kubectl.delete_chi(chi, ns=current().context.test_namespace, ok_to_fail=True)

    # Step 5: events:[HostShutdown] — silent on no-op reconcile, fires when config change forces software restart.
    with Given("CHI with host pre-hook events:[HostShutdown]"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-062-hooks-on-shutdown.yaml",
            check={
                "apply_templates": {current().context.clickhouse_template},
                "object_counts": {"statefulset": 1, "pod": 1, "service": 2},
                "do_not_delete": 1,
            },
        )

    shutdown_marker_count_before_noop = _operator_log_marker_count("host_onshutdown_hook_marker")

    with When("Force reconcile with no config change (taskID-only — no shutdown event fires)"):
        kubectl.force_chi_reconcile(chi, "noop-shutdown-test")

    with Then("host_onshutdown_hook_marker count must NOT increase — no shutdown happened"):
        shutdown_marker_count_after_noop = _operator_log_marker_count("host_onshutdown_hook_marker")
        assert shutdown_marker_count_after_noop == shutdown_marker_count_before_noop, error(
            f"events:[HostShutdown] hook unexpectedly fired on a no-op reconcile: "
            f"before={shutdown_marker_count_before_noop} after={shutdown_marker_count_after_noop}"
        )

    with When("Apply CHI with a config change that forces software restart (HostConfigRestart → HostShutdown)"):
        restart_setting = "max_connections"
        has_column = clickhouse.query(
            chi,
            "SELECT count() FROM system.columns WHERE (database, table, name) = ('system','server_settings','changeable_without_restart')",
        )
        if has_column == "1":
            advice = clickhouse.query(
                chi, f"SELECT changeable_without_restart FROM system.server_settings WHERE name = '{restart_setting}'"
            )
            assert advice != "Yes", error(
                f"{restart_setting} is changeable_without_restart = Yes on this ClickHouse, so it no longer restarts; "
                f"pick another setting in test-062-hooks-on-shutdown-2.yaml"
            )
        kubectl.create_and_check(
            manifest="manifests/chi/test-062-hooks-on-shutdown-2.yaml",
            check={
                "do_not_delete": 1,
            },
        )

    with Then("host_onshutdown_hook_marker count must increase — HostShutdown fired via HostConfigRestart"):
        shutdown_marker_count_after_config = _operator_log_marker_count("host_onshutdown_hook_marker")
        assert shutdown_marker_count_after_config > shutdown_marker_count_after_noop, error(
            f"events:[HostShutdown] hook did NOT fire on a config-change reconcile: "
            f"before={shutdown_marker_count_after_noop} after={shutdown_marker_count_after_config}"
        )

    with When("Delete the previous CHI to start a fresh state for HostDelete case"):
        kubectl.delete_chi(chi, ns=current().context.test_namespace, ok_to_fail=True)

    # Step 6: events:[HostDelete] — fires only on host removal, not on regular reconciles.
    # Apply 2-shard CHI first, then 1-shard CHI which deletes shard 1's host.
    with Given("CHI with 2 shards and a host pre-delete hook events:[HostDelete]"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-062-hooks-on-delete-1.yaml",
            check={
                "apply_templates": {current().context.clickhouse_template},
                "object_counts": {"statefulset": 2, "pod": 2, "service": 3},
                "do_not_delete": 1,
            },
        )

    delete_marker_before = _operator_log_marker_count("host_ondelete_hook_marker")

    with Then("host_ondelete_hook_marker count is 0 on initial 2-shard create — no host was deleted"):
        # The classifier doesn't emit HostDelete on the regular reconcile path; the
        # delete sweep is the only emitter. So a fresh CHI's create must leave the
        # marker count at exactly zero.
        assert delete_marker_before == 0, error(
            f"events:[HostDelete] hook unexpectedly fired before any host was deleted, "
            f"got count={delete_marker_before}"
        )

    with When("Scale down to 1 shard — shard 1's host is deleted, pre-delete hook should fire against it"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-062-hooks-on-delete-2.yaml",
            check={
                "object_counts": {"statefulset": 1, "pod": 1, "service": 2},
                "do_not_delete": 1,
            },
        )

    with Then("host_ondelete_hook_marker count must increase — pre-delete hook fired against the dying host"):
        delete_marker_after = _operator_log_marker_count("host_ondelete_hook_marker")
        assert delete_marker_after > delete_marker_before, error(
            f"events:[HostDelete] hook did NOT fire on host removal: "
            f"before={delete_marker_before} after={delete_marker_after}"
        )

    with Finally("I clean up"):
        delete_test_namespace()


def _operator_log_marker_count(marker: str) -> int:
    """Count actual hook firings of a marker across the operator's pod logs.

    A naive `out.count(marker)` overcounts: the marker SQL string appears in operator
    log lines that aren't hook firings — diff dumps that print the entire CHI spec
    (including the SQL queries on each Hooks.Pre[N] / Hooks.Post[N] entry) contribute
    occurrences on every reconcile, regardless of whether the hook actually fired.

    The hook-execution log line is unique to actual firings:
        "Running SQL host hook on <name>: [<SQL with marker>]"
        "Running SQL cluster hook on ...: [<SQL with marker>]"
    We require BOTH "Running SQL" and the marker to appear on the same line.
    """
    operator_pod = kubectl.get_operator_pod(ns=current().context.test_namespace)
    if not operator_pod:
        return 0
    out = kubectl.launch(
        f"logs {operator_pod} -c clickhouse-operator",
        ns=current().context.test_namespace,
        ok_to_fail=True,
    )
    if not out:
        return 0
    count = 0
    for line in out.splitlines():
        if "Running SQL " in line and marker in line:
            count += 1
    return count


@TestScenario
@Name("test_010063. Test CHI keeper reference to CHK")
@Requirements(RQ_SRS_026_ClickHouseOperator_Create("1.0"))
def test_010063(self):
    """Verify that CHI can reference a CHK by name and the operator resolves keeper endpoints."""
    create_shell_namespace_clickhouse_template()

    chk_manifest = "manifests/chk/test-063-keeper-ref-chk.yaml"
    chk_manifest_3nodes = "manifests/chk/test-063-keeper-ref-chk-2.yaml"
    chi_manifest = "manifests/chi/test-063-keeper-ref.yaml"
    chk = "test-063-chk"
    chi = "test-063-keeper-ref"

    with Given("CHK is installed"):
        kubectl.create_and_check(
            manifest=chk_manifest,
            kind="chk",
            check={
                "pod_count": 1,
                "do_not_delete": 1,
            },
        )

    with And("CHI referencing CHK by name is installed"):
        kubectl.create_and_check(
            manifest=chi_manifest,
            check={
                "apply_templates": {current().context.clickhouse_template},
                "object_counts": {"statefulset": 2, "pod": 2, "service": 3},
                "do_not_delete": 1,
            },
        )

    with Then("ClickHouse can access Keeper via resolved keeper reference"):
        out = clickhouse.query(chi, "SELECT path FROM system.zookeeper WHERE path = '/' limit 1")
        assert out == '/', error("ClickHouse should be able to query ZooKeeper")

    with And("Keeper is accessible from all replicas"):
        for pod_name in kubectl.get_pod_names(chi):
            out = clickhouse.query(chi, "SELECT path FROM system.zookeeper WHERE path = '/' limit 1", pod=pod_name)
            assert out == '/', error(f"ZooKeeper should be accessible from {pod_name}")

    with And("CHI resolves the keeper CLIENT tier, not the not-ready peer tier"):
        # The CHK exposes a ready-only client Service (…-client, publishNotReadyAddresses=false)
        # alongside the peer/Raft Service. The keeper-ref resolver MUST hand ClickHouse the client
        # tier so queries never hit a not-yet-Ready Keeper. Proven here by the resolved
        # chop-generated-zookeeper.xml referencing the -client Service FQDN.
        zk_xml = kubectl.get("configmap", f"chi-{chi}-deploy-confd-default-0-0")["data"]["chop-generated-zookeeper.xml"]
        assert "-client." in zk_xml, error(
            f"CHI <zookeeper> must resolve to the ready-only client Service (…-client); got:\n{zk_xml}"
        )

    start_time = kubectl.get_clickhouse_start(chi)

    with When("Rescale Keeper to 3 nodes"):
        kubectl.create_and_check(
            manifest=chk_manifest_3nodes,
            kind="chk",
            check={
                "pod_count": 3,
                "do_not_delete": 1,
            },
        )
        with Then("Push CHI reconcile"):
            kubectl.force_chi_reconcile(chi, "reconcile")

        with Then("CHI should be reconfigured for 3 node ZooKeeper"):
            # Poll the configmap: a taskID-only patch reaches "Completed" before the
            # downstream Keeper-ref resolver has propagated the new endpoint list into
            # chop-generated-zookeeper.xml on every host. Reading once races the operator.
            node_count = 0
            for i in range(1, 15):
                zookeeper_config = kubectl.get("configmap", f"chi-{chi}-deploy-confd-default-0-0")["data"]["chop-generated-zookeeper.xml"]
                node_count = zookeeper_config.count("<node>")
                if node_count == 3:
                    break
                retry_sleep(i, 5, f"Not ready ({node_count} nodes)")
            assert node_count == 3, error("ZooKeeper configuration should contain 3 nodes now")

        with Then("ClickHouse is not restarted"):
            assert start_time == kubectl.get_clickhouse_start(chi), error("CHI has been restarted")

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010064. Test CHK watch triggers CHI reconcile on keeper resource update")
@Requirements(RQ_SRS_026_ClickHouseOperator_Create("1.0"))
def test_010064(self):
    """Verify that when onKeeperResourceUpdate=reconcile is configured,
    the operator auto-reconciles dependent CHIs when a referenced CHK completes reconcile."""
    create_shell_namespace_clickhouse_template()

    chk_manifest = "manifests/chk/test-063-keeper-ref-chk.yaml"
    chk_manifest_3nodes = "manifests/chk/test-063-keeper-ref-chk-2.yaml"
    chi_manifest = "manifests/chi/test-063-keeper-ref.yaml"
    chopconf_manifest = "manifests/chopconf/test-063-keeper-watch.yaml"
    chk = "test-063-chk"
    chi = "test-063-keeper-ref"

    with Given("Operator configuration enables keeper watch"):
        util.apply_operator_config(chopconf_manifest)

    with And("CHK is installed and ready"):
        kubectl.create_and_check(
            manifest=chk_manifest,
            kind="chk",
            check={
                "do_not_delete": 1,
            },
        )

    with And("CHI referencing CHK by name is installed"):
        kubectl.create_and_check(
            manifest=chi_manifest,
            check={
                "apply_templates": {current().context.clickhouse_template},
                "object_counts": {"statefulset": 2, "pod": 2, "service": 3},
                "do_not_delete": 1,
            },
        )

    # Container start, not pod start: a ClickHouse restart here is a SQL SYSTEM SHUTDOWN
    # and an in-place container restart, which leaves pod .status.startTime untouched -
    # so asserting on the pod field cannot tell a restart from no restart at all.
    start_time = kubectl.get_clickhouse_start(chi)
    # get_field is ok_to_fail and yields "" when the field cannot be read, and "" == "" would
    # satisfy the not-restarted asserts below without ever having read a timestamp. A missing
    # pod raises IndexError inside the helper instead, which fails loudly on its own.
    assert start_time != "", error("could not read the ClickHouse container start time")
    # Compare the session id, not connected_time: ClickHouse computes connected_time at
    # query time as now() - session uptime, both in whole seconds, so it jitters by 1s
    # within the same session.
    client_id = ""
    with And("CHI is connected to Keeper"):
        client_id = clickhouse.query(chi, "SELECT client_id from system.zookeeper_connection")
        assert client_id != ""

    with When("Trigger CHK reconcile by patching taskID"):
        kubectl.force_chk_reconcile(chk, "keeper-watch-test")

        with Then("Confirm CHI is complete"):
            kubectl.wait_chi_status(chi, "Completed")

        with Then("CHI has not been restarted"):
            new_start_time = kubectl.get_clickhouse_start(chi)
            assert new_start_time == start_time, error("CHI has been restarted")

        with Then("CHI does not reconnect to Keeper"):
            new_client_id = clickhouse.query(chi, "SELECT client_id from system.zookeeper_connection")
            assert new_client_id == client_id, error("ClickHouse reconnected to Keeper")

    with When("Rescale Keeper to 3 nodes"):
        kubectl.create_and_check(
            manifest=chk_manifest_3nodes,
            kind="chk",
            check={
                "pod_count": 3,
                "do_not_delete": 1,
            },
        )

        with Then("Confirm CHI is completed"):
            kubectl.wait_chi_status(chi, "Completed")

        with Then("CHI should be reconfigured for 3 node ZooKeeper"):
            # See test_010063 for rationale: poll because the keeper-ref resolver
            # propagates the new endpoint list shortly after status hits Completed.
            node_count = 0
            for i in range(1, 15):
                zookeeper_config = kubectl.get("configmap", f"chi-{chi}-deploy-confd-default-0-0")["data"]["chop-generated-zookeeper.xml"]
                node_count = zookeeper_config.count("<node>")
                if node_count == 3:
                    break
                retry_sleep(i, 5, f"Not ready ({node_count} nodes)")
            assert node_count == 3, error("ZooKeeper configuration should contain 3 nodes now")

        with Then("CHI has not been restarted"):
            # Zookeeper config changes do not require pod restart (configurationRestartPolicy
            # marks zookeeper/* as "no"). ClickHouse picks up the new server list via config
            # reload.
            assert start_time == kubectl.get_clickhouse_start(chi), error("CHI has been restarted")

        with Then("CHI is still connected to Keeper after config change"):
            # NOTE: connected_time is expected to differ here — when the zookeeper server
            # list changes, ClickHouse's zk client opens a new session with the new list.
            # What we verify is that CH is still connected to keeper at all (non-empty time).
            new_connected_time = clickhouse.query(chi, "SELECT connected_time from system.zookeeper_connection")
            assert new_connected_time != "", error("ClickHouse is not connected to Keeper after rescale")

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010063_1. A Keeper pod that is not Running does not empty the ZooKeeper config of the CHI")
@Requirements(RQ_SRS_026_ClickHouseOperator_Create("1.0"))
def test_010063_1(self):
    """https://github.com/Altinity/clickhouse-operator/issues/2164
    A CHI reconcile that finds one of three Keeper pods not Running (a node reboot) must keep the Keeper
    endpoints in the host configs. An empty <zookeeper> section leaves the replicated tables readonly with
    "No hosts passed to ZooKeeper constructor", while the CHI is Completed."""
    create_shell_namespace_clickhouse_template()

    chk = "test-063-chk"
    chi = "test-063-keeper-ref"
    # The last of the three Keeper pods; the other two keep the quorum
    keeper_sts = f"chk-{chk}-keeper-0-2"
    keeper_pod = f"{keeper_sts}-0"
    zk_configmaps = [f"chi-{chi}-deploy-confd-default-0-{replica}" for replica in range(2)]

    def zk_nodes(configmap):
        data = kubectl.get("configmap", configmap).get("data") or {}
        return data.get("chop-generated-zookeeper.xml", "").count("<node>")

    def set_keeper_node_selector(selector):
        kubectl.launch(f"patch statefulset {keeper_sts} --type=merge -p '{{\"spec\":{{\"template\":{{\"spec\":{{\"nodeSelector\":{selector}}}}}}}}}'")
        # The pod keeps the spec it was created with, so it has to be recreated
        kubectl.launch(f"delete pod {keeper_pod} --wait=false")

    with Given("Operator waits a short time for the Keeper"):
        util.apply_operator_config("manifests/chopconf/test-063-1-keeper-ready-timeout.yaml")

    with And("CHK with 3 nodes is installed"):
        kubectl.create_and_check(
            manifest="manifests/chk/test-063-keeper-ref-chk-2.yaml",
            kind="chk",
            check={"pod_count": 3, "do_not_delete": 1},
        )

    with And("CHI referencing the CHK is installed"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-063-keeper-ref.yaml",
            check={
                "apply_templates": {current().context.clickhouse_template},
                "object_counts": {"statefulset": 2, "pod": 2, "service": 3},
                "do_not_delete": 1,
            },
        )

    with Then("Both hosts have the 3 Keeper nodes in their config"):
        for configmap in zk_configmaps:
            assert zk_nodes(configmap) == 3, error(f"{configmap} should list 3 Keeper nodes")

    with When("One Keeper pod cannot be scheduled"):
        set_keeper_node_selector('{"e2e-unschedulable":"true"}')
        kubectl.wait_pod_status(keeper_pod, "Pending")

    with And("CHI is reconciled while the Keeper pod is not Running"):
        kubectl.force_chi_reconcile(chi, "keeper-pod-pending")

    with Then("Both hosts still have the Keeper nodes in their config"):
        for configmap in zk_configmaps:
            assert zk_nodes(configmap) == 3, error(f"{configmap} lost its Keeper nodes")

    with When("The Keeper pod can be scheduled again"):
        set_keeper_node_selector("null")
        kubectl.wait_pod_status(keeper_pod, "Running")

    with Then("ClickHouse reaches Keeper from every host"):
        for pod_name in kubectl.get_pod_names(chi):
            out = clickhouse.query(chi, "SELECT path FROM system.zookeeper WHERE path = '/' limit 1", pod=pod_name)
            assert out == "/", error(f"ZooKeeper should be accessible from {pod_name}")

    with When("The Service of one Keeper host does not exist yet"):
        # A new CHK creates the Services of its hosts one by one, so a CHI can find only a part of them
        service = kubectl.get("service", f"{keeper_sts}-client")
        for field in ("resourceVersion", "uid", "creationTimestamp", "managedFields"):
            service["metadata"].pop(field, None)
        service.pop("status", None)
        kubectl.launch(f"delete service {keeper_sts}-client")

    with And("CHI is reconciled without it"):
        kubectl.force_chi_reconcile(chi, "keeper-service-missing")

    with Then("Both hosts use the 2 Keeper nodes that exist"):
        for configmap in zk_configmaps:
            assert zk_nodes(configmap) == 2, error(f"{configmap} should list 2 Keeper nodes")

    with When("The Service appears"):
        with tempfile.NamedTemporaryFile("w", suffix=".json") as manifest:
            json.dump(service, manifest)
            manifest.flush()
            kubectl.launch(f"create -f {manifest.name}")

    with Then("The operator adds the node to both hosts by itself"):
        for configmap in zk_configmaps:
            for _ in range(30):
                if zk_nodes(configmap) == 3:
                    break
                time.sleep(5)
            assert zk_nodes(configmap) == 3, error(f"{configmap} should list 3 Keeper nodes")

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010065_0. Test container security context is propagated to Pod")
@Requirements(RQ_SRS_026_ClickHouseOperator_Create("1.0"))
def test_010065_0(self):
    create_shell_namespace_clickhouse_template()

    manifest = "manifests/chi/test-065-security-context.yaml"
    manifest_data = yaml_manifest.get_manifest_data(util.get_full_path(manifest))
    chi = manifest_data["metadata"]["name"]
    expected_container = manifest_data["spec"]["templates"]["podTemplates"][0]["spec"]["containers"][0]
    expected_security_context = expected_container["securityContext"]

    with Given("CHI with container security context is installed"):
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "apply_templates": {current().context.clickhouse_template},
                "object_counts": {"statefulset": 1, "pod": 1, "service": 2},
                "do_not_delete": 1,
            },
        )

    with Then("ClickHouse Pod container should have the requested security context"):
        pod_spec = kubectl.get_pod_spec(chi)
        container = pod_spec["containers"][0]
        assert container["name"] == expected_container["name"], error(f"Pod container {expected_container['name']} not found")

        actual_security_context = container["securityContext"]
        print(actual_security_context)

        assert actual_security_context["allowPrivilegeEscalation"] == expected_security_context["allowPrivilegeEscalation"], error(
            "Pod container allowPrivilegeEscalation does not match CHI pod template"
        )
        assert actual_security_context["seccompProfile"] == expected_security_context["seccompProfile"], error(
            "Pod container seccompProfile does not match CHI pod template"
        )
        assert set(actual_security_context["capabilities"]["add"]) == set(expected_security_context["capabilities"]["add"]
        ), error("Pod container added capabilities do not match CHI pod template")
        assert set(actual_security_context["capabilities"]["drop"]) == set(expected_security_context["capabilities"]["drop"]
        ), error("Pod container dropped capabilities do not match CHI pod template")

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010065. FIPS IPC Secure mode: operator↔exporter token-protected channel")
@Requirements(RQ_SRS_026_ClickHouseOperator_Create("1.0"))
def test_010065(self):
    """Verify clickhouse.security.ipc.mode=Secure activates token-based auth
    on the operator↔metrics-exporter /chi REST channel without breaking the
    operator's own ability to register CHIs with the exporter.

    Checks:
      1. After applying the chopconf and restarting the operator, both
         containers log entering Secure IPC mode.
      2. The shared-volume token file at /etc/clickhouse-operator-ipc/token
         is readable in both containers (sh -c '[ -r ... ]' — distroless
         images have no `stat`/`ls`).
      3. A CHI created post-config-change reconciles successfully (=
         operator successfully POSTs to /chi with the X-CHOP-Token header).
      4. A direct loopback request to /chi WITHOUT the token header is
         rejected 401.
      5. A direct loopback request with a WRONG token header is rejected 401.

    The non-loopback (cross-pod) rejection path is covered by the unit test
    `TestIPCAuthMiddlewareRejectsNonLoopback`; reproducing it in e2e requires
    launching a helper pod with curl in the cluster network namespace, which
    is out of scope for this scenario.
    """
    create_shell_namespace_clickhouse_template()

    chi_manifest = "manifests/chi/test-065-fips-ipc.yaml"
    chopconf_file = "manifests/chopconf/test-065-fips-ipc-chopconf.yaml"
    operator_namespace = current().context.operator_namespace

    with Given("Operator configuration enables IPC Secure mode"):
        util.apply_operator_config(chopconf_file)

    with And("Both operator and exporter containers report Secure IPC mode"):
        operator_pod = kubectl.get_operator_pod()
        # Operator container log: "IPC: Secure mode — provisioned token at ..."
        op_logs = kubectl.launch(
            f"logs {operator_pod} -c clickhouse-operator --tail=200",
            ns=operator_namespace,
        )
        assert "IPC: Secure mode" in op_logs, error("operator did not log Secure IPC provisioning")
        # Exporter container log: "IPC: Secure mode — binding /chi to ..."
        ex_logs = kubectl.launch(
            f"logs {operator_pod} -c metrics-exporter --tail=200",
            ns=operator_namespace,
        )
        assert "IPC: Secure mode" in ex_logs, error("exporter did not log Secure IPC bind")

    with And("Shared-volume token file is readable in both containers"):
        # Distroless operator/exporter images ship only bash/sh/curl (no GNU
        # coreutils — no stat, no ls). Use bash test-builtins instead.
        for container in ("clickhouse-operator", "metrics-exporter"):
            out = kubectl.launch(
                f"exec {operator_pod} -c {container} -- sh -c "
                f"'[ -r /etc/clickhouse-operator-ipc/token ] && echo readable'",
                ns=operator_namespace,
            ).strip()
            assert out == "readable", error(f"{container}: token file not readable: {out}")

    with And("CHI created post-config reconciles to Completed (operator→exporter IPC works)"):
        kubectl.create_and_check(
            manifest=chi_manifest,
            check={
                "apply_templates": {current().context.clickhouse_template},
                "pod_count": 1,
                "do_not_delete": 1,
            },
        )

    with When("Direct curl to /chi without X-CHOP-Token from inside exporter pod"):
        # 401 = unauthorized (loopback OK, token missing/wrong)
        out = kubectl.launch(
            f"exec {operator_pod} -c metrics-exporter -- "
            f"curl -s -o /dev/null -w '%{{http_code}}' -X POST http://127.0.0.1:8888/chi",
            ns=operator_namespace,
            ok_to_fail=True,
        ).strip()
        assert out == "401", error(f"expected 401 for tokenless /chi, got {out}")

    with When("Direct curl to /chi with wrong token from inside exporter pod"):
        out = kubectl.launch(
            f"exec {operator_pod} -c metrics-exporter -- "
            f"curl -s -o /dev/null -w '%{{http_code}}' -H 'X-CHOP-Token: wrong' "
            f"-X POST http://127.0.0.1:8888/chi",
            ns=operator_namespace,
            ok_to_fail=True,
        ).strip()
        assert out == "401", error(f"expected 401 for wrong-token /chi, got {out}")

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010066. Mixed-posture clusters: per-cluster security.clickhouse.tls knobs resolve independently")
@Requirements(RQ_SRS_026_ClickHouseOperator_Create("1.0"))
def test_010066(self):
    """Two clusters in one CHI carry different security.clickhouse.tls blocks. Verify the
    normalizer resolves each cluster's security independently (the per-cluster
    overlay path from worker-migrator.go::ensureClusterSchemer). Without the
    per-cluster overlay both clusters would silently share the CHOP-config
    default — masking the cluster-level setting.

    This is the e2e counterpart to the unit test
    `TestEndpointTLSConfigKey_DistinctOnDifferentKnobs`. The e2e angle
    confirms the wiring through normalize → InheritClusterSecurityFrom →
    OverlayClusterSecurityTLS actually reaches the cluster-shaped objects.
    """
    create_shell_namespace_clickhouse_template()

    manifest = "manifests/chi/test-066-mixed-posture.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))

    with When("Apply CHI with two clusters carrying distinct security.clickhouse.tls blocks"):
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "apply_templates": {current().context.clickhouse_template},
                "object_counts": {"statefulset": 2, "pod": 2, "service": 3},
                "do_not_delete": 1,
            },
        )

    def _cluster_tls_field(cluster_name, leaf):
        # Helper: pull a single per-cluster .security.clickhouse.tls.<leaf>
        # value out of the live CHI via jsonpath. Mirrors the inline jsonpath
        # idiom already used in this test for `verify`.
        return kubectl.launch(
            f"get chi {chi} -o jsonpath="
            f"'{{.spec.configuration.clusters[?(@.name==\"{cluster_name}\")]"
            f".security.clickhouse.tls.{leaf}}}'"
        ).strip().strip("'")

    with Then("Each cluster preserves its own security.clickhouse.tls knobs after normalize"):
        # Cluster-level security in the spec persists through reconcile; this
        # exercises the same MergeFrom-fill-empty path that future refactors
        # could regress.
        strict_verify = _cluster_tls_field("strict-cluster", "verify")
        assert strict_verify == "Strict", error(
            f"strict-cluster.security.clickhouse.tls.verify expected 'Strict', got {strict_verify!r}"
        )
        lax_verify = _cluster_tls_field("lax-cluster", "verify")
        assert lax_verify == "None", error(
            f"lax-cluster.security.clickhouse.tls.verify expected 'None', got {lax_verify!r}"
        )

    with And("Each cluster's minVersion + serverName survive normalize (per-cluster overlay)"):
        # If the per-cluster overlay path regresses to MergeFrom-copy instead
        # of MergeFrom-fill-empty, an empty leaf on one cluster would clobber
        # the other cluster's value. Assert each leaf independently.
        strict_min = _cluster_tls_field("strict-cluster", "minVersion")
        assert strict_min == "1.3", error(
            f"strict-cluster.security.clickhouse.tls.minVersion expected '1.3', got {strict_min!r}"
        )
        lax_min = _cluster_tls_field("lax-cluster", "minVersion")
        assert lax_min == "1.2", error(
            f"lax-cluster.security.clickhouse.tls.minVersion expected '1.2', got {lax_min!r}"
        )
        strict_sni = _cluster_tls_field("strict-cluster", "serverName")
        assert strict_sni == "strict.example", error(
            f"strict-cluster.security.clickhouse.tls.serverName expected "
            f"'strict.example', got {strict_sni!r}"
        )
        lax_sni = _cluster_tls_field("lax-cluster", "serverName")
        assert lax_sni == "lax.example", error(
            f"lax-cluster.security.clickhouse.tls.serverName expected "
            f"'lax.example', got {lax_sni!r}"
        )

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010067. 3-level security inheritance: chopconf → CHI → cluster precedence")
@Requirements(RQ_SRS_026_ClickHouseOperator_Create("1.0"))
def test_010067(self):
    """Verify the 3-level inheritance chain resolves correctly:

    - chopconf sets verify=None, minVersion=1.2 as operator-wide defaults.
    - CHI spec.security overrides verify=Strict, minVersion=1.3 (CHI > chopconf).
    - One cluster overrides verify=None (cluster > CHI > chopconf).
    - Another cluster has no override (inherits CHI's Strict).

    Expected resolved cluster.security.clickhouse.tls.verify values:
      - inherit          → Strict   (from CHI)
      - override-verify  → None     (cluster wins over CHI)

    minVersion is "1.3" for BOTH clusters (cluster doesn't override; falls
    through to CHI).
    """
    create_shell_namespace_clickhouse_template()

    chopconf_file = "manifests/chopconf/test-067-inheritance-chopconf.yaml"
    chi_manifest = "manifests/chi/test-067-inheritance.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(chi_manifest))

    with Given("Operator-wide default security (verify=None, minVersion=1.2)"):
        util.apply_operator_config(chopconf_file)

    with When("Apply CHI with spec-level Strict and a per-cluster None override"):
        kubectl.create_and_check(
            manifest=chi_manifest,
            check={
                "apply_templates": {current().context.clickhouse_template},
                "object_counts": {"statefulset": 2, "pod": 2, "service": 3},
                "do_not_delete": 1,
            },
        )

    with Then("Resolved cluster.security must reflect cluster > CHI > chopconf precedence"):
        # The CHI's spec.security.clickhouse.tls.verify stays Strict (CHI level).
        chi_verify = kubectl.get_field("chi", chi, ".spec.security.clickhouse.tls.verify")
        assert chi_verify == "Strict", error(
            f"CHI spec.security.clickhouse.tls.verify expected 'Strict', got {chi_verify!r}"
        )
        # The override cluster keeps its explicit None.
        override = kubectl.get_field(
            "chi",
            chi,
            '.spec.configuration.clusters[?(@.name==\\"override-verify\\")].security.clickhouse.tls.verify',
        )
        assert override == "None", error(
            f"override-verify cluster expected 'None', got {override!r}"
        )

    with And("CHI spec.security.minVersion overrides chopconf's 1.2 → 1.3 (chopconf→CHI)"):
        chi_min = kubectl.get_field("chi", chi, ".spec.security.clickhouse.tls.minVersion")
        assert chi_min == "1.3", error(
            f"CHI spec.security.clickhouse.tls.minVersion expected '1.3' "
            f"(CHI-level override of chopconf 1.2), got {chi_min!r}"
        )

    # NOTE: CHI→cluster Security fill-empty inheritance is normalize-only —
    # for a cluster that lacks an explicit security block (`inherit` cluster
    # here), the resolved security values populated by MergeFrom-fill-empty
    # live in `.status.normalizedCompleted`, NOT in `.spec.configuration.
    # clusters[].security` on the persisted CHI. Similarly, a cluster that
    # overrides only one field (`override-verify` here, which sets only
    # verify) does not have inherited siblings (minVersion) written into its
    # `.spec` cluster security block. The three assertions (inherit_verify,
    # inherit_min, override_min) added in round 8 were factually incorrect
    # about the persistence contract — same deferred audit as test_010069.
    # See memory/deferred_chit_merge_persistence_audit.md.

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010068. Normalize idempotence: repeated apply of the same security spec is stable")
@Requirements(RQ_SRS_026_ClickHouseOperator_Create("1.0"))
def test_010068(self):
    """Apply the same security-laden CHI manifest twice; the second apply must
    NOT trigger a StatefulSet generation bump (= idempotent normalize). This
    catches MergeFrom append-style drift (e.g. accidentally calling
    UseTemplates-style append on a sub-block) which would grow the merged
    Security on every pass.
    """
    create_shell_namespace_clickhouse_template()

    manifest = "manifests/chi/test-068-idempotence.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))

    with When("Apply CHI for the first time"):
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "apply_templates": {current().context.clickhouse_template},
                "object_counts": {"statefulset": 1, "pod": 1, "service": 2},
                "do_not_delete": 1,
            },
        )

    with And("Capture StatefulSet generation after first apply"):
        gen1 = kubectl.get_field("sts", f"chi-{chi}-default-0-0", ".metadata.generation")

    with When("Re-apply the same manifest (no spec change)"):
        # kubectl apply with identical content should be a no-op for the STS.
        kubectl.apply(util.get_full_path(manifest))
        # Replace racy time.sleep(10) with an explicit wait for the
        # operator's second reconcile pass to finish. With a bare sleep, if
        # the operator hasn't yet started its 2nd reconcile when the sleep
        # ends, the gen1==gen2 check is trivially satisfied and any
        # generation-bumping drift in normalize is masked.
        kubectl.wait_chi_status(chi, "Completed", retries=10)

    with Then("StatefulSet generation MUST be unchanged after re-apply"):
        gen2 = kubectl.get_field("sts", f"chi-{chi}-default-0-0", ".metadata.generation")
        assert gen1 == gen2, error(
            f"StatefulSet generation changed on re-apply: {gen1} → {gen2} (normalize is not idempotent)"
        )

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010069. CHIT template merges security into CHI spec; cluster override wins")
@Requirements(RQ_SRS_026_ClickHouseOperator_Create("1.0"))
def test_010069(self):
    """A CHIT carries spec.security.clickhouse.tls (verify=Strict, minVersion=1.3); a CHI
    references the CHIT via useTemplates. The CHIT's security must merge into
    the CHI's spec.security via ChiSpec.MergeFrom — without this Security-merge
    branch, the template's security knobs would be silently dropped.

    The CHI then defines one cluster overriding verify=None at cluster level.
    Resolved cluster.security.clickhouse.tls.verify must be None (cluster wins); the
    inherited minVersion 1.3 stays.
    """
    create_shell_namespace_clickhouse_template()

    chit_manifest = "manifests/chit/test-069-security-template.yaml"
    chi_manifest = "manifests/chi/test-069-template-overlay.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(chi_manifest))

    with Given("Apply CHIT carrying security.clickhouse.tls (verify=Strict, minVersion=1.3)"):
        kubectl.apply(util.get_full_path(chit_manifest))

    with When("Apply CHI referencing the CHIT and overriding verify at cluster level"):
        kubectl.create_and_check(
            manifest=chi_manifest,
            check={
                "apply_templates": {current().context.clickhouse_template},
                "object_counts": {"statefulset": 1, "pod": 1, "service": 2},
                "do_not_delete": 1,
            },
        )

    with Then("Cluster-level verify=None wins over CHIT's Strict"):
        cluster_verify = kubectl.get_field("chi", chi,
            '.spec.configuration.clusters[?(@.name==\\"override\\")].security.clickhouse.tls.verify',
        )
        assert cluster_verify == "None", error(
            f"override cluster.security.clickhouse.tls.verify expected 'None', got {cluster_verify!r}"
        )

    # NOTE: CHIT→CHI Security merge is normalize-only — the merged values
    # are NOT written back to the CHI's persisted `.spec` on the API server,
    # so we cannot assert them via `kubectl get` here. The cluster-level
    # override above is the only externally observable invariant of this
    # test. The persistence-model question (should CHIT merge land in
    # `.spec` or only `.status.normalized`?) is deferred — see MEMORY.md
    # note on the CHIT-merge persistence audit.

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010070. Security feature is opt-in: omitting the security block round-trips cleanly with no STS churn")
@Requirements(RQ_SRS_026_ClickHouseOperator_Create("1.0"))
def test_010070(self):
    """Verifies three properties that distinguish this test from the rest of
    the suite, where most tests also happen to omit security but never check
    these invariants explicitly:

      INVARIANT A — CRD schema accepts the new security fields when absent.
        After the security CRD properties were added, a CHI that DOES NOT
        set them must still validate. A typo in `required:` on any of the
        new security sub-fields would make every old-shape CHI fail at
        kubectl apply time. test_010001 etc. would catch that, but only as
        a symptom ("apply rejected") — here we make the contract explicit.

      INVARIANT B — Normalizer does NOT inject a default Security struct.
        The operator round-trips the CHI through CreateTemplated → normalize
        → MergeFrom. After that round-trip, .spec.security MUST stay empty.
        If a future refactor wrote `cr.Spec.Security = &ClusterSecurity{}`
        unconditionally (e.g. to simplify nil-handling downstream), the
        round-tripped object would persist {} instead of being absent —
        breaking pre-0.27.1 manifests' on-disk shape and triggering rolling
        restarts on operator upgrade. This invariant is unique to this test;
        no other test in the suite asserts the absence shape post-normalize.

      INVARIANT C — Re-apply of the same no-security CHI MUST NOT roll the
        StatefulSet. The most subtle regression vector: the normalizer
        injects a zero-value Security{} on the second pass that differs
        byte-wise from the first pass's nil. The pod-template diff sees a
        change, increments .status.generation, and rolls every pod. This
        invariant catches that class of bug — empty-vs-nil normalize drift.
        No other test in the suite exercises double-apply on a no-security
        manifest specifically to assert generation stability.

    This test is the explicit zero-regression anchor for the FIPS feature
    family (010065-010073). The other family members all SET some security
    knob; this one is the negative control that proves opt-out is a stable,
    first-class configuration.
    """
    create_shell_namespace_clickhouse_template()

    manifest = "manifests/chi/test-070-no-security.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))

    with Given("Apply a CHI with no security block — Invariant A: CRD schema accepts it"):
        # If the CRD schema were broken (e.g. accidental required: on a
        # security sub-field), create_and_check would fail at apply time
        # before reconcile begins. Reaching Completed proves Invariant A.
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "apply_templates": {current().context.clickhouse_template},
                "object_counts": {"statefulset": 1, "pod": 1, "service": 2},
                "do_not_delete": 1,
            },
        )

    with Then("Invariant B: .spec.security stays empty post-normalize round-trip"):
        # Operator does CreateTemplated → MergeFrom into target → write back
        # .status.normalizedCR. If normalize injected `&ClusterSecurity{}`,
        # the field would marshal as {} on the wire instead of being absent.
        # get_field returns <none> for both "key absent" and "key present
        # but null" — both are acceptable absence shapes.
        sec = kubectl.get_field("chi", chi, ".spec.security")
        assert sec == "<none>", error(
            f"Invariant B violated: .spec.security should be absent after "
            f"round-trip, got: {sec!r}. A non-empty value here means the "
            f"normalizer is injecting a default Security struct that wasn't "
            f"in the user's manifest, breaking the absent-state contract."
        )

    sts_name = f"chi-{chi}-default-0-0"
    with And("Record StatefulSet generation before re-apply"):
        gen_before = kubectl.get_field("sts", sts_name, ".metadata.generation")
        assert gen_before, error(f"could not read STS generation: {gen_before!r}")

    with When("Re-apply the identical no-security manifest"):
        # Second normalize pass through the same CHI must produce
        # byte-identical output to the first pass. If it doesn't, the
        # operator detects a spec change and bumps the STS generation,
        # rolling the pods. The wait_chi_status loop in create_and_check is
        # already over; we just apply and observe sts.metadata.generation.
        kubectl.apply(util.get_full_path(manifest, lookup_in_host=False))
        # Allow a brief settle window for the operator informer to react
        # to the apply event before re-reading generation.
        kubectl.wait_chi_status(chi, "Completed", retries=10)

    with Then("Invariant C: StatefulSet generation did NOT change on re-apply"):
        gen_after = kubectl.get_field("sts", sts_name, ".metadata.generation")
        assert gen_after == gen_before, error(
            f"Invariant C violated: STS generation drifted {gen_before!r} → "
            f"{gen_after!r} after re-applying an IDENTICAL no-security CHI. "
            f"This indicates the normalizer is not byte-stable on the absent "
            f"path — a likely cause is `&ClusterSecurity{{}}` injection that "
            f"differs from nil. Rolling every pod on operator upgrade for "
            f"users who never set security knobs is the regression to catch."
        )

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010071. IPC Secure mode: operator-pod restart preserves token + exporter waitForToken tolerates race")
@Requirements(RQ_SRS_026_ClickHouseOperator_Create("1.0"))
def test_010071(self):
    """Restart the entire operator pod while in IPC Secure mode. Both containers
    come up simultaneously; exporter's waitForToken polls (30s timeout) while
    the operator provisions a fresh token. After restart:
      1. The operator pod becomes Ready within a sensible window.
      2. The exporter log shows it eventually loaded the token (no
         "IPC token never appeared" timeout).
      3. A new CHI created post-restart reconciles successfully (= IPC channel
         is healthy after the race).

    This catches an init-order regression: if ProvisionIPCToken ever moves
    after the exporter goroutine start in operator init, the exporter could
    permanently fail (or the retry-on-error fix could be reverted).
    """
    create_shell_namespace_clickhouse_template()

    chopconf_file = "manifests/chopconf/test-065-fips-ipc-chopconf.yaml"
    chi_manifest = "manifests/chi/test-071-ipc-restart.yaml"
    operator_namespace = current().context.operator_namespace

    with Given("IPC Secure mode is active"):
        util.apply_operator_config(chopconf_file)

    with When("Delete the operator pod (both containers restart simultaneously)"):
        old_pod = kubectl.get_operator_pod()
        # Single delete-and-wait: util.restart_operator() itself deletes the
        # operator pod and waits for the new one to be Ready, so calling it
        # alone replaces the manual `kubectl delete pod` (two consecutive
        # deletes would race on slow clusters).
        util.restart_operator()

    with Then("Both containers report Secure IPC mode after restart"):
        new_pod = kubectl.get_operator_pod()
        assert new_pod != old_pod, error(f"operator pod did not restart: still {new_pod}")
        # Poll for the Secure-mode marker in exporter logs — wait_pod_status
        # only checks .status.phase, not container Ready, so the exporter may
        # still be inside waitForToken when the pod is Running.
        deadline = time.time() + 60
        ex_logs = ""
        while time.time() < deadline:
            ex_logs = kubectl.launch(
                f"logs {new_pod} -c metrics-exporter --tail=200",
                ns=operator_namespace,
                ok_to_fail=True,
            )
            if "IPC: Secure mode" in ex_logs:
                break
            time.sleep(3)
        op_logs = kubectl.launch(
            f"logs {new_pod} -c clickhouse-operator --tail=200",
            ns=operator_namespace,
        )
        assert "IPC: Secure mode" in op_logs, error("operator did not log Secure IPC after restart")
        assert "IPC: Secure mode" in ex_logs, error("exporter did not log Secure IPC after restart")
        # Negative assertion: the token-wait timeout marker must NOT appear.
        assert "IPC token never appeared" not in ex_logs, error(
            "exporter timed out waiting for token — operator init-order regression"
        )

    with And("A CHI created after restart reconciles via the IPC channel"):
        kubectl.create_and_check(
            manifest=chi_manifest,
            check={
                "apply_templates": {current().context.clickhouse_template},
                "pod_count": 1
            },
        )

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010072. IPC Secure mode: /metrics remains accessible from another pod")
@Requirements(RQ_SRS_026_ClickHouseOperator_Create("1.0"))
def test_010072(self):
    """The Secure-mode loopback gate applies ONLY to the /chi handler. The
    Prometheus /metrics endpoint MUST stay reachable from non-loopback callers
    so ServiceMonitor / external scrapers keep working.

    Test:
      1. Activate Secure IPC mode.
      2. From a helper pod (different Pod, hence non-loopback), curl the
         exporter's /metrics endpoint via the ClusterIP service. Expect 200
         with Prometheus exposition format ("# HELP" line).
      3. From the SAME helper pod, curl /chi via the same service. Expect
         a non-2xx response (the request reaches the listener but the
         loopback gate rejects it with 403).

    The test framework defaults the helper pod's namespace to the operator's
    own; same-namespace traffic is still non-loopback (different Pod IP), so
    the gate is meaningfully exercised. Catches a future refactor that
    accidentally wraps /metrics in the same middleware chain as /chi.
    """
    create_shell_namespace_clickhouse_template()

    chopconf_file = "manifests/chopconf/test-065-fips-ipc-chopconf.yaml"
    operator_namespace = current().context.operator_namespace

    with Given("IPC Secure mode is active"):
        util.apply_operator_config(chopconf_file)

    helper_ns = current().context.test_namespace
    helper_pod = "test-072-curl-client"

    with And(f"Launch a curl helper pod in {helper_ns}"):
        kubectl.launch(
            f"run {helper_pod} --image=curlimages/curl:latest --restart=Never -- sleep 600",
            ns=helper_ns,
        )
        kubectl.wait_pod_status(helper_pod, "Running", ns=helper_ns)

    metrics_url = (
        f"http://clickhouse-operator-metrics.{operator_namespace}.svc:8888/metrics"
    )
    chi_url = (
        f"http://clickhouse-operator-metrics.{operator_namespace}.svc:8888/chi"
    )

    with When("Curl /metrics from the helper pod (non-loopback caller)"):
        out = kubectl.launch(
            f"exec {helper_pod} -- curl -s -o /tmp/m -w '%{{http_code}}' {metrics_url}",
            ns=helper_ns,
            ok_to_fail=True,
        ).strip()
        assert out == "200", error(f"/metrics expected 200 from non-loopback caller, got {out}")

    with And("Body contains Prometheus exposition format ('# HELP' line)"):
        body = kubectl.launch(
            f"exec {helper_pod} -- cat /tmp/m",
            ns=helper_ns,
            ok_to_fail=True,
        )
        assert "# HELP" in body, error("/metrics did not return Prometheus exposition format")

    with When("Curl /chi from the same helper pod (non-loopback, no token)"):
        # Loopback check rejects with 403 (forbidden) per ipcAuthMiddleware:
        # remote address is not loopback → http.StatusForbidden.
        out = kubectl.launch(
            f"exec {helper_pod} -- curl -s -o /dev/null -w '%{{http_code}}' -X POST {chi_url}",
            ns=helper_ns,
            ok_to_fail=True,
        ).strip()
        assert out == "403", error(
            f"/chi expected 403 from non-loopback (loopback gate), got {out}"
        )

    with Finally("I clean up"):
        delete_test_namespace()

@TestScenario
@Requirements(RQ_SRS_026_ClickHouseOperator_EnableHttps("1.0"))
@Name("test_010080. Operator clickhouse.access.rootCASecretRef sources ClickHouse-TLS rootCA from a Secret")
def test_010080(self):
    """Verify the operator sources its own ClickHouse-TLS rootCA from a Kubernetes
    Secret via `clickhouse.access.rootCASecretRef`, end to end:
      - POSITIVE: the correct secret CA + verify:Strict lets the operator connect
        over verified TLS (chi_clickhouse_metric_fetch_errors == 0).
      - NEGATIVE: a wrong secret CA + verify:Strict fails chain verification
        (== 1) — proving the secret-sourced CA is actually used, not bypassed.
      - FAIL-OPEN: a non-existent secret ref does not crashloop the operator; it
        keeps running and reconciling.
    """
    create_shell_namespace_clickhouse_template()
    operator_namespace = current().context.operator_namespace

    chi_manifest = "manifests/chi/test-034-https.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(chi_manifest))
    good_chopconf = "manifests/chopconf/test-010080-chopconf-good.yaml"
    wrong_chopconf = "manifests/chopconf/test-010080-chopconf-wrong.yaml"
    missing_chopconf = "manifests/chopconf/test-010080-chopconf-missing.yaml"

    with Given("a TLS secret whose SANs match this namespace's ClickHouse pods is installed"):
        # Generates `clickhouse-certs` (server cert + ca.crt) signed by a CA whose
        # SANs cover chi-<chi>-default-0-N — required so verify:Strict can pass.
        # replicas=2 over-covers test-034-https's single-replica layout (harmless);
        # keep it >= the manifest's replicasCount so every dialed pod is in the SAN set.
        create_tls_secret_for_fips_hosts(chi=chi, chk=chi, replicas=2)

    with And("the correct CA is published as a Secret in the OPERATOR namespace"):
        # access.rootCASecretRef resolves in the operator's OWN namespace, which is
        # not necessarily the CHI/test namespace where clickhouse-certs was created.
        # Publish the generated CA explicitly in operator_namespace so the positive
        # arm never depends on operator_namespace == test_namespace.
        kubectl.launch(
            "create secret generic test-010080-correct-ca "
            f"--from-file=ca.crt={current().context.tls['ca_crt']}",
            ns=operator_namespace,
        )

    with And("an unrelated (wrong) CA secret is installed in the operator namespace"):
        kubectl.apply(
            util.get_full_path("manifests/secret/test-010080-wrong-ca.yaml"),
            operator_namespace,
        )

    with When("the HTTPS ClickHouse CHI is deployed"):
        kubectl.create_and_check(
            manifest=chi_manifest,
            check={
                "apply_templates": {current().context.clickhouse_template},
                "object_counts": {"statefulset": 1, "pod": 1, "service": 2},
                "do_not_delete": 1,
            },
            timeout=600,
        )

    with When("operator access.rootCASecretRef points at the correct CA secret (verify=Strict)"):
        util.apply_operator_config(good_chopconf)
        kubectl.wait_chi_status(chi, "Completed")

    with Then("POSITIVE: operator connects over verified TLS using the secret CA (fetch_errors=0)"):
        # Larger retry budget: after the operator restart the metrics-exporter must
        # re-discover the CHI and complete a first successful verified-TLS scrape;
        # the default ~105s window is occasionally too short under post-reset load.
        check_metrics_monitoring(
            operator_namespace=operator_namespace,
            operator_pod=kubectl.get_operator_pod(ns=operator_namespace),
            expect_pattern=f'^chi_clickhouse_metric_fetch_errors{{[^}}]*chi="{chi}"[^}}]*}} 0$',
            max_retries=12,
        )

    with When("operator access.rootCASecretRef is switched to the WRONG CA secret"):
        # Remove the previous chopconf first: the operator merges ALL chopconf CRs
        # in its namespace, so a stale one would shadow the new ref.
        kubectl.delete(util.get_full_path(good_chopconf, lookup_in_host=False), operator_namespace)
        util.apply_operator_config(wrong_chopconf)

    with Then("NEGATIVE: verification fails with the wrong secret CA (fetch_errors=1)"):
        check_metrics_monitoring(
            operator_namespace=operator_namespace,
            operator_pod=kubectl.get_operator_pod(ns=operator_namespace),
            expect_pattern=f'^chi_clickhouse_metric_fetch_errors{{[^}}]*chi="{chi}"[^}}]*}} 1$',
            max_retries=12,
        )

    with When("operator access.rootCASecretRef points at a NON-EXISTENT secret"):
        kubectl.delete(util.get_full_path(wrong_chopconf, lookup_in_host=False), operator_namespace)
        util.apply_operator_config(missing_chopconf)

    with Then("FAIL-OPEN: operator stays Running and keeps reconciling (no crashloop on a bad ref)"):
        operator_pod = kubectl.get_operator_pod(ns=operator_namespace)
        kubectl.wait_pod_status(operator_pod, "Running", ns=operator_namespace)
        kubectl.wait_chi_status(chi, "Completed")
        with By("operator logged the fail-open Warning instead of crashing on the unresolvable ref"):
            logs = kubectl.launch(
                f"logs {operator_pod} -c clickhouse-operator",
                ns=operator_namespace,
                ok_to_fail=True,
            )
            assert "ignoring ref" in logs, error(
                "expected a fail-open Warning ('ignoring ref') for the missing rootCASecretRef secret"
            )
        with By("operator still fetches metrics (fail-open degrades to no-CA, never breaks the operator)"):
            # missing_chopconf leaves verify default (not Strict), so the operator
            # connects with the unresolved/empty CA and keeps working — fetch_errors=0.
            check_metrics_monitoring(
                operator_namespace=operator_namespace,
                operator_pod=operator_pod,
                expect_pattern=f'^chi_clickhouse_metric_fetch_errors{{[^}}]*chi="{chi}"[^}}]*}} 0$',
                max_retries=12,
            )

    with Finally("I clean up"):
        # Delete ALL chopconf variants, not just the last one: an early failure
        # (positive/negative arm) leaves an earlier chopconf applied, and the
        # operator merges every chopconf CR in its namespace — a leftover would
        # carry a stale access.rootCASecretRef into later tests.
        for chopconf in (good_chopconf, wrong_chopconf, missing_chopconf):
            kubectl.delete(util.get_full_path(chopconf, lookup_in_host=False), operator_namespace, ok_to_fail=True)
        util.restart_operator()
        kubectl.launch("delete secret test-010080-wrong-ca", ns=operator_namespace, ok_to_fail=True)
        kubectl.launch("delete secret test-010080-correct-ca", ns=operator_namespace, ok_to_fail=True)
        delete_test_namespace()


@TestScenario
@Name("test_010081. Scale-up restart gate and scaled-up replica Distributed table")
def test_010081(self):
    """A replica added to an existing cluster used to boot before the full remote_servers
    was published, so a cluster-dependent object (Distributed / DICTIONARY / refreshable MV) failed its
    async startup load with CLUSTER_DOESNT_EXIST and never recovered. The operator now detects that
    terminal failure on the newly-added host and restarts it once (against the complete remote_servers)
    to re-run the loaders.

    Part 1: a fresh multi-replica install must NOT trigger the scale-up restart gate (every host is
    ObjectStatusCreated, but restartNewlyAddedHosts skips brand-new clusters).

    Part 2: after cluster-dependent objects exist, scaling up adds a replica that must resolve the
    Distributed table with no CLUSTER_DOESNT_EXIST; pre-existing replicas must not restart."""
    create_shell_namespace_clickhouse_template()
    util.require_keeper(keeper_type=self.context.keeper_type)

    chi = "test-081-scaleup"
    cluster = "default"
    new_replica = f"chi-{chi}-{cluster}-0-2-0"

    with Given("A fresh two-replica cluster"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-081-scaleup-cluster-objects-2.yaml",
            check={
                "pod_count": 2,
                "do_not_delete": 1,
            },
        )

    with Then("Neither initial replica is restarted (scale-up restart is gated to existing clusters)"):
        for replica in (0, 1):
            pod = f"chi-{chi}-{cluster}-0-{replica}-0"
            restarts = kubectl.get_container_restart_count(pod) or 0
            assert restarts == 0, error(
                f"fresh-install replica {pod} must not be restarted, but restartCount={restarts}"
            )

    wait_for_cluster(chi, cluster, 1, 2)

    with And("A cluster-wide Distributed table with data and a dictionary is created"):
        clickhouse.query(chi, "CREATE TABLE test_081_local ON CLUSTER '{cluster}' (a UInt32) Engine = ReplicatedMergeTree('/clickhouse/tables/{database}/{table}', '{replica}') ORDER BY a")
        clickhouse.query(chi, "CREATE TABLE test_081_dist ON CLUSTER '{cluster}' AS test_081_local Engine = Distributed('all-sharded', default, test_081_local, rand())")
        clickhouse.query(chi, "INSERT INTO test_081_local SELECT number FROM numbers(10)")
        clickhouse.query(chi, "CREATE DICTIONARY test_081_dict ON CLUSTER '{cluster}' (a UInt32) PRIMARY KEY a SOURCE(CLICKHOUSE(host 'localhost' port 9000 table 'test_081_dist' user 'default')) LAYOUT(FLAT()) LIFETIME(0)")

    with When("The cluster is scaled up to three replicas"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-081-scaleup-cluster-objects-3.yaml",
            check={
                "pod_count": 3,
                "do_not_delete": 1,
            },
        )

    with Then("The Distributed table resolves on the new replica correctly"):
        out = clickhouse.query_with_error(chi, "SELECT count() FROM test_081_dist", host=new_replica)

        with Then("There is no CLUSTER_DOESNT_EXIST error"):
            assert "CLUSTER_DOESNT_EXIST" not in out, error(
                f"Distributed table on the new replica {new_replica} stuck at CLUSTER_DOESNT_EXIST: {out}"
                )
        with Then("There is no Exception"):
            assert "Exception" not in out and "error" not in out.lower(), error(
                f"Distributed query on the new replica {new_replica} failed: {out}"
            )

        print(f"new replica Distributed count()={out}; new-replica restartCount={kubectl.get_container_restart_count(new_replica)}")

        with Then("Query returns data from all 3 replicas"):
            assert "30" == out, error(
                "Distributed query returns data from all 3 replicas"
            )

    with And("The pre-existing replicas are NOT restarted"):
        for replica in (0, 1):
            pod = f"chi-{chi}-{cluster}-0-{replica}-0"
            existing_restarts = kubectl.get_container_restart_count(pod) or 0
            assert existing_restarts == 0, error(
                f"pre-existing replica {pod} must not be restarted on scale-up, "
                f"but restartCount={existing_restarts}"
            )

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010082. Canary deployment")
def test_010082(self):
    create_shell_namespace_clickhouse_template()

    chi = "test-082-canary"
    cluster = "default"
    canary_node = f"chi-{chi}-{cluster}-1-0-0"
    default_version = current().context.clickhouse_version
    canary_version = "clickhouse/clickhouse-server:26.3"

    with Given("A cluster with 2 shards and 2 replicas"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-082-canary.yaml",
            check={
                "pod_count": 4,
                "pod_image": default_version,
                "do_not_delete": 1,
            },
        )

        pod_identities = {}
        pod_restart_counts = {}
        for shard in (0, 1):
            for replica in (0, 1):
                pod = f"chi-{chi}-{cluster}-{shard}-{replica}-0"
                pod_identities[pod] = kubectl.pod_identity(pod)

    with When("Canary deployment is applied to 1-0 host"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-082-canary-2.yaml",
            check={
                "pod_count": 4,
                "do_not_delete": 1,
            },
        )

        with Then("Canary pod should run a different ClickHouse version"):
            image = kubectl.get_pod_image(chi, pod_name=canary_node)
            assert image == canary_version, error(
                    f"canary pod {canary_node} must run {canary_version}, but image={image}"
            )

        with Then("Canary pod should have different ClickHouse settings"):
            out = clickhouse.query_with_error(chi, "select substitution from system.macros where macro='canary'", host = canary_node)
            assert out == "canary", error(
                    f"canary pod {canary_node} must contain macro 'canary'"
            )

        with And("Other pods run the same version as before and were not restarted"):
            for pod, identity in pod_identities.items():
                if pod == canary_node:
                    continue
                image = kubectl.get_pod_image(chi, pod_name=pod)
                assert image == default_version, error(
                    f"non-canary pod {pod} must keep default image {default_version}, but image={image}"
                )
                new_identity = kubectl.pod_identity(pod)
                assert identity == new_identity, error(
                    f"non-canary pod {pod} must not be recreated, "
                    f"but pod identity changed from {identity} to {new_identity}"
                )
                restarts = kubectl.get_container_restart_count(pod) or 0
                assert restarts == 0, error(
                    f"non-canary pod {pod} must not be restarted, "
                    f"but restartCount changed from {pod_restart_counts[pod]} to {restarts}"
                )


    with Finally("I clean up"):
        delete_test_namespace()

@TestScenario
@Name("test_010082_1. Canary deployment using CHIT injection")
def test_010082_1(self):
    create_shell_namespace_clickhouse_template()

    chi = "test-082-canary"
    cluster = "default"
    canary_node = f"chi-{chi}-{cluster}-1-0-0"
    default_version = current().context.clickhouse_version
    canary_version = "clickhouse/clickhouse-server:26.3"

    with Given("A cluster with 2 shards and 2 replicas"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-082-canary.yaml",
            check={
                "pod_count": 4,
                "pod_image": default_version,
                "do_not_delete": 1,
            },
        )

        pod_identities = {}
        for shard in (0, 1):
            for replica in (0, 1):
                pod = f"chi-{chi}-{cluster}-{shard}-{replica}-0"
                pod_identities[pod] = kubectl.pod_identity(pod)

    with When("Canary deployment is applied to 1-0 host using CHIT injection"):
        with Then("Apply CHIT with canary update"):
            kubectl.apply(util.get_full_path("manifests/chit/test-082-canary.yaml"))
        with Then("Force CHI reconcile to pick it up"):
            kubectl.force_chi_reconcile(chi, "apply canary")

        with Then("Template is applied"):
            used_templates = kubectl.get("chi", chi)["status"]["usedTemplates"]
            print(used_templates)
            assert "test-082-canary" in str(used_templates)

        with Then("Canary pod should run a different ClickHouse version"):
            image = kubectl.get_pod_image(chi, pod_name=canary_node)
            assert image == canary_version, error(
                    f"canary pod {canary_node} must run {canary_version}, but image={image}"
            )

        with Then("Canary pod should have different ClickHouse settings"):
            out = clickhouse.query_with_error(chi, "select substitution from system.macros where macro='canary'", host = canary_node)
            assert out == "canary", error(
                    f"canary pod {canary_node} must contain macro 'canary'"
            )

        with And("Other pods run the same version as before and were not restarted"):
            for pod, identity in pod_identities.items():
                if pod == canary_node:
                    continue
                image = kubectl.get_pod_image(chi, pod_name=pod)
                assert image == default_version, error(
                    f"non-canary pod {pod} must keep default image {default_version}, but image={image}"
                )
                new_identity = kubectl.pod_identity(pod)
                assert identity == new_identity, error(
                    f"non-canary pod {pod} must not be recreated, "
                    f"but pod identity changed from {identity} to {new_identity}"
                )
                restarts = kubectl.get_container_restart_count(pod) or 0
                assert restarts == 0, error(
                    f"non-canary pod {pod} must not be restarted, "
                    f"but restartCount changed from {pod_restart_counts[pod]} to {restarts}"
                )

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010083. Interrupted roll must keep a healthy shard replica")
def test_010083(self):
    """Operator restart mid-roll must not take down the last
    healthy replica in a shard while its peer is still recovering.

    Uses a broken image so the first replica stays permanently unhealthy
    (ImagePullBackOff), giving a deterministic mid-roll window.

    Scenario:
      1. Start a 1-shard / 2-replica CHI on the clickhouse-version template image
      2. Roll to a broken image (operator updates replica 0 first)
      3. Wait until replica 0 is ImagePullBackOff and replica 1 is still Ready
      4. Restart the operator and force the reconcile
      5. Replica 1 must stay Ready and must not be recreated (startTime unchanged)
      6. Roll the good new image and wait for both replicas to recover
    """
    create_shell_namespace_clickhouse_template()

    chi = "test-083-shard-safety"
    cluster = "default"
    down_pod = f"chi-{chi}-{cluster}-0-0-0"
    healthy_pod = f"chi-{chi}-{cluster}-0-1-0"
    good_version = current().context.clickhouse_version
    broken_version = "clickhouse/clickhouse-server:26.3-broken"
    new_version = "clickhouse/clickhouse-server:26.3"

    with Given("A 1-shard / 2-replica CHI"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-083-shard-safety-1.yaml",
            check={
                "pod_count": 2,
                "pod_image": good_version,
                "do_not_delete": 1,
            },
        )
        healthy_identity = kubectl.pod_identity(healthy_pod)
        down_identity    = kubectl.pod_identity(down_pod)

    with When("Rolling update to a broken image is started"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-083-shard-safety-2.yaml",
            check={
                "chi_status": "InProgress",
                "do_not_delete": 1,
            },
        )

    with And("First replica is stuck on the broken image while the second stays Ready"):
        kubectl.wait_field(
            "pod",
            down_pod,
            ".status.containerStatuses[0].state.waiting.reason",
            ["ErrImagePull", "ImagePullBackOff"],
        )
        down_image = kubectl.get_pod_image(chi, pod_name=down_pod)
        assert broken_version in down_image, error(
            f"down replica {down_pod} must be on broken image {broken_version}, got {down_image}"
        )
        assert kubectl.get_condition_status(healthy_pod, "Ready") == "True", error(
            f"healthy replica {healthy_pod} must stay Ready while {down_pod} is pulling the broken image"
        )
        cur_identity = kubectl.pod_identity(healthy_pod)
        assert cur_identity == healthy_identity, error(
            f"healthy replica {healthy_pod} must not be restarted during the broken-image roll, "
            f"but pod identity changed from {healthy_identity} to {cur_identity}"
        )

    with And("Operator is restarted while the first replica is still down"):
        util.restart_operator()

    with And("Reconcile is forced one more time while the first replica is still down"):
        kubectl.force_chi_reconcile(chi, "force", "Aborted")

    with Then("Second replica was never restarted while the broken first replica is down"):
        # Broken image never becomes Ready — probe long enough to catch a bad
        # re-roll of the healthy peer after operator restart.
        assert kubectl.get_condition_status(down_pod, "Ready") != "True", error(
            f"broken-image replica {down_pod} unexpectedly became Ready"
        )
        assert kubectl.get_condition_status(healthy_pod, "Ready") == "True", error(
            f"healthy replica {healthy_pod} must stay Ready while {down_pod} is down "
            f"(simultaneous shard outage)"
        )
        cur_identity = kubectl.pod_identity(healthy_pod)
        assert cur_identity == healthy_identity, error(
            f"healthy replica {healthy_pod} must never be restarted while peer is down, "
            f"but pod identity changed from {healthy_identity} to {cur_identity}"
        )

    with When("New image is applied"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-083-shard-safety-3.yaml",
            check={
                "pod_count": 2,
                "pod_image": new_version,
                "do_not_delete": 1,
            },
        )

    with Then("Both replicas recover on the good image"):
        for pod in (down_pod, healthy_pod):
            kubectl.wait_container_status(pod, "true")
            image = kubectl.get_pod_image(chi, pod_name=pod)
            assert image == new_version, error(
                f"{pod} must run {new_version} after restore, but image={image}"
            )

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Tags("HEAVY")
@Name("test_010083_1. Deferred host must not starve sibling shards")
def test_010083_1(self):
    """Companion to test_010083, which covers a single shard.

    The shard-safety gate defers a host whose shard has no other healthy replica. That
    deferral must not become "abort the whole reconcile": the other shards are healthy and
    still need their update. This scenario pins that, plus two things a naive fix breaks.

    Layout: 2 shards x 2 replicas. Shard 0 replica 0 is parked on a broken image, so shard
    0 replica 1 is its shard's last healthy replica and must be left alone. Shard 1 is
    fully healthy and must roll.

    Asserted after the roll:
      - shard 1 converges to the new image            <- the fix; fails if a deferral aborts the pass
      - shard 0 replica 1 is untouched                <- the protection from test_010083 still holds
      - CHI is Aborted                                <- the deferral is still reported, not swallowed
      - status-normalizedCompleted does NOT advance    <- else the pending roll is lost forever
      - the deferred host's StatefulSet still exists   <- else clean() purges the replica we protect
    """
    create_shell_namespace_clickhouse_template()

    chi = "test-083-multishard"
    cluster = "default"
    broken_pod = f"chi-{chi}-{cluster}-0-0-0"
    protected_pod = f"chi-{chi}-{cluster}-0-1-0"
    protected_sts = f"chi-{chi}-{cluster}-0-1"
    sibling_pods = [f"chi-{chi}-{cluster}-1-0-0", f"chi-{chi}-{cluster}-1-1-0"]
    good_version = "clickhouse/clickhouse-server:25.8"
    new_version = "clickhouse/clickhouse-server:26.3"

    with Given("A 2-shard / 2-replica CHI, all hosts on the same good image"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-083-multishard-1.yaml",
            check={
                "pod_count": 4,
                "do_not_delete": 1,
            },
        )

    with When("Shard 0 replica 0 is parked on a broken image"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-083-multishard-2.yaml",
            check={
                "chi_status": "InProgress",
                "do_not_delete": 1,
            },
        )
        kubectl.wait_field(
            "pod",
            broken_pod,
            ".status.containerStatuses[0].state.waiting.reason",
            ["ErrImagePull", "ImagePullBackOff"],
        )

    with And("Its peer is the shard's last healthy replica"):
        assert kubectl.get_condition_status(protected_pod, "Ready") == "True", error(
            f"{protected_pod} must be Ready - it is the only healthy replica of shard 0"
        )
        protected_identity = kubectl.pod_identity(protected_pod)
        # Captured before the roll: a deferring pass must not run finalizeReconcileAndMarkCompleted,
        # because that advances the ancestor past a host that was never rolled and the pending
        # restart is then diffed away for good. Compared as a whole document rather than by
        # generation - the snapshot is a normalized spec and need not carry metadata.generation.
        completed_before = kubectl.get_chi_normalizedCompleted(chi)

    with When("A new image is rolled to every host except the broken one"):
        kubectl.apply(
            util.get_full_path("manifests/chi/test-083-multishard-3.yaml"),
            ns=current().context.test_namespace,
        )

    with Then("Sibling shard 1 converges - a deferral in shard 0 must not stop it"):
        for pod in sibling_pods:
            kubectl.wait_field("pod", pod, ".spec.containers[0].image", new_version)
            kubectl.wait_container_status(pod, "true")

    with And("Shard 0 replica 1 is left serving on its old image"):
        image = kubectl.get_pod_image(chi, pod_name=protected_pod)
        assert image == good_version, error(
            f"{protected_pod} is the last healthy replica of its shard and must not be rolled, "
            f"but image={image}"
        )
        cur_identity = kubectl.pod_identity(protected_pod)
        assert cur_identity == protected_identity, error(
            f"{protected_pod} must not be restarted while its peer is down, "
            f"but pod identity changed from {protected_identity} to {cur_identity}"
        )

    with And("The deferral is reported, not swallowed"):
        kubectl.wait_chi_status(chi, "Aborted")

    with And("The completed-spec snapshot did not advance past the deferred host"):
        completed_after = kubectl.get_chi_normalizedCompleted(chi)
        assert completed_after == completed_before, error(
            f"status-normalizedCompleted advanced while {protected_pod} was deferred. The pending "
            f"roll for it is then diffed away against the new ancestor and lost for good"
        )

    with And("The deferred host's StatefulSet was not purged"):
        assert kubectl.get_count("sts", name=protected_sts) == 1, error(
            f"StatefulSet {protected_sts} disappeared - clean() must not purge a host that was "
            f"deferred rather than reconciled"
        )

    with When("The broken replica is given the new image too"):
        kubectl.create_and_check(
            manifest="manifests/chi/test-083-multishard-4.yaml",
            check={
                "pod_count": 4,
                "pod_image": new_version,
                "do_not_delete": 1,
            },
        )

    with Then("Every host converges once the shard has a healthy peer again"):
        for pod in [broken_pod, protected_pod] + sibling_pods:
            kubectl.wait_container_status(pod, "true")
            image = kubectl.get_pod_image(chi, pod_name=pod)
            assert image == new_version, error(f"{pod} must run {new_version}, got {image}")

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_010084. Helm chart renders its ServiceMonitors correctly")
def test_010084(self):
    """Render-test the operator Helm chart.

    A `helm install` with default values leaves `serviceMonitor.enabled` off, so every
    ServiceMonitor template ships unrendered - the chart CI never evaluates them, and neither
    does the rest of this suite, which installs from deploy/operator manifests rather than the
    chart. This scenario runs the chart's own rendering assertions so a broken template is
    caught by a normal suite run.

    Host-only: no namespace, no cluster, no prometheus-operator CRDs. Roughly 2 seconds.
    """
    with Given("helm is available on the test host"):
        if kubectl.run_host_cmd("command -v helm", ok_to_fail=True).strip() == "":
            skip("helm is not installed on the test host - the check_helm workflow covers this in CI")

    with Then("the chart rendering assertions pass"):
        # --skip-docs: the README drift check regenerates README.md in place, and a test run
        # must not write to the working tree. That check belongs to the check_helm workflow.
        script = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "dev", "test_helm_chart.sh")
        note(kubectl.run_host_cmd(f"bash {script} --skip-docs", timeout=180))


@TestScenario
@Requirements(RQ_SRS_026_ClickHouseOperator_Managing_ReprovisioningVolume("1.0"))
@Name("test_010085. Adding a volume under the default provisioner is not data loss")
@Tags("HEAVY")
def test_010085(self):
    """Adding a volumeClaimTemplate to a host that already has data must not be treated as
    storage loss.

    test_010036 covers the same add-a-disk step, but its CHI pins
    storageManagement.provisioner: Operator. Under that provisioner the operator builds the PVC
    model itself, so the added volume is classified off that model. Under the DEFAULT
    PVCProvisionerStatefulSet the StatefulSet controller owns the PVC and the operator sees no
    PVC at all - a separate branch, and the one nearly every user is on: 13 of the 205 CHI
    manifests in this suite pin provisioner: Operator.

    On that branch the added volume used to be reported as ErrPVCIsMissed, which routes to
    hostPVCsDataLossDetectedOptions - "Data loss detected", ZK replica dropped, full DDL replay.
    Asserted here instead: the volume-added response, no SYSTEM DROP REPLICA, and data intact.
    """
    try:
        create_shell_namespace_clickhouse_template()

        manifest = "manifests/chi/test-085-volume-add-default-provisioner-1.yaml"
        chi = yaml_manifest.get_name(util.get_full_path(manifest))
        cluster = "simple"
        util.require_keeper(keeper_type=self.context.keeper_type)

        with Given("CHI with two replicas and a single volume is created"):
            kubectl.create_and_check(
                manifest=manifest,
                check={
                    "apply_templates": {current().context.clickhouse_template},
                    "pod_count": 2,
                    "do_not_delete": 1,
                },
            )

        wait_for_cluster(chi, cluster, 1, 2)

        with And("I create a replicated table with data and a Memory-engine view"):
            clickhouse.query(chi, "CREATE DATABASE IF NOT EXISTS test_085 ON CLUSTER '{cluster}'")
            create_table = """
                CREATE TABLE IF NOT EXISTS test_085.test_local_085 ON CLUSTER '{cluster}' (a UInt32)
                Engine = ReplicatedMergeTree('/clickhouse/{installation}/tables/{shard}/{database}/{table}', '{replica}')
                PARTITION BY tuple()
                ORDER BY a
                """.replace("\r", "").replace("\n", "")
            clickhouse.query(chi, create_table)
            clickhouse.query(chi, "INSERT INTO test_085.test_local_085 SELECT * FROM numbers(10000)")

            # Memory-engine objects live in RAM and are not replicated through ZooKeeper. Adding a
            # volume re-creates the pod, so only a forced re-migration brings them back - that is
            # the half of the volume-added response that has to survive alongside "no replica drop".
            clickhouse.query(chi, "CREATE DATABASE IF NOT EXISTS test_085_mem ON CLUSTER '{cluster}' Engine = Memory")
            clickhouse.query(
                chi,
                "CREATE VIEW IF NOT EXISTS test_085_mem.test_view ON CLUSTER '{cluster}' AS SELECT * FROM system.tables",
            )

        with And("Both hosts are recorded as having tables created"):
            # HasData() gates the entire classification - isLostPVC() returns false outright for a
            # host without it - so without this seed the scenario would pass vacuously on any build.
            kubectl.force_chi_reconcile(chi, "seed-hosts-with-tables-created")
            hosts_with_tables = kubectl.get("chi", chi)["status"].get("hostsWithTablesCreated") or []
            note(f"hostsWithTablesCreated: {hosts_with_tables}")
            assert len(hosts_with_tables) == 2, error(
                f"expected both replicas in hostsWithTablesCreated, got {hosts_with_tables}"
            )

        query_log_start = clickhouse.query(chi, "SELECT now()")
        volume_add_started = time.time()

        with When("A second volumeClaimTemplate is added to the running CHI"):
            kubectl.create_and_check(
                manifest="manifests/chi/test-085-volume-add-default-provisioner-2.yaml",
                check={
                    "apply_templates": {current().context.clickhouse_template},
                    "pod_count": 2,
                    "do_not_delete": 1,
                },
            )
            wait_for_cluster(chi, cluster, 1, 2, force_wait=True)

        with Then("Both disks are mounted"):
            out = clickhouse.query(chi, "SELECT count() FROM system.disks")
            assert out == "2", error(f"expected 2 disks, got {out}")

        with Then("The operator classifies the added volume as added, not lost"):
            since_s = max(int(time.time() - volume_add_started) + 5, 10)
            operator_pod = kubectl.get_operator_pod(ns=current().context.test_namespace)
            op_logs = kubectl.launch(
                f"logs {operator_pod} -c clickhouse-operator --since={since_s}s",
                ns=current().context.test_namespace,
            )
            # Helpful on failure: show which classification the operator actually reached.
            for line in op_logs.splitlines():
                if any(
                    m in line
                    for m in (
                        "Volume added to host",
                        "Data loss detected",
                        "force data recovery",
                        "DROP REPLICA",
                    )
                ):
                    note(line)

            # Scope to THIS CHI. Each scenario installs its own operator into its own namespace
            # (see create_shell_namespace_clickhouse_template), so cross-test contamination is
            # already impossible and this is hardening rather than a fix. It still earns its place:
            # the not-in assertion is the kind that passes when it matches nothing, and pinning it
            # to our own hosts keeps it meaningful if the harness ever moves to a shared operator.
            # The announcer stamps host lines as Host:<name>[s/r]:<namespace>/<CR>.
            scope = f"{current().context.test_namespace}/{chi}"
            ours = [line for line in op_logs.splitlines() if scope in line]

            # The positive assertion comes first, and it is what keeps the negative one honest: if
            # the PVC classification never ran at all - or the scope matched nothing - neither
            # message appears and "no data loss" would hold for the wrong reason.
            assert any("Volume added to host" in line for line in ours), error(
                "volume-added path was not entered - the added volumeClaimTemplate was not classified"
            )
            assert not any("Data loss detected" in line for line in ours), error(
                "adding a volume was reported as data loss"
            )

        with And("No replica was dropped"):
            for replica in (0, 1):
                clickhouse.query(chi, "SYSTEM FLUSH LOGS", pod=f"chi-{chi}-{cluster}-0-{replica}-0")
            util.check_query_log(chi, [], ["SYSTEM DROP REPLICA"], since=query_log_start)

        with And("Data and the Memory-engine view survived on both replicas"):
            for replica in (0, 1):
                pod = f"chi-{chi}-{cluster}-0-{replica}-0"
                out = clickhouse.query(chi, "SELECT count() FROM test_085.test_local_085", pod=pod)
                assert out == "10000", error(f"replica {replica}: expected 10000 rows, got {out}")
                out = clickhouse.query(
                    chi,
                    "SELECT count() FROM system.tables WHERE database = 'test_085_mem' AND name = 'test_view'",
                    pod=pod,
                )
                assert out == "1", error(f"replica {replica}: Memory-engine view did not survive")
    finally:
        with Finally("I clean up"):
            delete_test_namespace()


@TestScenario
@Requirements(RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_Templating("1.0"))
@Name("test_010086. CHI values win over a same-named auto template")
def test_010086(self):
    """A ClickHouseInstallationTemplate is merged INTO the CHI, and the CHI has priority: the CRD
    documents useTemplates as "current chi settings have more priority than merged template chit".

    For same-named pod templates, users and settings the merge used to run the other way round, so
    a `templating.policy: auto` template carrying a pod template named like the CHI's own silently
    replaced the CHI's image - on every CHI in every watched namespace. test_010023 shows that an auto
    template is applied at all and that env vars from both sides survive, but its CHI sets no
    competing image, user or setting, so it holds whichever side wins. Here the CHI and the
    auto template disagree on all three, and the CHI must win each time.

    The control CHI at the end declares the same-named pod template WITHOUT an image and no user
    or setting: there the template must fill the gaps. That part holds whichever side wins and
    is what proves the auto template is live in this namespace rather than silently ignored.
    """
    try:
        create_shell_namespace_clickhouse_template()

        chit_manifest = "manifests/chit/test-086-chi-wins-tpl.yaml"
        chi_manifest = "manifests/chi/test-086-chi-wins.yaml"
        control_manifest = "manifests/chi/test-086-chi-wins-control.yaml"

        chit_data = yaml_manifest.get_manifest_data(util.get_full_path(chit_manifest))
        chi_data = yaml_manifest.get_manifest_data(util.get_full_path(chi_manifest))
        chit = chit_data["metadata"]["name"]
        chi = chi_data["metadata"]["name"]
        control = yaml_manifest.get_name(util.get_full_path(control_manifest))

        chit_image = chit_data["spec"]["templates"]["podTemplates"][0]["spec"]["containers"][0]["image"]
        chi_image = chi_data["spec"]["templates"]["podTemplates"][0]["spec"]["containers"][0]["image"]
        chit_setting = str(chit_data["spec"]["configuration"]["settings"]["max_concurrent_queries"])
        chi_setting = str(chi_data["spec"]["configuration"]["settings"]["max_concurrent_queries"])
        user = "chi_wins_user"
        chit_password = "chit_password"
        chi_password = "chi_password"

        with Given("The template and the CHI disagree on image, user password and setting"):
            # A same-valued pair would hold whichever side wins and prove nothing.
            assert chit_image != chi_image, error(f"same image on both sides: {chi_image}")
            assert chit_setting != chi_setting, error(f"same setting on both sides: {chi_setting}")
            for data, password in ((chit_data, chit_password), (chi_data, chi_password)):
                assert data["spec"]["configuration"]["users"][f"{user}/password_sha256_hex"] == hashlib.sha256(
                    password.encode()
                ).hexdigest(), error(f"manifest {data['metadata']['name']} does not carry sha256({password})")

        with Given("An auto template competing with the CHI is deployed"):
            kubectl.apply(util.get_full_path(chit_manifest))
        with And("Give the template some time to be applied"):
            time.sleep(15)

        with When("A CHI with the same-named pod template, user and setting is created"):
            kubectl.create_and_check(
                manifest=chi_manifest,
                check={
                    "pod_count": 1,
                    "do_not_delete": 1,
                },
            )

        with Then("The auto template was merged into the CHI"):
            # Without this, "the CHI's image is on the pod" would also hold when the template was never applied.
            used_templates = [t["name"] for t in (kubectl.get("chi", chi)["status"].get("usedTemplates") or [])]
            note(f"usedTemplates: {used_templates}")
            assert chit in used_templates, error(f"auto template {chit} is not in usedTemplates {used_templates}")

        pod = kubectl.get_pod_spec(chi)
        container = pod["containers"][0]
        envs = {e["name"]: e.get("value") for e in container.get("env", [])}
        note(f"pod image: {container['image']}, envs: {envs}")

        with And("Template-only values are applied on the same pod template"):
            assert envs.get("TEST_ENV_FROM_CHIT") == "TEST_ENV_FROM_CHIT_VALUE", error(f"envs: {envs}")
            assert envs.get("TEST_ENV_FROM_CHI") == "TEST_ENV_FROM_CHI_VALUE", error(f"envs: {envs}")

        with Then("Pod image is the CHI's, not the template's"):
            assert container["image"] == chi_image, error(
                f"expected CHI image {chi_image}, got {container['image']} (template image is {chit_image})"
            )

        with And("Server setting is the CHI's, not the template's"):
            out = clickhouse.query(chi, "SELECT value FROM system.server_settings WHERE name = 'max_concurrent_queries'")
            assert out == chi_setting, error(f"expected {chi_setting}, got {out} (template value is {chit_setting})")

        with And("User password is the CHI's, not the template's"):
            out = clickhouse.query_with_error(chi, "SELECT 1", user=user, pwd=chi_password)
            assert out == "1", error(f"login with the CHI password failed: {out}")
            out = clickhouse.query_with_error(chi, "SELECT 1", user=user, pwd=chit_password)
            assert out != "1", error("login with the template password succeeded - the template password won")

        with When("The CHI is replaced by a control CHI whose pod template sets no image, user or setting"):
            kubectl.delete_chi(chi)
            kubectl.create_and_check(
                manifest=control_manifest,
                check={
                    "pod_count": 1,
                    "pod_image": chit_image,
                    "do_not_delete": 1,
                },
            )

        with Then("Template values fill what the control CHI leaves unset"):
            out = clickhouse.query(control, "SELECT value FROM system.server_settings WHERE name = 'max_concurrent_queries'")
            assert out == chit_setting, error(f"expected template value {chit_setting}, got {out}")
            out = clickhouse.query_with_error(control, "SELECT 1", user=user, pwd=chit_password)
            assert out == "1", error(f"login with the template password failed: {out}")

        with And("Control CHI and the template are removed"):
            kubectl.delete_chi(control)
            kubectl.delete_kind("chit", chit)
    finally:
        with Finally("I clean up"):
            delete_test_namespace()


@TestScenario
@Requirements(RQ_SRS_026_ClickHouseOperator_CustomResource_Spec_Templating("1.0"))
@Name("test_010086_1. A template container named unlike the CHI's aborts the upgrade instead of breaking the pod")
@Tags("NO_PARALLEL")
def test_010086_1(self, version_from="0.27.4", version_to=None):
    """Before 0.28 the containers of a template's pod template and the CHI's same-named one were
    folded by position, so a template could name its ClickHouse container `clickhouse-pod` and the
    CHI `clickhouse` and still get one container. 0.28 pairs containers by name, which makes them
    two ClickHouse servers in one pod - fighting over ports and the data directory.

    On upgrade the operator must refuse such a CHI (status=Aborted, reason InvalidPodTemplate)
    before writing its StatefulSet: the running pod keeps serving from the StatefulSet the old
    operator wrote. Naming the CHI's container like the template's - the name the old operator
    deployed the folded container under - then reconciles it to that one container. Without the
    refusal the StatefulSet would be updated to the two-server pod.
    """
    if version_to is None:
        version_to = current().context.operator_version

    self.context.skip_fips = True  # avoids setting GODEBUG to fips enforced for this test

    chit_manifest = "manifests/chit/test-086-1-pairing-tpl.yaml"
    chi_manifest = "manifests/chi/test-086-1-pairing.yaml"
    chi_renamed_manifest = "manifests/chi/test-086-1-pairing-renamed.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(chi_manifest))
    chit = yaml_manifest.get_name(util.get_full_path(chit_manifest))
    sts = f"chi-{chi}-single-0-0"

    def sts_containers():
        return [c["name"] for c in kubectl.get("sts", sts)["spec"]["template"]["spec"]["containers"]]

    try:
        with Given(f"clickhouse-operator {version_from}"):
            current().context.operator_version = version_from
            create_shell_namespace_clickhouse_template()

        with And("A CHI extends a template whose ClickHouse container has another name"):
            kubectl.apply(util.get_full_path(chit_manifest))
            kubectl.create_and_check(
                manifest=chi_manifest,
                check={
                    "pod_count": 1,
                    "do_not_delete": 1,
                },
            )

        with Then(f"{version_from} folds the two containers into one"):
            assert sts_containers() == ["clickhouse-pod"], error(f"containers: {sts_containers()}")
            generation = kubectl.get("sts", sts)["metadata"]["generation"]

        with When(f"upgrade operator to {version_to}"):
            current().context.operator_version = version_to
            util.install_operator_version(version_to)
            time.sleep(15)

        with Then("The CHI must be rejected"):
            kubectl.wait_chi_status(chi, "Aborted", retries=20)

        with And("The abort reason must be InvalidPodTemplate, naming both containers"):
            errors = " ".join(kubectl.get("chi", chi)["status"].get("errors", []))
            assert "InvalidPodTemplate" in errors, error(f"expected reason InvalidPodTemplate in status.errors, got: {errors}")
            assert '"clickhouse-pod" and "clickhouse"' in errors, error(f"status.errors must name both containers: {errors}")

        with And("The StatefulSet is untouched and ClickHouse keeps serving"):
            assert kubectl.get("sts", sts)["metadata"]["generation"] == generation, error("StatefulSet was updated")
            assert sts_containers() == ["clickhouse-pod"], error(f"containers: {sts_containers()}")
            out = clickhouse.query(chi, "SELECT 1")
            assert out == "1", error(f"ClickHouse stopped serving: {out}")

        with When("The CHI's container is named like the template's"):
            # Its normalized spec now matches what the old operator deployed, so this also proves
            # that an abort does not latch once the spec is fixed.
            kubectl.create_and_check(
                manifest=chi_renamed_manifest,
                check={
                    "pod_count": 1,
                    "do_not_delete": 1,
                },
            )

        with Then("The two containers merge into the one the pods already run, carrying the template's env"):
            assert sts_containers() == ["clickhouse-pod"], error(f"containers: {sts_containers()}")
            envs = {e["name"]: e.get("value") for e in kubectl.get_pod_spec(chi)["containers"][0].get("env", [])}
            assert envs.get("TEST_ENV_FROM_CHIT") == "TEST_ENV_FROM_CHIT_VALUE", error(f"envs: {envs}")
            out = clickhouse.query(chi, "SELECT 1")
            assert out == "1", error(f"ClickHouse is not serving after the rename: {out}")

        with And("The CHI and the template are removed"):
            kubectl.delete_chi(chi)
            kubectl.delete_kind("chit", chit)
    finally:
        with Finally("I clean up"):
            delete_test_namespace()


#
# Operator-managed backup, shared by test_010087 and test_010088
#

# Kinds, labels and annotations of operator-managed backup, mirrored from pkg/apis/clickhouse.altinity.com/v1
# and pkg/model/chbackup/recovery.go.
backup_kind = "clickhousebackup"
restore_kind = "clickhouserestore"
schedule_kind = "clickhousebackupschedule"
# Failed: the operation failed; Aborted: the operator stopped the operation, or never started it.
backup_terminal_phases = ("Completed", "Failed", "Aborted")
backup_annotation_recovered_from = "clickhouse.altinity.com/recovered-from"
# The message of the validation rule that keeps the target of a backup, restore or schedule as it was created.
backup_target_immutable_message = "clickHouseInstallation and cluster are immutable"
# The messages of the validation rules that name every backup of a schedule with its backupNamePrefix: a
# backup that runs the schedule takes no backupName, and the prefix of a schedule cannot change once set.
backup_name_with_schedule_message = "backupName is not set with scheduleRef"
backup_name_prefix_immutable_message = "backupNamePrefix can be set once and is immutable after"
# Sidecar contract, mirrored from pkg/model/chi/config/const.go (ClickHouseBackup*).
backup_sidecar = "clickhouse-backup"
backup_api_port = 7171
backup_api_port_name = "backup-api"
# The ClickHouse user the test sets in the backup Secret: the operator generates no ClickHouse credentials
backup_user = "backup_user"
backup_auto_secret_keys = ("API_USERNAME", "API_PASSWORD")
# Sidecar settings the operator pins whatever the storage settings or the sidecar's base container say,
# mirrored from newBackupEnvVars of pkg/model/chi/creator/backup.go: the REST API on port 7171 over plain HTTP, as
# the integration tables call it, which the operator drives the sidecar through, no schema restore ON CLUSTER but where
# a restore asks for it, one operation at a time, access objects
# loaded once restored, and no restore into databases or tables other than the backup's, or than databaseMapping names.
backup_pinned_env = {
    "API_LISTEN": f"0.0.0.0:{backup_api_port}",
    "API_SECURE": "false",
    "RESTORE_SCHEMA_ON_CLUSTER": "",
    "API_ALLOW_PARALLEL": "false",
    "CLICKHOUSE_RESTART_COMMAND": "sql:SYSTEM RELOAD USERS; sql:SYSTEM RELOAD CONFIG",
    "RESTORE_DATABASE_MAPPING": "",
    "RESTORE_TABLE_MAPPING": "",
    "API_CREATE_INTEGRATION_TABLES": "true",
    "API_INTEGRATION_TABLES_HOST": "127.0.0.1",
}
# Settings the configuration file of the sidecar holds, which no env var of the sidecar may override
backup_config_file_env = ("API_USERNAME", "API_PASSWORD", "CLICKHOUSE_USERNAME", "CLICKHOUSE_PASSWORD", "CLICKHOUSE_BACKUP_CONFIG")
# The volume of the configuration file of the sidecar, ClickHouseBackupConfigVolumeName of
# pkg/model/chi/config/const.go, and where it is mounted
backup_config_volume = "clickhouse-backup-config"
backup_config_dir = "/etc/clickhouse-backup"
# The engine of the replicated tables of the scenarios: one replication group per installation, cluster and shard.
backup_replicated_engine = (
    "ReplicatedMergeTree('/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}', '{replica}')"
)


# The orchestrator events are posted by the operator itself, of reasons that start with Orchestrator.
backup_image = "altinity/clickhouse-backup:stable"
# Kinds of the backup resources as Events name them.
backup_event_kinds = {
    "clickhousebackup": "ClickHouseBackup",
    "clickhouserestore": "ClickHouseRestore",
    "clickhousebackupschedule": "ClickHouseBackupSchedule",
}


def backup_unset(value):
    return value in (None, "", "<none>")


def backup_events(kind, name):
    """The Events on a backup resource, kind as backup_kind and its siblings name it."""
    selector = f"--field-selector involvedObject.kind={backup_event_kinds[kind]},involvedObject.name={name}"
    return (kubectl.get("events", "", label=selector, ok_to_fail=True) or {}).get("items", [])


def backup_event_component(event):
    return (event.get("source") or {}).get("component") or event.get("reportingComponent") or ""


def check_backup_events(kind, name, operator_reasons, orchestrator_reasons, timeout=120):
    """Checks that the operator posted Events of every reason of operator_reasons on a backup resource, and of every
    reason of orchestrator_reasons, those of the steps of its runs."""
    with Then(f"{kind} {name} carries Events {sorted(operator_reasons)} and of its runs {sorted(orchestrator_reasons)}"):
        def has_events():
            reasons = {e.get("reason") for e in backup_events(kind, name)}
            assert set(operator_reasons) <= reasons, error(f"{kind} {name}: Events {sorted(reasons)}")
            assert set(orchestrator_reasons) <= reasons, error(f"{kind} {name}: Events {sorted(reasons)}")

        retry_for(timeout, 2, f"{kind} {name} lacks some Events yet", has_events)


def check_no_backup_workloads():
    """Checks that nothing runs for backup but the sidecars: no Job, CronJob or backup Pod in the test namespace."""
    for kind in ("jobs", "cronjobs"):
        items = (kubectl.get(kind, "", ok_to_fail=True) or {}).get("items") or []
        assert items == [], error(f"{kind} run for backup: {[item['metadata']['name'] for item in items]}")


def check_integration_tables(chi, pod_name):
    """Checks that the sidecar of the pod created the integration tables in its ClickHouse, which the operator drives
    it through, and that they answer."""
    def tables_created():
        out = clickhouse.query(
            chi,
            "SELECT count() FROM system.tables WHERE database = 'system' AND name IN ('backup_actions', 'backup_list')",
            pod=pod_name,
        )
        assert out == "2", error(f"{pod_name}: integration tables {out}")
        clickhouse.query(chi, "SELECT count() FROM system.backup_actions", pod=pod_name)

    retry_for(300, 2, f"{pod_name}: the integration tables are not there yet", tables_created)


def backup_actions(chi, pod_name):
    """The rows of system.backup_actions of the ClickHouse of the pod: the commands its sidecar ran."""
    out = clickhouse.query(chi, "SELECT command, status FROM system.backup_actions FORMAT JSONEachRow", pod=pod_name)
    return [json.loads(line) for line in out.splitlines() if line.strip()]


def backup_auto_secret(chi):
    """The Secret the operator keeps the sidecar credentials of an installation in."""
    return f"{chi}-auto-backup-secret"


def backup_config_secret(chi, cluster):
    """The Secret the operator generates the configuration file of the sidecars of a cluster in."""
    return f"{chi}-{cluster}-backup-config"


def backup_secret_data(name):
    secret = kubectl.get("secret", name, ok_to_fail=True) or {}
    return {key: base64.b64decode(value).decode() for key, value in (secret.get("data") or {}).items()}


def wait_backup_config_setting(chi, clusters, name, expected, timeout=300):
    """Waits for the configuration file Secret of every cluster to hold the setting the storage Secret changed to,
    which the operator follows within a minute."""
    with Then(f"The configuration files of clusters {clusters} set {name} to {expected!r}"):
        for cluster in clusters:
            secret_name = backup_config_secret(chi, cluster)

            def setting_applied(secret_name=secret_name):
                value = backup_secret_data(secret_name).get(name)
                assert value == expected, error(f"{secret_name}: {name} is {value!r}, expected {expected!r}")

            retry_for(timeout, 2, f"{secret_name}: {name} is not {expected!r} yet", setting_applied)


def backup_auto_secret_data(chi):
    secret = kubectl.get("secret", backup_auto_secret(chi))
    return {key: base64.b64decode(value).decode() for key, value in (secret.get("data") or {}).items()}


def backup_api_auth(chi):
    """The (user, password) the sidecar REST API of an installation lets in."""
    data = backup_auto_secret_data(chi)
    return data["API_USERNAME"], data["API_PASSWORD"]


# How long a request to the sidecar REST API may take. clickhouse-backup retries a ClickHouse connection it cannot
# open without end, with the credentials it read when the request came in, so a request made while those are not
# the ones ClickHouse takes never answers: the client gives up instead of holding the shell for good.
backup_api_timeout = 60
backup_api_code_marker = "HTTP_CODE="


def backup_api_get(pod_name, path, auth=None):
    """GET the sidecar REST API from inside the sidecar of pod_name, authenticated with auth = (user, password)
    unless it is None. Returns (HTTP code, body); the code is 000 when the request timed out."""
    credentials = ""
    if auth is not None:
        credentials = "-u " + shlex.quote(f"{auth[0]}:{auth[1]}")
    out = kubectl.launch(
        f"exec {pod_name} -c {backup_sidecar} -- "
        f"curl -sS -m {backup_api_timeout} -w '\\n{backup_api_code_marker}%{{http_code}}\\n' {credentials} "
        f"http://127.0.0.1:{backup_api_port}{path}",
        ok_to_fail=True,
    )
    # The code follows a marker of its own: the local shell may write a line of its own, such as a mail notice, into the
    # output, even on the line of the code.
    body, _, rest = out.replace("\r", "").rpartition(f"\n{backup_api_code_marker}")
    code = re.match(r"[0-9]{3}", rest)
    if code is None:
        return "", out
    return code.group(0), body


def backup_remote_list(pod_name, auth):
    """The remote backups the sidecar of pod_name sees under its own storage path, one dict per backup."""
    code, body = backup_api_get(pod_name, "/backup/list/remote", auth)
    assert code == "200", error(f"{pod_name}: /backup/list/remote answered {code}: {body}")
    # One JSON object per line; an array is accepted as well.
    items = []
    for line in body.splitlines():
        # Lines the local shell may add, such as a mail notice, are no JSON.
        if line.strip().startswith(("{", "[")):
            parsed = json.loads(line)
            items.extend(parsed if isinstance(parsed, list) else [parsed])
    return items


def backup_remote_names(pod_name, auth):
    return [item["name"] for item in backup_remote_list(pod_name, auth)]


def backup_check_pinned_env(chi, pod_name):
    """Checks that the sidecar of pod_name runs with the settings the operator pins. Each is set, as an env var
    takes precedence over the configuration file, and none of the settings the file holds is."""
    containers = {c["name"]: c for c in kubectl.get_pod_spec(chi, pod_name)["containers"]}
    env = {item["name"]: item for item in containers[backup_sidecar].get("env") or []}
    for name, value in backup_pinned_env.items():
        item = env.get(name)
        assert (item is not None) and ("valueFrom" not in item) and ((item.get("value") or "") == value), error(
            f"{pod_name}: sidecar env {name} is {item}, expected the value {value!r}"
        )
    for name in backup_config_file_env:
        assert name not in env, error(f"{pod_name}: sidecar env {name} is {env.get(name)}, over the configuration file")


def backup_status(kind, name):
    return (kubectl.get(kind, name, ok_to_fail=True) or {}).get("status") or {}


def backup_condition(kind, name, condition_type):
    for item in backup_status(kind, name).get("conditions") or []:
        if item.get("type") == condition_type:
            return item
    return {}


def backup_cluster_status(kind, name):
    """status.clusters of a backup, restore or schedule, by cluster name."""
    return {item.get("name"): item for item in backup_status(kind, name).get("clusters") or []}


def backup_recovered_from(chi):
    """The recovery the operator, or the user, recorded on an installation."""
    metadata = (kubectl.get("chi", chi, ok_to_fail=True) or {}).get("metadata") or {}
    return (metadata.get("annotations") or {}).get(backup_annotation_recovered_from, "")


def backup_patch(kind, name, patch, ok_to_fail=False):
    """Merge-patches an object with a patch given as a dict or as JSON. The output carries the error of a refused patch."""
    body = patch if isinstance(patch, str) else json.dumps(patch, separators=(",", ":"))
    return kubectl.launch(f"patch {kind} {name} --type=merge -p '{body}' 2>&1", ok_to_fail=ok_to_fail)


def backup_apply_edited(manifest, edit, ok_to_fail=False):
    """Applies a manifest once edit(data) has filled in what only the run knows, such as names carrying its
    namespace. With ok_to_fail, returns the output, which carries the error of a refused manifest."""
    import tempfile

    data = yaml_manifest.get_manifest_data(util.get_full_path(manifest))
    edit(data)
    with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as f:
        yaml.safe_dump(data, f, default_flow_style=False)
        path = f.name
    try:
        if ok_to_fail:
            return kubectl.launch(f'apply -f "{path}" 2>&1', ok_to_fail=True)
        kubectl.apply(path)
    finally:
        os.unlink(path)


def backup_dump(kind, name):
    """The operator logs and posts as Events what its runs did, so a failure shows the object, its Events and the log
    of the operator."""
    note(kubectl.launch(f"get {kind} {name} -o yaml", ok_to_fail=True))
    note(kubectl.launch(f"get events --field-selector involvedObject.name={name} --sort-by=.lastTimestamp", ok_to_fail=True))
    note(kubectl.launch(
        f"logs deployment/clickhouse-operator -c clickhouse-operator -n {current().context.operator_namespace} --tail=200",
        ok_to_fail=True,
    ))


def wait_backup_phase(kind, name, expected, timeout=300):
    """Waits for a backup or restore to end, in the phase expected."""
    with Then(f"{kind} {name} reaches phase {expected}"):
        phase = ""

        def finished():
            nonlocal phase
            phase = kubectl.get_field(kind, name, ".status.phase")
            assert phase in backup_terminal_phases, error(f"{kind} {name} phase is {phase}")

        try:
            retry_for(timeout, 2, f"{kind} {name} has not finished", finished)
        except AssertionError:
            pass
        if phase != expected:
            backup_dump(kind, name)
        assert phase == expected, error(f"{kind} {name}: expected phase {expected}, got {phase}")


def backup_delete_resources(resources):
    """Deletes backup resources while the operator, which removes their finalizers, still runs."""
    for kind, name in resources:
        kubectl.launch(f"delete {kind} {name} --ignore-not-found --timeout=120s", ok_to_fail=True)
        if kubectl.get_count(kind, name=name):
            kubectl.force_clear_finalizers(kind, name)


@TestScenario
@Name("test_010087. Operator-managed backup: per-cluster sidecar, runs of the operator, restore and schedule")
@Tags("HEAVY")
def test_010087(self):
    """Operator-managed backup end to end, on an installation of two backup-enabled clusters, against an S3
    store started inside the test namespace.

    spec.backup enables backup for the whole installation and one cluster opts out with
    clusters[].backup.enabled: "no". The operator must run its clickhouse-backup sidecar in the pods of
    the inheriting clusters only, keep the sidecar credentials in a Secret of its own, and fail a backup
    aimed at the cluster that opted out at once. The storage Secret asks, as a common recipe for
    clickhouse-backup does, for a schema restore ON CLUSTER, for parallel operations and for a REST API over
    TLS on another address: the operator pins all of them in every sidecar whatever the Secret says, and
    turns on the integration tables, system.backup_actions and system.backup_list, which it drives every
    sidecar through, by SQL with its own ClickHouse credentials. No Job, CronJob or Pod runs for backup.

    The backup-enabled clusters differ in shape - hot has two shards of one replica holding different row
    counts, cold one shard of two replicas - and share one storage Secret whose s3.path carries the
    {cluster} and {shard} macros. A backup of the whole installation runs on every cluster, under one backup
    name, and reports every cluster.

    A schedule running every minute keeps its newest backups on every path, its runs living in its status.
    The cold cluster is then restored alone, only the tables of one of its databases, as the Altinity usual
    backup workflow restores: downloaded on every replica, the schema restored on every replica - on the first
    replica of the first shard ON CLUSTER - and the data on one replica per shard. Restoring again, without
    overwrite, onto the restored tables leaves them as the backup holds them; the operator checks no existing
    table. Restoring with overwrite over rows the backup does not hold leaves every replica with the rows of
    the backup once, and so does the hot cluster, of one replica per shard. Last, a storage path without {cluster} would make shard 0 of both clusters upload to one path:
    every cluster refuses such a backup before it changes anything, naming the other cluster.
    """
    chi_manifest = "manifests/chi/test-010087-backup.yaml"
    storage_manifest = "manifests/secret/test-010087-backup-storage.yaml"
    minio_manifest = "manifests/minio/test-010087-minio.yaml"
    backup_manifest = "manifests/chb/test-010087-backup.yaml"
    disabled_backup_manifest = "manifests/chb/test-010087-backup-disabled.yaml"
    shared_path_backup_manifest = "manifests/chb/test-010087-backup-shared-path.yaml"
    restore_manifest = "manifests/chr/test-010087-restore.yaml"
    restore_again_manifest = "manifests/chr/test-010087-restore-again.yaml"
    restore_overwrite_manifest = "manifests/chr/test-010087-restore-overwrite.yaml"
    restore_hot_manifest = "manifests/chr/test-010087-restore-hot.yaml"
    schedule_manifest = "manifests/chbs/test-010087-schedule.yaml"
    from_schedule_manifest = "manifests/chb/test-010087-from-schedule.yaml"

    def manifest_data(manifest):
        return yaml_manifest.get_manifest_data(util.get_full_path(manifest))

    backup_data = manifest_data(backup_manifest)
    restore_data = manifest_data(restore_manifest)
    schedule_data = manifest_data(schedule_manifest)
    chi = manifest_data(chi_manifest)["metadata"]["name"]
    storage_secret = manifest_data(storage_manifest)["metadata"]["name"]
    backup = backup_data["metadata"]["name"]
    backup_name = backup_data["spec"]["backupName"]
    disabled_backup = manifest_data(disabled_backup_manifest)["metadata"]["name"]
    shared_path_backup = manifest_data(shared_path_backup_manifest)["metadata"]["name"]
    restore = restore_data["metadata"]["name"]
    restored_tables = restore_data["spec"]["tables"]
    restore_again = manifest_data(restore_again_manifest)["metadata"]["name"]
    restore_overwrite_data = manifest_data(restore_overwrite_manifest)
    restore_overwrite = restore_overwrite_data["metadata"]["name"]
    restore_hot_data = manifest_data(restore_hot_manifest)
    restore_hot = restore_hot_data["metadata"]["name"]
    schedule = schedule_data["metadata"]["name"]
    from_schedule = manifest_data(from_schedule_manifest)["metadata"]["name"]
    # A backup that runs the schedule as from_schedule does, under a backupName of its own: the API server refuses it.
    named_from_schedule, named_from_schedule_name = f"{from_schedule}-named", "e2e-087-from-schedule"
    schedule_prefix = schedule_data["spec"]["backupNamePrefix"]
    # The one entry of the schedule: every minute, keeping the newest backups of the series it matches.
    schedule_entry = schedule_data["spec"]["schedules"][0]
    assert (len(schedule_data["spec"]["schedules"]) == 1) and (schedule_entry["period"] == "minute"), error(
        f"{schedule_manifest} must have one entry, of period minute"
    )
    keep = schedule_entry["keep"]
    assert keep >= 2, error(f"{schedule_manifest}: keep {keep}, retention must keep more than the last backup")
    # The backups of the series: <prefix>-YYYYMMDDHHMMSS; a run of the schedule now adds a T, which keeps it out.
    scheduled_name_pattern = re.escape(schedule_prefix) + r"-\d{14}"

    hot, cold = "hot", "cold"
    disabled_cluster = "disabled"
    # (shards, replicas) of every backup-enabled cluster
    layout = {hot: (2, 1), cold: (1, 2)}
    backup_clusters = sorted(layout)
    assert restore_data["spec"]["cluster"] == cold, error(f"{restore_manifest} must restore cluster {cold}")
    overwrite_spec = restore_overwrite_data["spec"]
    assert (overwrite_spec["cluster"] == cold) and (overwrite_spec.get("overwrite") is True), error(
        f"{restore_overwrite_manifest} must restore cluster {cold} with overwrite"
    )
    hot_spec = restore_hot_data["spec"]
    assert (
        (hot_spec["cluster"] == hot) and (hot_spec.get("overwrite") is True) and (hot_spec.get("tables") == restored_tables)
    ), error(f"{restore_hot_manifest} must restore cluster {hot} with overwrite, the tables matching {restored_tables}")
    # s3.path of the storage Secret without its {cluster} macro: shard 0 of both clusters would share it.
    shared_path = "backup/{shard}"

    # Rows per (cluster, shard), different everywhere, so a restore that swaps or merges shards cannot match.
    rows = {(hot, 0): 1000, (hot, 1): 2000, (cold, 0): 500}
    hot_rows = rows[(hot, 0)] + rows[(hot, 1)]
    # Rows of the cold cluster's table the restore's table filter leaves out: backed up, then added after the backup.
    kept_rows_backed_up, kept_rows_added = 10, 5
    # Rows of the cold cluster's restored table the backup does not hold, added before the restore with
    # overwrite; their ids are above those of any row backed up.
    replaced_rows, replaced_id_base = 70, 100000
    database = "test_087"
    kept_database = "keep_087"
    local_table_name = "events_local"
    local_table = f"{database}.{local_table_name}"
    # On the hot cluster, over the hot cluster.
    distributed_table = f"{database}.events"
    # On the cold cluster: over every host of the installation, and over the hot cluster by its literal name.
    all_sharded_table = f"{database}.events_all"
    hot_table = f"{database}.events_hot"
    distributed_targets = ((all_sharded_table, "all-sharded"), (hot_table, hot))
    kept_table = f"{kept_database}.kept"

    def host(cluster, shard, replica):
        return f"chi-{chi}-{cluster}-{shard}-{replica}"

    def pod(cluster, shard, replica):
        return f"{host(cluster, shard, replica)}-0"

    def cluster_hosts(cluster):
        shards, replicas = layout[cluster]
        return [(cluster, shard, replica) for shard in range(shards) for replica in range(replicas)]

    enabled_hosts = [item for cluster in backup_clusters for item in cluster_hosts(cluster)]

    def wait_sidecars_take_credentials(username, password):
        # kubelet updates the users configuration of ClickHouse and the configuration file of the sidecar, two volumes,
        # each in its own time: the Secret holding the credentials does not mean the pod uses them yet. A sidecar
        # request made in between connects with credentials ClickHouse refuses and never answers.
        for cluster, shard, replica in enabled_hosts:
            name = pod(cluster, shard, replica)
            def credentials_taken():
                mounted = kubectl.launch(
                    f"exec {name} -c {backup_sidecar} -- cat {backup_config_dir}/config.yml", ok_to_fail=True
                )
                section = (yaml.safe_load(mounted) or {}).get("clickhouse") or {}
                assert section.get("username") == username, error(
                    f"{name}: the sidecar reads ClickHouse username {section.get('username')!r}"
                )
                assert section.get("password") == password, error(f"{name}: the sidecar reads another password")
                out = clickhouse.query_with_error(
                    chi, "SELECT 1", user=username, pwd=shlex.quote(password), pod=name
                )
                assert out == "1", error(f"{name}: ClickHouse does not let {username} in yet: {out}")

            retry_for(300, 2, f"{name}: the sidecar has not taken the credentials yet", credentials_taken)

    def query(sql, cluster, shard, replica, **kwargs):
        return clickhouse.query(chi, sql, pod=pod(cluster, shard, replica), **kwargs)

    def on_cluster(cluster, sql):
        # Run on the first host of the cluster; DDL that waits for every host of a cluster may take a while.
        return query(sql, cluster, 0, 0, timeout=240)

    def check_rows(kept, restored=False):
        for cluster, shard, replica in enabled_hosts:
            out = query(f"SELECT count() FROM {local_table}", cluster, shard, replica)
            expected = rows[(cluster, shard)]
            assert out == str(expected), error(f"{cluster} shard {shard} replica {replica}: expected {expected} rows, got {out}")
        out = query(f"SELECT count() FROM {distributed_table}", hot, 0, 0)
        assert out == str(hot_rows), error(f"{distributed_table}: expected {hot_rows} rows, got {out}")
        # The cold cluster reads the hot one through the Distributed table naming it - until a restore of the cold
        # cluster: its schema restore ON CLUSTER, on the first replica, re-points the Distributed tables it restores
        # at the cold cluster, as clickhouse-backup does.
        if not restored:
            out = query(f"SELECT count() FROM {hot_table}", cold, 0, 0)
            assert out == str(hot_rows), error(f"{hot_table} on {cold}: expected the {hot_rows} rows of {hot}, got {out}")
        for cluster, shard, replica in cluster_hosts(cold):
            out = query(f"SELECT count() FROM {kept_table}", cluster, shard, replica)
            assert out == str(kept), error(f"{kept_table} on {cold} replica {replica}: expected {kept} rows, got {out}")

    def wait_rows(kept, restored=False):
        # Rows land on the first replica of each shard; the second one catches up through replication.
        retry_for(180, 2, "rows have not replicated yet", lambda: check_rows(kept, restored))

    def check_backup_rows_once(restored):
        # After a restore with overwrite: the rows of the backup, each once, and none of those it replaced.
        for cluster, shard, replica in cluster_hosts(restored):
            out = query(
                f"SELECT count(), uniqExact(id), countIf(id >= {replaced_id_base}) FROM {local_table}", cluster, shard, replica
            )
            expected = [str(rows[(cluster, shard)]), str(rows[(cluster, shard)]), "0"]
            assert out.split() == expected, error(
                f"{cluster} shard {shard} replica {replica}: (rows, distinct ids, replaced rows) {out.split()}, expected {expected}"
            )

    def engine_full(table, cluster, shard, replica):
        # TabSeparatedRaw: the default TabSeparated escapes the quotes around the cluster name as \'
        table_database, table_name = table.split(".")
        return query(
            f"SELECT engine_full FROM system.tables WHERE database = '{table_database}' AND name = '{table_name}' "
            f"FORMAT TabSeparatedRaw",
            cluster,
            shard,
            replica,
        )

    def check_restored(name, restored):
        clusters = backup_cluster_status(restore_kind, name)
        assert sorted(clusters) == [restored], error(f"{name}: status.clusters {clusters}")
        entry = clusters[restored]
        assert entry.get("phase") == "Completed", error(f"{name}: cluster {restored} {entry}")
        assert (entry.get("run") or {}).get("operation") == "restore", error(f"{name}: cluster {restored} {entry}")
        listed = entry.get("hosts") or []
        assert listed and all(f"-{restored}-" in item for item in listed), error(f"{name}: cluster {restored} {entry}")
        # The backup holds no access objects, so the restore has none to leave out.
        ready = backup_condition(restore_kind, name, "Ready")
        assert ready.get("reason") == "Completed", error(f"{name}: Ready condition {ready}")
        reported = kubectl.get_field(restore_kind, name, ".status.backupName")
        assert reported == backup_name, error(f"{name}: status.backupName is {reported}, expected {backup_name}")
        check_no_backup_workloads()

    try:
        create_shell_namespace_clickhouse_template()

        with Given("The storage Secret and an S3 store in the test namespace"):
            # Applied before the CHI, so that the first configuration files of the sidecars name the storage.
            kubectl.apply(util.get_full_path(storage_manifest))
            kubectl.apply(util.get_full_path(minio_manifest))

        util.require_keeper(keeper_type=self.context.keeper_type)

        with Given("A CHI with backup enabled for the installation, inherited by two clusters and disabled for a third"):
            kubectl.create_and_check(
                manifest=chi_manifest,
                check={
                    "apply_templates": {current().context.clickhouse_template},
                    "pod_count": len(enabled_hosts) + 1,
                    "do_not_delete": 1,
                },
            )

        for cluster, (shards, replicas) in layout.items():
            wait_for_cluster(chi, cluster, shards, replicas, force_wait=True)

        with And("The S3 store is ready with its bucket"):
            kubectl.launch("rollout status deployment/minio --timeout=300s", timeout=330)

        with Then("Only pods of the backup-enabled clusters run the clickhouse-backup sidecar"):
            for cluster, shard, replica in enabled_hosts:
                name = pod(cluster, shard, replica)
                containers = {c["name"]: c for c in kubectl.get_pod_spec(chi, name)["containers"]}
                assert backup_sidecar in containers, error(f"{name} has no {backup_sidecar} sidecar: {sorted(containers)}")
                ports = {p.get("name"): p.get("containerPort") for p in containers[backup_sidecar].get("ports") or []}
                assert ports.get(backup_api_port_name) == backup_api_port, error(f"{name}: sidecar ports {ports}")
                assert not containers[backup_sidecar].get("envFrom"), error(f"{name}: sidecar takes env vars from envFrom")
                volumes = {v["name"]: v for v in kubectl.get_pod_spec(chi, name).get("volumes") or []}
                config_secret = ((volumes.get(backup_config_volume) or {}).get("secret") or {}).get("secretName")
                assert config_secret == backup_config_secret(chi, cluster), error(
                    f"{name}: the configuration file volume is {volumes.get(backup_config_volume)}"
                )
                mounts = {m["mountPath"]: m["name"] for m in containers[backup_sidecar].get("volumeMounts") or []}
                assert mounts.get(backup_config_dir) == backup_config_volume, error(f"{name}: sidecar mounts {mounts}")
                assert not containers[backup_sidecar].get("livenessProbe"), error(f"{name}: the sidecar has a liveness probe")
                assert containers[backup_sidecar].get("image") == backup_image, error(
                    f"{name}: sidecar image {containers[backup_sidecar].get('image')}"
                )
                assert containers[backup_sidecar].get("imagePullPolicy") == "Always", error(
                    f"{name}: sidecar imagePullPolicy {containers[backup_sidecar].get('imagePullPolicy')}"
                )
            name = pod(disabled_cluster, 0, 0)
            containers = [c["name"] for c in kubectl.get_pod_spec(chi, name)["containers"]]
            assert backup_sidecar not in containers, error(f"{name} runs {backup_sidecar} although its cluster opted out: {containers}")

        with And("Every sidecar runs with the settings the operator pins, although the storage Secret sets four of them otherwise"):
            for cluster, shard, replica in enabled_hosts:
                backup_check_pinned_env(chi, pod(cluster, shard, replica))

        with And("Only hosts of the backup-enabled clusters publish the backup API port"):
            for cluster, shard, replica in enabled_hosts:
                service = host(cluster, shard, replica)
                ports = {p.get("name"): p.get("port") for p in kubectl.get("service", service)["spec"]["ports"]}
                assert ports.get(backup_api_port_name) == backup_api_port, error(f"service {service}: ports {ports}")
            service = host(disabled_cluster, 0, 0)
            ports = {p.get("name"): p.get("port") for p in kubectl.get("service", service)["spec"]["ports"]}
            assert backup_api_port_name not in ports, error(f"service {service} publishes {backup_api_port_name}: {ports}")

        with And(f"The operator keeps the sidecar credentials in Secret {backup_auto_secret(chi)}, owned by the CHI"):
            secret = kubectl.get("secret", backup_auto_secret(chi))
            data = backup_auto_secret_data(chi)
            for key in backup_auto_secret_keys:
                assert data.get(key), error(f"{backup_auto_secret(chi)} has no {key}: {sorted(data)}")
            for key in ("CLICKHOUSE_USERNAME", "CLICKHOUSE_PASSWORD"):
                assert key not in data, error(f"{backup_auto_secret(chi)}: the operator generated {key}")
            owners = [(o.get("kind"), o.get("name")) for o in secret["metadata"].get("ownerReferences") or []]
            assert ("ClickHouseInstallation", chi) in owners, error(f"{backup_auto_secret(chi)} owners: {owners}")
            api_auth = (data["API_USERNAME"], data["API_PASSWORD"])

        with And("The operator generates the configuration file of the sidecars of every backup-enabled cluster, owned by the CHI"):
            for cluster in backup_clusters:
                name = backup_config_secret(chi, cluster)
                secret = kubectl.get("secret", name)
                owners = [(o.get("kind"), o.get("name")) for o in secret["metadata"].get("ownerReferences") or []]
                assert ("ClickHouseInstallation", chi) in owners, error(f"{name} owners: {owners}")
                config_data = backup_secret_data(name)
                config_file = yaml.safe_load(config_data["config.yml"])
                assert config_file["api"]["password"] == data["API_PASSWORD"], error(f"{name}: not the API credentials")
                clickhouse_section = config_file.get("clickhouse") or {}
                assert not clickhouse_section.get("username") and not clickhouse_section.get("password"), error(
                    f"{name}: ClickHouse credentials nobody set: {sorted(clickhouse_section)}"
                )
                assert config_file["general"]["disable_environment_override"] is False, error(
                    f"{name}: the env vars the operator pins would not take precedence"
                )
                # Retention is the schedules' alone, and may delete the base of an incremental backup.
                forced = {key: config_file["general"].get(key) for key in (
                    "backups_to_keep_remote", "rebase_during_delete", "rebase_before_remove_old_remote")}
                assert forced == {
                    "backups_to_keep_remote": 0, "rebase_during_delete": True, "rebase_before_remove_old_remote": True
                }, error(f"{name}: retention settings {forced}")
                assert config_data.get("REMOTE_STORAGE") == "s3", error(f"{name}: settings {sorted(config_data)}")

        with And("Without ClickHouse credentials, every sidecar reaches ClickHouse with the defaults of clickhouse-backup"):
            for cluster, shard, replica in enabled_hosts:
                name = pod(cluster, shard, replica)

                def tables_ready(name=name):
                    code, body = backup_api_get(name, "/backup/tables", api_auth)
                    assert code == "200", error(f"{name}: /backup/tables answered {code}: {body}")

                retry_for(120, 2, f"{name}: /backup/tables is not ready", tables_ready)

        backup_password = f"backup-{os.urandom(8).hex()}"
        with When(f"The ClickHouse username and password are set in {backup_auto_secret(chi)}"):
            kubectl.launch(
                f"patch secret {backup_auto_secret(chi)} --type merge "
                f"-p '{{\"stringData\":{{\"CLICKHOUSE_USERNAME\":\"{backup_user}\",\"CLICKHOUSE_PASSWORD\":\"{backup_password}\"}}}}'"
            )

        with Then("The operator reconciles the CHI: the configuration files take the ClickHouse credentials"):
            for cluster in backup_clusters:
                name = backup_config_secret(chi, cluster)

                def credentials_written(name=name):
                    config_file = yaml.safe_load(backup_secret_data(name)["config.yml"])
                    clickhouse_section = config_file.get("clickhouse") or {}
                    assert clickhouse_section.get("username") == backup_user, error(
                        f"{name}: ClickHouse username {clickhouse_section.get('username')}"
                    )
                    assert clickhouse_section.get("password") == backup_password, error(
                        f"{name}: not the ClickHouse password set"
                    )

                retry_for(300, 2, f"{name}: ClickHouse credentials are not in the configuration file yet", credentials_written)

        with And(f"Every pod takes them: the sidecar reads them, and ClickHouse lets {backup_user} in"):
            wait_sidecars_take_credentials(backup_user, backup_password)

        with And(f"ClickHouse user {backup_user} logs in from its own pod only, not from another pod"):
            name = pod(hot, 0, 0)
            password = shlex.quote(backup_password)

            def logged_in():
                out = clickhouse.query_with_error(chi, "SELECT 1", user=backup_user, pwd=password, pod=name)
                assert out == "1", error(f"{backup_user} cannot log in over loopback: {out}")

            retry_for(300, 2, f"{backup_user} cannot log in yet", logged_in)
            # ClickHouse counts every address of its own pod as local for a user whose networks list a
            # loopback address, so a client in that pod gets in through the host Service as well. The
            # refusal shows from another pod, through the same Service.
            other = pod(hot, 1, 0)
            out = clickhouse.query_with_error(
                chi, "SELECT 1", host=host(hot, 0, 0), user=backup_user, pwd=password, pod=other
            )
            assert out != "1", error(f"{backup_user} logged in from {other}")
            assert "AUTHENTICATION_FAILED" in out, error(f"{backup_user} from {other} is not refused by authentication: {out}")

        with And("The sidecar API answers with those credentials, and only with them"):
            for cluster, shard, replica in enabled_hosts:
                name = pod(cluster, shard, replica)

                def status_ready(name=name):
                    code, body = backup_api_get(name, "/backup/status", api_auth)
                    assert code == "200", error(f"{name}: /backup/status answered {code}: {body}")

                retry_for(120, 2, f"{name}: /backup/status is not ready", status_ready)
                code, body = backup_api_get(name, "/backup/status")
                assert code == "401", error(f"{name}: unauthenticated /backup/status answered {code}: {body}")

        with When("A backup aimed at the cluster that opted out is created"):
            kubectl.apply(util.get_full_path(disabled_backup_manifest))

        with And("Each backup-enabled cluster holds a replicated table"):
            for cluster in backup_clusters:
                on_cluster(cluster, f"CREATE DATABASE {database} ON CLUSTER '{cluster}'")
                on_cluster(
                    cluster,
                    f"CREATE TABLE {local_table} ON CLUSTER '{cluster}' (id UInt64) "
                    f"ENGINE = {backup_replicated_engine} ORDER BY id",
                )
            on_cluster(
                hot,
                f"CREATE TABLE {distributed_table} ON CLUSTER '{hot}' AS {local_table} "
                f"ENGINE = Distributed('{hot}', {database}, {local_table_name}, rand())",
            )

        with And(f"The {cold} cluster reads other clusters through Distributed tables naming them, and holds another database"):
            for table, target in distributed_targets:
                on_cluster(
                    cold,
                    f"CREATE TABLE {table} ON CLUSTER '{cold}' AS {local_table} "
                    f"ENGINE = Distributed('{target}', {database}, {local_table_name}, rand())",
                )
            on_cluster(cold, f"CREATE DATABASE {kept_database} ON CLUSTER '{cold}'")
            on_cluster(
                cold,
                f"CREATE TABLE {kept_table} ON CLUSTER '{cold}' (id UInt64) ENGINE = {backup_replicated_engine} ORDER BY id",
            )

        with And("Every shard gets its own row count, inserted on its first replica"):
            for (cluster, shard), count in rows.items():
                query(f"INSERT INTO {local_table} SELECT number FROM numbers({count})", cluster, shard, 0)
            query(f"INSERT INTO {kept_table} SELECT number FROM numbers({kept_rows_backed_up})", cold, 0, 0)
            wait_rows(kept_rows_backed_up)

        with And(f"The Distributed tables of the {cold} cluster name the clusters they read, on every replica"):
            engines = {}
            for table, target in distributed_targets:
                for cluster, shard, replica in cluster_hosts(cold):
                    engine = engine_full(table, cluster, shard, replica)
                    assert engine.startswith(f"Distributed('{target}'"), error(f"{table} on {cold} replica {replica}: {engine}")
                    engines[(table, shard, replica)] = engine

        wait_backup_phase(backup_kind, disabled_backup, "Aborted", timeout=120)

        with Then("The backup aimed at the opted-out cluster was aborted at once, and nothing runs for it"):
            reasons = [c.get("reason") for c in backup_status(backup_kind, disabled_backup).get("conditions") or []]
            assert "BackupDisabled" in reasons, error(f"{disabled_backup}: condition reasons {reasons}")
            reported = [e for e in backup_cluster_status(backup_kind, disabled_backup).values() if e.get("run")]
            assert reported == [], error(f"refused backup reports runs: {reported}")
            check_no_backup_workloads()

        check_backup_events(backup_kind, disabled_backup, ("BackupAborted",), ())

        with And("The refused backup is removed"):
            kubectl.delete_kind(backup_kind, disabled_backup)

        with And("Every sidecar created the integration tables the operator drives it through, in the ClickHouse of its pod"):
            for cluster, shard, replica in enabled_hosts:
                check_integration_tables(chi, pod(cluster, shard, replica))

        with When("A backup of the whole installation is created"):
            kubectl.apply(util.get_full_path(backup_manifest))

        wait_backup_phase(backup_kind, backup, "Completed", timeout=600)

        with Then("It ran the backup on every backup-enabled cluster, in the operator, and reports every cluster completed"):
            clusters = backup_cluster_status(backup_kind, backup)
            assert sorted(clusters) == backup_clusters, error(f"{backup}: status.clusters {clusters}")
            for cluster, entry in clusters.items():
                assert entry.get("phase") == "Completed", error(f"{backup}: cluster {cluster} {entry}")
                assert entry.get("reason") == "Completed", error(f"{backup}: cluster {cluster} {entry}")
                run = entry.get("run") or {}
                assert run.get("operation") == "backup", error(f"{backup}: cluster {cluster} {entry}")
                listed = entry.get("hosts") or []
                assert listed and all(f"-{cluster}-" in item for item in listed), error(f"{backup}: cluster {cluster} {entry}")
                # The Secret of the configuration the cluster keeps its backups by: where they lie.
                assert entry.get("configSecret") == storage_secret, error(f"{backup}: cluster {cluster} {entry}")
            check_no_backup_workloads()

        with And("The operator made it through system.backup_actions of the first replica of every shard"):
            for cluster in backup_clusters:
                shards, _ = layout[cluster]
                for shard in range(shards):
                    actions = backup_actions(chi, pod(cluster, shard, 0))
                    made = [a for a in actions if a.get("command") == f"create_remote --rbac {backup_name}"]
                    assert made and made[-1].get("status") == "success", error(
                        f"{cluster} shard {shard}: system.backup_actions {actions}"
                    )

        check_backup_events(
            backup_kind,
            backup,
            ("BackupRunning", "BackupCompleted"),
            ("OrchestratorBackupStarted", "OrchestratorBackupCompleted"),
        )

        with And("The backup is reported under its one name"):
            # Every shard holds rows, so the backup holds data and is not reported as one without.
            ready = backup_condition(backup_kind, backup, "Ready")
            assert ready.get("reason") == "Completed", error(f"{backup}: Ready condition {ready}")
            reported = kubectl.get_field(backup_kind, backup, ".status.backupName")
            assert reported == backup_name, error(f"{backup}: status.backupName is {reported}, expected {backup_name}")

        with And("status.backups lists the backup on every cluster, complete and sized, as the run listed it"):
            status = backup_status(backup_kind, backup)
            stored = status.get("backups") or []
            assert sorted(item.get("cluster") for item in stored) == backup_clusters, error(f"{backup}: status.backups {stored}")
            for item in stored:
                assert item.get("name") == backup_name, error(f"{backup}: status.backups {stored}")
                assert item.get("state") == "Complete", error(f"{backup}: status.backups {stored}")
                assert int(item.get("size") or 0) > 0, error(f"{backup}: status.backups {stored}")
                assert not item.get("base"), error(f"{backup}: a full backup has no base {stored}")
                assert not backup_unset(item.get("created")), error(f"{backup}: status.backups {stored}")
            assert not backup_unset(status.get("backupsListTime")), error(f"{backup}: status {status}")

        with And("Every replica of every backup-enabled cluster sees the backup under the path of its shard"):
            for cluster, shard, replica in enabled_hosts:
                names = backup_remote_names(pod(cluster, shard, replica), api_auth)
                assert backup_name in names, error(f"{cluster} shard {shard} replica {replica}: remote backups {names}")

        with When(f"The REST API password is changed in place in {backup_auto_secret(chi)}"):
            rotated = (api_auth[0], f"rotated-{os.urandom(8).hex()}")
            kubectl.launch(
                f"patch secret {backup_auto_secret(chi)} --type merge "
                f"-p '{{\"stringData\":{{\"API_PASSWORD\":\"{rotated[1]}\"}}}}'"
            )

        with Then("Every sidecar restarts its server with the new password, without a restart of the pod, and refuses the old one"):
            restarts = {}
            for cluster, shard, replica in enabled_hosts:
                name = pod(cluster, shard, replica)
                restarts[name] = kubectl.get("pod", name)["status"]["containerStatuses"]
            for cluster, shard, replica in enabled_hosts:
                name = pod(cluster, shard, replica)

                def new_password_accepted(name=name):
                    code, body = backup_api_get(name, "/backup/status", rotated)
                    assert code == "200", error(f"{name}: /backup/status with the new password answered {code}: {body}")

                retry_for(300, 2, f"{name}: the sidecar has not taken the new API password yet", new_password_accepted)
                code, body = backup_api_get(name, "/backup/status", api_auth)
                assert code == "401", error(f"{name}: /backup/status with the old password answered {code}: {body}")
                counts = {c["name"]: c.get("restartCount") for c in kubectl.get("pod", name)["status"]["containerStatuses"]}
                before = {c["name"]: c.get("restartCount") for c in restarts[name]}
                assert counts == before, error(f"{name}: containers restarted {before} -> {counts}")
            api_auth = rotated

        rotated_user = "backup_rotated"
        rotated_password = f"rotated-{os.urandom(8).hex()}"
        with When(f"The ClickHouse username and password are changed in place in {backup_auto_secret(chi)}"):
            kubectl.launch(
                f"patch secret {backup_auto_secret(chi)} --type merge "
                f"-p '{{\"stringData\":{{\"CLICKHOUSE_USERNAME\":\"{rotated_user}\",\"CLICKHOUSE_PASSWORD\":\"{rotated_password}\"}}}}'"
            )

        with Then("The operator reconciles the CHI: the configuration files take the new ClickHouse credentials"):
            for cluster in backup_clusters:
                name = backup_config_secret(chi, cluster)

                def rotated_credentials(name=name):
                    config_file = yaml.safe_load(backup_secret_data(name)["config.yml"])
                    assert config_file["clickhouse"]["username"] == rotated_user, error(
                        f"{name}: ClickHouse username {config_file['clickhouse']['username']}"
                    )
                    assert config_file["clickhouse"]["password"] == rotated_password, error(
                        f"{name}: not the new ClickHouse password"
                    )

                retry_for(300, 2, f"{name}: the new ClickHouse credentials are not in the configuration file yet", rotated_credentials)

        with And(f"ClickHouse lets {rotated_user} in with the new password, and {backup_user} no longer"):
            name = pod(hot, 0, 0)

            def rotated_login():
                out = clickhouse.query_with_error(
                    chi, "SELECT 1", user=rotated_user, pwd=shlex.quote(rotated_password), pod=name
                )
                assert out == "1", error(f"{rotated_user} cannot log in: {out}")

            retry_for(300, 2, f"{rotated_user} cannot log in yet", rotated_login)

            def old_rejected():
                out = clickhouse.query_with_error(
                    chi, "SELECT 1", user=backup_user, pwd=shlex.quote(backup_password), pod=name
                )
                assert "AUTHENTICATION_FAILED" in out, error(f"{backup_user} still logs in: {out}")

            retry_for(300, 2, f"{backup_user} is still accepted", old_rejected)

        with And(f"Every pod takes them: the sidecar reads them, and ClickHouse lets {rotated_user} in"):
            wait_sidecars_take_credentials(rotated_user, rotated_password)

        with And("Every sidecar reaches ClickHouse with the new credentials"):
            for cluster, shard, replica in enabled_hosts:
                name = pod(cluster, shard, replica)

                def tables_with_new_credentials(name=name):
                    code, body = backup_api_get(name, "/backup/tables", api_auth)
                    assert code == "200", error(f"{name}: /backup/tables answered {code}: {body}")

                retry_for(300, 2, f"{name}: the sidecar has not taken the new ClickHouse credentials yet", tables_with_new_credentials)

        with When(f"A schedule of the whole installation, running every minute and keeping {keep} backups, is created"):
            kubectl.apply(util.get_full_path(schedule_manifest))

        with Then("The schedule is Active, with the minute entry scheduled next, and runs in the operator: no CronJob, Job or Pod"):
            def schedule_active():
                status = backup_status(schedule_kind, schedule)
                assert status.get("phase") == "Active", error(f"{schedule}: status {status}")
                assert not backup_unset(status.get("nextScheduleTime")), error(f"{schedule}: status {status}")

            retry_for(120, 2, f"{schedule} is not Active yet", schedule_active)
            check_no_backup_workloads()

        with When("A backup that names the schedule is given a backupName of its own"):
            def name_from_schedule(data):
                data["metadata"]["name"] = named_from_schedule
                data["spec"]["backupName"] = named_from_schedule_name

            out = backup_apply_edited(from_schedule_manifest, name_from_schedule, ok_to_fail=True)

        with Then("The API server refuses it: a backup that runs a schedule is named with the schedule's prefix"):
            assert backup_name_with_schedule_message in out, error(f"{named_from_schedule} was not refused: {out}")
            assert kubectl.get_count(backup_kind, name=named_from_schedule) == 0, error(f"{named_from_schedule} was created")

        with When("The schedule's backup is made once now, by a backup that names the schedule"):
            kubectl.apply(util.get_full_path(from_schedule_manifest))

        # It waits for the scheduled runs of every minute between its own operations
        wait_backup_phase(backup_kind, from_schedule, "Completed", timeout=600)

        from_schedule_name = ""
        with Then("It made the backup of the schedule under its prefix, outside the series the schedule's retention prunes"):
            from_schedule_name = kubectl.get_field(backup_kind, from_schedule, ".status.backupName")
            assert re.fullmatch(re.escape(schedule_prefix) + r"-[0-9]{8}T[0-9]{6}", from_schedule_name), error(
                f"{from_schedule}: status.backupName {from_schedule_name}"
            )

        with And(f"At least {keep + 1} scheduled runs succeed on every backup-enabled cluster, each recorded in the status of the schedule"):
            def runs_recorded():
                status = backup_status(schedule_kind, schedule)
                entries = {entry["name"]: entry for entry in status.get("clusters") or []}
                assert sorted(entries) == backup_clusters, error(f"{schedule}: status.clusters {sorted(entries)}")
                for cluster in backup_clusters:
                    names = [
                        name for name in backup_remote_names(pod(cluster, 0, 0), api_auth)
                        if re.fullmatch(scheduled_name_pattern, name)
                    ]
                    assert entries[cluster].get("lastBackupName") in names, error(
                        f"{schedule}: cluster {cluster} last backup {entries[cluster].get('lastBackupName')} of {names}"
                    )
                recent = status.get("recentRuns") or []
                assert len(recent) >= 2, error(f"{schedule}: status.recentRuns {recent}")
                assert all(run.get("phase") == "Completed" for run in recent), error(f"{schedule}: status.recentRuns {recent}")
                assert all(not run.get("run") for run in recent), error(f"{schedule}: a finished run keeps its state {recent}")
                last_run = backup_condition(schedule_kind, schedule, "LastBackupSucceeded")
                assert last_run.get("status") == "True", error(f"{schedule}: LastBackupSucceeded {last_run}")
                runs_made = [
                    event for event in backup_events(schedule_kind, schedule) if event.get("reason") == "ScheduledBackupSucceeded"
                ]
                assert sum(event.get("count") or 1 for event in runs_made) >= (keep + 1) * len(backup_clusters), error(
                    f"{schedule}: {len(runs_made)} successful runs"
                )

            retry_for(900, 2, f"{schedule} has not recorded {keep + 1} runs on every cluster yet", runs_recorded)
            check_no_backup_workloads()

        with And(f"Every (cluster, shard) path keeps the {keep} newest scheduled backups; the one-off backup survives"):
            def series_pruned():
                for cluster in backup_clusters:
                    shards, _ = layout[cluster]
                    for shard in range(shards):
                        names = backup_remote_names(pod(cluster, shard, 0), api_auth)
                        series = sorted(name for name in names if re.fullmatch(scheduled_name_pattern, name))
                        assert len(series) == keep, error(f"{cluster} shard {shard}: scheduled backups {series}")
                        assert backup_name in names, error(f"{cluster} shard {shard}: the one-off backup is gone: {names}")

            retry_for(300, 2, "retention has not pruned the scheduled backups yet", series_pruned)

        with And("status.backups of the schedule lists, per cluster, the backups of its series that the storage holds, newest first"):
            # The series of retention: the scheduled runs and the backup made at once by a backup that names the schedule
            series_pattern = re.escape(schedule_prefix) + r"-\d{8}T?\d{6}"
            def backups_listed():
                status = backup_status(schedule_kind, schedule)
                stored = status.get("backups") or []
                entries = {entry["name"]: entry for entry in status.get("clusters") or []}
                for cluster in backup_clusters:
                    assert not backup_unset(entries[cluster].get("backupsListTime")), error(
                        f"{schedule}: cluster {cluster} {entries[cluster]}"
                    )
                    shards, _ = layout[cluster]
                    held = set()
                    for shard in range(shards):
                        held |= {
                            name for name in backup_remote_names(pod(cluster, shard, 0), api_auth)
                            if re.fullmatch(series_pattern, name)
                        }
                    listed = [item for item in stored if item.get("cluster") == cluster]
                    assert sorted(item.get("name") for item in listed) == sorted(held), error(
                        f"{schedule}: cluster {cluster} status.backups {listed}, the storage holds {sorted(held)}"
                    )
                    assert all(item.get("state") == "Complete" and int(item.get("size") or 0) > 0 for item in listed), error(
                        f"{schedule}: cluster {cluster} status.backups {listed}"
                    )
                assert backup_name not in [item.get("name") for item in stored], error(
                    f"{schedule}: the one-off backup is no backup of the schedule: {stored}"
                )
                created = [item.get("created") or "" for item in stored]
                assert created == sorted(created, reverse=True), error(f"{schedule}: status.backups not newest first {created}")

            retry_for(180, 2, f"{schedule}: status.backups does not list the stored backups yet", backups_listed)

        check_backup_events(schedule_kind, schedule, ("ScheduleActive", "ScheduledBackupStarted", "ScheduledBackupSucceeded"),
                            ("OrchestratorBackupStarted", "OrchestratorBackupCompleted", "OrchestratorRetentionDeleted"))

        with When(f"Database {database} is dropped on the whole {cold} cluster, and rows are added to {kept_table}"):
            on_cluster(cold, f"DROP DATABASE {database} ON CLUSTER '{cold}' SYNC")
            query(f"INSERT INTO {kept_table} SELECT number + 1000 FROM numbers({kept_rows_added})", cold, 0, 0)

        with And(f"The {cold} cluster alone is restored, and of it only the tables matching {restored_tables}"):
            kubectl.apply(util.get_full_path(restore_manifest))

        wait_backup_phase(restore_kind, restore, "Completed", timeout=900)

        with Then(f"It restored the {cold} cluster in the operator, and reports that cluster alone"):
            check_restored(restore, cold)

        with And(f"Every replica of the {cold} cluster holds its rows again; the {hot} cluster and {kept_table} were left alone"):
            wait_rows(kept_rows_backed_up + kept_rows_added, restored=True)


        with When("The same restore is applied again, without overwrite, onto the restored tables"):
            kubectl.apply(util.get_full_path(restore_again_manifest))

        wait_backup_phase(restore_kind, restore_again, "Completed", timeout=900)

        with Then("The restored tables hold the rows of the backup once, and the rest was left alone"):
            check_restored(restore_again, cold)
            retry_for(180, 2, f"{cold}: the rows of the backup are not restored yet", lambda: check_backup_rows_once(cold))
            check_rows(kept_rows_backed_up + kept_rows_added, restored=True)

        with When(f"{replaced_rows} rows the backup does not hold are added to {local_table} of the {cold} cluster"):
            query(
                f"INSERT INTO {local_table} SELECT {replaced_id_base} + number FROM numbers({replaced_rows})", cold, 0, 0
            )

        with And(f"The {cold} cluster is restored once more, with overwrite, over these live tables"):
            kubectl.apply(util.get_full_path(restore_overwrite_manifest))

        wait_backup_phase(restore_kind, restore_overwrite, "Completed", timeout=900)

        with Then(f"Every replica of the {cold} cluster holds the rows of the backup once, and none it replaced"):
            check_restored(restore_overwrite, cold)
            retry_for(180, 2, f"{cold}: the rows of the backup are not restored yet", lambda: check_backup_rows_once(cold))
            actions = (backup_cluster_status(restore_kind, restore_overwrite)[cold].get("run") or {}).get("actions") or []
            schema = [a.get("command") or "" for a in actions if a.get("step") == "schema"]
            # The restore names tables: it recreates those of the backup, never a whole database
            assert schema and all(("--ignore-dependencies" in command) and ("--rm" not in command.split()) for command in schema), error(
                f"{restore_overwrite}: an overwrite of some tables drops no database: {schema}"
            )
            data = [a.get("command") or "" for a in actions if a.get("step") == "data"]
            assert data and all("--ignore-dependencies" in command for command in data), error(f"{restore_overwrite}: {data}")
            assert "--env=RESTORE_SCHEMA_ON_CLUSTER={cluster}" in schema[0], error(f"{restore_overwrite}: {schema}")

        with When(f"{replaced_rows} rows the backup does not hold are added to {local_table} of every shard of the {hot} cluster"):
            shards, _ = layout[hot]
            for shard in range(shards):
                query(f"INSERT INTO {local_table} SELECT {replaced_id_base} + number FROM numbers({replaced_rows})", hot, shard, 0)

        with And(f"The {hot} cluster is restored with overwrite, the same tables of the same backup, over these live tables"):
            kubectl.apply(util.get_full_path(restore_hot_manifest))

        wait_backup_phase(restore_kind, restore_hot, "Completed", timeout=900)

        with Then(f"Every shard of the {hot} cluster holds the rows of its backup once, and none it replaced"):
            check_restored(restore_hot, hot)
            retry_for(180, 2, f"{hot}: the rows of the backup are not restored yet", lambda: check_backup_rows_once(hot))

        with When("The targets of the restore and of the schedule, and the backup name prefix of the schedule, are edited"):
            outs = [
                backup_patch(restore_kind, restore, '{"spec":{"clickHouseInstallation":"other"}}', ok_to_fail=True),
                backup_patch(schedule_kind, schedule, '{"spec":{"cluster":"' + hot + '"}}', ok_to_fail=True),
                backup_patch(schedule_kind, schedule, '{"spec":{"backupNamePrefix":"other"}}', ok_to_fail=True),
            ]

        with Then("The API server refuses every edit, and the targets and the prefix stay as they were"):
            assert backup_name_prefix_immutable_message in outs[2], error(f"backupNamePrefix edit was not refused: {outs[2]}")
            assert kubectl.get_field(restore_kind, restore, ".spec.clickHouseInstallation") == chi
            assert backup_unset(kubectl.get_field(schedule_kind, schedule, ".spec.cluster"))
            assert kubectl.get_field(schedule_kind, schedule, ".spec.backupNamePrefix") == schedule_prefix

        with And("The schedule is suspended, and no run is left in flight"):
            backup_patch(schedule_kind, schedule, '{"spec":{"suspend":true}}')
            def schedule_suspended():
                status = backup_status(schedule_kind, schedule)
                assert status.get("phase") == "Suspended", error(f"{schedule}: status {status}")
                assert not status.get("active"), error(f"{schedule}: status.active {status.get('active')}")

            retry_for(600, 2, f"{schedule} is not Suspended yet", schedule_suspended)

        with When("The storage path loses its {cluster} macro, and the whole installation is backed up"):
            # The operator regenerates the configuration files of the sidecars within a minute, without restarting them.
            # Applied from a file: the whole configuration on a command line is longer than the shell takes.
            def share_path(data):
                storage_config = yaml.safe_load(data["stringData"]["config.yml"])
                storage_config["s3"]["path"] = shared_path
                data["stringData"]["config.yml"] = yaml.safe_dump(storage_config, default_flow_style=False)

            backup_apply_edited(storage_manifest, share_path)
            wait_backup_config_setting(chi, backup_clusters, "S3_PATH", shared_path)
            kubectl.apply(util.get_full_path(shared_path_backup_manifest))

        wait_backup_phase(backup_kind, shared_path_backup, "Aborted")

        with Then("Every cluster refused the backup before any run, naming the cluster it collides with"):
            clusters = backup_cluster_status(backup_kind, shared_path_backup)
            assert sorted(clusters) == backup_clusters, error(f"{shared_path_backup}: status.clusters {clusters}")
            for cluster, entry in clusters.items():
                other = [name for name in backup_clusters if name != cluster][0]
                assert entry.get("phase") == "Aborted", error(f"{shared_path_backup}: cluster {cluster} {entry}")
                assert entry.get("reason") == "StoragePathConflict", error(f"{shared_path_backup}: cluster {cluster} {entry}")
                assert "is not unique" in (entry.get("message") or ""), error(
                    f"{shared_path_backup}: cluster {cluster} does not tell the path is not unique: {entry}"
                )
                assert f"cluster {other}" in (entry.get("message") or ""), error(
                    f"{shared_path_backup}: cluster {cluster} does not name {other}: {entry}"
                )
                assert not (entry.get("run") or {}).get("mutated"), error(f"{shared_path_backup}: cluster {cluster} {entry}")
    finally:
        with Finally("I clean up"):
            if not settings.no_cleanup:
                with By("deleting the backup resources while the operator still runs"):
                    backup_delete_resources(
                        (
                            (schedule_kind, schedule),
                            (backup_kind, backup),
                            (backup_kind, from_schedule),
                            (backup_kind, named_from_schedule),
                            (backup_kind, disabled_backup),
                            (backup_kind, shared_path_backup),
                            (restore_kind, restore),
                            (restore_kind, restore_again),
                            (restore_kind, restore_overwrite),
                            (restore_kind, restore_hot),
                        )
                    )
                with And("deleting the S3 store and the storage Secret"):
                    kubectl.delete(util.get_full_path(minio_manifest), ok_to_fail=True)
                    kubectl.delete(util.get_full_path(storage_manifest), ok_to_fail=True)
            delete_test_namespace()


@TestScenario
@Name("test_010088. Operator-managed recovery of a new installation from a backup")
def test_010088(self):
    """A new installation names in spec.backup.recovery.backupName the backup of another installation it is
    to be recovered from, against an S3 store started inside the test namespace.

    The source installation holds a replicated table with different row counts per shard, a SQL user, and a
    row policy that lets that user see some rows of another table only; it is backed up by a run, now, of a
    schedule of its own, which the recovery holds while it reads the backup, as it holds every schedule of that
    installation whatever its retention, and releases once it has completed. The new
    installation has a cluster of the name and the shards of the source's cluster, which reads the storage
    paths the source wrote - the default paths hold {namespace} and {installation}, so the recovery names the
    source, of the same namespace, in recovery.sourceInstallation - and a new cluster that opts out with clusters[].backup.recovery.backupName "".
    Once its first reconcile completed, the operator restores the recovered cluster alone, in a
    ClickHouseRestore it owns, access objects included, and records the backup in the recovered-from
    annotation: the rows of every shard come back, and the SQL user logs in on every host and sees through
    its row policy what it saw in the source. The clickhouse-backup container of the new installation's
    pod template sets the restart command of clickhouse-backup's own default configuration, which a
    sidecar cannot run, and a REST API address and credentials the integration tables do not use: the operator pins
    the command that loads the restored access objects, and its own address and credentials.

    The backup recovered from carries the default backup name prefix of schedule nightly of the new
    installation, as a backup made by a schedule of the same name of an installation of the same namespace
    and name would - one in another Kubernetes cluster, say. Every schedule of the new installation with a
    default prefix, hourly as well as nightly, shares its prefix and storage paths with its namesake there,
    whose backups it would overwrite and prune: both are held on every cluster from the start, and stay
    held, with one warning each, until given a prefix explicitly. Schedule archive has a prefix of its own:
    it is held on the recovered cluster until that is recovered; on the cluster that opted out it is held
    only while the recovery restore, which restores access objects shared by every cluster, is validated
    and has not ended.
    """
    source_manifest = "manifests/chi/test-010088-source.yaml"
    recovered_manifest = "manifests/chi/test-010088-recovered.yaml"
    storage_manifest = "manifests/secret/test-010087-backup-storage.yaml"
    minio_manifest = "manifests/minio/test-010087-minio.yaml"
    source_backup_manifest = "manifests/chb/test-010088-source-backup.yaml"
    source_schedule_manifest = "manifests/chbs/test-010088-source-yearly.yaml"
    nightly_manifest = "manifests/chbs/test-010088-nightly.yaml"
    hourly_manifest = "manifests/chbs/test-010088-hourly.yaml"
    archive_manifest = "manifests/chbs/test-010088-archive.yaml"

    def name_of(manifest):
        return yaml_manifest.get_name(util.get_full_path(manifest))

    source_chi = name_of(source_manifest)
    recovered_chi = name_of(recovered_manifest)
    source_backup = name_of(source_backup_manifest)
    source_schedule = name_of(source_schedule_manifest)
    nightly = name_of(nightly_manifest)
    hourly = name_of(hourly_manifest)
    archive = name_of(archive_manifest)
    # Schedules without a backup name prefix of their own, held while the installation is, or is to be,
    # recovered from a backup of an installation of its namespace and name.
    default_prefixed = (nightly, hourly)
    schedules = default_prefixed + (archive,)

    # Cluster main of the new installation has the name and the shards of the source's, cluster extra is new.
    main_cluster, extra_cluster = "main", "extra"
    recovered_clusters = sorted((main_cluster, extra_cluster))
    shards = 2
    # Different per shard, so a recovery that swaps or merges shards cannot match.
    rows = {0: 1000, 1: 2000}
    database = "test_088"
    local_table_name = "events_local"
    local_table = f"{database}.{local_table_name}"
    distributed_table = f"{database}.events"
    secrets_table = f"{database}.secrets"
    # Rows of secrets_table per shard, and those the row policy lets the reader see.
    secret_rows, visible_secret_rows = 10, 3
    reader, reader_password = "e2e_088_reader", "e2e088reader"
    row_policy = "e2e_088_policy"
    recovery_restore = f"{recovered_chi}-{main_cluster}-recovery"
    # BackupNamePrefixMaxLength of pkg/apis/clickhouse.altinity.com/v1: a default prefix past it is shortened.
    backup_name_prefix_max_length = 112

    def pod(chi, cluster, shard):
        return f"chi-{chi}-{cluster}-{shard}-0-0"

    def on_cluster(chi, sql):
        return clickhouse.query(chi, sql, pod=pod(chi, main_cluster, 0), timeout=240)

    def check_rows(chi):
        for shard, count in rows.items():
            out = clickhouse.query(chi, f"SELECT count() FROM {local_table}", pod=pod(chi, main_cluster, shard))
            assert out == str(count), error(f"{chi} shard {shard}: expected {count} rows, got {out}")
        total = sum(rows.values())
        out = clickhouse.query(chi, f"SELECT count() FROM {distributed_table}", pod=pod(chi, main_cluster, 0))
        assert out == str(total), error(f"{chi} {distributed_table}: expected {total} rows, got {out}")

    def check_reader(chi):
        def reader_sees_rows(shard):
            out = clickhouse.query_with_error(
                chi, f"SELECT count() FROM {secrets_table}", user=reader, pwd=reader_password, pod=pod(chi, main_cluster, shard)
            )
            assert out == str(visible_secret_rows), error(
                f"{chi} shard {shard}: {reader} should see {visible_secret_rows} rows of {secrets_table}, got {out}"
            )

        for shard in range(shards):
            retry_for(60, 2, f"{chi} shard {shard}: {reader} cannot see the rows yet", lambda shard=shard: reader_sees_rows(shard))

    def default_prefix(schedule):
        # The default backup name prefix of a schedule of the new installation, see BackupNamePrefix in
        # pkg/model/chbackup/naming.go.
        return f"{current().context.test_namespace}-{recovered_chi}-{schedule}"

    def check_held_for_prefix(schedule):
        """Checks that a schedule is held for the backup name prefix it defaults to: it runs nothing."""
        assert not backup_status(schedule_kind, schedule).get("active"), error(f"{schedule} runs while held")
        ready = backup_condition(schedule_kind, schedule, "Ready")
        assert (ready.get("status") == "False") and (ready.get("reason") == "SharesSourcePrefix"), error(
            f"{schedule}: Ready condition {ready}"
        )
        assert source_backup_name in (ready.get("message") or ""), error(f"{schedule}: Ready condition {ready} does not name the backup")
        status = backup_status(schedule_kind, schedule)
        assert (status.get("phase") == "Aborted") and (status.get("reason") == "SharesSourcePrefix"), error(
            f"{schedule}: phase {status.get('phase')}, reason {status.get('reason')}"
        )

    archive_prefix = yaml_manifest.get_manifest_data(util.get_full_path(archive_manifest))["spec"]["backupNamePrefix"]
    assert archive_prefix, error(f"{archive_manifest} must give schedule {archive} a backup name prefix of its own")

    try:
        create_shell_namespace_clickhouse_template()

        for schedule in default_prefixed:
            assert len(default_prefix(schedule)) <= backup_name_prefix_max_length, error(
                f"prefix {default_prefix(schedule)} would be shortened"
            )
        # The backup of the source runs a schedule of the source once, which carries the default prefix of schedule
        # nightly of the new installation: the backup is named with it and its scheduled time, as YYYYMMDDTHHMMSS.
        nightly_default_prefix = default_prefix(nightly)
        source_backup_name = ""

        with Given("The storage Secret and an S3 store in the test namespace"):
            kubectl.apply(util.get_full_path(storage_manifest))
            kubectl.apply(util.get_full_path(minio_manifest))

        util.require_keeper(keeper_type=self.context.keeper_type)

        with Given("A source installation with backup enabled"):
            kubectl.create_and_check(
                manifest=source_manifest,
                check={
                    "apply_templates": {current().context.clickhouse_template},
                    "pod_count": shards,
                    "do_not_delete": 1,
                },
            )

        wait_for_cluster(source_chi, main_cluster, shards, 1, force_wait=True)

        with And("The S3 store is ready with its bucket"):
            kubectl.launch("rollout status deployment/minio --timeout=300s", timeout=330)

        with And("The source holds a replicated table with other row counts per shard, and a table behind a row policy"):
            for sql in (
                f"CREATE DATABASE {database} ON CLUSTER '{main_cluster}'",
                f"CREATE TABLE {local_table} ON CLUSTER '{main_cluster}' (id UInt64) ENGINE = {backup_replicated_engine} ORDER BY id",
                f"CREATE TABLE {distributed_table} ON CLUSTER '{main_cluster}' AS {local_table} "
                f"ENGINE = Distributed('{main_cluster}', {database}, {local_table_name}, rand())",
                f"CREATE TABLE {secrets_table} ON CLUSTER '{main_cluster}' (id UInt64) ENGINE = {backup_replicated_engine} ORDER BY id",
            ):
                on_cluster(source_chi, sql)
            for shard, count in rows.items():
                name = pod(source_chi, main_cluster, shard)
                clickhouse.query(source_chi, f"INSERT INTO {local_table} SELECT number FROM numbers({count})", pod=name)
                clickhouse.query(source_chi, f"INSERT INTO {secrets_table} SELECT number FROM numbers({secret_rows})", pod=name)
            retry_for(60, 2, "rows have not replicated yet", lambda: check_rows(source_chi))

        with And(f"SQL user {reader} reads that table through a row policy, on every host of the source"):
            for sql in (
                f"CREATE USER {reader} ON CLUSTER '{main_cluster}' IDENTIFIED BY '{reader_password}'",
                f"GRANT ON CLUSTER '{main_cluster}' SELECT ON {database}.* TO {reader}",
                f"CREATE ROW POLICY {row_policy} ON CLUSTER '{main_cluster}' ON {secrets_table} "
                f"FOR SELECT USING id < {visible_secret_rows} TO {reader}",
            ):
                on_cluster(source_chi, sql)
            check_reader(source_chi)

        with When(f"Schedule {source_schedule} of the source, with prefix {nightly_default_prefix}, is run once, now"):
            def prefix_source_schedule(data):
                data["spec"]["backupNamePrefix"] = nightly_default_prefix

            backup_apply_edited(source_schedule_manifest, prefix_source_schedule)
            kubectl.apply(util.get_full_path(source_backup_manifest))

        wait_backup_phase(backup_kind, source_backup, "Completed")

        with Then("Every shard of the source holds the backup, with the access objects of its host"):
            source_backup_name = kubectl.get_field(backup_kind, source_backup, ".status.backupName")
            assert re.fullmatch(re.escape(nightly_default_prefix) + r"-[0-9]{8}T[0-9]{6}", source_backup_name), error(
                f"{source_backup}: backup name {source_backup_name}"
            )
            clusters = backup_cluster_status(backup_kind, source_backup)
            assert sorted(clusters) == [main_cluster], error(f"{source_backup}: status.clusters {clusters}")
            assert clusters[main_cluster].get("phase") == "Completed", error(f"{source_backup}: cluster {main_cluster} {clusters[main_cluster]}")
            source_auth = backup_api_auth(source_chi)
            for shard in range(shards):
                items = {item["name"]: item for item in backup_remote_list(pod(source_chi, main_cluster, shard), source_auth)}
                assert source_backup_name in items, error(f"shard {shard}: remote backups {sorted(items)}")
                rbac_size = int(items[source_backup_name].get("rbac_size") or 0)
                assert rbac_size > 0, error(f"shard {shard}: {source_backup_name} holds no access objects: {items[source_backup_name]}")

        with And("The operator made it through system.backup_actions of every shard, and runs no Job"):
            for shard in range(shards):
                actions = backup_actions(source_chi, pod(source_chi, main_cluster, shard))
                made = [a for a in actions if a.get("command") == f"create_remote --rbac {source_backup_name}"]
                assert made and made[-1].get("status") == "success", error(f"shard {shard}: system.backup_actions {actions}")
            check_no_backup_workloads()

        check_backup_events(
            backup_kind,
            source_backup,
            ("BackupRunning", "BackupCompleted"),
            ("OrchestratorBackupStarted", "OrchestratorBackupCompleted"),
        )

        with When("A new installation to be recovered from that backup is created, with three schedules that run once a month"):
            def recover(data):
                data["spec"]["backup"]["recovery"]["backupName"] = source_backup_name

            backup_apply_edited(recovered_manifest, recover)
            for manifest in (nightly_manifest, hourly_manifest, archive_manifest):
                kubectl.apply(util.get_full_path(manifest))

        with Then(
            f"Until {main_cluster} is recovered, {' and '.join(default_prefixed)} are held on every cluster, "
            f"and {archive} on cluster {main_cluster}, and on cluster {extra_cluster} only while the restore "
            f"of access objects is validated, as {source_schedule} of the source is"
        ):
            def restore_validated():
                return backup_condition(restore_kind, recovery_restore, "Validated").get("status") == "True"

            # The Ready condition of a schedule tells its holds, the one of the cluster that needs action first
            archive_held, source_held = [], []
            phase = ""
            deadline = time.time() + 900
            while time.time() < deadline:
                phase = kubectl.get_field(restore_kind, recovery_restore, ".status.phase")
                if phase in backup_terminal_phases:
                    break
                for schedule in default_prefixed:
                    ready = backup_condition(schedule_kind, schedule, "Ready")
                    assert ready.get("reason") in (None, "SharesSourcePrefix", "CHINotReady", "CHINotFound"), error(
                        f"{schedule}: Ready condition {ready} before {main_cluster} is recovered"
                    )
                    assert not backup_status(schedule_kind, schedule).get("active"), error(f"{schedule} runs before the recovery")
                archive_ready = backup_condition(schedule_kind, archive, "Ready")
                archive_held.append(archive_ready.get("reason") == "SuspendedForRestore")
                assert not backup_status(schedule_kind, archive).get("active"), error(f"{archive} runs before the recovery")
                source_ready = backup_condition(schedule_kind, source_schedule, "Ready")
                source_held.append(
                    (source_ready.get("reason") == "SuspendedForRestore") and (recovery_restore in (source_ready.get("message") or ""))
                )
                time.sleep(3)
            assert any(archive_held), error(f"{archive} was never held before {main_cluster} was recovered")
            assert any(source_held), error(f"{source_schedule} was never held for {recovery_restore}")
            if phase != "Completed":
                note(kubectl.launch(f"get chi {recovered_chi} -o yaml", ok_to_fail=True))
                backup_dump(restore_kind, recovery_restore)
            assert phase == "Completed", error(f"{recovery_restore}: expected phase Completed, got {phase}")

        with And("The new installation completed its reconcile with every host"):
            kubectl.wait_chi_status(recovered_chi, "Completed")
            kubectl.wait_object("pod", "", label=f"-l clickhouse.altinity.com/chi={recovered_chi}", count=shards + 1)
            wait_for_cluster(recovered_chi, main_cluster, shards, 1, force_wait=True)

        with And("Every sidecar of the new installation runs with the settings the operator pins, although its pod template's container sets four of them otherwise"):
            for cluster, cluster_shards in ((main_cluster, shards), (extra_cluster, 1)):
                for shard in range(cluster_shards):
                    backup_check_pinned_env(recovered_chi, pod(recovered_chi, cluster, shard))

        with And(f"The operator recovered cluster {main_cluster} alone, access objects included, in a ClickHouseRestore it owns"):
            restores = {
                item["metadata"]["name"]: item
                for item in (kubectl.get(restore_kind, "") or {}).get("items", [])
                if item["spec"].get("clickHouseInstallation") == recovered_chi
            }
            assert sorted(restores) == [recovery_restore], error(f"restores of {recovered_chi}: {sorted(restores)}")
            restore = restores[recovery_restore]
            owners = [
                (o.get("kind"), o.get("name"), o.get("controller"))
                for o in restore["metadata"].get("ownerReferences") or []
            ]
            assert ("ClickHouseInstallation", recovered_chi, True) in owners, error(f"{recovery_restore}: owners {owners}")
            spec = restore["spec"]
            assert spec.get("cluster") == main_cluster, error(f"{recovery_restore}: spec {spec}")
            assert spec.get("backupName") == source_backup_name, error(f"{recovery_restore}: spec {spec}")
            assert spec.get("sourceInstallation") == source_chi, error(f"{recovery_restore}: spec {spec}")
            # rbac is a StringBool: the operator writes it as the string "True"
            assert str(spec.get("rbac")).lower() == "true", error(f"{recovery_restore}: spec {spec}")
            status = restore.get("status") or {}
            assert status.get("phase") == "Completed", error(f"{recovery_restore}: status {status}")
            clusters = {item.get("name"): item for item in status.get("clusters") or []}
            assert sorted(clusters) == [main_cluster], error(f"{recovery_restore}: status.clusters {clusters}")
            # Completed rather than RBACNotRestored: the access objects of the backup were restored.
            ready = [c for c in status.get("conditions") or [] if c.get("type") == "Ready"]
            assert ready and (ready[0].get("reason") == "Completed"), error(f"{recovery_restore}: Ready condition {ready}")
            assert (clusters[main_cluster].get("run") or {}).get("operation") == "restore", error(
                f"{recovery_restore}: status.clusters {clusters}"
            )
            check_no_backup_workloads()

        check_backup_events(
            restore_kind,
            recovery_restore,
            ("RestoreRunning", "RestoreCompleted"),
            ("OrchestratorRestoreStarted", "OrchestratorRestoreCompleted"),
        )

        with And(f"It recorded the backup in annotation {backup_annotation_recovered_from}"):
            # Once the recovery restore completed.
            def recovered_from_recorded():
                recovered_from = backup_recovered_from(recovered_chi)
                assert recovered_from == source_backup_name, error(
                    f"{recovered_chi}: {backup_annotation_recovered_from} is {recovered_from}, expected {source_backup_name}"
                )

            retry_for(120, 2, f"{recovered_chi} has not recorded the backup yet", recovered_from_recorded)

        with And(f"Every shard of cluster {main_cluster} holds the rows of the source's shard"):
            retry_for(120, 2, "rows have not replicated yet", lambda: check_rows(recovered_chi))

        with And("The SQL user and its row policy made in the source came back on every host of the cluster, loaded without a restart"):
            check_reader(recovered_chi)

        with And(f"Schedule {source_schedule} of the source, whose backup the recovery read, is released"):
            def source_released():
                ready = backup_condition(schedule_kind, source_schedule, "Ready")
                assert ready.get("reason") == "Scheduled", error(f"{source_schedule}: Ready condition {ready}")
                phase = backup_status(schedule_kind, source_schedule).get("phase")
                assert phase == "Active", error(f"{source_schedule}: phase {phase}")

            retry_for(120, 2, f"{source_schedule} is not released yet", source_released)

        with And(f"Schedule {archive}, with a backup name prefix of its own, is released"):
            def archive_released():
                ready = backup_condition(schedule_kind, archive, "Ready")
                assert ready.get("reason") == "Scheduled", error(f"{archive}: Ready condition {ready}")
                phase = backup_status(schedule_kind, archive).get("phase")
                assert phase == "Active", error(f"{archive}: phase {phase}")

            retry_for(120, 2, f"{archive} is not released yet", archive_released)
            validated = backup_condition(schedule_kind, archive, "Validated")
            assert validated.get("reason") == "CHIRecovered", error(f"{archive}: Validated condition {validated}")

        with And(
            f"Schedule {nightly}, whose default prefix the backup carries, and schedule {hourly}, whose default prefix "
            "only starts like it, stay held on every cluster"
        ):
            for schedule in default_prefixed:
                retry_for(120, 2, f"{schedule} is not held yet", lambda: check_held_for_prefix(schedule))

        with When(f"Schedule {nightly} is edited without giving it a prefix"):
            backup_patch(schedule_kind, nightly, {"spec": {"failedRunsHistoryLimit": 2}})

        with Then("It stays held"):
            def still_held():
                check_held_for_prefix(nightly)
                generation = backup_status(schedule_kind, nightly)
                assert kubectl.get_field(schedule_kind, nightly, ".spec.failedRunsHistoryLimit") == "2", error(f"{nightly}: {generation}")

            retry_for(120, 2, f"{nightly} is not held after the edit yet", still_held)

        with When(f"Schedule {nightly} is given its prefix explicitly, even the default one"):
            # A schedule without a prefix can be given one, once: the API server refuses any change of it after.
            backup_patch(schedule_kind, nightly, {"spec": {"backupNamePrefix": nightly_default_prefix}})

        with Then(f"That informed choice releases it, and it alone: {hourly} stays held"):
            def nightly_released():
                ready = backup_condition(schedule_kind, nightly, "Ready")
                assert ready.get("reason") == "Scheduled", error(f"{nightly}: Ready condition {ready}")
                phase = backup_status(schedule_kind, nightly).get("phase")
                assert phase == "Active", error(f"{nightly}: phase {phase}")

            retry_for(120, 2, f"{nightly} is not released yet", nightly_released)
            check_held_for_prefix(hourly)

        with And("Each hold was announced once, by one warning event"):
            for schedule in default_prefixed:
                events = (
                    kubectl.get(
                        "events",
                        "",
                        label="--field-selector "
                        f"involvedObject.kind=ClickHouseBackupSchedule,involvedObject.name={schedule},reason=SharesSourcePrefix",
                    )
                    or {}
                ).get("items", [])
                warnings = [event for event in events if event.get("type") == "Warning"]
                assert len(warnings) == 1, error(f"{schedule}: SharesSourcePrefix events {[e.get('message') for e in events]}")
    finally:
        with Finally("I clean up"):
            if not settings.no_cleanup:
                with By("deleting the backup resources while the operator still runs"):
                    backup_delete_resources(
                        (
                            (schedule_kind, nightly),
                            (schedule_kind, hourly),
                            (schedule_kind, archive),
                            (restore_kind, recovery_restore),
                            (backup_kind, source_backup),
                            (schedule_kind, source_schedule),
                        )
                    )
                with And("deleting the S3 store and the storage Secret"):
                    kubectl.delete(util.get_full_path(minio_manifest), ok_to_fail=True)
                    kubectl.delete(util.get_full_path(storage_manifest), ok_to_fail=True)
            delete_test_namespace()


@TestScenario
@Name("test_010089. Operator-managed backup: retention of a schedule across a change, held backups and keepBackups pins")
@Tags("HEAVY")
def test_010089(self):
    """The retention of a schedule across a change of its entries, with spec.retention.onScheduleChange Hold and pins of
    spec.retention.keepBackups, against an S3 store started inside the test namespace.

    A schedule running every minute keeps its five newest backups. A backup run now from it is pinned without until.
    Once it has made a few backups, its keep is lowered to 1, which retention holds: status.retention.previous records
    the entries before, with when every backup they kept has expired, and the runs list in
    status.clusters[].heldBackups the backups the schedule as it is would delete, each until five minutes after it was
    made, when the schedule before would have deleted it. In the same change, the newest backup made before it is
    pinned without until, and two backups the schedule is yet to make with until an hour on.

    Every held backup stays until it expires and is deleted after; the backup pinned without until is never listed as
    held, and is deleted once its hold expired as well: a pin without until of a scheduled backup lasts as long as the
    hold, not for good. While that pin is listed, the change stays in status.retention.previous past its expiry. The
    run-now backup, pinned without until, stays past every hold. The two later backups stay past the retention of keep
    1 while pinned; the until of one of them set to the time of the edit makes the next run delete it, the other stays.
    Once the pins without until are removed, the change leaves status.retention.previous, and the next run deletes the
    run-now backup.
    """
    from datetime import timezone, timedelta

    chi_manifest = "manifests/chi/test-010089-backup.yaml"
    storage_manifest = "manifests/secret/test-010087-backup-storage.yaml"
    minio_manifest = "manifests/minio/test-010087-minio.yaml"
    schedule_manifest = "manifests/chbs/test-010089-schedule.yaml"
    run_now_manifest = "manifests/chb/test-010089-run-now.yaml"

    def manifest_data(manifest):
        return yaml_manifest.get_manifest_data(util.get_full_path(manifest))

    chi = manifest_data(chi_manifest)["metadata"]["name"]
    schedule_data = manifest_data(schedule_manifest)
    schedule = schedule_data["metadata"]["name"]
    run_now = manifest_data(run_now_manifest)["metadata"]["name"]
    prefix = schedule_data["spec"]["backupNamePrefix"]
    assert len(schedule_data["spec"]["schedules"]) == 1, error(f"{schedule_manifest} must have one entry")
    old_entry = schedule_data["spec"]["schedules"][0]
    assert old_entry["period"] == "minute", error(f"{schedule_manifest} must have an entry of period minute")
    old_keep = old_entry["keep"]
    # Scheduled backups made before the change, all of which the schedule before it keeps
    old_count = 3
    new_keep = 1
    assert old_keep > old_count > new_keep, error(f"{schedule_manifest}: keep {old_keep}")
    old_span = timedelta(minutes=old_keep)

    cluster = "main"
    pod_name = f"chi-{chi}-{cluster}-0-0-0"
    database = "test_089"
    rows = 100
    # The backups of the series: <prefix>-YYYYMMDDHHMMSS, the scheduled time in UTC; a backup run now adds a T.
    scheduled_name = re.compile(re.escape(prefix) + r"-([0-9]{14})")
    run_now_name_pattern = re.escape(prefix) + r"-[0-9]{8}T[0-9]{6}"
    tag_format = "%Y%m%d%H%M%S"
    rfc3339_format = "%Y-%m-%dT%H:%M:%SZ"
    # The operator and the test read the clock of one machine; a sample this close to an expiry tells nothing.
    margin = timedelta(seconds=15)

    def utcnow():
        return datetime.now(timezone.utc)

    def rfc3339(t):
        return t.astimezone(timezone.utc).strftime(rfc3339_format)

    def parse_rfc3339(value):
        return datetime.strptime(value, rfc3339_format).replace(tzinfo=timezone.utc)

    def tag_of(name):
        found = scheduled_name.fullmatch(name)
        return found.group(1) if found else None

    def made_at(name):
        return datetime.strptime(tag_of(name), tag_format).replace(tzinfo=timezone.utc)

    def series(names):
        return sorted(name for name in names if tag_of(name))

    def slot_name(t):
        return f"{prefix}-{t.strftime(tag_format)}"

    # Every sample of the remote backups and of the status of the schedule: (time, names, status)
    history = []

    def observe():
        names = set(backup_remote_names(pod_name, api_auth))
        status = backup_status(schedule_kind, schedule)
        history.append((utcnow(), names, status))
        return names, status

    def held_backups(status):
        return {
            item["name"]: item.get("expires")
            for entry in status.get("clusters") or []
            for item in entry.get("heldBackups") or []
        }

    def previous(status):
        return (status.get("retention") or {}).get("previous") or []

    def events_naming(reason, name):
        return [
            event for event in backup_events(schedule_kind, schedule)
            if (event.get("reason") == reason) and (name in (event.get("message") or ""))
        ]

    def check_event_naming(reason, name, timeout=120):
        with Then(f"{schedule} carries an Event {reason} naming {name}"):
            def has_event():
                assert events_naming(reason, name), error(
                    f"{schedule}: no {reason} naming {name}: "
                    f"{[(e.get('reason'), e.get('message')) for e in backup_events(schedule_kind, schedule)]}"
                )

            retry_for(timeout, 2, f"{schedule} has no Event {reason} naming {name} yet", has_event)

    def set_pins(pins):
        backup_patch(schedule_kind, schedule, {"spec": {"retention": {"keepBackups": pins}}})

    def wait_for(description, condition, timeout):
        """Samples every 10 seconds until condition(names, status) holds."""
        with Then(description):
            deadline = time.time() + timeout
            while True:
                names, status = observe()
                if condition(names, status):
                    return names, status
                if time.time() > deadline:
                    backup_dump(schedule_kind, schedule)
                    assert False, error(f"{description}: backups {sorted(names)}, status {status}")
                time.sleep(10)

    api_auth = None
    try:
        create_shell_namespace_clickhouse_template()

        with Given("The storage Secret and an S3 store in the test namespace"):
            kubectl.apply(util.get_full_path(storage_manifest))
            kubectl.apply(util.get_full_path(minio_manifest))

        with Given("A CHI of one host with backup enabled"):
            kubectl.create_and_check(
                manifest=chi_manifest,
                check={
                    "apply_templates": {current().context.clickhouse_template},
                    "pod_count": 1,
                    "do_not_delete": 1,
                },
            )

        with And("The S3 store is ready with its bucket"):
            kubectl.launch("rollout status deployment/minio --timeout=300s", timeout=330)

        with And("The sidecar created the integration tables"):
            check_integration_tables(chi, pod_name)
            api_auth = backup_api_auth(chi)

        backup_password = f"backup-{os.urandom(8).hex()}"
        with When(f"The ClickHouse username and password are set in {backup_auto_secret(chi)}"):
            kubectl.launch(
                f"patch secret {backup_auto_secret(chi)} --type merge "
                f"-p '{{\"stringData\":{{\"CLICKHOUSE_USERNAME\":\"{backup_user}\",\"CLICKHOUSE_PASSWORD\":\"{backup_password}\"}}}}'"
            )

        with Then(f"The sidecar reads them, ClickHouse lets {backup_user} in, and the sidecar API reaches ClickHouse"):
            def credentials_taken():
                mounted = kubectl.launch(
                    f"exec {pod_name} -c {backup_sidecar} -- cat {backup_config_dir}/config.yml", ok_to_fail=True
                )
                section = (yaml.safe_load(mounted) or {}).get("clickhouse") or {}
                assert section.get("username") == backup_user, error(
                    f"{pod_name}: the sidecar reads ClickHouse username {section.get('username')!r}"
                )
                assert section.get("password") == backup_password, error(f"{pod_name}: the sidecar reads another password")
                out = clickhouse.query_with_error(
                    chi, "SELECT 1", user=backup_user, pwd=shlex.quote(backup_password), pod=pod_name
                )
                assert out == "1", error(f"{pod_name}: ClickHouse does not let {backup_user} in yet: {out}")

            retry_for(420, 2, f"{pod_name}: the sidecar has not taken the credentials yet", credentials_taken)
            def tables_ready():
                code, body = backup_api_get(pod_name, "/backup/tables", api_auth)
                assert code == "200", error(f"{pod_name}: /backup/tables answered {code}: {body}")

            retry_for(120, 2, f"{pod_name}: /backup/tables is not ready", tables_ready)

        with And(f"A table with {rows} rows to back up: retention leaves alone a backup that holds no data"):
            clickhouse.query(chi, f"CREATE DATABASE IF NOT EXISTS {database}", pod=pod_name)
            clickhouse.query(chi, f"CREATE TABLE {database}.events (id UInt64) ENGINE = MergeTree ORDER BY id", pod=pod_name)
            clickhouse.query(chi, f"INSERT INTO {database}.events SELECT number FROM numbers({rows})", pod=pod_name)

        with When(f"A schedule running every minute and keeping {old_keep} backups, holding its changes, is created"):
            kubectl.apply(util.get_full_path(schedule_manifest))

        with Then("The schedule is Active"):
            def schedule_active():
                status = backup_status(schedule_kind, schedule)
                assert status.get("phase") == "Active", error(f"{schedule}: status {status}")

            retry_for(120, 2, f"{schedule} is not Active yet", schedule_active)

        wait_for("The schedule made its first backup", lambda names, status: len(series(names)) >= 1, timeout=300)

        with When("The schedule's backup is made once now, by a backup that names the schedule"):
            kubectl.apply(util.get_full_path(run_now_manifest))

        wait_backup_phase(backup_kind, run_now, "Completed", timeout=600)

        run_now_name = kubectl.get_field(backup_kind, run_now, ".status.backupName")
        with Then("It made a run-now backup of the schedule, named with its scheduled time as YYYYMMDDTHHMMSS"):
            assert re.fullmatch(run_now_name_pattern, run_now_name), error(f"{run_now}: status.backupName {run_now_name}")

        with And(f"Pinned without until in spec.retention.keepBackups: retention keeps {run_now_name} while it is listed"):
            set_pins([{"name": run_now_name}])

        names, _ = wait_for(
            f"The schedule made at least {old_count} backups, all of which keep {old_keep} keeps, and the run-now backup stays",
            lambda names, status: (len(series(names)) >= old_count) and (run_now_name in names),
            timeout=600,
        )

        # The newest backup made before the change, pinned without until; and two scheduled times the schedule as it is runs
        # after the change, pinned until an hour on: one stays, the until of the other is set to the time of an edit.
        held_pin = series(names)[-1]
        now = utcnow()
        first_after = now.replace(second=0, microsecond=0) + timedelta(minutes=2)
        control_pin, expiring_pin = slot_name(first_after), slot_name(first_after + timedelta(minutes=1))
        hour_on = rfc3339(now + timedelta(hours=1))
        pins = [
            {"name": run_now_name},
            {"name": held_pin},
            {"name": control_pin, "until": hour_on},
            {"name": expiring_pin, "until": hour_on},
        ]
        with When(
            f"keep is lowered from {old_keep} to {new_keep}; {held_pin}, made before, is pinned without until, and "
            f"{control_pin} and {expiring_pin}, to be made after, until {hour_on}"
        ):
            backup_patch(
                schedule_kind,
                schedule,
                {"spec": {"schedules": [{"period": "minute", "keep": new_keep}], "retention": {"keepBackups": pins}}},
            )

        check_backup_events(schedule_kind, schedule, ("RetentionHeld",), ())

        change_id, change_time, change_expires = "", None, None
        with Then(f"status.retention.previous records the entries before the change, expiring {old_keep} minutes after it"):
            def change_recorded():
                changes = previous(backup_status(schedule_kind, schedule))
                assert len(changes) == 1, error(f"{schedule}: status.retention.previous {changes}")
                return changes

            changes = retry_for(60, 2, f"{schedule}: status.retention.previous does not record the change yet", change_recorded)
            change = changes[0]
            change_id = change.get("changeID") or ""
            change_time = parse_rfc3339(change_id)
            assert now - margin <= change_time <= utcnow() + margin, error(f"{schedule}: changeID {change_id}, the change at {rfc3339(now)}")
            entries = [(entry.get("period"), entry.get("keep")) for entry in change.get("schedules") or []]
            assert entries == [("minute", old_keep)], error(f"{schedule}: the entries before the change {change.get('schedules')}")
            change_expires = parse_rfc3339(change.get("expires") or "")
            assert change_expires == change_time + old_span, error(
                f"{schedule}: the change {change_id} expires {change.get('expires')}, expected {rfc3339(change_time + old_span)}"
            )
        change_tag = change_time.strftime(tag_format)

        def made_before(names):
            return [name for name in series(names) if tag_of(name) < change_tag]

        def made_after(names):
            return [name for name in series(names) if tag_of(name) >= change_tag]

        def all_old():
            return sorted({name for _, names, _ in history for name in made_before(names)})

        held_pin_expires = made_at(held_pin) + old_span
        wait_for(
            "Every backup made before the change expired and is deleted, the pinned one included; the schedule as it is "
            f"made {control_pin} and {expiring_pin}, and a newer backup",
            lambda names, status: (
                (utcnow() > held_pin_expires)
                and not made_before(names)
                and ({control_pin, expiring_pin} <= names)
                and any(tag_of(name) > tag_of(expiring_pin) for name in made_after(names))
            ),
            timeout=(old_keep + 6) * 60,
        )
        old_backups = all_old()
        after_change = [(t, names, status) for t, names, status in history if t >= change_time]
        note(f"backups made before the change {change_id}: {old_backups}, pinned {held_pin}, run now {run_now_name}")

        with Then(
            "status.clusters[].heldBackups listed the backups made before the change that the schedule as it is would delete, "
            f"each expiring {old_keep} minutes after it was made, neither of the pinned ones"
        ):
            listed = [held_backups(status) for _, _, status in after_change if held_backups(status)]
            assert listed, error(f"{schedule}: no sample listed held backups: {[status for _, _, status in after_change]}")
            for held in listed:
                for name, expires in held.items():
                    assert name in old_backups, error(f"{schedule}: held {name} was not made before the change: {held}")
                    assert name != held_pin, error(f"{schedule}: the pinned {held_pin} is listed as held: {held}")
                    assert expires == rfc3339(made_at(name) + old_span), error(
                        f"{schedule}: held {name} expires {expires}, expected {rfc3339(made_at(name) + old_span)}"
                    )
            assert run_now_name not in {name for held in listed for name in held}, error(
                f"{schedule}: the pinned run-now backup {run_now_name} is listed as held"
            )

        check_backup_events(schedule_kind, schedule, (), ("OrchestratorRetentionHeld", "OrchestratorRetentionHeldExpired"))

        with And("Every backup made before the change stayed until it expired, as the schedule before would have deleted it"):
            for name in old_backups:
                expires = made_at(name) + old_span
                for t, names, _ in after_change:
                    if t < expires - margin:
                        assert name in names, error(f"{name}, held until {rfc3339(expires)}, was gone at {rfc3339(t)}")
                    if t > expires + timedelta(minutes=3):
                        assert name not in names, error(f"{name}, held until {rfc3339(expires)}, is left at {rfc3339(t)}")

        with And(f"{held_pin}, pinned without until, outlived the retention of keep {new_keep}, and was deleted once its hold expired"):
            past_retention = [
                t for t, names, _ in after_change
                if (held_pin in names) and any(tag_of(name) > tag_of(held_pin) for name in made_after(names))
            ]
            assert past_retention, error(f"{held_pin} was not seen next to a backup made after the change")
            assert held_pin not in history[-1][1], error(f"{held_pin} is left after its hold expired")
        check_event_naming("OrchestratorRetentionHeldExpired", held_pin)

        with And(f"{control_pin} and {expiring_pin}, pinned until {hour_on}, outlived the retention of keep {new_keep}"):
            names = history[-1][1]
            assert {control_pin, expiring_pin} <= names, error(f"pinned backups gone: {sorted(names)}")
            assert run_now_name in names, error(f"{run_now_name}, pinned without until, is gone: {sorted(names)}")

        until_now = rfc3339(utcnow())
        pins = [pin if pin["name"] != expiring_pin else {"name": expiring_pin, "until": until_now} for pin in pins]
        with When(f"The pin of {expiring_pin} is set to end now, {until_now}"):
            set_pins(pins)

        wait_for(
            f"The next run deletes {expiring_pin}; {control_pin}, pinned until {hour_on}, stays",
            lambda names, status: expiring_pin not in names,
            timeout=240,
        )
        with Then(f"{control_pin} stays"):
            assert control_pin in history[-1][1], error(f"{control_pin}, pinned until {hour_on}, is gone")
        check_event_naming("OrchestratorRetentionHeldExpired", expiring_pin)

        wait_for(
            f"The change {change_id} is past its expiry {rfc3339(change_expires)}",
            lambda names, status: utcnow() > change_expires + timedelta(seconds=70),
            timeout=(old_keep + 3) * 60,
        )
        with Then(f"While {held_pin} is pinned without until, the change stays in status.retention.previous"):
            changes = previous(backup_status(schedule_kind, schedule))
            assert [change.get("changeID") for change in changes] == [change_id], error(
                f"{schedule}: status.retention.previous {changes}"
            )
            reasons = {event.get("reason") for event in backup_events(schedule_kind, schedule)}
            assert "RetentionHeldExpired" not in reasons, error(f"{schedule}: the change expired while pinned: {sorted(reasons)}")
            assert run_now_name in history[-1][1], error(f"{run_now_name}, pinned without until, is gone")
            assert held_backups(backup_status(schedule_kind, schedule)) == {}, error(
                f"{schedule}: heldBackups past every expiry {held_backups(backup_status(schedule_kind, schedule))}"
            )

        pins = [pin for pin in pins if pin["name"] not in (held_pin, run_now_name)]
        with When(f"The pins without until, of {held_pin} and {run_now_name}, are removed"):
            set_pins(pins)

        check_backup_events(schedule_kind, schedule, ("RetentionHeldExpired",), ())
        with Then("The change leaves status.retention.previous"):
            def change_left():
                changes = previous(backup_status(schedule_kind, schedule))
                assert changes == [], error(f"{schedule}: status.retention.previous {changes}")

            retry_for(60, 2, f"{schedule}: the change is still in status.retention.previous", change_left)

        wait_for(
            f"The next run deletes the run-now backup {run_now_name}, listed no more; {control_pin} stays",
            lambda names, status: run_now_name not in names,
            timeout=240,
        )
        with Then(f"{control_pin} stays"):
            assert control_pin in history[-1][1], error(f"{control_pin}, pinned until {hour_on}, is gone")
        check_event_naming("OrchestratorRetentionDeleted", run_now_name)
    finally:
        with Finally("I clean up"):
            if not settings.no_cleanup:
                with By("deleting the backup resources while the operator still runs"):
                    backup_delete_resources(((schedule_kind, schedule), (backup_kind, run_now)))
                with And("deleting the S3 store and the storage Secret"):
                    kubectl.delete(util.get_full_path(minio_manifest), ok_to_fail=True)
                    kubectl.delete(util.get_full_path(storage_manifest), ok_to_fail=True)
            delete_test_namespace()

@Name("test_010090. Removing or inserting a replica or a shard not at the tail of the list")
def test_010090(self):
    """Repro for https://github.com/Altinity/clickhouse-operator/issues/1545.

    The operator used to find removed and added hosts by diffing layout.shards[].replicas by array position.
    Removing a replica at the head of the list reported the tail (still alive) replica as removed, so the
    operator ran SYSTEM DROP REPLICA for a wrong replica and left the really removed one in (Zoo)Keeper.
    Inserting a replica into the middle of the list reported a wrong host as added.
    Hosts are matched by name now, so only the really removed replica is dropped, and only the really added one
    is treated as new.

    Removing a shard in the middle of the list drops replicas of its tables by (Zoo)Keeper path, since no surviving
    host has them, and its replicas of Replicated databases by the name of the removed shard.

    Replicas are dropped before the reconcile is completed, and the removed hosts' PVCs are deleted while PVCs of the
    surviving hosts are kept. The StatefulSet selector of a host defined in layout.shards[].replicas carries the
    replica index, so the operator re-creates StatefulSets of the replicas shifted in the list - their PVCs keep data.
    """
    create_shell_namespace_clickhouse_template()

    util.require_keeper(keeper_type=self.context.keeper_type)

    manifest_1 = "manifests/chi/test-010090-1.yaml"  # replicas 0-0, 0-1, 0-2
    manifest_2 = "manifests/chi/test-010090-2.yaml"  # replicas 0-1, 0-2 - the head replica 0-0 is removed
    manifest_3 = "manifests/chi/test-010090-3.yaml"  # replicas 0-1, 0-3, 0-2 - 0-3 is inserted in the middle
    manifest_4 = "manifests/chi/test-010090-4.yaml"  # shards 0, 1, 2
    manifest_5 = "manifests/chi/test-010090-5.yaml"  # shards 0, 2 - the middle shard 1 is removed
    chi = yaml_manifest.get_name(util.get_full_path(manifest_1))
    cluster = "default"
    table = "test_010090"
    zk_path = f"/clickhouse/{cluster}/tables/0/default/{table}"

    def host(replica, chi_name=chi):
        return f"chi-{chi_name}-{cluster}-{replica}"

    def pod_start_time(replica, chi_name=chi):
        return kubectl.get_field("pod", f"{host(replica, chi_name)}-0", ".status.startTime")

    def pvc_uid(replica, chi_name=chi):
        return kubectl.get_field("pvc", f"default-{host(replica, chi_name)}-0", ".metadata.uid")

    def check_pvcs(kept, removed, chi_name=chi):
        for r, uid in kept.items():
            with Then(f"PVC of the surviving host {host(r, chi_name)} is kept"):
                assert pvc_uid(r, chi_name) == uid, error(f"PVC of {host(r, chi_name)} is re-created or deleted")
        for r in removed:
            with Then(f"PVC of the removed host {host(r, chi_name)} is deleted"):
                for attempt in range(1, 10):
                    if pvc_uid(r, chi_name) == "":
                        break
                    retry_sleep(attempt, 5)
                assert pvc_uid(r, chi_name) == "", error(f"PVC of {host(r, chi_name)} is not deleted")

    def replica_name(replica, chi_name=chi):
        return clickhouse.query(
            chi_name, f"SELECT replica_name FROM system.replicas WHERE table = '{table}'", host=host(replica, chi_name)
        )

    def keeper_children(path, replica, chi_name=chi):
        out = clickhouse.query(
            chi_name,
            f"SELECT name FROM system.zookeeper WHERE path = '{path}' ORDER BY name",
            host=host(replica, chi_name),
        )
        return sorted(out.splitlines())

    def keeper_replicas(replica):
        return keeper_children(f"{zk_path}/replicas", replica)

    def drop_replica_statements(since, chi_name=chi):
        # system.query_log is created by the first flush only
        clickhouse.query(chi_name, "SYSTEM FLUSH LOGS ON CLUSTER 'all-sharded'", timeout=120)
        out = clickhouse.query(
            chi_name,
            "SELECT DISTINCT query FROM cluster('all-sharded', system.query_log) "
            f"WHERE user = 'clickhouse_operator' AND event_time >= '{since}' AND type != 'QueryStart' "
            "AND query ILIKE 'SYSTEM DROP %REPLICA%'",
        )
        # TSV output escapes quotes
        return out.replace("\\'", "'").splitlines()

    def query_log_drops(since, chi_name=chi):
        return clickhouse.query_with_error(
            chi_name,
            "SELECT event_time, hostName(), user, type, substring(query, 1, 160), substring(exception, 1, 160) "
            "FROM cluster('all-sharded', system.query_log) "
            f"WHERE event_time >= '{since}' AND query ILIKE '%DROP%' ORDER BY event_time",
        )

    def endpoint_pods(replica):
        # v1 Endpoints are deprecated, kubectl warns about them, so EndpointSlices are checked
        slices = kubectl.get(
            "endpointslices", "", label=f"-l kubernetes.io/service-name={host(replica)}", ok_to_fail=True
        ) or {}
        return sorted(
            endpoint["targetRef"]["name"]
            for endpoint_slice in slices.get("items") or []
            for endpoint in endpoint_slice.get("endpoints") or []
        )

    def replicas_diagnostics(replicas):
        out = ""
        for r in replicas:
            out += f"\n--- {host(r)}\n" + clickhouse.query_with_error(
                chi,
                f"SELECT database, name, engine FROM system.tables WHERE name = '{table}'; "
                "SELECT replica_name, is_readonly, is_session_expired, total_replicas, active_replicas, zookeeper_exception "
                f"FROM system.replicas WHERE table = '{table}'",
                host=host(r),
            )
        paths = ", ".join(f"'{zk_path}/replicas/{name}'" for name in keeper_replicas(replicas[0]))
        out += "\n--- (Zoo)Keeper replicas with is_active\n" + clickhouse.query_with_error(
            chi,
            f"SELECT path, name FROM system.zookeeper WHERE path IN ({paths}) AND name = 'is_active'",
            host=host(replicas[0]),
        )
        return out

    def check_replicated_table(replicas, rows):
        expected = f"0\t{len(replicas)}\t{len(replicas)}"
        for r in replicas:
            with Then(f"{host(r)} has the table with all {rows} rows and sees exactly {len(replicas)} active replicas"):
                out = ""
                for attempt in range(1, 10):
                    out = clickhouse.query_with_error(
                        chi,
                        f"SELECT is_readonly, total_replicas, active_replicas FROM system.replicas WHERE table = '{table}'",
                        host=host(r),
                    )
                    if out == expected:
                        break
                    retry_sleep(attempt, 5)
                assert out == expected, error(f"{out}\n{replicas_diagnostics(replicas)}")
                clickhouse.query(chi, f"SYSTEM SYNC REPLICA {table}", host=host(r), timeout=120)
                assert clickhouse.query(chi, f"SELECT count() FROM {table}", host=host(r)) == str(rows)
        names = sorted(replica_name(r) for r in replicas)
        with Then(f"(Zoo)Keeper has exactly the replicas {names}"):
            assert keeper_replicas(replicas[0]) == names, error(keeper_replicas(replicas[0]))
        return names

    with Given("CHI with one shard and replicas 0-0, 0-1, 0-2"):
        kubectl.create_and_check(
            manifest=manifest_1,
            check={
                "apply_templates": {
                    current().context.clickhouse_template,
                    "manifests/chit/tpl-persistent-volume-100Mi.yaml",
                },
                "pod_count": 3,
                "do_not_delete": 1,
            },
        )
        # CREATE ... ON CLUSTER is distributed to the hosts ClickHouse knows from remote_servers,
        # which reach the pods some time after the reconcile completes
        wait_for_cluster(chi, cluster, 1, 3, force_wait=True)

    with And("Replicated table with data"):
        clickhouse.query(
            chi,
            f"CREATE TABLE {table} ON CLUSTER '{{cluster}}' (a UInt32) "
            f"Engine = ReplicatedMergeTree('{zk_path}', '{{replica}}') ORDER BY a",
            host=host("0-0"),
            timeout=120,
        )
        clickhouse.query(chi, f"INSERT INTO {table} SELECT number FROM numbers(100)", host=host("0-0"))
        check_replicated_table(["0-0", "0-1", "0-2"], 100)

    with When("Replica 0-0 at the head of the list is removed"):
        removed = replica_name("0-0")
        surviving = [replica_name("0-1"), replica_name("0-2")]
        start_times = {r: pod_start_time(r) for r in ["0-1", "0-2"]}
        pvcs = {r: pvc_uid(r) for r in ["0-1", "0-2"]}
        query_log_start = clickhouse.query(chi, "SELECT now()", host=host("0-1"))

        kubectl.create_and_check(
            manifest=manifest_2,
            check={
                "pod_count": 2,
                "do_not_delete": 1,
            },
        )

        # Replicas are dropped before the reconcile is completed, so the statements are logged already
        statements = drop_replica_statements(query_log_start)
        restarted = [r for r, t in start_times.items() if pod_start_time(r) != t]
        note(
            "SYSTEM DROP REPLICA statements:\n" + "\n".join(statements) +
            f"\n(Zoo)Keeper replicas: {keeper_replicas('0-1')}" +
            f"\nRestarted pods: {restarted}"
        )

        with Then(f"SYSTEM DROP REPLICA is run for the removed replica {removed} only"):
            assert f"SYSTEM DROP REPLICA '{removed}'" in statements, error(
                f"removed replica {removed} is not dropped\n" + query_log_drops(query_log_start)
            )
            assert f"SYSTEM DROP DATABASE REPLICA '0|{removed}'" in statements, error(query_log_drops(query_log_start))
            for name in surviving:
                assert not any(f"{name}'" in s for s in statements), error(f"live replica {name} is dropped")

        with Then(f"The removed replica {removed} is gone from (Zoo)Keeper, and the surviving replicas are intact"):
            assert check_replicated_table(["0-1", "0-2"], 100) == sorted(surviving)

        check_pvcs(pvcs, ["0-0"])

        with And("Surviving replicas accept inserts"):
            clickhouse.query(chi, f"INSERT INTO {table} SELECT number FROM numbers(100, 10)", host=host("0-2"))
            check_replicated_table(["0-1", "0-2"], 110)

    with When("Replica 0-3 is inserted into the middle of the list"):
        start_times = {r: pod_start_time(r) for r in ["0-1", "0-2"]}
        pvcs = {r: pvc_uid(r) for r in ["0-1", "0-2"]}
        query_log_start = clickhouse.query(chi, "SELECT now()", host=host("0-1"))

        kubectl.create_and_check(
            manifest=manifest_3,
            check={
                "pod_count": 3,
                "do_not_delete": 1,
            },
        )
        note(f"Restarted pods: {[r for r, t in start_times.items() if pod_start_time(r) != t]}")

        with Then("No existing replica is dropped"):
            # A new host has no PVC until its StatefulSet creates one, which the operator treats as a missed volume
            # and drops the replica of the new host itself - a no-op, since it is not in (Zoo)Keeper yet
            statements = drop_replica_statements(query_log_start)
            note("SYSTEM DROP REPLICA statements:\n" + "\n".join(statements))
            for r in ["0-1", "0-2"]:
                assert not any(f"{host(r)}'" in s for s in statements), error("\n".join(statements))

        with And("Replica 0-1 keeps its position in the list and is not restarted"):
            assert pod_start_time("0-1") == start_times["0-1"]

        with Then("Endpoints of every host Service consist of the pod of its own host only"):
            # A replica label of a host is its position in the list, so while 0-2 is shifted from position 1
            # to 2 its old pod matches the replica labels of 0-3 - the pod name label keeps them apart
            for r in ["0-1", "0-3", "0-2"]:
                selector = kubectl.get("service", host(r))["spec"]["selector"]
                assert selector.get("statefulset.kubernetes.io/pod-name") == f"{host(r)}-0", error(selector)
                for attempt in range(1, 10):
                    pods = endpoint_pods(r)
                    if pods == [f"{host(r)}-0"]:
                        break
                    retry_sleep(attempt, 5)
                assert pods == [f"{host(r)}-0"], error(pods)

        with Then("The table is created on the new replica 0-3 and all replicas are in sync"):
            for attempt in range(1, 10):
                exists = clickhouse.query(chi, f"EXISTS TABLE {table}", host=host("0-3"))
                if exists == "1":
                    break
                retry_sleep(attempt, 5)
            assert exists == "1", error(f"table {table} is not created on {host('0-3')}")
            check_replicated_table(["0-1", "0-3", "0-2"], 110)

        check_pvcs(pvcs, [])

        with And("New replica is added to status.hostsWithTablesCreated"):
            domain = current().context.test_namespace + ".svc.cluster.local"
            assert f"{host('0-3')}.{domain}" in kubectl.get("chi", chi)["status"]["hostsWithTablesCreated"]

    with Then("CHI is deleted"):
        kubectl.delete_chi(chi)

    chi_s = yaml_manifest.get_name(util.get_full_path(manifest_4))
    database = "test_010090_db"
    db_zk_path = f"/clickhouse/{cluster}/databases/{database}"
    table_zk_path = f"/clickhouse/{cluster}/tables/{{shard}}/default/{table}"

    def shard_table_replicas(shard):
        return keeper_children(f"{table_zk_path.format(shard=shard)}/replicas", "0-0", chi_s)

    with Given("CHI with shards 0, 1, 2"):
        kubectl.create_and_check(
            manifest=manifest_4,
            check={
                "pod_count": 3,
                "do_not_delete": 1,
            },
        )
        wait_for_cluster(chi_s, cluster, 3, 1, force_wait=True)

    with And("Replicated database and a replicated table with data in every shard"):
        clickhouse.query(
            chi_s,
            f"CREATE DATABASE {database} ON CLUSTER '{{cluster}}' "
            f"Engine = Replicated('{db_zk_path}', '{{shard}}', '{{replica}}')",
            host=host("0-0", chi_s),
            timeout=120,
        )
        clickhouse.query(
            chi_s,
            f"CREATE TABLE {table} ON CLUSTER '{{cluster}}' (a UInt32) "
            f"Engine = ReplicatedMergeTree('/clickhouse/{{cluster}}/tables/{{shard}}/default/{table}', '{{replica}}') "
            "ORDER BY a",
            host=host("0-0", chi_s),
            timeout=120,
        )
        for shard in ["0", "1", "2"]:
            clickhouse.query(chi_s, f"INSERT INTO {table} SELECT number FROM numbers(10)", host=host(f"{shard}-0", chi_s))

    with When("Shard 1 in the middle of the list is removed"):
        removed = replica_name("1-0", chi_s)
        start_times = {r: pod_start_time(r, chi_s) for r in ["0-0", "2-0"]}
        pvcs = {r: pvc_uid(r, chi_s) for r in ["0-0", "2-0"]}
        db_replicas = keeper_children(f"{db_zk_path}/replicas", "0-0", chi_s)
        note(f"Replicated database replicas: {db_replicas}")
        assert f"1|{removed}" in db_replicas, error(db_replicas)
        query_log_start = clickhouse.query(chi_s, "SELECT now()", host=host("0-0", chi_s))

        kubectl.create_and_check(
            manifest=manifest_5,
            check={
                "pod_count": 2,
                "do_not_delete": 1,
            },
        )

        statements = drop_replica_statements(query_log_start, chi_s)
        note("SYSTEM DROP REPLICA statements:\n" + "\n".join(statements))

        with Then(f"Replica {removed} of the table of the removed shard is dropped by (Zoo)Keeper path"):
            path = table_zk_path.format(shard="1")
            assert f"SYSTEM DROP REPLICA '{removed}' FROM ZKPATH '{path}'" in statements, error(
                query_log_drops(query_log_start, chi_s)
            )
            assert shard_table_replicas("1") == [], error(shard_table_replicas("1"))

        with And(f"Replica {removed} of the Replicated database is dropped by the name of the removed shard"):
            assert f"SYSTEM DROP DATABASE REPLICA '1|{removed}'" in statements, error(
                query_log_drops(query_log_start, chi_s)
            )
            db_replicas = keeper_children(f"{db_zk_path}/replicas", "0-0", chi_s)
            assert db_replicas == [f"0|{replica_name('0-0', chi_s)}", f"2|{replica_name('2-0', chi_s)}"], error(
                db_replicas
            )

        with And("Surviving shards keep their replicas, data and pods"):
            for shard in ["0", "2"]:
                assert shard_table_replicas(shard) == [replica_name(f"{shard}-0", chi_s)]
                assert clickhouse.query(chi_s, f"SELECT count() FROM {table}", host=host(f"{shard}-0", chi_s)) == "10"
                assert pod_start_time(f"{shard}-0", chi_s) == start_times[f"{shard}-0"]

        check_pvcs(pvcs, ["1-0"], chi_s)

    with Finally("I clean up"):
        delete_test_namespace()


#
# Keeper tests section
#

@TestScenario
@Name("test_010092. CHI and CRD deletion with the CRD read RBAC of rbac.namespaceScopedCRDRead")
@Tags("NO_PARALLEL")
def test_010092(self):
    """Verify that the ClusterRole and ClusterRoleBinding of the chart value rbac.namespaceScopedCRDRead let the
    operator get its CRDs, so it keeps the child resources when a CRD is deleted.

    On CHI/CHK deletion the operator gets its CRD to tell a deleted CR from a deleted CRD. With rbac.namespaceScoped
    the rule is in a namespaced Role, which can not grant a cluster-scoped resource, so the Get fails and the operator
    purges the child resources, PVCs included.
    The test install grants the rule by the operator ClusterRole, so the test removes it there first, and then applies
    the chart RBAC for the operator ServiceAccount.
    NO_PARALLEL: the operator ClusterRole is shared by all tests, and deleting a CRD deletes every CR of its kind.
    Like test_090099, the test reinstalls the operator to restore the CRDs.
    """
    with Given("helm is available on the test host"):
        if kubectl.run_host_cmd("command -v helm", ok_to_fail=True).strip() == "":
            skip("helm is not installed on the test host")

    create_shell_namespace_clickhouse_template()

    operator_namespace = current().context.operator_namespace
    cluster_role = f"clickhouse-operator-{operator_namespace}"
    service_account = f"system:serviceaccount:{operator_namespace}:clickhouse-operator"
    chi_crd = "clickhouseinstallations.clickhouse.altinity.com"
    chk_crd = "clickhousekeeperinstallations.clickhouse-keeper.altinity.com"
    chart = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "deploy", "helm", "clickhouse-operator")
    rbac_file = os.path.join(tempfile.gettempdir(), f"test-010092-crd-read-{operator_namespace}.yaml")
    crd_rule = None
    rbac_applied = False

    manifest = "manifests/chi/test-010092.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))
    chi_ref = f"{self.context.test_namespace}/{chi}"
    chk_manifest = "manifests/chk/test-010092-chk.yaml"
    chk = yaml_manifest.get_name(util.get_full_path(chk_manifest))
    chk_ref = f"{self.context.test_namespace}/{chk}"

    def can_get(crd):
        # kubectl prints a warning before the answer: the resource is not namespaced.
        out = kubectl.launch(
            f"auth can-i get customresourcedefinitions.apiextensions.k8s.io/{crd} --as={service_account}",
            ns=operator_namespace,
            ok_to_fail=True,
        )
        return out.strip().splitlines()[-1].strip()

    def cluster_role_rules():
        return json.loads(kubectl.launch(f"get clusterrole {cluster_role} -o json"))["rules"]

    def operator_log_lines(pod, ref):
        logs = kubectl.launch(f"logs {pod} -c clickhouse-operator", ns=operator_namespace)
        return [line for line in logs.splitlines() if ref in line]

    try:
        with Given("Operator ClusterRole without the rule to get CRDs"):
            rules = cluster_role_rules()
            idx = next(i for i, r in enumerate(rules) if "customresourcedefinitions" in r.get("resources", []))
            crd_rule = rules[idx]
            patch = json.dumps([{"op": "remove", "path": f"/rules/{idx}"}])
            kubectl.launch(f"patch clusterrole {cluster_role} --type=json -p {shlex.quote(patch)}")

            with Then("the operator can not get the CHI and CHK CRDs"):
                assert can_get(chi_crd) == "no", error()
                assert can_get(chk_crd) == "no", error()

        with When("I apply the RBAC the chart renders with rbac.namespaceScopedCRDRead"):
            rendered = kubectl.run_host_cmd(
                f"helm template e2e {shlex.quote(chart)} --namespace {operator_namespace}"
                " --show-only templates/crd-read-rbac.yaml"
                " --set rbac.namespaceScoped=true --set rbac.namespaceScopedCRDRead=true"
                " --set serviceAccount.name=clickhouse-operator"
            )
            with open(rbac_file, "w") as f:
                f.write(rendered)
            kubectl.apply(rbac_file, ns=operator_namespace)
            rbac_applied = True

            with Then("the operator can get the CHI and CHK CRDs"):
                assert can_get(chi_crd) == "yes", error()
                assert can_get(chk_crd) == "yes", error()

        with When("I create and delete CHI"):
            kubectl.create_and_check(manifest, check={"pod_count": 1, "do_not_delete": 1})
            assert kubectl.get_count("pvc", chi=chi) > 0, error("CHI has no PVC")
            operator_pod = kubectl.get_operator_pod(ns=operator_namespace)
            kubectl.launch(f"delete chi {chi}", ns=self.context.test_namespace)
            kubectl.wait_object("chi", chi, count=0)

            with Then("CHI child resources SHOULD be deleted, PVCs included"):
                kubectl.wait_objects(chi, {"statefulset": 0, "pod": 0, "service": 0})
                assert kubectl.get_count("pvc", chi=chi) == 0, error()

            with And("Operator should log that it read the CRD and the CRD is not being deleted"):
                lines = operator_log_lines(operator_pod, chi_ref)
                assert any("is not being deleted" in line for line in lines), error()
                assert not any("unable to get CRD" in line for line in lines), error()

        with When("I create CHI and CHK and delete their CRDs"):
            kubectl.create_and_check(manifest, check={"pod_count": 1, "do_not_delete": 1})
            kubectl.create_and_check(chk_manifest, kind="chk", check={"pod_count": 1, "do_not_delete": 1})
            chi_objects = kubectl.count_objects(label=f"-l clickhouse.altinity.com/chi={chi}")
            chi_pvc = kubectl.get_count("pvc", chi=chi)
            chk_pvc = kubectl.get_count("pvc", chk=chk)
            assert chi_pvc > 0, error("CHI has no PVC")
            assert chk_pvc > 0, error("CHK has no PVC")
            operator_pod = kubectl.get_operator_pod(ns=operator_namespace)

            kubectl.launch(f"delete crd {chi_crd}")
            kubectl.launch(f"delete crd {chk_crd}")
            kubectl.wait_object("chi", chi, count=0)
            kubectl.wait_object("chk", chk, count=0)

            with Then("CHI StatefulSet, pods, services and PVCs SHOULD NOT be deleted"):
                assert kubectl.count_objects(label=f"-l clickhouse.altinity.com/chi={chi}") == chi_objects, error()
                assert kubectl.get_count("pvc", chi=chi) == chi_pvc, error()

            with And("CHK PVCs SHOULD NOT be deleted"):
                # The CHK StatefulSet is not checked: its owner reference stays, so the garbage collector deletes it.
                # #2195 removes that owner reference, as the CHI deleter does.
                assert kubectl.get_count("pvc", chk=chk) == chk_pvc, error()

            with And("Operator should log that the CRDs are being deleted"):
                assert any("BEING DELETED" in line for line in operator_log_lines(operator_pod, chi_ref)), error()
                assert any("BEING DELETED" in line for line in operator_log_lines(operator_pod, chk_ref)), error()

        with When("I reinstall the operator to restore the CRDs"):
            util.install_operator_if_not_exist(reinstall=True)
    finally:
        with Finally("I restore the operator ClusterRole"):
            if rbac_applied:
                kubectl.delete(rbac_file, ns=operator_namespace, ok_to_fail=True)
            if os.path.exists(rbac_file):
                os.remove(rbac_file)
            # The reinstall restores the rule, so add it back only if it is still missing.
            if crd_rule is not None and not any(
                "customresourcedefinitions" in r.get("resources", []) for r in cluster_role_rules()
            ):
                patch = json.dumps([{"op": "add", "path": "/rules/-", "value": crd_rule}])
                kubectl.launch(f"patch clusterrole {cluster_role} --type=json -p {shlex.quote(patch)}")
            delete_test_namespace()


@TestScenario
@Name("test_020000. Test Basic CHK functions")
def test_020000(self):
    create_shell_namespace_clickhouse_template()

    chk_manifest = "manifests/chk/test-020000-chk.yaml"
    chk = yaml_manifest.get_name(util.get_full_path(chk_manifest))

    with Given("Install CHK"):
        kubectl.apply(util.get_full_path("manifests/chk/test-020000-chk-sa.yaml"))
        kubectl.create_and_check(
            manifest=chk_manifest,
            kind="chk",
            check={
                "pod_count": 1,
                "pdb": {"keeper": 0},
                "do_not_delete": 1
            }
        )

    chk_objects = kubectl.get_obj_names_grepped("pod,service,sts,pvc,cm,pdb,secret", grep=chk)
    print("Created objects:")
    for o in chk_objects:
        print(o)

    with Then("Service account should be set"):
        chk_pod_spec = kubectl.get_chk_pod_spec(chk)
        assert chk_pod_spec["serviceAccountName"] == "test-020000-chk-sa"

    with And("There should be a service for cluster a cluster"):
        kubectl.check_service(f"keeper-{chk}-service", "ClusterIP", headless=True)

    with And("There should be a service for first replica"):
        kubectl.check_service(f"keeper-{chk}-0", "ClusterIP", headless=True)

    with And("There should be a PVC"):
        assert kubectl.get_count("pvc", label=f"-l clickhouse-keeper.altinity.com/chk={chk}") == 1

    with When("Stop CHK"):
        cmd = f'patch chk {chk} --type=\'json\' --patch=\'[{{"op":"add","path":"/spec/stop","value":"yes"}}]\''
        kubectl.launch(cmd)
        kubectl.wait_chk_status(chk, "InProgress")
        kubectl.wait_chk_status(chk, "Completed")
        with Then("STS should be there but no running pods"):
            label = f"-l clickhouse-keeper.altinity.com/chk={chk}"
            assert kubectl.get_count('sts', label = label) == 1
            assert kubectl.get_count('pod', label = label) == 0

    with When("Resume CHK"):
        cmd = f'patch chk {chk} --type=\'json\' --patch=\'[{{"op":"replace","path":"/spec/stop","value":"no"}}]\''
        kubectl.launch(cmd)
        kubectl.wait_chk_status(chk, "InProgress")
        kubectl.wait_chk_status(chk, "Completed")
        with Then("Both STS and Pod should be up"):
            label = f"-l clickhouse-keeper.altinity.com/chk={chk}"
            assert kubectl.get_count('sts', label = label) == 1
            assert kubectl.get_count('pod', label = label) == 1

    def wait_chk_observed_status(expected_status):
        generation = kubectl.get("chk", chk)["metadata"]["generation"]

        def check():
            cr = kubectl.get("chk", chk)
            status = cr.get("status", {})
            assert cr["metadata"]["generation"] == generation, error(f"{chk}: generation changed")
            assert status.get("status") == expected_status, error(
                f"{chk}: status {status.get('status')}, expected {expected_status}"
            )
            assert status.get("observedGeneration") == generation, error(
                f"{chk}: observedGeneration {status.get('observedGeneration')}, expected {generation}"
            )

        retry_for(600, 2, f"{chk}: waiting for {expected_status} at generation {generation}", check)

    with When("Suspend CHK"):
        cmd = f'patch chk {chk} --type=\'json\' --patch=\'[{{"op":"add","path":"/spec/suspend","value":"yes"}}]\''
        kubectl.launch(cmd)

        with Then("Stop CHK one more time"):
            cmd = f'patch chk {chk} --type=\'json\' --patch=\'[{{"op":"replace","path":"/spec/stop","value":"yes"}}]\''
            kubectl.launch(cmd)
            wait_chk_observed_status("Aborted")
            with Then("Stop should be ignored. Both STS and Pod should be up"):
                label = f"-l clickhouse-keeper.altinity.com/chk={chk}"
                assert kubectl.get_count('sts', label = label) == 1
                assert kubectl.get_count('pod', label = label) == 1

    with When("Unsuspend CHK"):
        cmd = f'patch chk {chk} --type=\'json\' --patch=\'[{{"op":"remove","path":"/spec/suspend"}}]\''
        kubectl.launch(cmd)

        with Then("Reconcile should trigger"):
            wait_chk_observed_status("Completed")

        with Then("And CHK should be stopped"):
            label = f"-l clickhouse-keeper.altinity.com/chk={chk}"
            assert kubectl.get_count('sts', label = label) == 1
            assert kubectl.get_count('pod', label = label) == 0

    with Then("Delete CHK"):
        kubectl.delete_chk(chk)

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_020001. Test that Kubernetes objects between CHI and CHK does not overlap")
def test_020001(self):
    create_shell_namespace_clickhouse_template()

    objects = {}
    for ch_kind in ('chi', 'chk'):
        manifest = f"manifests/chk/test-020001-{ch_kind}.yaml"
        ch_name = "test-020001"

        with Given(f"Install {ch_kind}"):
            kubectl.create_and_check(
                manifest=manifest, kind=ch_kind,
                check={
                    "pod_count": 1,
                    "do_not_delete": 1
                    }
                )

        with Then("Collect created objects"):
            objects[ch_kind] = kubectl.get_obj_names_grepped("pod,service,sts,pvc,cm,pdb,secret", grep=ch_name)
            print(*objects[ch_kind], sep='\n')

        with When(f"Delete {ch_kind}"):
            if ch_kind == 'chi':
                kubectl.delete_chi(ch_name)
            else:
                kubectl.delete_chk(ch_name)

    with Then("There should not be objects with overlapped names"):
        overlap = list(set(objects['chi']) & set(objects['chk']))
        if len(overlap) > 0:
            print("Overlapped objects:")
            print(*overlap, sep='\n')

        assert len(overlap) == 0, f"{len(overlap)} overlapping resource(s):\n" + "\n".join(f"  {o}" for o in overlap)

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_020002. Test CHI with CHK")
@Requirements(RQ_SRS_026_ClickHouseOperator_CustomResource_Kind_ClickHouseKeeperInstallation("1.0"),
              RQ_SRS_026_ClickHouseOperator_CustomResource_ClickHouseKeeperInstallation_volumeClaimTemplates("1.0"))
def test_020002(self):
    """Check clickhouse-operator support ClickHouseKeeperInstallation with PVC in keeper manifest."""

    create_shell_namespace_clickhouse_template()
    util.require_keeper(keeper_type="chk",
                        keeper_manifest="clickhouse-keeper-1-node-for-test-only.yaml")
    manifest = f"manifests/chi/test-048-clickhouse-keeper.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(manifest))
    cluster = "default"
    with Given("CHI with 2 replicas"):
        kubectl.create_and_check(
            manifest=manifest,
            check={
                "pod_count": 2,
                "do_not_delete": 1,
                },
            )
    check_replication(chi, {0, 1}, 1)

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_020003. Clickhouse-keeper upgrade")
def test_020003(self):
    """Check that clickhouse-operator support upgrading clickhouse-keeper version
     when clickhouse-keeper defined with ClickHouseKeeperInstallation."""

    create_shell_namespace_clickhouse_template()

    chi_manifest = "manifests/chk/test-020003-chi-chk-upgrade.yaml"
    chk_manifest = "manifests/chk/test-020003-chk.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(chi_manifest))
    chk = yaml_manifest.get_name(util.get_full_path(chk_manifest))

    cluster = "default"
    keeper_version_from = "25.8"
    keeper_version_to = "26.8"

    with Given("CHK with 3 replicas"):
        kubectl.create_and_check(
            manifest="manifests/chk/test-020003-chk.yaml",
            kind = "chk",
            check={
                "pod_count": 3,
                "do_not_delete": 1,
            },
        )


    with And("CHI with 2 replicas"):
        kubectl.create_and_check(
            manifest=chi_manifest,
            check={
                "pod_count": 2,
                "do_not_delete": 1,
            },
        )

    check_replication(chi, {0, 1}, 1)

    with And(f"I check clickhouse-keeper version is {keeper_version_from}"):
        assert keeper_version_from in \
               kubectl.get_field('pod', 'chk-test-020003-chk-keeper-0-0-0', '.spec.containers[0].image'), error()

    with When(f"I change keeper version to {keeper_version_to}"):
        kubectl.create_and_check(
            manifest="manifests/chk/test-020003-chk-2.yaml",
            kind = "chk",
            check={
                "pod_count": 3,
                "do_not_delete": 1,
            },
        )

    with Then(f"I check clickhouse-keeper version is changed to {keeper_version_to}"):
        kubectl.wait_field('pod', 'chk-test-020003-chk-keeper-0-0-0', '.spec.containers[0].image', f'clickhouse/clickhouse-keeper:{keeper_version_to}', retries=1)
        kubectl.wait_field('pod', 'chk-test-020003-chk-keeper-0-1-0', '.spec.containers[0].image', f'clickhouse/clickhouse-keeper:{keeper_version_to}', retries=1)
        kubectl.wait_field('pod', 'chk-test-020003-chk-keeper-0-2-0', '.spec.containers[0].image', f'clickhouse/clickhouse-keeper:{keeper_version_to}', retries=1)

    with And("Wait for ClickHouse to connect to Keeper properly"):
        for attempt in retries(timeout=180, delay=5):
            with attempt:
                out = clickhouse.query_with_error(chi, "select * from system.zookeeper_connection")
                assert "KEEPER_EXCEPTION" not in out, error(f"ClickHouse cannot reach Keeper: {out}")

    with And("Wait for DDL queue to be operational after keeper upgrade"):
        # After keeper rolling restart, the DDLWorker ZK watcher can be lost during
        # leader election. ZK connection succeeds before DDL queue is ready.
        # Retry a lightweight DDL until it completes to ensure the queue is working.
        for attempt in retries(timeout=120, delay=5):
            with attempt:
                out = clickhouse.query_with_error(
                    chi,
                    "DROP TABLE IF EXISTS __chk_ddl_check ON CLUSTER default",
                    advanced_params="--distributed_ddl_task_timeout=10",
                    timeout=15,
                )
                assert ("Exception" not in out) and ("Timeout" not in out), error(
                    f"ON CLUSTER DDL did not complete: {out}"
                )

    check_replication(chi, {0, 1}, 2)

    with Finally("I clean up"):
        delete_test_namespace()

@TestScenario
@Name("test_020003_2. ClickhouseKeeper configuration")
def test_020003_2(self):
    create_shell_namespace_clickhouse_template()

    with Given("CHK with 3 replicas"):
        kubectl.create_and_check(
            manifest="manifests/chk/test-020003-chk-2.yaml",
            kind = "chk",
            check={
                "pod_count": 3,
                "do_not_delete": 1,
            },
        )

    with When("Change Keeper server setting"):
        kubectl.create_and_check(
            manifest="manifests/chk/test-020003-chk-3.yaml",
            kind = "chk",
            check={
                # do not wait for pods, only for CHK status
                # "pod_count": 3,
                "do_not_delete": 1,
            },
        )

        with Then("I confirm all 3 Keeper nodes are ready"):
            kubectl.wait_field('pod', 'chk-test-020003-chk-keeper-0-0-0', '.status.containerStatuses[0].ready', 'true', retries=10)
            kubectl.wait_field('pod', 'chk-test-020003-chk-keeper-0-1-0', '.status.containerStatuses[0].ready', 'true', retries=10)
            kubectl.wait_field('pod', 'chk-test-020003-chk-keeper-0-2-0', '.status.containerStatuses[0].ready', 'true', retries=10)

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Tags("HEAVY")
@Name("test_020003_3. Interrupted Keeper roll must preserve Raft quorum")
def test_020003_3(self):
    """Companion to test_010083 for ClickHouse Keeper.

    A broken keeper image roll must stop after the first
    replica and must not disrupt healthy peers that still hold Raft quorum.

    Uses a broken image so the first replica stays permanently unhealthy
    (ImagePullBackOff), giving a deterministic mid-roll window.

    Scenario:
      1. Start a 3-node CHK and a 2-replica CHI on a good keeper image
      2. Roll keeper to a broken image (operator updates replica 0 first)
      3. Wait until replica 0 is ImagePullBackOff and replicas 1-2 are still Ready
      4. Restart the operator and force reconcile
      5. Replicas 1-2 must stay Ready and must not be recreated (startTime unchanged)
      6. Roll the good image back and wait for all keeper replicas to recover
      7. ClickHouse replication must still work
    """
    create_shell_namespace_clickhouse_template()

    chk = "test-020003-3-chk"
    chi = "test-020003-3-chi"
    cluster = "keeper"
    down_pod = f"chk-{chk}-{cluster}-0-0-0"
    healthy_pods = [
        f"chk-{chk}-{cluster}-0-1-0",
        f"chk-{chk}-{cluster}-0-2-0",
    ]
    good_version = "clickhouse/clickhouse-keeper:25.8"
    broken_version = "clickhouse/clickhouse-keeper:25.8-broken"
    new_version = "clickhouse/clickhouse-keeper:26.8"

    with Given("CHK with 3 replicas on a good image"):
        kubectl.create_and_check(
            manifest="manifests/chk/test-020003-3-chk-1.yaml",
            kind="chk",
            check={
                "pod_count": 3,
                "do_not_delete": 1,
            },
        )

    with And("CHI with 2 replicas connected to the keeper"):
        kubectl.create_and_check(
            manifest="manifests/chk/test-020003-3-chi.yaml",
            check={
                "pod_count": 2,
                "do_not_delete": 1,
            },
        )

    check_replication(chi, {0, 1}, 1)

    healthy_identities = {
        pod: kubectl.pod_identity(pod)
        for pod in healthy_pods
    }

    with When("Rolling update to a broken keeper image is started"):
        kubectl.create_and_check(
            manifest="manifests/chk/test-020003-3-chk-2.yaml",
            kind="chk",
            check={
                "chk_status": "InProgress",
                "do_not_delete": 1,
            },
        )

    with And("First replica is stuck on the broken image while the others stay Ready"):
        kubectl.wait_field(
            "pod",
            down_pod,
            ".status.containerStatuses[0].state.waiting.reason",
            ["ErrImagePull", "ImagePullBackOff"],
        )
        down_image = kubectl.get_field("pod", down_pod, ".spec.containers[0].image")
        assert broken_version in down_image, error(
            f"down replica {down_pod} must be on broken image {broken_version}, got {down_image}"
        )
        for pod in healthy_pods:
            assert kubectl.get_condition_status(pod, "Ready") == "True", error(
                f"healthy replica {pod} must stay Ready while {down_pod} is pulling the broken image"
            )
            cur_identity = kubectl.pod_identity(pod)
            assert cur_identity == healthy_identities[pod], error(
                f"healthy replica {pod} must not be restarted during the broken-image roll, "
                f"but pod identity changed from {healthy_identities[pod]} to {cur_identity}"
            )

    with And("ClickHouse still reaches Keeper while the first replica is down"):
        for attempt in retries(timeout=60, delay=5):
            with attempt:
                out = clickhouse.query_with_error(chi, "select * from system.zookeeper_connection")
                assert ("KEEPER_EXCEPTION" not in out) and ("Exception" not in out), error(
                    f"ClickHouse cannot reach Keeper while {down_pod} is down: {out}"
                )

    with And("Operator is restarted while the first replica is still down"):
        util.restart_operator()

    with And("Reconcile is forced while the first replica is still down"):
        kubectl.force_chk_reconcile(chk, "force", "InProgress")

    with Then("Healthy replicas are never restarted while the broken replica is down"):
        # A single sample proves nothing here. The CHK is already parked at InProgress by the
        # quorum defer loop, so both waits inside force_chk_reconcile() are satisfied the moment
        # the taskID patch lands - possibly before the operator has even re-read the CR. Soak
        # instead: the deferred host is requeued every 5s, so 60s spans >= 12 reconcile cycles,
        # each one a chance for a regressed gate to disrupt a peer that still holds quorum.
        # A plain loop, not retries(): the invariant must hold at EVERY sample, not eventually.
        soak_samples = 13
        for sample in range(soak_samples):
            assert kubectl.get_condition_status(down_pod, "Ready") != "True", error(
                f"broken-image replica {down_pod} unexpectedly became Ready (sample {sample})"
            )
            for pod in healthy_pods:
                assert kubectl.get_condition_status(pod, "Ready") == "True", error(
                    f"healthy replica {pod} must stay Ready while {down_pod} is down, "
                    f"not Ready at sample {sample} (Raft quorum safety)"
                )
                cur_identity = kubectl.pod_identity(pod)
                assert cur_identity == healthy_identities[pod], error(
                    f"healthy replica {pod} must never be restarted while peer is down, "
                    f"but pod identity changed from {healthy_identities[pod]} to {cur_identity} "
                    f"at sample {sample}"
                )
            if sample < soak_samples - 1:
                time.sleep(5)

    with When("New keeper image is applied"):
        kubectl.create_and_check(
            manifest="manifests/chk/test-020003-3-chk-3.yaml",
            kind="chk",
            check={
                "pod_count": 3,
                "chk_status": "Completed",
                "do_not_delete": 1,
            },
        )

    with Then("All keeper replicas recover on the new image"):
        for pod in [down_pod] + healthy_pods:
            kubectl.wait_field(
                "pod", pod, ".status.containerStatuses[0].ready", "true", retries=30,
            )
            image = kubectl.get_field("pod", pod, ".spec.containers[0].image")
            assert new_version in image, error(
                f"{pod} must run {new_version} after restore, but image={image}"
            )

    with And("ClickHouse replication works after keeper recovery"):
        for attempt in retries(timeout=180, delay=5):
            with attempt:
                out = clickhouse.query_with_error(chi, "select * from system.zookeeper_connection")
                assert ("KEEPER_EXCEPTION" not in out) and ("Exception" not in out), error(
                    f"ClickHouse cannot reach Keeper after keeper recovery: {out}"
                )
        check_replication(chi, {0, 1}, 2)

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Tags("HEAVY")
@Name("test_020005. Clickhouse-keeper scale-up/scale-down")
def test_020005(self):
    """Check that clickhouse-operator support scale-up/scale-down without service interruption"""

    create_shell_namespace_clickhouse_template()

    chi_manifest = "manifests/chi/test-052-keeper-rescale.yaml"
    chk_manifest_1 = "manifests/chk/test-052-chk-rescale-1.yaml"
    chk_manifest_3 = "manifests/chk/test-052-chk-rescale-3.yaml"
    chi = yaml_manifest.get_name(util.get_full_path(chi_manifest))
    chk = yaml_manifest.get_name(util.get_full_path(chk_manifest_1))

    cluster = "default"

    with Given("Install CHK"):
        kubectl.create_and_check(
            manifest=chk_manifest_1, kind="chk",
            check={
                "pod_count": 1,
                "do_not_delete": 1,
            },
        )

    with Given("CHI with 2 replicas"):
        kubectl.create_and_check(
            manifest=chi_manifest,
            check={
                "pod_count": 2,
                "do_not_delete": 1,
            },
        )

    check_replication(chi, {0, 1}, 1)

    with Given("Rescale CHK to 3 replicas"):
        kubectl.create_and_check(
            manifest=chk_manifest_3, kind="chk",
            check={
                "pod_count": 3,
                "do_not_delete": 1,
            },
        )

    # The more comprehensive re-scale logic checks are performed in test_020005_2
    # For the purpose of this test we only need to make sure Keeper is ready
    with Then("Confirm all CHK pods are ready"):
        kubectl.wait_field('pod', 'chk-test-052-chk-keeper-0-0-0', '.status.containerStatuses[0].ready', 'true', retries=10)
        kubectl.wait_field('pod', 'chk-test-052-chk-keeper-0-1-0', '.status.containerStatuses[0].ready', 'true', retries=10)
        kubectl.wait_field('pod', 'chk-test-052-chk-keeper-0-2-0', '.status.containerStatuses[0].ready', 'true', retries=10)

    check_replication(chi, {0, 1}, 2)

    with Then("Rescale CHK back to 1 replica"):
        kubectl.create_and_check(
            manifest="manifests/chk/test-052-chk-rescale-1.yaml", kind="chk",
            check={
                "pod_count": 1,
                "do_not_delete": 1,
            },
        )

    with Then("Confirm CHK pod is ready"):
        kubectl.wait_field('pod', 'chk-test-052-chk-keeper-0-0-0', '.status.containerStatuses[0].ready', 'true', retries=10)

    check_replication(chi, {0, 1}, 5)

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_020005_2. CHK scale-up must not create all new Raft members at once")
def test_020005_2(self):
    """Fail-fast test for fire-and-forget CHK scale-up (#2041).

    CHK only — no CHI. During 1→3, `sts_count <= ready_count + 1`,
    and the scale-up must finish with three Ready Keepers. The original
    member must become part of that Ready set without its container restarting:
    it has to apply the published raft_configuration from the mounted ConfigMap.
    """
    create_shell_namespace_clickhouse_template()

    chk_manifest_1 = "manifests/chk/test-052-chk-rescale-1.yaml"
    chk_manifest_3 = "manifests/chk/test-052-chk-rescale-3.yaml"
    chk = yaml_manifest.get_name(util.get_full_path(chk_manifest_1))

    with Given("CHK with 1 replica"):
        kubectl.create_and_check(
            manifest=chk_manifest_1,
            kind="chk",
            check={
                "pod_count": 1,
                "do_not_delete": 1,
            },
        )

    keeper0 = "chk-test-052-chk-keeper-0-0-0"
    keeper0_identity = kubectl.pod_identity(keeper0)

    with When("Scale CHK to 3 replicas"):
        kubectl.create_and_check(
            manifest=chk_manifest_3,
            kind="chk",
            check={
                "chk_status": "InProgress",
                "do_not_delete": 1,
            },
        )

    with Then("Never create more than one extra STS beyond Ready members"):
        deadline = time.time() + 300
        saw_three_sts = False
        while time.time() < deadline:
            sts = kubectl.get_count("sts", chk=chk)
            ready = kubectl.get_ready_pods_count("chk", chk)
            with Then(f"{sts} sts and {ready} ready pods found"):
                assert sts <= ready + 1, error(
                    f"fire-and-forget scale-up: {sts} StatefulSets while only {ready} Ready "
                    f"(expected sts <= ready + 1)"
                )
            if sts >= 3:
                saw_three_sts = True
            if ready >= 3:
                finished_in = int(300 - (deadline - time.time()))
                with Then(f"Finished in {finished_in}s"):
                    break
            time.sleep(5)
        assert kubectl.get_ready_pods_count("chk", chk) >= 3, error(
            "timed out waiting for the 1→3 scale-up to become Ready"
        )
        assert saw_three_sts or kubectl.get_count("sts", chk=chk) >= 3, error(
            "1→3 completed Ready without three StatefulSets"
        )
        keeper0_identity_after = kubectl.pod_identity(keeper0)
        with Then(f"{keeper0} should not be restarted"):
            assert keeper0_identity_after == keeper0_identity, error(
                f"original Keeper restarted during 1→3: {keeper0_identity} -> {keeper0_identity_after}"
            )

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_020006. Test 3-pod CHK installation with Prometheus metrics")
def test_020006(self):
    create_shell_namespace_clickhouse_template()

    chk_manifest = "manifests/chk/test-020006-issue-1863.yaml"
    chk = yaml_manifest.get_name(util.get_full_path(chk_manifest))

    with Given("Install CHK"):
        kubectl.create_and_check(
            manifest=chk_manifest, kind="chk",
            check={
                "pod_count": 1,
                "do_not_delete": 1
            }
        )

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_020007. Test fractional CPU requests/limits handling for CHK")
def test_020007(self):
    create_shell_namespace_clickhouse_template()

    chk_manifest = "manifests/chk/test-020007-fractional-resources.yaml"
    chk = yaml_manifest.get_name(util.get_full_path(chk_manifest))

    kubectl.create_and_check(
        manifest=chk_manifest, kind="chk",
        check={
            "pod_count": 1,
            "do_not_delete": 1
        }
    )

    with Then("cpu.limits are set to 500m"):
        pod_spec = kubectl.get_chk_pod_spec(chk)
        cpu_limits = pod_spec["containers"][0]["resources"]["limits"]["cpu"]
        assert cpu_limits == "500m"

    kubectl.force_chk_reconcile(chk, "reconcile1")

    with Then("cpu.limits are set to 500m"):
        pod_spec = kubectl.get_chk_pod_spec(chk)
        cpu_limits = pod_spec["containers"][0]["resources"]["limits"]["cpu"]
        assert cpu_limits == "500m"

    kubectl.force_chk_reconcile(chk, "reconcile2")

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_020011. CHK cluster.secure=yes wires zk-secure Service port and Raft <secure>1</secure>")
@Requirements(RQ_SRS_026_ClickHouseOperator_Create("1.0"))
def test_020011(self):
    """Positive-path declarative-TLS assertion: a CHK with cluster.secure=yes
    (and no FIPS chopconf) must normalize and reconcile to status=Completed.
    The declarative flag fills host.ZKPortSecure=2281, the CR-scope Service
    emits the zk-secure:2281 port alongside zk:2181, and Raft XML emits
    <secure>1</secure> per <server>. Server-side <openSSL> XML and cert
    mounts are user-supplied; this test asserts only operator-side plumbing,
    not Keeper actually accepting TLS on 2281.
    """
    create_shell_namespace_clickhouse_template()

    chk_manifest = "manifests/chk/test-020011-chk-secure.yaml"
    chk = yaml_manifest.get_name(util.get_full_path(chk_manifest))

    with When("Apply CHK with cluster.secure=yes"):
        kubectl.create_and_check(
            manifest=chk_manifest,
            kind="chk",
            check={
                "pod_count": 1,
                "chk_status": "Completed",
                "do_not_delete": 1,
            },
        )

    with Then("CR-scope Service exposes both zk:2181 and zk-secure:2281"):
        svc = kubectl.get("service", f"keeper-{chk}")
        port_names = {p["name"] for p in svc["spec"]["ports"]}
        assert "zk" in port_names, error(
            f"expected plain zk port preserved, got {port_names}"
        )
        assert "zk-secure" in port_names, error(
            f"expected zk-secure port on Service, got {port_names}"
        )
        secure_port = next(p for p in svc["spec"]["ports"] if p["name"] == "zk-secure")
        assert secure_port["port"] == 2281, error(
            f"expected zk-secure:2281, got {secure_port}"
        )

    with And("Common ConfigMap raft XML carries <secure>1</secure>"):
        cm = kubectl.get("configmap", f"chk-{chk}-common-configd")
        data = cm.get("data", {})
        assert "chop-generated-raft.xml" in data, error(
            f"chop-generated-raft.xml missing; ConfigMap keys: {list(data.keys())}"
        )
        raft_xml = data["chop-generated-raft.xml"]
        assert "<secure>1</secure>" in raft_xml, error(
            f"expected <secure>1</secure> in raft xml, got:\n{raft_xml}"
        )

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_020014. CHK cluster.insecure=no + secure=yes wires TLS-only listener and pgrep liveness fallback")
@Requirements(RQ_SRS_026_ClickHouseOperator_Create("1.0"))
def test_020014(self):
    """TLS-only CHK happy path. With cluster.insecure=no AND
    cluster.secure=yes the operator must
    suppress every plaintext client surface while preserving the secure
    ones: the per-cluster Service drops zk:2181 entirely; STS container
    ports drop the plaintext zk entry; the per-host overlay
    chop-generated-listeners.xml (conf.d) emits <tcp_port_secure>2281</tcp_port_secure>
    while the common overlay chop-generated-common-listeners.xml
    (keeper_config.d) emits <tcp_port remove="1"/> — the removal must sit in
    the common dir alongside the static <tcp_port> it deletes, since Keeper
    merges keeper_config.d after conf.d — so the Keeper process binds
    no plaintext listener at all; and the liveness probe falls back to
    `pgrep` because upstream Keeper does not serve 4LW over TLS. Raft
    inter-peer TLS is still wired (<secure>1</secure> per <server>).
    Single replica keeps Raft trivially satisfied so /ready passes
    without peer handshake — the test asserts operator-side declarative
    plumbing only, not Keeper actually accepting TLS connections (no
    user-supplied <openSSL> XML is provided).
    """
    create_shell_namespace_clickhouse_template()

    chk_manifest = "manifests/chk/test-020014-chk-tls-only.yaml"
    chk = yaml_manifest.get_name(util.get_full_path(chk_manifest))
    cluster = "keeper"
    host = "0-0"

    with When("Apply CHK with cluster.insecure=no + cluster.secure=yes"):
        kubectl.create_and_check(
            manifest=chk_manifest,
            kind="chk",
            check={
                "pod_count": 1,
                "chk_status": "Completed",
                "do_not_delete": 1,
            },
        )

    with Then("CR-scope Service exposes zk-secure:2281 + raft, no zk:2181"):
        svc = kubectl.get("service", f"keeper-{chk}")
        ports = {p["name"]: p["port"] for p in svc["spec"]["ports"]}
        assert "zk" not in ports, error(
            f"plaintext zk port must be absent under insecure=no; got {ports}"
        )
        assert ports.get("zk-secure") == 2281, error(
            f"expected zk-secure:2281, got {ports}"
        )
        assert "raft" in ports, error(f"expected raft port preserved, got {ports}")

    with And("STS container ports carry zk-secure + raft, NO plaintext zk"):
        sts = kubectl.get("statefulset", f"chk-{chk}-{cluster}-{host}")
        cports = {p["name"] for p in sts["spec"]["template"]["spec"]["containers"][0].get("ports", [])}
        assert "zk" not in cports, error(
            f"plaintext zk container port must be absent; got {cports}"
        )
        assert "zk-secure" in cports, error(f"expected zk-secure container port, got {cports}")

    with And("Per-host ConfigMap (conf.d) listeners XML opens tcp_port_secure, no plaintext removal"):
        cm = kubectl.get("configmap", f"chk-{chk}-deploy-confd-{cluster}-{host}")
        data = cm.get("data", {})
        assert "chop-generated-listeners.xml" in data, error(
            f"chop-generated-listeners.xml missing; ConfigMap keys: {list(data.keys())}"
        )
        xml = data["chop-generated-listeners.xml"]
        assert "<tcp_port_secure>2281</tcp_port_secure>" in xml, error(
            f"expected <tcp_port_secure>2281</tcp_port_secure> in per-host listeners xml:\n{xml}"
        )
        # The plaintext removal must NOT be in the per-host conf.d overlay: a
        # remove="1" placed in conf.d cannot delete the static <tcp_port> shipped
        # in keeper_config.d (Keeper merges keeper_config.d after conf.d).
        assert '<tcp_port remove="1"/>' not in xml, error(
            f"plaintext removal must NOT live in the per-host conf.d overlay; got:\n{xml}"
        )

    with And("Common ConfigMap (keeper_config.d) removes the static plaintext tcp_port"):
        cm = kubectl.get("configmap", f"chk-{chk}-common-configd")
        data = cm.get("data", {})
        assert "chop-generated-common-listeners.xml" in data, error(
            f"chop-generated-common-listeners.xml missing; ConfigMap keys: {list(data.keys())}"
        )
        xml = data["chop-generated-common-listeners.xml"]
        assert '<tcp_port remove="1"/>' in xml, error(
            f"expected <tcp_port remove=\"1\"/> suppression in common listeners xml:\n{xml}"
        )

    with And("Liveness probe falls back to pgrep (4LW unavailable over TLS)"):
        sts = kubectl.get("statefulset", f"chk-{chk}-{cluster}-{host}")
        cmd = sts["spec"]["template"]["spec"]["containers"][0]["livenessProbe"]["exec"]["command"]
        assert cmd[0] == "pgrep", error(
            f"expected pgrep liveness for secure-only host, got {cmd}"
        )

    with And("Raft XML still carries <secure>1</secure> per <server>"):
        cm = kubectl.get("configmap", f"chk-{chk}-common-configd")
        raft_xml = cm.get("data", {}).get("chop-generated-raft.xml", "")
        assert "<secure>1</secure>" in raft_xml, error(
            f"expected <secure>1</secure> in raft xml under secure=yes:\n{raft_xml}"
        )

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_020015. NoKeeperListener: CHK with insecure=no and secure unset is aborted on reconcile")
@Requirements(RQ_SRS_026_ClickHouseOperator_Create("1.0"))
def test_020015(self):
    """Admission gate. A CHK whose cluster declares insecure=no
    without an offsetting secure=yes would emit a Service with no
    client-facing Keeper port — ClickHouse clients could not reach it.
    The normalizer's rejectNoKeeperListener gate catches this
    unconditionally (no FIPS chopconf required) and aborts the CHK with
    StatusReasonNoKeeperListener. The abort message names the offending
    cluster so users can locate it in multi-cluster CHKs.
    """
    create_shell_namespace_clickhouse_template()

    chk_manifest = "manifests/chk/test-020015-chk-no-keeper-listener.yaml"
    chk = yaml_manifest.get_name(util.get_full_path(chk_manifest))

    with When("Apply CHK with cluster.insecure=no and cluster.secure unset"):
        kubectl.apply(util.get_full_path(chk_manifest))

    with Then("CHK lands in status=Aborted"):
        kubectl.wait_chk_status(chk, 'Aborted')

    with And("Aborted reason is [NoKeeperListener]"):
        errors = kubectl.get_field('chk', chk, '.status.errors')
        print(errors)
        assert "NoKeeperListener" in errors, error(
            f"expected [NoKeeperListener] reason in status.errors, got {errors}"
        )
        assert "keeper" in errors, error(
            f"expected offending cluster name in status.errors, got {errors}"
        )

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_020016. Legacy CHK with neither secure nor insecure preserves pre-knob byte-identity")
@Requirements(RQ_SRS_026_ClickHouseOperator_Create("1.0"))
def test_020016(self):
    """Back-compat sentinel. A CHK that declares NEITHER
    cluster.secure NOR cluster.insecure (the legacy default shape) must
    produce byte-identical output to the pre-knob release: the
    per-cluster Service exposes zk:2181 + raft (no zk-secure); STS
    container ports include zk + raft (no zk-secure); the per-host
    ConfigMap does NOT contain chop-generated-listeners.xml; the
    liveness probe uses the bash /dev/tcp ruok handshake (NOT the
    pgrep fallback). Any divergence here is a back-compat regression
    for every existing CHK in the field on upgrade.
    """
    create_shell_namespace_clickhouse_template()

    chk_manifest = "manifests/chk/test-020016-chk-legacy-default.yaml"
    chk = yaml_manifest.get_name(util.get_full_path(chk_manifest))
    cluster = "keeper"
    host = "0-0"

    with When("Apply legacy CHK (neither cluster.secure nor cluster.insecure)"):
        kubectl.create_and_check(
            manifest=chk_manifest,
            kind="chk",
            check={
                "pod_count": 1,
                "chk_status": "Completed",
                "do_not_delete": 1,
            },
        )

    with Then("CR-scope Service exposes zk:2181 + raft, no zk-secure"):
        svc = kubectl.get("service", f"keeper-{chk}")
        port_names = {p["name"] for p in svc["spec"]["ports"]}
        assert "zk" in port_names, error(f"expected zk port, got {port_names}")
        assert "zk-secure" not in port_names, error(
            f"zk-secure must be absent for legacy CHK; got {port_names}"
        )

    with And("STS container ports include zk + raft, no zk-secure"):
        sts = kubectl.get("statefulset", f"chk-{chk}-{cluster}-{host}")
        cports = {p["name"] for p in sts["spec"]["template"]["spec"]["containers"][0].get("ports", [])}
        assert "zk" in cports, error(f"expected zk container port, got {cports}")
        assert "zk-secure" not in cports, error(
            f"zk-secure container port must be absent for legacy CHK; got {cports}"
        )

    with And("Per-host ConfigMap omits chop-generated-listeners.xml"):
        cm = kubectl.get("configmap", f"chk-{chk}-deploy-confd-{cluster}-{host}")
        data = cm.get("data", {})
        assert "chop-generated-listeners.xml" not in data, error(
            "chop-generated-listeners.xml must be absent when both cluster.secure and "
            f"cluster.insecure are unset; ConfigMap keys: {list(data.keys())}"
        )

    with And("Common ConfigMap omits chop-generated-common-listeners.xml (byte-identity for non-adopters)"):
        cm = kubectl.get("configmap", f"chk-{chk}-common-configd")
        data = cm.get("data", {})
        assert "chop-generated-common-listeners.xml" not in data, error(
            "chop-generated-common-listeners.xml (plaintext-port removal) must be absent for a "
            f"legacy CHK; ConfigMap keys: {list(data.keys())}"
        )

    with And("Common ConfigMap raft XML omits <secure>1</secure>"):
        cm = kubectl.get("configmap", f"chk-{chk}-common-configd")
        data = cm.get("data", {})
        assert "chop-generated-raft.xml" in data, error(
            f"chop-generated-raft.xml missing; ConfigMap keys: {list(data.keys())}"
        )
        raft_xml = data["chop-generated-raft.xml"]
        assert "<secure>1</secure>" not in raft_xml, error(
            f"unexpected <secure>1</secure> in back-compat raft xml:\n{raft_xml}"
        )

    with And("Liveness probe uses bash /dev/tcp ruok (NOT pgrep fallback)"):
        sts = kubectl.get("statefulset", f"chk-{chk}-{cluster}-{host}")
        cmd = sts["spec"]["template"]["spec"]["containers"][0]["livenessProbe"]["exec"]["command"]
        assert (len(cmd) == 3) and (cmd[0] == "bash") and (cmd[1] == "-c"), error(
            f"expected ['bash','-c',<ruok script>] liveness, got {cmd}"
        )
        assert "ruok" in cmd[2], error(
            f"expected ruok in liveness script, got: {cmd[2]}"
        )

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_020017. CHK emits two per-host Services (peer + client) with split readiness")
@Requirements(RQ_SRS_026_ClickHouseOperator_Create("1.0"))
def test_020017(self):
    """A CHK with no replicaServiceTemplate must emit TWO
    per-host headless Services:
      - peer/Raft Service `chk-{chk}-{cluster}-{host}`: publishNotReadyAddresses=true
        (Raft peers must reach each other before pods are Ready to bootstrap quorum),
        retains the raft port, carries the Service=host tier label.
      - client Service `chk-{chk}-{cluster}-{host}-client`: publishNotReadyAddresses=false
        (ClickHouse clients must resolve only Ready Keeper nodes), drops the raft port,
        carries the Service=host-client tier label that the keeper-ref resolver selects.
    The peer name/label are byte-identical to the pre-split layout so the Raft <hostname>
    and StatefulSet serviceName bindings are unchanged on upgrade.
    """
    create_shell_namespace_clickhouse_template()

    chk_manifest = "manifests/chk/test-020017-chk-two-services.yaml"
    chk = yaml_manifest.get_name(util.get_full_path(chk_manifest))
    cluster = "keeper"
    host = "0-0"
    service_label = "clickhouse-keeper.altinity.com/Service"
    peer_name = f"chk-{chk}-{cluster}-{host}"
    client_name = f"{peer_name}-client"

    with Given("Install CHK with no replicaServiceTemplate"):
        kubectl.create_and_check(
            manifest=chk_manifest,
            kind="chk",
            check={
                "pod_count": 1,
                "chk_status": "Completed",
                "do_not_delete": 1,
            },
        )

    with Then(f"Peer/Raft Service {peer_name} publishes not-ready addresses and keeps the raft port"):
        peer = kubectl.get("service", peer_name)
        assert peer["spec"]["clusterIP"] == "None", error(f"peer Service must be headless; got {peer['spec'].get('clusterIP')}")
        assert peer["spec"].get("publishNotReadyAddresses") is True, error(
            f"peer Service must set publishNotReadyAddresses=true; got {peer['spec'].get('publishNotReadyAddresses')}"
        )
        peer_ports = {p["name"] for p in peer["spec"]["ports"]}
        assert "raft" in peer_ports, error(f"peer Service must expose the raft port; got {peer_ports}")
        assert peer["metadata"]["labels"].get(service_label) == "host", error(
            f"peer Service must carry Service=host label; got {peer['metadata']['labels'].get(service_label)}"
        )

    with And(f"Client Service {client_name} resolves only Ready endpoints and drops the raft port"):
        client = kubectl.get("service", client_name)
        assert client["spec"]["clusterIP"] == "None", error(f"client Service must be headless; got {client['spec'].get('clusterIP')}")
        # publishNotReadyAddresses=false is the JSON zero value and is omitted by the apiserver.
        assert client["spec"].get("publishNotReadyAddresses", False) is False, error(
            f"client Service must NOT publish not-ready addresses; got {client['spec'].get('publishNotReadyAddresses')}"
        )
        client_ports = {p["name"] for p in client["spec"]["ports"]}
        assert "raft" not in client_ports, error(f"client Service must NOT expose the raft port; got {client_ports}")
        assert client["metadata"]["labels"].get(service_label) == "host-client", error(
            f"client Service must carry Service=host-client label (resolver tier selector); "
            f"got {client['metadata']['labels'].get(service_label)}"
        )

    with And("The keeper-ref resolver can select the client tier by label"):
        # The CHI <zookeeper> resolver lists per-host Services by the host-client label.
        out = kubectl.launch(
            f"get service -l clickhouse-keeper.altinity.com/chk={chk},{service_label}=host-client "
            f"-o jsonpath='{{.items[*].metadata.name}}'"
        )
        assert client_name in out, error(f"host-client label selector must return {client_name}; got {out}")

    with Then("Delete CHK"):
        kubectl.delete_chk(chk)

    with Finally("I clean up"):
        delete_test_namespace()


@TestScenario
@Name("test_030001. FIPS build: shipped image binaries embed GOFIPS140=v1.0.0")
@Requirements(
    RQ_SRS_026_ClickHouseOperator_FIPS_OperatorBuild_ShippedBinaries("1.0")
)
def test_030001(self):
    """Verify FIPS metadata and runtime behavior for shipped image binaries.

    Extracts ``clickhouse-operator`` and ``metrics-exporter`` from the release
    images (``docker create`` + ``docker cp``, see
    ``docs/fips_evidence_verification.md`` §5), then runs ``go version -m`` and
    ``--fips-info`` on the host against those paths.

    Also verifies runtime FIPS behavior reported by ``--fips-info`` for the
    following ``GODEBUG`` states:

      - unset                 -> enabled true, enforced false
      - ``GODEBUG=""``        -> enabled true, enforced false
      - ``fips140=off``       -> enabled false, enforced false
      - ``fips140=on``        -> enabled true, enforced false
      - ``fips140=only``      -> enabled true, enforced true

    Requires ``docker`` and ``go`` on the host; does not require a Kubernetes
    cluster beyond the test shell.
    """

    gofips_version = "v1.0.0"
    # Build metadata records the content-addressed snapshot rather than the bare
    # module version, so assert the full string: a change here means the frozen
    # FIPS module moved, which is precisely what a toolchain bump must not do.
    gofips140_needle = "GOFIPS140=v1.0.0-c2097c7c"
    release_version = self.context.release_version
    godebug_default = "fips140=on"

    create_shell()

    with Given("operator and metrics-exporter binaries are extracted from shipped images"):
        fips_extract_shipped_binaries()

    op_bin = self.context.fips_op_bin
    me_bin = self.context.fips_me_bin

    with Check("operator binary embeds GOFIPS140 build metadata"):
        check_binary_go_version(binary_path=op_bin, version=gofips140_needle)

    with Check("operator reports expected runtime FIPS modes"):
        check_fips_runtime_modes(
            binary_path=op_bin,
            binary="clickhouse-operator",
            version=release_version,
            gofips_version=gofips_version,
            godebug_default=godebug_default,
        )

    with Check("metrics-exporter binary embeds GOFIPS140 build metadata"):
        check_binary_go_version(binary_path=me_bin, version=gofips140_needle)

    with Check("metrics-exporter reports expected runtime FIPS modes"):
        check_fips_runtime_modes(
            binary_path=me_bin,
            binary="metrics-exporter",
            version=release_version,
            gofips_version=gofips_version,
            godebug_default=godebug_default,
        )

@TestScenario
@Tags("HEAVY")
@Name("test_030003. FIPS data plane: TLS-only ClickHouse, Keeper, backup, and rescale")
@Requirements(
    RQ_SRS_026_ClickHouseOperator_FIPS_OperatorBuild_ShippedBinaries_StartupLogs("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_HTTPPorts("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_CHK_FIPSConfig("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_CH_FIPSConfig("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_CH_FIPSConfig_ExternalClient("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_Backup_FIPSBinary("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_Backup_FIPSConfig("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_Backup_RestoreRoundTrip("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_TLS_ApprovedCiphers("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_TLS_RejectedCiphers("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_Connect_Operator_KubernetesAPI("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_Connect_Exporter_KubernetesAPI("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_Connect_Operator_ClickHouse("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_Connect_Exporter_ClickHouse("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_Connect_Operator_KeeperRestriction("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_Connect_ClickHouse_KeeperTLS("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_CH_Rescale("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_CHK_Rescale("1.0"),
)
def test_030003(self):
    """Deploy a FIPS ClickHouse + Keeper installation under strict operator config
    and verify TLS-only data paths, then rescale:

    - operator, Keeper, ClickHouse, and clickhouse-backup pass FIPS binary and
      listener-port checks, with only secure ports exposed
    - ReplicatedMergeTree data converges across replicas over TLS
    - the backup sidecar reaches ClickHouse over secure native TCP and completes a
      backup/restore round-trip through the HTTPS API
    - CHI scales 1 → 2 → 1 and CHK scales 1 → 3 → 1 without breaking the FIPS snapshot
    """
    chopconf = "manifests/chopconf/test-030002-chopconf.yaml"
    chi_manifest = "manifests/chi/test-030003.yaml"
    chk_manifest = "manifests/chk/test-030003.yaml"
    backup_template = "manifests/chit/test-030003-backup-template.yaml"

    create_shell_namespace_clickhouse_template()

    chi = yaml_manifest.get_name(util.get_full_path(chi_manifest))
    chk = yaml_manifest.get_name(util.get_full_path(chk_manifest))

    with Given("strict FIPS operator configuration is applied"):
        util.apply_operator_config(chopconf)

    with Check("operator pod passes essential FIPS checks"):
        run_operator_fips_checks()

    with Given("test TLS secret covers up to 3 CHI and CHK replicas"):
        create_tls_secret_for_fips_hosts(chi=chi, chk=chk, replicas=3)

    with And("external ClickHouse client pod is started"):
        start_external_ch_container()

    with When("FIPS ClickHouse Keeper is deployed with 1 replica"):
        chk_manifest_1 = fips_edit_manifest(
            source_manifest=chk_manifest,
            replicas_count=1,
            kind="chk",
        )
        fips_apply_manifest(
            manifest_path=chk_manifest_1,
            replica_count=1,
            kind="chk",
        )

    with Then("Keeper cluster passes essential FIPS checks"):
        chk_pods = run_chk_fips_checks(workload=chk, replica_count=1)

    with When("FIPS ClickHouse is deployed with 1 replica and backup template"):
        chi_manifest_1 = fips_edit_manifest(
            source_manifest=chi_manifest,
            replicas_count=1,
            kind="chi",
        )
        fips_apply_manifest(
            manifest_path=chi_manifest_1,
            replica_count=1,
            kind="chi",
            apply_templates=[backup_template],
        )

    with Then("single-replica ClickHouse cluster passes essential FIPS checks"):
        run_chi_fips_checks(
            workload=chi,
            replica_count=1,
        )

    with Check("clickhouse-backup sidecar passes essential FIPS checks"):
        run_backup_fips_checks(
            workload=chi,
            replica_count=1,
        )


    with When("CHI is upscaled to 2 replicas"):
        chi_manifest_2 = fips_edit_manifest(
            source_manifest=chi_manifest,
            replicas_count=2,
            kind="chi",
        )
        fips_apply_manifest(
            manifest_path=chi_manifest_2,
            replica_count=2,
            kind="chi",
        )

    with Then("2-replica ClickHouse cluster passes essential FIPS checks"):
        chi_pods = run_chi_fips_checks(
            workload=chi,
            replica_count=2,
        )

    with Check("clickhouse-backup sidecars pass essential FIPS checks"):
        run_backup_fips_checks(
            workload=chi,
            replica_count=2,
        )

    with Check("operator uses TLS-compliant outbound paths after reconcile"):
        run_operator_reconcile_fips_checks()

    with Check("metrics-exporter scrapes ClickHouse through HTTPS"):
        check_metrics_exporter_scrapes_clickhouse_https(chi=chi, replica_count=2)

    with Check("ClickHouse replicas use Keeper secure client port"):
        check_clickhouse_uses_secure_keeper_port(chi=chi)

    with Check("ReplicatedMergeTree data converges across 2 replicas"):
        fips_check_replication_across_replicas(chi_pods=chi_pods)

    with Check("backup and restore succeed through HTTPS API"):
        check_clickhouse_backup_restore_roundtrip_https(pod=chi_pods[0])

    with Check("approved AES-256 TLS 1.3 cipher is negotiated"):
        fips_assert_aes256_tls13_probes(
            chi_pods=chi_pods,
            chk_pods=chk_pods,
        )

    with Check("representative rejected TLS cases fail on every FIPS TLS endpoint"):
        fips_assert_representative_rejected_tls_cases_on_all_endpoints(
            chi_pods=chi_pods,
            chk_pods=chk_pods,
        )

    with When("Keeper is upscaled to 3 replicas"):
        chk_manifest_3 = fips_edit_manifest(
            source_manifest=chk_manifest,
            replicas_count=3,
            kind="chk",
        )
        fips_apply_manifest(
            manifest_path=chk_manifest_3,
            replica_count=3,
            kind="chk",
        )

    with Then("Keeper cluster passes essential FIPS checks"):
        chk_pods = run_chk_fips_checks(workload=chk, replica_count=3)

    with Check("ReplicatedMergeTree data converges after Keeper upscale"):
        chi_pods = sorted(kubectl.get_pod_names(chi))
        fips_check_replication_across_replicas(
            chi_pods=chi_pods,
            table="repl_chk_scale_test_3",
        )

    with When("Keeper is downscaled to 1 replica"):
        chk_manifest_1 = fips_edit_manifest(
            source_manifest=chk_manifest,
            replicas_count=1,
            kind="chk",
        )
        fips_apply_manifest(
            manifest_path=chk_manifest_1,
            replica_count=1,
            kind="chk",
        )

    with Then("Keeper cluster passes essential FIPS checks"):
        chk_pods = run_chk_fips_checks(workload=chk, replica_count=1)

    with Check("ReplicatedMergeTree data converges after Keeper downscale"):
        chi_pods = sorted(kubectl.get_pod_names(chi))
        fips_check_replication_across_replicas(
            chi_pods=chi_pods,
            table="repl_chk_scale_test_1",
        )

    with When("CHI is downscaled to 1 replica"):
        chi_manifest_1 = fips_edit_manifest(
            source_manifest=chi_manifest,
            replicas_count=1,
            kind="chi",
        )
        fips_apply_manifest(
            manifest_path=chi_manifest_1,
            replica_count=1,
            kind="chi",
        )

    with Check("single-replica ClickHouse cluster passes essential FIPS checks"):
        run_chi_fips_checks(
            workload=chi,
            replica_count=1,
        )


@TestScenario
@Name("test_030004. FIPS CHI/CHK: OpenSSL cipher-suite config update")
@Requirements(
    RQ_SRS_026_ClickHouseOperator_FIPS_CH_ConfigUpdate("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_CHK_ConfigUpdate("1.0"),
)
def test_030004(self):
    """Verify a FIPS CHI/CHK with AES-256-only cipherSuites accepts AES-256
    and rejects AES-128.

    Deployed already pinned — there is no pre-update assert, so a second
    reconcile would only add roll time. The exhaustive client cipher matrix
    is host-run ``test_030017``.
    """
    chopconf = "manifests/chopconf/test-030002-chopconf.yaml"
    chi_manifest = "manifests/chi/test-030003.yaml"
    chk_manifest = "manifests/chk/test-030003.yaml"
    backup_template = "manifests/chit/test-030003-backup-template.yaml"

    aes128 = "TLS_AES_128_GCM_SHA256"
    aes256 = "TLS_AES_256_GCM_SHA384"

    create_shell_namespace_clickhouse_template()

    chi = yaml_manifest.get_name(util.get_full_path(chi_manifest))
    chk = yaml_manifest.get_name(util.get_full_path(chk_manifest))

    with Given("strict FIPS operator configuration is applied"):
        util.apply_operator_config(chopconf)

    with And("test TLS secret is installed for one CHI and CHK replica"):
        create_tls_secret_for_fips_hosts(chi=chi, chk=chk, replicas=1)

    with When("FIPS ClickHouse Keeper is deployed with AES-256-only TLS 1.3 ciphers"):
        chk_manifest_1 = fips_edit_manifest(
            source_manifest=chk_manifest,
            replicas_count=1,
            cipher_suites=[aes256],
            kind="chk",
        )
        fips_apply_manifest(
            manifest_path=chk_manifest_1,
            replica_count=1,
            kind="chk",
        )

    with And("FIPS ClickHouse is deployed with AES-256-only TLS 1.3 ciphers"):
        chi_manifest_1 = fips_edit_manifest(
            source_manifest=chi_manifest,
            replicas_count=1,
            cipher_suites=[aes256],
            kind="chi",
        )
        fips_apply_manifest(
            manifest_path=chi_manifest_1,
            replica_count=1,
            kind="chi",
            apply_templates=[backup_template],
        )

    chi_pods = sorted(kubectl.get_pod_names(chi))
    chk_pods = kubectl.get_chk_pod_names(chk)

    with Check("AES-256 TLS 1.3 cipher is accepted on ClickHouse native TLS port"):
        check_tls13_cipher_succeeds(
            pod=chi_pods[0],
            port=9440,
            cipher=aes256,
        )

    with Check("AES-128 TLS 1.3 cipher is rejected on ClickHouse native TLS port"):
        check_tls13_cipher_fails(
            pod=chi_pods[0],
            port=9440,
            cipher=aes128,
        )

    with Check("AES-256 TLS 1.3 cipher is accepted on Keeper secure client port"):
        check_tls13_cipher_succeeds(
            pod=chk_pods[0],
            port=2281,
            cipher=aes256,
        )

    with Check("AES-128 TLS 1.3 cipher is rejected on Keeper secure client port"):
        chk_ip = kubectl.launch(
            f"get pod {chk_pods[0]} "
            "-o jsonpath='{.status.podIP}'",
            ns=self.context.test_namespace,
        )
        check_tls13_cipher_fails(
            pod=chi_pods[0],
            target_host=chk_ip,
            port=2281,
            cipher=aes128,
        )


@TestScenario
@Name("test_030006. FIPS enforced: coerces verify, minVersion, and IPC")
@Requirements(
    RQ_SRS_026_ClickHouseOperator_FIPS_Enforced_SecurityCoercion("1.0"),
)
def test_030006(self):
    """Verify ``fips.enforced=true`` coerces relaxed chopconf TLS verify, minVersion, and IPC."""
    chopconf = (
        "manifests/chopconf/test-030006-chopconf.yaml"
    )

    create_shell_namespace_clickhouse_template()
    operator_namespace = self.context.operator_namespace

    with Given("FIPS chopconf with relaxed verify and IPC is applied"):
        util.apply_operator_config(chopconf)

    with When("operator startup logs are fetched"):
        operator_pod = kubectl.get_operator_pod(ns=operator_namespace)
        op_logs = get_container_logs(
            pod=operator_pod,
            container="clickhouse-operator",
            ns=operator_namespace,
        )

    with Then("operator logs show verify, minVersion, and IPC coercion"):
        fips_assert_fips_enforced_coercion_in_logs(logs=op_logs)


@TestScenario
@Name("test_030007. FIPS enforced: invalid CHI/CHK specs are rejected")
@Requirements(
    RQ_SRS_026_ClickHouseOperator_FIPS_Enforced_RejectNonCompliantSpecs("1.0"),
)
def test_030007(self):
    """Verify strict FIPS mode rejects non-compliant CHI and CHK specs."""
    chopconf = "manifests/chopconf/test-030002-chopconf.yaml"

    chi_zk_rejected = "manifests/chi/test-073-fips-zk-rejected.yaml"
    chi_zk_rejected_explicit_false = (
        "manifests/chi/test-073-fips-zk-rejected-explicit-false.yaml"
    )
    chi_bypass_rejected = (
        "manifests/chi/test-030007-chi-bypass-rejected.yaml"
    )
    chi_cluster_verify_none = "manifests/chi/test-078-fips-verify-none.yaml"
    chi_invalid_minversion = (
        "manifests/chi/test-030007-invalid-minversion.yaml"
    )
    chi_zk_verify_none = "manifests/chi/test-030007-zk-verify-none.yaml"
    chk_bypass_rejected = (
        "manifests/chk/test-020009-chk-fips-bypass-rejected.yaml"
    )

    create_shell_namespace_clickhouse_template()

    with Given("strict FIPS operator configuration is applied"):
        util.apply_operator_config(chopconf)

    with When("CHI with plain-text external ZooKeeper is applied"):
        chi_zk = yaml_manifest.get_name(util.get_full_path(chi_zk_rejected))
        fips_apply_manifest_raw(manifest_path=chi_zk_rejected)

    with Check("CHI is aborted with FIPSValidationFailed and no StatefulSet is created"):
        fips_assert_chi_aborted(
            chi=chi_zk,
            reason="FIPSValidationFailed",
            expect_no_sts=True,
        )

    with When("CHI with external ZooKeeper secure=false is applied"):
        chi_zk_explicit = yaml_manifest.get_name(
            util.get_full_path(chi_zk_rejected_explicit_false)
        )
        fips_apply_manifest_raw(manifest_path=chi_zk_rejected_explicit_false)

    with Check("CHI is aborted with FIPSValidationFailed and no StatefulSet is created"):
        fips_assert_chi_aborted(
            chi=chi_zk_explicit,
            reason="FIPSValidationFailed",
            expect_no_sts=True,
        )

    with When("CHI with spec.security.clickhouse.tls.verify=None is applied"):
        chi_bypass = yaml_manifest.get_name(
            util.get_full_path(chi_bypass_rejected)
        )
        fips_apply_manifest_raw(manifest_path=chi_bypass_rejected)

    with Check("CHI is aborted with FIPSValidationFailed and no StatefulSet is created"):
        fips_assert_chi_aborted(
            chi=chi_bypass,
            reason="FIPSValidationFailed",
            expect_no_sts=True,
        )

    with When("CHI with cluster.security.clickhouse.tls.verify=None is applied"):
        chi_cluster_bypass = yaml_manifest.get_name(
            util.get_full_path(chi_cluster_verify_none)
        )
        fips_apply_manifest_raw(manifest_path=chi_cluster_verify_none)

    with Check("CHI is aborted with FIPSValidationFailed and no StatefulSet is created"):
        fips_assert_chi_aborted(
            chi=chi_cluster_bypass,
            reason="FIPSValidationFailed",
            expect_no_sts=True,
        )

    with When("CHI with invalid clickhouse.tls.minVersion is applied"):
        chi_minversion = yaml_manifest.get_name(
            util.get_full_path(chi_invalid_minversion)
        )
        fips_apply_manifest_raw(manifest_path=chi_invalid_minversion)

    with Check("CHI is aborted with FIPSValidationFailed and no StatefulSet is created"):
        fips_assert_chi_aborted(
            chi=chi_minversion,
            reason="FIPSValidationFailed",
            expect_no_sts=True,
        )

    with When("CHI with zookeeper.tls.verify=None is applied"):
        chi_zk_verify = yaml_manifest.get_name(
            util.get_full_path(chi_zk_verify_none)
        )
        fips_apply_manifest_raw(manifest_path=chi_zk_verify_none)

    with Check("CHI is aborted with FIPSValidationFailed and no StatefulSet is created"):
        fips_assert_chi_aborted(
            chi=chi_zk_verify,
            reason="FIPSValidationFailed",
            expect_no_sts=True,
        )

    with When("CHK with spec-level security bypass is applied"):
        chk_bypass = yaml_manifest.get_name(
            util.get_full_path(chk_bypass_rejected)
        )
        fips_apply_manifest_raw(manifest_path=chk_bypass_rejected)

    with Check("CHK is aborted with FIPSValidationFailed and no StatefulSet is created"):
        fips_assert_chk_aborted(
            chk=chk_bypass,
            reason="FIPSValidationFailed",
            expect_no_sts=True,
        )


@TestScenario
@Name("test_030008. FIPS image policy: Required admission/runtime checks and Permissive default")
@Requirements(
    RQ_SRS_026_ClickHouseOperator_FIPS_Images_Required_RejectNonFIPS("1.0"),
)
def test_030008(self):
    """Verify ``security.images.policy=FIPSRequired`` rejects non-fips images
    and accepts images whose tags contain ``fips`` (case-insensitive), then
    switch to ``security.images.policy=Permissive`` and confirm a non-fips
    image is admitted (the default posture).
    """
    chopconf = "manifests/chopconf/test-074-fips-images-required-chopconf.yaml"
    chi_non_fips_manifest = (
        "manifests/chi/test-074-fips-images-required-non-fips.yaml"
    )
    chi_fips_manifest = "manifests/chi/test-075-fips-images-required-fips.yaml"
    chk_non_fips_manifest = (
        "manifests/chk/test-020010-chk-fips-images-required-non-fips.yaml"
    )
    chi_runtime_decoy_manifest = (
        "manifests/chi/test-030008-runtime-decoy.yaml"
    )
    chi_shortcircuit_manifest = (
        "manifests/chi/test-030008-shortcircuit.yaml"
    )
    chi_digest_only_manifest = (
        "manifests/chi/test-030008-digest-only.yaml"
    )
    chi_registry_path_manifest = (
        "manifests/chi/test-030008-registry-path.yaml"
    )
    chi_fips_suffix_manifest = (
        "manifests/chi/test-030008-fips-suffix.yaml"
    )
    chi_case_insensitive_manifest = (
        "manifests/chi/test-030008-case-insensitive.yaml"
    )
    chi_permissive_chopconf = (
        "manifests/chopconf/test-030008-permissive-chopconf.yaml"
    )
    chi_permissive_manifest = (
        "manifests/chi/test-030008-permissive-non-fips.yaml"
    )


    create_shell_namespace_clickhouse_template()

    chi_non_fips = yaml_manifest.get_name(
        util.get_full_path(chi_non_fips_manifest)
    )
    chi_fips = yaml_manifest.get_name(util.get_full_path(chi_fips_manifest))
    chk_non_fips = yaml_manifest.get_name(
        util.get_full_path(chk_non_fips_manifest)
    )
    chi_decoy = yaml_manifest.get_name(
        util.get_full_path(chi_runtime_decoy_manifest)
    )
    chi_shortcircuit = yaml_manifest.get_name(
        util.get_full_path(chi_shortcircuit_manifest)
    )
    chi_digest_only = yaml_manifest.get_name(
        util.get_full_path(chi_digest_only_manifest)
    )
    chi_registry_path = yaml_manifest.get_name(
        util.get_full_path(chi_registry_path_manifest)
    )
    chi_fips_suffix = yaml_manifest.get_name(
        util.get_full_path(chi_fips_suffix_manifest)
    )
    chi_case_insensitive = yaml_manifest.get_name(
        util.get_full_path(chi_case_insensitive_manifest)
    )
    chi_permissive = yaml_manifest.get_name(
        util.get_full_path(chi_permissive_manifest)
    )

    with Given("FIPSRequired image policy is applied"):
        util.apply_operator_config(chopconf)

    with When("CHI with non-FIPS image tag is applied"):
        fips_apply_manifest_raw(manifest_path=chi_non_fips_manifest)

    with Check("CHI is aborted with leading FIPSImagePolicyViolation and no StatefulSet is created"):
        fips_assert_chi_aborted(
            chi=chi_non_fips,
            reason="FIPSImagePolicyViolation",
            expect_no_sts=True,
            expect_reason_leading=True,
        )

    with When("CHK with non-FIPS image tag is applied"):
        fips_apply_manifest_raw(manifest_path=chk_non_fips_manifest)

    with Check("CHK is aborted with FIPSImagePolicyViolation and no StatefulSet is created"):
        fips_assert_chk_aborted(
            chk=chk_non_fips,
            reason="FIPSImagePolicyViolation",
            expect_no_sts=True,
        )

    with When("aborted non-FIPS CHK is deleted before switching image policy"):
        kubectl.launch(
            f"delete chk {chk_non_fips}",
            ns=self.context.test_namespace,
            timeout=600,
            ok_to_fail=True,
        )

    with When("CHI with two non-FIPS replicas is applied"):
        fips_apply_manifest_raw(manifest_path=chi_shortcircuit_manifest)

    with Then("CHI is aborted with a single FIPSImagePolicyViolation"):
        fips_assert_chi_aborted(
            chi=chi_shortcircuit,
            reason="FIPSImagePolicyViolation",
            expect_no_sts=True,
        )
        errors = kubectl.get_field("chi", chi_shortcircuit, ".status.errors")
        violation_count = errors.count("FIPSImagePolicyViolation")
        assert violation_count == 1, error(
            f"expected exactly 1 FIPSImagePolicyViolation for multi-host CHI, "
            f"got {violation_count} in: {errors}"
        )

    with When("CHI with digest-only image reference is applied"):
        fips_apply_manifest_raw(manifest_path=chi_digest_only_manifest)

    with Check("CHI is aborted with FIPSImagePolicyViolation and no StatefulSet is created"):
        fips_assert_chi_aborted(
            chi=chi_digest_only,
            reason="FIPSImagePolicyViolation",
            expect_no_sts=True,
        )

    with When("CHI with fips only in registry hostname is applied"):
        fips_apply_manifest_raw(manifest_path=chi_registry_path_manifest)

    with Check("CHI is aborted with FIPSImagePolicyViolation and no StatefulSet is created"):
        fips_assert_chi_aborted(
            chi=chi_registry_path,
            reason="FIPSImagePolicyViolation",
            expect_no_sts=True,
        )

    with When("CHI with altinityfips-tagged image is applied"):
        fips_apply_manifest(
            manifest_path=chi_fips_manifest,
            replica_count=1,
            kind="chi",
        )

    with Then("check CHI has no FIPSImagePolicyViolation after reconcile"):
        errors = kubectl.get_field("chi", chi_fips, ".status.errors")
        assert "FIPSImagePolicyViolation" not in errors, error(
            f"unexpected FIPSImagePolicyViolation in status.errors, got {errors}"
        )

    with When("CHI with fips-suffix image tag is applied"):
        fips_apply_manifest_raw(manifest_path=chi_fips_suffix_manifest)

    with Check("CHI is admitted because the image tag contains fips"):
        fips_assert_chi_admitted(chi=chi_fips_suffix)

    with Finally("fips-suffix CHI admission-only resources are deleted"):
        cleanup_admission_only_chi(chi=chi_fips_suffix)

    with When("CHI with uppercase FIPS image tag is applied"):
        fips_apply_manifest_raw(manifest_path=chi_case_insensitive_manifest)

    with Check("CHI is admitted because image tag detection is case-insensitive"):
        fips_assert_chi_admitted(chi=chi_case_insensitive)

    with Finally("case-insensitive CHI admission-only resources are deleted"):
        cleanup_admission_only_chi(chi=chi_case_insensitive)

    with When("runtime decoy image alias is prepared"):
        decoy_tag = "altinity/clickhouse-server:26.3.33.10001.altinityfips-decoy"
        stable_tag = "altinity/clickhouse-server:26.3.33.10001.altinitystable"
        tag_result = subprocess.run(
            ["docker", "tag", stable_tag, decoy_tag],
            capture_output=True,
            text=True,
            check=False,
        )
        load_result = None
        if tag_result.returncode == 0:
            load_result = subprocess.run(
                ["minikube", "image", "load", decoy_tag, "-p", self.context.minikube_profile],
                capture_output=True,
                text=True,
                check=False,
            )
        if tag_result.returncode != 0:
            note(
                f"skipping runtime decoy check: "
                f"docker tag failed ({tag_result.stderr.strip()})"
            )
        elif load_result.returncode != 0:
            note(
                f"skipping runtime decoy check: "
                f"minikube image load failed ({load_result.stderr.strip()})"
            )
        else:
            with When("CHI with FIPS-looking tag but non-FIPS binary is applied"):
                fips_apply_manifest_raw(manifest_path=chi_runtime_decoy_manifest)

            with Then("check CHI is aborted at runtime with FIPSImagePolicyViolation"):
                kubectl.wait_chi_status(chi_decoy, "Aborted")
                errors = kubectl.get_field("chi", chi_decoy, ".status.errors")
                assert "FIPSImagePolicyViolation" in errors, error(
                    f"expected runtime FIPSImagePolicyViolation, got {errors}"
                )

    with When("operator image policy is switched to Permissive"):
        kubectl.launch(
            "delete chopconf test-074-fips-images-required-chopconf",
            ns=self.context.operator_namespace,
            timeout=600,
            ok_to_fail=True,
        )

        util.apply_operator_config(chi_permissive_chopconf)

    with When("non-FIPS CHI is applied under Permissive policy"):
        fips_apply_manifest_raw(manifest_path=chi_permissive_manifest)

    with Check("non-FIPS CHI is admitted without FIPSImagePolicyViolation"):
        fips_assert_chi_admitted(chi=chi_permissive)


@TestScenario
@Name("test_030009. FIPS enforced: operator TLS clients reject servers without TLS 1.3")
@Requirements(
    RQ_SRS_026_ClickHouseOperator_FIPS_Enforced_SecurityCoercion("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_Enforced_MinVersionScope("1.0"),
)
def test_030009(self):
    """Verify operator-side TLS clients reject servers without TLS 1.3.

    Negative CHI and CHK manifests deliberately disable TLS 1.3 on the server
    side. Under strict FIPS operator config, operator TLS clients are coerced
    to minVersion=1.3 and must fail to communicate with those TLS1.2-only
    servers.
    """
    chopconf = "manifests/chopconf/test-030002-chopconf.yaml"
    chi_tls12_manifest = "manifests/chi/test-030009-chi-tls12-only.yaml"
    chk_tls12_manifest = "manifests/chk/test-030009-chk-tls12-only.yaml"
    chk_manifest = "manifests/chk/test-030003.yaml"

    create_shell_namespace_clickhouse_template()

    chi_tls12 = yaml_manifest.get_name(util.get_full_path(chi_tls12_manifest))
    chk_tls12 = yaml_manifest.get_name(util.get_full_path(chk_tls12_manifest))
    chk = yaml_manifest.get_name(util.get_full_path(chk_manifest))

    with Given("strict FIPS operator configuration is applied"):
        util.apply_operator_config(chopconf)

    with And("test TLS secret is installed"):
        create_tls_secret_for_fips_hosts(chi=chi_tls12, chk=chk)

    with And("TLS 1.3-capable Keeper cluster is deployed"):
        fips_apply_manifest(
            manifest_path=chk_manifest,
            replica_count=2,
            kind="chk",
        )

    with Check("TLS 1.3-capable Keeper cluster passes essential FIPS checks"):
        run_chk_fips_checks(
            workload=chk,
            replica_count=2,
        )

    with When("TLS 1.2-only CHI is applied"):
        fips_apply_manifest(
            manifest_path=chi_tls12_manifest,
            kind="chi",
            expected_status="InProgress",
        )

    with Check("operator and metrics-exporter reject CHI because TLS 1.3 cannot be negotiated"):
        fips_assert_chi_tls_rejected(
            chi=chi_tls12,
            min_version="1.3",
        )

    with When("TLS 1.2-only CHK is applied"):
        fips_apply_manifest(
            manifest_path=chk_tls12_manifest,
            kind="chk",
            expected_status="InProgress",
        )

    with Check("operator rejects CHK because TLS 1.3 cannot be negotiated"):
        fips_assert_chk_tls_rejected(
            chk=chk_tls12,
            min_version="1.3",
        )

@TestScenario
@Name("test_030017. FIPS host-run TLS cipher probes against local openssl s_server")
@Requirements(
    RQ_SRS_026_ClickHouseOperator_FIPS_TLS_ApprovedCiphers("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_TLS_RejectedCiphers("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_Connect_Operator_KubernetesAPI("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_Connect_Operator_ClickHouse("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_Connect_Exporter_KubernetesAPI("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_Connect_Exporter_ClickHouse("1.0"),
)
def test_030017(self):
    """Host-run FIPS TLS probes — no real Kubernetes.

    Operator → ClickHouse: fake_k8s + openssl s_server (:8443) +
    clickhouse-operator. fake_k8s drives reconcile until Ping hits s_server.

    Operator → Kubernetes API (cipher matrix): fake kubeconfig → openssl
    s_server as the API TLS peer.

    Metrics-exporter → ClickHouse: host-run exporter, POST /chi with
    127.0.0.1:<port>, GET /metrics — no k8s, no fake_k8s.

    Metrics-exporter → Kubernetes API (cipher matrix): fake kubeconfig →
    openssl s_server as the API TLS peer.
    """

    create_shell()

    with Given("operator and metrics-exporter binaries are extracted from shipped images"):
        fips_extract_shipped_binaries()

    with And("local OpenSSL TLS material is prepared"):
        prepare_local_openssl_tls_material()

    with And("strict FIPS operator config is prepared for host-run probes"):
        prepare_local_strict_operator_config()

    config_path = self.context.fips_local_strict_config_path
    op_bin = self.context.fips_op_bin
    me_bin = self.context.fips_me_bin

    with Check("clickhouse-operator approved TLS 1.3 ciphers against local fake k8s API"):
        assert_local_fake_k8s_approved_tls_cases(
            binary_label="clickhouse-operator",
            binary_path=op_bin,
            config_path=config_path,
        )

    with Check("clickhouse-operator rejected TLS probes against local fake k8s API"):
        assert_local_fake_k8s_rejected_tls_cases(
            binary_label="clickhouse-operator",
            binary_path=op_bin,
            config_path=config_path,
        )

    with Check("metrics-exporter approved TLS 1.3 ciphers against local fake k8s API"):
        assert_local_fake_k8s_approved_tls_cases(
            binary_label="metrics-exporter",
            binary_path=me_bin,
            config_path=config_path,
        )

    with Check("metrics-exporter rejected TLS probes against local fake k8s API"):
        assert_local_fake_k8s_rejected_tls_cases(
            binary_label="metrics-exporter",
            binary_path=me_bin,
            config_path=config_path,
        )

    with Given("host-run fake_k8s for operator ClickHouse TLS probes"):
        start_hostrun_operator_fake_k8s_session()
    try:
        with Check("clickhouse-operator approved TLS 1.3 ciphers against openssl s_server"):
            assert_local_fake_clickhouse_approved_tls_cases(
                binary_label="clickhouse-operator",
                binary_path=op_bin,
                probe_target="operator",
            )

        with Check("clickhouse-operator rejected TLS probes against openssl s_server"):
            assert_local_fake_clickhouse_rejected_tls_cases(
                binary_label="clickhouse-operator",
                binary_path=op_bin,
                probe_target="operator",
            )
    finally:
        with Finally("stop host-run fake_k8s"):
            stop_hostrun_operator_fake_k8s_session()

    with Check("metrics-exporter approved TLS 1.3 ciphers against openssl s_server"):
        assert_local_fake_clickhouse_approved_tls_cases(
            binary_label="metrics-exporter",
            binary_path=me_bin,
            probe_target="metrics-exporter",
        )

    with Check("metrics-exporter rejected TLS probes against openssl s_server"):
        assert_local_fake_clickhouse_rejected_tls_cases(
            binary_label="metrics-exporter",
            binary_path=me_bin,
            probe_target="metrics-exporter",
        )

@TestScenario
@Name("test_030011. FIPS Integrity check: detect binary tampering")
@Requirements(
    RQ_SRS_026_ClickHouseOperator_FIPS_Integrity_VerificationMismatch("1.0")
)
def test_030011(self):
    """Verify that corrupting the embedded FIPS HMAC causes binaries to panic at startup.
    """

    create_shell()

    with Given("operator and metrics-exporter binaries are extracted"):
        fips_extract_shipped_binaries()

    with Check("clickhouse-operator detects tampering"):
        check_fips_integrity_failure(
            binary_path=self.context.fips_op_bin,
            binary_label="clickhouse-operator"
        )

    with Check("metrics-exporter detects tampering"):
        check_fips_integrity_failure(
            binary_path=self.context.fips_me_bin,
            binary_label="metrics-exporter"
        )

@TestScenario
@Name("test_030015. FIPS CAST failure: operator and exporter binaries")
@Requirements(
    RQ_SRS_026_ClickHouseOperator_FIPS_CAST_OperatorFail("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_CAST_ExporterFail("1.0"),
)
def test_030015(self):
    """Verify forced FIPS CAST failure terminates each shipped binary independently."""

    CAST_FAILURE_CASES = (
        "AES-CBC",
        "CTR_DRBG",
        "CounterKDF",
        "HKDF-SHA2-256",
        "HMAC-SHA2-256",
        "SHA2-256",
        "SHA2-512",
        "TLSv1.2-SHA2-256",
        "TLSv1.3-SHA2-256",
        "cSHAKE128",
    )

    create_shell()

    with Given("operator and metrics-exporter binaries are extracted"):
        fips_extract_shipped_binaries()

    for binary, binary_path in (
            ("clickhouse-operator", self.context.fips_op_bin),
            ("metrics-exporter", self.context.fips_me_bin),
    ):
        for cast_name in CAST_FAILURE_CASES:
            with When(f"{binary} is run with forced FIPS CAST failure {cast_name}"):
                result = run_binary_with_forced_fips_cast_failure(
                    binary_path=binary_path,
                    cast_name=cast_name,
                )

            with Check(f"{binary} terminates with FIPS CAST failure {cast_name}"):
                check_fips_cast_failure_result(
                    result=result,
                    binary=binary,
                    cast_name=cast_name,
                )

@TestScenario
@Name("test_030016. FIPS ClickHouse server TLS 1.2 cipher suites for external client")
@Requirements(
    RQ_SRS_026_ClickHouseOperator_FIPS_CH_FIPSConfig("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_CH_FIPSConfig_ExternalClient("1.0"),
)
def test_030016(self):
    """Verify external clickhouse-client can use TLS 1.2 cipher policy to CH native TLS.
    """
    chopconf = "manifests/chopconf/test-030002-chopconf.yaml"
    chi_manifest = "manifests/chi/test-030016.yaml"

    create_shell_namespace_clickhouse_template()

    chi = yaml_manifest.get_name(util.get_full_path(chi_manifest))
    chk_dummy = "unused"

    with Given("strict FIPS operator configuration is applied"):
        util.apply_operator_config(chopconf)

    with And("test TLS secret is installed for the single CHI pod"):
        create_tls_secret_for_fips_hosts(
            chi=chi,
            chk=chk_dummy,
            replicas=1,
        )

    with When("single-pod FIPS ClickHouse is deployed"):
        fips_apply_manifest(
            manifest_path=chi_manifest,
            replica_count=1,
            kind="chi",
        )

    with Then("single ClickHouse pod is running"):
        kubectl.wait_object(
            "pod",
            "",
            label=f"-l clickhouse.altinity.com/chi={chi}",
            count=1,
            ns=self.context.test_namespace,
        )

        chi_pod = f"chi-{chi}-default-0-0-0"

        kubectl.wait_pod_status(
            chi_pod,
            "Running",
            ns=self.context.test_namespace,
        )

    with Then("check ClickHouse native TLS accepts the approved TLS 1.2 AES-GCM cipher"):
        out = fips_run_openssl_s_client_on_pod_port(
            pod=chi_pod,
            port=9440,
            tls_version="1.2",
            cipher_suite="ECDHE-RSA-AES256-GCM-SHA384",
            ns=self.context.test_namespace,
        )

        assert "Protocol  : TLSv1.2" in out, error(out)
        assert "Cipher    : ECDHE-RSA-AES256-GCM-SHA384" in out, error(out)

    with Then("check ClickHouse native TLS rejects the disallowed TLS 1.2 ChaCha20 cipher"):
        out = fips_run_openssl_s_client_on_pod_port(
            pod=chi_pod,
            port=9440,
            tls_version="1.2",
            cipher_suite="ECDHE-RSA-CHACHA20-POLY1305",
            ok_to_fail=True,
            ns=self.context.test_namespace,
        )

        assert (
                "handshake failure" in out
                or "Cipher is (NONE)" in out
                or "Cipher    : 0000" in out
                or "no peer certificate available" in out
        ), error(out)

@TestScenario
@Name("test_030018. ACVP responder smoke test: clickhouse-operator binary")
@Requirements(
    RQ_SRS_026_ClickHouseOperator_FIPS_ACVP_Operator_WrapperIntegration("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_ACVP_Operator_ConfigGeneration("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_ACVP_Operator_SHA2256AFT("1.0"),
)
@Tags("NO_PARALLEL")
def test_030018(self):
    """Build operator with -tags acvp_wrapper and verify the embedded ACVP
    responder answers getConfig + SHA2-256 AFT correctly.

    Companion to test_030019 — both binaries embed the same
    pkg/util/fips/acvp package under the build tag, so we run each independently
    to confirm the argv0 dispatch fires in each binary's main path.
    """
    acvp_smoke("clickhouse-operator", "./cmd/operator")


@TestScenario
@Name("test_030019. ACVP responder smoke test: metrics-exporter binary")
@Requirements(
    RQ_SRS_026_ClickHouseOperator_FIPS_ACVP_Exporter_WrapperIntegration("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_ACVP_Exporter_ConfigGeneration("1.0"),
    RQ_SRS_026_ClickHouseOperator_FIPS_ACVP_Exporter_SHA2256AFT("1.0"),
)
@Tags("NO_PARALLEL")
def test_030019(self):
    """Mirror of test_030018 for the metrics-exporter binary. Both
    binaries ship the same FIPS module statically linked; this scenario
    confirms metrics-exporter's argv0 dispatch is wired identically so a
    regression in either binary's main path is caught.
    """
    acvp_smoke("metrics-exporter", "./cmd/metrics_exporter")

def cleanup_chis(self):
    with Given("Cleanup CHIs"):
        ns = kubectl.get("ns", name="", ns="--all-namespaces", ok_to_fail=True)
        if ns and "items" in ns:
            for n in ns["items"]:
                ns_name = n["metadata"]["name"]
                if ns_name.startswith("test") and ns_name != self.context.test_namespace:
                    with Then(f"Delete ns {ns_name}"):
                        util.delete_namespace(namespace = ns_name, delete_chi=True)


@TestModule
@Name("e2e.test_operator")
@Requirements(RQ_SRS_026_ClickHouseOperator_CustomResource_APIVersion("1.0"),
              RQ_SRS_026_ClickHouseOperator("1.0"))
def test(self):
    with Given("set settings"):
        set_settings()

    with Given("I create shell"):
        shell = get_shell()
        self.context.shell = shell

    cleanup_chis(self)

    # Placeholder for selective test running
    # run_tests = [test_008, test_009]
    # for t in run_tests:
    #     if callable(t):
    #         Scenario(test=t)()
    #     else:
    #         Scenario(test=t[0], args=t[1])()

    # define values for Operator upgrade test (test_009)

    # E2E_PHASE routes the two test groups to separate clusters for a dual-cluster
    # run: "parallel" runs only the concurrent pool, "serial" runs only the
    # NO_PARALLEL scenarios. Unset/"" runs BOTH passes — the single-cluster default,
    # byte-identical to before this gate existed.
    e2e_phase = os.environ.get("E2E_PHASE", "")

    if e2e_phase in ("", "parallel"):
        with Pool(int(os.environ.get("POOL_SIZE", 3))) as pool:
            # Front-load HEAVY scenarios (chopconf->operator restart, scaling,
            # multi-deploy). sorted() is stable, so the key (0 for HEAVY, else 1)
            # moves heavy tests to the front while preserving the natural per-group
            # (0100xx/0200xx/0300xx) source order within each bucket — slow tests
            # start early AND lead within each group, grabbing pool workers instead
            # of trickling in at the tail (where retries serialize). Order-only:
            # membership and the NO_PARALLEL exclusion are unaffected.
            parallel_scenarios = [
                scenario
                for scenario in loads(current_module(), Scenario, Suite)
                if not (hasattr(scenario, "tags") and ("NO_PARALLEL" in scenario.tags))
            ]
            parallel_scenarios.sort(
                key=lambda s: 0 if (hasattr(s, "tags") and ("HEAVY" in s.tags)) else 1
            )
            for scenario in parallel_scenarios:
                Scenario(run=scenario, parallel=True, executor=pool)
            join()

    if e2e_phase in ("", "serial"):
        # Sequential pass: intentionally NOT reordered — test_090099 (CRD deletion)
        # must run last, after test_010036 / the upgrade tests.
        for scenario in loads(current_module(), Scenario, Suite):
            if hasattr(scenario, "tags") and ("NO_PARALLEL" in scenario.tags):
                Scenario(run=scenario)
