import copy
from concurrent.futures import ThreadPoolExecutor
import json
import os
import sqlite3

import pytest
from botocore.exceptions import ClientError

from test_msk_configuration_pagination import client
from test_msk_configuration_updates import broker_state
from test_msk_tls import active, cluster, kafka_roundtrip, settings


def policy(arn, sid="Connect"):
    return {"Version": "2012-10-17", "Statement": [{"Sid": sid, "Effect": "Allow", "Principal": {"AWS": "*"},
            "Action": ["kafka:GetBootstrapBrokers", "kafka:DescribeClusterV2"], "Resource": arn}]}


def failed(operation, code="BadRequestException", **arguments):
    with pytest.raises(ClientError) as error:
        operation(**arguments)
    assert error.value.response["Error"]["Code"] == code


def test_cluster_policy_versions_atomic_races_restart_and_native_brokers(emulator):
    binary = os.environ.get("AWS_MOCK_MSK_BINARY")
    process, endpoint, state = emulator(executable=binary)
    api, arn, ec2, vpc, subnets = cluster(endpoint)
    endpoints, info = active(api, arn)
    before_pids = broker_state(state)[1]
    failed(api.get_cluster_policy, "NotFoundException", ClusterArn=arn)
    failed(api.delete_cluster_policy, "NotFoundException", ClusterArn=arn)
    document = policy(arn)
    first = api.put_cluster_policy(ClusterArn=arn, Policy=json.dumps(document))["CurrentVersion"]
    assert json.loads(api.get_cluster_policy(ClusterArn=arn)["Policy"]) == document
    failed(api.put_cluster_policy, ClusterArn=arn, Policy=json.dumps(document))
    failed(api.put_cluster_policy, ClusterArn=arn, Policy=json.dumps(document), CurrentVersion="stale")

    def replace(sid):
        try:
            return api.put_cluster_policy(ClusterArn=arn, Policy=json.dumps(policy(arn, sid)), CurrentVersion=first)["CurrentVersion"]
        except ClientError as error:
            assert error.response["Error"]["Code"] == "BadRequestException"
            return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(replace, ["FirstWriter", "SecondWriter"]))
    assert len([value for value in results if value]) == 1
    saved = api.get_cluster_policy(ClusterArn=arn)
    assert saved["CurrentVersion"] != first
    assert json.loads(saved["Policy"])["Statement"][0]["Sid"] in ["FirstWriter", "SecondWriter"]
    assert broker_state(state)[1] == before_pids
    assert api.describe_cluster(ClusterArn=arn)["ClusterInfo"]["CurrentVersion"] == info["CurrentVersion"]
    for other in [client(endpoint, key="123456789012"), client(endpoint, region="eu-west-1")]:
        for operation, arguments in [(other.get_cluster_policy, {}), (other.delete_cluster_policy, {}),
                                     (other.put_cluster_policy, {"Policy": json.dumps(document), "CurrentVersion": saved["CurrentVersion"]})]:
            failed(operation, "BadRequestException" if arguments else "NotFoundException", ClusterArn=arn, **arguments)
    config = settings(endpoints["BootstrapBrokerStringTls"], state.with_suffix(".msk") / "ca.crt")
    kafka_roundtrip(config, "policy-before", b"policy metadata does not restart brokers")
    process.kill()
    process.wait(timeout=15)
    emulator(executable=binary)
    active(api, arn)
    after = api.get_cluster_policy(ClusterArn=arn)
    assert {k: after[k] for k in ["Policy", "CurrentVersion"]} == {k: saved[k] for k in ["Policy", "CurrentVersion"]}
    kafka_roundtrip(config, "policy-after", b"policy survives restart")
    api.delete_cluster_policy(ClusterArn=arn)
    failed(api.get_cluster_policy, "NotFoundException", ClusterArn=arn)
    failed(api.put_cluster_policy, ClusterArn=arn, Policy=json.dumps(document), CurrentVersion=first)
    recreated = api.put_cluster_policy(ClusterArn=arn, Policy=json.dumps(document))["CurrentVersion"]
    assert recreated not in [first, saved["CurrentVersion"]]
    api.delete_cluster(ClusterArn=arn)
    with sqlite3.connect(state) as db:
        assert db.execute("SELECT count(*) FROM msk_cluster_policies").fetchone()[0] == 0
    for subnet in subnets:
        ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_vpc(VpcId=vpc)


def test_cluster_policy_rejects_malformed_documents_without_changing_saved_policy(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_MSK_BINARY"))
    api, arn, _, _, _ = cluster(endpoint)
    active(api, arn)
    document = policy(arn)
    version = api.put_cluster_policy(ClusterArn=arn, Policy=json.dumps(document))["CurrentVersion"]
    invalid = ["not-json", "null", "[]", "{}", json.dumps({"Statement": []}), json.dumps(document) + " " * (20 * 1024)]
    for field, value in [("Effect", "Maybe"), ("Principal", {}), ("Action", []), ("Resource", 42), ("Condition", [])]:
        malformed = copy.deepcopy(document)
        malformed["Statement"][0][field] = value
        invalid.append(json.dumps(malformed))
    for field in ["Principal", "Action", "Resource"]:
        malformed = copy.deepcopy(document)
        del malformed["Statement"][0][field]
        invalid.append(json.dumps(malformed))
        malformed = copy.deepcopy(document)
        malformed["Statement"][0]["Not" + field] = "*"
        invalid.append(json.dumps(malformed))
    for value in invalid:
        failed(api.put_cluster_policy, ClusterArn=arn, Policy=value, CurrentVersion=version)
        saved = api.get_cluster_policy(ClusterArn=arn)
        assert saved["CurrentVersion"] == version and json.loads(saved["Policy"]) == document
    # IAM's single-statement form, negated elements and conditions remain valid metadata.
    changed = {"Statement": {"Effect": "Deny", "NotPrincipal": {"AWS": "arn:aws:iam::000000000000:root"},
               "NotAction": "kafka:Describe*", "NotResource": arn, "Condition": {"Bool": {"aws:SecureTransport": "false"}}}}
    api.put_cluster_policy(ClusterArn=arn, Policy=json.dumps(changed), CurrentVersion=version)
    assert json.loads(api.get_cluster_policy(ClusterArn=arn)["Policy"]) == changed
    api.delete_cluster(ClusterArn=arn)
