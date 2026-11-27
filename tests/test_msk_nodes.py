import os
from urllib.parse import quote

import pytest
import requests
from botocore.exceptions import ClientError
from confluent_kafka.admin import AdminClient

from test_msk_configuration_pagination import client
from test_msk_configuration_updates import complete
from test_msk_tls import active, cluster, settings


def test_node_pages_follow_native_brokers_through_growth_and_restart(emulator):
    binary = os.environ.get("AWS_MOCK_MSK_BINARY")
    process, endpoint, database = emulator(executable=binary)
    api, arn, _, _, _ = cluster(endpoint)
    endpoints, info = active(api, arn)
    first = api.list_nodes(ClusterArn=arn, MaxResults=1)
    assert len(first["NodeInfoList"]) == 1
    assert first["NodeInfoList"][0]["BrokerNodeInfo"]["BrokerId"] == 0
    token = first["NextToken"]
    operation = api.update_broker_count(ClusterArn=arn, CurrentVersion=info["CurrentVersion"], TargetNumberOfBrokerNodes=4)
    complete(api, operation["ClusterOperationArn"])
    pages = list(api.get_paginator("list_nodes").paginate(ClusterArn=arn, NextToken=token,
                                                        PaginationConfig={"PageSize": 1}))
    nodes = [item for page in pages for item in page["NodeInfoList"]]
    assert [node["BrokerNodeInfo"]["BrokerId"] for node in nodes] == [1, 2, 3]
    assert all(len(page["NodeInfoList"]) == 1 for page in pages)
    assert "NextToken" not in pages[-1]
    admin = AdminClient(settings(endpoints["BootstrapBrokerStringTls"], database.with_suffix(".msk") / "ca.crt"))
    brokers = admin.list_topics(timeout=15).brokers
    assert len(brokers) == 4
    for node in first["NodeInfoList"] + nodes:
        broker = node["BrokerNodeInfo"]
        native = brokers[int(broker["BrokerId"])]
        assert f"{native.host}:{native.port}" in broker["Endpoints"]
    del admin
    process.kill()
    process.wait(timeout=15)
    emulator(executable=binary)
    active(api, arn)
    restored = api.list_nodes(ClusterArn=arn, NextToken=token, MaxResults=100)
    assert restored["NodeInfoList"] == nodes
    assert "NextToken" not in restored
    other = cluster(endpoint, name="other")[1]
    with pytest.raises(ClientError) as error:
        api.list_nodes(ClusterArn=other, NextToken=token)
    assert error.value.response["Error"]["Code"] == "BadRequestException"
    with pytest.raises(ClientError) as error:
        api.list_configurations(NextToken=token)
    assert error.value.response["Error"]["Code"] == "BadRequestException"
    for key, region in [("123456789012", "us-east-1"), ("test", "eu-west-1")]:
        with pytest.raises(ClientError) as error:
            client(endpoint, key=key, region=region).list_nodes(ClusterArn=arn, NextToken=token)
        assert error.value.response["Error"]["Code"] == "NotFoundException"
    for params in [{"maxResults": value} for value in ["0", "101", "bad"]] + [
            {"nextToken": value} for value in ["", "bad", "e30", "x" * 4097]]:
        response = requests.get(endpoint + f"/v1/clusters/{quote(arn, safe='')}/nodes", params=params, timeout=5)
        assert response.status_code == 400, response.text
        assert next(iter(params)) in response.json()["message"]
    api.delete_cluster(ClusterArn=other)
    api.delete_cluster(ClusterArn=arn)


def test_kafka_version_catalog_rejects_invalid_pagination(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_MSK_BINARY"))
    api = client(endpoint)
    pages = list(api.get_paginator("list_kafka_versions").paginate(PaginationConfig={"PageSize": 1}))
    assert [version for page in pages for version in page["KafkaVersions"]] == [{"Version": "3.9.x", "Status": "ACTIVE"}]
    assert "NextToken" not in pages[-1]
    for params in [{"maxResults": value} for value in ["0", "-1", "101", "1.5", "bad"]] + [
            {"nextToken": value} for value in ["", "bad", "e30"]]:
        response = requests.get(endpoint + "/v1/kafka-versions", params=params, timeout=5)
        assert response.status_code == 400, response.text
        assert next(iter(params)) in response.json()["message"]
