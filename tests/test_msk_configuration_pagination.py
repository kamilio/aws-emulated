import os
from urllib.parse import quote

import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError


def client(endpoint, key="test", region="us-east-1"):
    return boto3.client("kafka", endpoint_url=endpoint, region_name=region,
                        aws_access_key_id=key, aws_secret_access_key="test",
                        config=Config(retries={"max_attempts": 0}))


def test_configuration_pages_survive_deletion_and_restart_and_reject_other_scopes(emulator):
    process, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_MSK_BINARY"))
    api = client(endpoint)
    arns = {name: api.create_configuration(Name=name, ServerProperties=b"auto.create.topics.enable=true")["Arn"]
            for name in ["c", "a", "d", "b"]}
    page = api.list_configurations(MaxResults=2)
    assert [item["Name"] for item in page["Configurations"]] == ["a", "b"]
    token = page["NextToken"]
    api.delete_configuration(Arn=arns["b"])
    api.create_configuration(Name="aa", ServerProperties=b"auto.create.topics.enable=false")
    process.kill()
    process.wait(timeout=15)
    emulator(executable=os.environ.get("AWS_MOCK_MSK_BINARY"))
    rest = api.list_configurations(MaxResults=1, NextToken=token)
    assert [item["Name"] for item in rest["Configurations"]] == ["c"]
    last = api.list_configurations(MaxResults=1, NextToken=rest["NextToken"])
    assert [item["Name"] for item in last["Configurations"]] == ["d"]
    assert "NextToken" not in last
    pages = list(api.get_paginator("list_configurations").paginate(PaginationConfig={"PageSize": 1}))
    assert [item["Name"] for page in pages for item in page["Configurations"]] == ["a", "aa", "c", "d"]
    assert all(len(page["Configurations"]) == 1 for page in pages)
    for other in [client(endpoint, key="123456789012"), client(endpoint, region="eu-west-1")]:
        assert other.list_configurations()["Configurations"] == []
        with pytest.raises(ClientError) as error:
            other.list_configurations(NextToken=token)
        assert error.value.response["Error"]["Code"] == "BadRequestException"
    with pytest.raises(ClientError) as error:
        api.list_configuration_revisions(Arn=arns["a"], NextToken=token)
    assert error.value.response["Error"]["Code"] == "BadRequestException"


def test_revision_pages_are_numeric_and_scoped_and_survive_new_revisions(emulator):
    process, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_MSK_BINARY"))
    api = client(endpoint)
    arn = api.create_configuration(Name="revisions", ServerProperties=b"num.partitions=1")["Arn"]
    other = api.create_configuration(Name="other", ServerProperties=b"num.partitions=1")["Arn"]
    for revision in range(2, 13):
        api.update_configuration(Arn=arn, ServerProperties=f"num.partitions={revision}".encode(), Description=str(revision))
    page = api.list_configuration_revisions(Arn=arn, MaxResults=3)
    assert [item["Revision"] for item in page["Revisions"]] == [12, 11, 10]
    token = page["NextToken"]
    api.update_configuration(Arn=arn, ServerProperties=b"num.partitions=13")
    process.kill()
    process.wait(timeout=15)
    emulator(executable=os.environ.get("AWS_MOCK_MSK_BINARY"))
    pages = list(api.get_paginator("list_configuration_revisions").paginate(
        Arn=arn, NextToken=token, PaginationConfig={"PageSize": 2}))
    assert [item["Revision"] for page in pages for item in page["Revisions"]] == list(range(9, 0, -1))
    assert all(len(page["Revisions"]) <= 2 for page in pages)
    assert "NextToken" not in pages[-1]
    assert api.describe_configuration_revision(Arn=arn, Revision=10)["ServerProperties"] == b"num.partitions=10"
    for operation, arguments in [(api.list_configuration_revisions, {"Arn": other}), (api.list_configurations, {})]:
        with pytest.raises(ClientError) as error:
            operation(NextToken=token, **arguments)
        assert error.value.response["Error"]["Code"] == "BadRequestException"
    for other_api in [client(endpoint, key="123456789012"), client(endpoint, region="eu-west-1")]:
        with pytest.raises(ClientError) as error:
            other_api.list_configuration_revisions(Arn=arn, NextToken=token)
        assert error.value.response["Error"]["Code"] == "BadRequestException"


def test_configuration_catalog_rejects_invalid_limits_and_tokens(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_MSK_BINARY"))
    api = client(endpoint)
    arn = api.create_configuration(Name="invalid-pagination", ServerProperties=b"num.partitions=1")["Arn"]
    for path in ["/v1/configurations", f"/v1/configurations/{quote(arn, safe='')}/revisions"]:
        for params in [{"maxResults": value} for value in ["0", "-1", "101", "1.5", "bad", ""]] + [
                {"nextToken": value} for value in ["", "bad", "e30", "W10", "x" * 4097]]:
            response = requests.get(endpoint + path, params=params, timeout=5)
            assert response.status_code == 400, (path, params, response.text)
            assert next(iter(params)) in response.json()["message"]
    assert len(api.list_configurations(MaxResults=100)["Configurations"]) == 1
    assert len(api.list_configuration_revisions(Arn=arn, MaxResults=100)["Revisions"]) == 1
