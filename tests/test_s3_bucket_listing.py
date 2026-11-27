import os

import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError


def client(endpoint, key="test", region="us-east-1"):
    return boto3.client("s3", endpoint_url=endpoint, region_name=region,
                        aws_access_key_id=key, aws_secret_access_key="test",
                        config=Config(retries={"max_attempts": 0}))


def test_bucket_filters_pages_and_region_metadata_survive_deletion_and_restart(emulator):
    binary = os.environ.get("AWS_MOCK_S3_BINARY")
    process, endpoint, _ = emulator(executable=binary)
    east = client(endpoint)
    west = client(endpoint, region="us-west-2")
    for bucket in ["app-east-a", "app-east-b", "app-east-c", "other-east"]:
        east.create_bucket(Bucket=bucket)
    west.create_bucket(Bucket="app-west", CreateBucketConfiguration={"LocationConstraint": "us-west-2"})
    foreign = client(endpoint, key="123456789012")
    foreign.create_bucket(Bucket="app-foreign")
    plain = east.list_buckets()
    assert len(plain["Buckets"]) == 5
    assert all("BucketRegion" not in item and "BucketArn" not in item for item in plain["Buckets"])
    first = east.list_buckets(Prefix="app-", BucketRegion="us-east-1", MaxBuckets=1)
    assert first["Prefix"] == "app-"
    assert [item["Name"] for item in first["Buckets"]] == ["app-east-a"]
    assert first["Buckets"][0]["BucketRegion"] == "us-east-1"
    token = first["ContinuationToken"]
    east.delete_bucket(Bucket="app-east-a")
    process.kill()
    process.wait(timeout=15)
    emulator(executable=binary)
    pages = list(east.get_paginator("list_buckets").paginate(
        Prefix="app-", BucketRegion="us-east-1", ContinuationToken=token, PaginationConfig={"PageSize": 1}))
    assert [item["Name"] for page in pages for item in page["Buckets"]] == ["app-east-b", "app-east-c"]
    assert all(len(page["Buckets"]) == 1 and page["Prefix"] == "app-" for page in pages)
    assert "ContinuationToken" not in pages[-1]
    assert west.list_buckets(BucketRegion="us-west-2")["Buckets"] == [
        {**next(item for item in plain["Buckets"] if item["Name"] == "app-west"), "BucketRegion": "us-west-2"}]
    all_pages = list(east.get_paginator("list_buckets").paginate(PaginationConfig={"PageSize": 2}))
    assert [item["Name"] for page in all_pages for item in page["Buckets"]] == ["app-east-b", "app-east-c", "app-west", "other-east"]
    assert all("BucketRegion" in item and "BucketArn" not in item for page in all_pages for item in page["Buckets"])
    for prefix in ["absent", "app-%", "app_", "<&"]:
        empty = east.list_buckets(Prefix=prefix)
        assert empty["Buckets"] == [] and empty["Prefix"] == prefix
        assert "ContinuationToken" not in empty
    assert len(east.list_buckets(ContinuationToken="", MaxBuckets=10000)["Buckets"]) == 4
    for api, arguments in [(east, {"Prefix": "other-", "BucketRegion": "us-east-1"}),
                           (east, {"Prefix": "app-", "BucketRegion": "us-west-2"}),
                           (foreign, {"Prefix": "app-", "BucketRegion": "us-east-1"})]:
        with pytest.raises(ClientError) as error:
            api.list_buckets(ContinuationToken=token, **arguments)
        assert error.value.response["Error"]["Code"] == "InvalidArgument"
    assert [item["Name"] for item in foreign.list_buckets()["Buckets"]] == ["app-foreign"]


def test_bucket_listing_rejects_invalid_pagination_and_other_api_tokens(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_S3_BINARY"))
    api = client(endpoint)
    api.create_bucket(Bucket="listing-token-source")
    for key in ["a", "b"]:
        api.put_object(Bucket="listing-token-source", Key=key, Body=b"object")
    token = api.list_objects_v2(Bucket="listing-token-source", MaxKeys=1)["NextContinuationToken"]
    for value in [token, "bad", "e30", "W10", "x" * 1025]:
        with pytest.raises(ClientError) as error:
            api.list_buckets(ContinuationToken=value)
        assert error.value.response["Error"]["Code"] == "InvalidArgument"
    for params in [{"max-buckets": value} for value in ["0", "-1", "10001", "1.5", "bad", ""]] + [{"bucket-region": ""}]:
        response = requests.get(endpoint, params=params, timeout=5)
        assert response.status_code == 400, response.text
        assert "InvalidArgument" in response.text
    assert api.get_object(Bucket="listing-token-source", Key="a")["Body"].read() == b"object"
