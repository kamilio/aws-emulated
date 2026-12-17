import os
from xml.etree import ElementTree

import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError


def client(endpoint, key="123456789012", region="us-east-1"):
    return boto3.client(
        "s3", endpoint_url=endpoint, region_name=region,
        aws_access_key_id=key, aws_secret_access_key="test",
        config=Config(retries={"max_attempts": 0},
                      s3={"addressing_style": "path", "disable_s3_express_session_auth": True}),
    )


def create_directory(api, bucket, zone="use1-az1"):
    api.create_bucket(Bucket=bucket, CreateBucketConfiguration={
        "Location": {"Type": "AvailabilityZone", "Name": zone},
        "Bucket": {"DataRedundancy": "SingleAvailabilityZone", "Type": "Directory"},
    })


def test_directory_listing_is_separate_regional_and_account_scoped(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_S3_BINARY"))
    east = client(endpoint)
    west = client(endpoint, region="us-west-2")
    foreign = client(endpoint, key="210987654321")
    east.create_bucket(Bucket="general-east")
    west.create_bucket(Bucket="general-west", CreateBucketConfiguration={"LocationConstraint": "us-west-2"})
    create_directory(east, "directory-east--use1-az1--x-s3")
    create_directory(west, "directory-west--usw2-az1--x-s3", "usw2-az1")
    create_directory(foreign, "directory-foreign--use1-az1--x-s3")

    for api, bucket, region, account in [
        (east, "directory-east--use1-az1--x-s3", "us-east-1", "123456789012"),
        (west, "directory-west--usw2-az1--x-s3", "us-west-2", "123456789012"),
        (foreign, "directory-foreign--use1-az1--x-s3", "us-east-1", "210987654321"),
    ]:
        listing = api.list_directory_buckets()
        assert [item["Name"] for item in listing["Buckets"]] == [bucket]
        item = listing["Buckets"][0]
        assert item["BucketArn"] == f"arn:aws:s3express:{region}:{account}:bucket/{bucket}"
        assert "CreationDate" in item
        assert "BucketRegion" not in item
        assert "ContinuationToken" not in listing
        head = api.head_bucket(Bucket=bucket)
        assert head["BucketArn"] == item["BucketArn"]
        assert head["BucketRegion"] == region
        assert head["BucketLocationType"] == "AvailabilityZone"
        assert head["BucketLocationName"] == bucket.split("--")[1]

    for api in (east, west):
        assert [item["Name"] for item in api.list_buckets()["Buckets"]] == ["general-east", "general-west"]
        pages = api.get_paginator("list_buckets").paginate(PaginationConfig={"PageSize": 1})
        assert [item["Name"] for page in pages for item in page["Buckets"]] == ["general-east", "general-west"]
    assert foreign.list_buckets()["Buckets"] == []


def test_directory_pagination_survives_deletion_and_restart_and_rejects_other_tokens(emulator):
    binary = os.environ.get("AWS_MOCK_S3_BINARY")
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint)
    buckets = [f"directory-{suffix}--use1-az1--x-s3" for suffix in ("a", "b", "c")]
    for bucket in buckets:
        create_directory(api, bucket)
    first = api.list_directory_buckets(MaxDirectoryBuckets=1)
    assert [item["Name"] for item in first["Buckets"]] == buckets[:1]
    token = first["ContinuationToken"]
    api.delete_bucket(Bucket=buckets[0])
    process.kill()
    process.wait(timeout=15)
    emulator(executable=binary)
    pages = list(api.get_paginator("list_directory_buckets").paginate(
        ContinuationToken=token, PaginationConfig={"PageSize": 1}))
    assert [item["Name"] for page in pages for item in page["Buckets"]] == buckets[1:]
    assert all(len(page["Buckets"]) == 1 for page in pages)
    assert "ContinuationToken" not in pages[-1]

    for other in (client(endpoint, region="us-west-2"), client(endpoint, key="210987654321")):
        with pytest.raises(ClientError) as error:
            other.list_directory_buckets(ContinuationToken=token)
        assert error.value.response["Error"]["Code"] == "InvalidArgument"

    for bucket in ("general-a", "general-b"):
        api.create_bucket(Bucket=bucket)
    for key in ("a", "b"):
        api.put_object(Bucket="general-a", Key=key, Body=b"object")
    general_token = api.list_buckets(MaxBuckets=1)["ContinuationToken"]
    object_token = api.list_objects_v2(Bucket="general-a", MaxKeys=1)["NextContinuationToken"]
    for invalid in (general_token, object_token, "bad"):
        with pytest.raises(ClientError) as error:
            api.list_directory_buckets(ContinuationToken=invalid)
        assert error.value.response["Error"]["Code"] == "InvalidArgument"
    with pytest.raises(ClientError) as error:
        api.list_buckets(ContinuationToken=token)
    assert error.value.response["Error"]["Code"] == "InvalidArgument"
    with pytest.raises(ClientError) as error:
        api.list_objects_v2(Bucket="general-a", ContinuationToken=token)
    assert error.value.response["Error"]["Code"] == "InvalidArgument"


def test_directory_control_host_returns_directory_xml_root(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_S3_BINARY"))
    api = client(endpoint, key="test")
    bucket = "directory-control--use1-az1--x-s3"
    create_directory(api, bucket)
    api.create_bucket(Bucket="general-control")
    host = {"Host": "s3express-control.us-east-1.amazonaws.com"}
    response = requests.get(endpoint, headers=host, timeout=5)
    assert response.status_code == 200, response.text
    root = ElementTree.fromstring(response.content)
    assert root.tag == "{http://s3.amazonaws.com/doc/2006-03-01/}ListAllMyDirectoryBucketsResult"
    assert [item.text for item in root.findall("{*}Buckets/{*}Bucket/{*}Name")] == [bucket]
    assert root.findtext("{*}Buckets/{*}Bucket/{*}BucketArn") == (
        f"arn:aws:s3express:us-east-1:000000000000:bucket/{bucket}")
    assert root.find("{*}Buckets/{*}Bucket/{*}BucketRegion") is None
    empty = api.list_directory_buckets(MaxDirectoryBuckets=0)
    assert not empty["Buckets"] and "ContinuationToken" not in empty
    assert api.list_directory_buckets(MaxDirectoryBuckets=1000)["Buckets"][0]["Name"] == bucket
    for params in [{"max-directory-buckets": v} for v in ["1001", "-1", "bad"]] + [{"prefix": "abc"}]:
        invalid = requests.get(endpoint, headers=host, params=params, timeout=5)
        assert invalid.status_code == 400
        assert ElementTree.fromstring(invalid.content).findtext("Code") == "InvalidArgument"
