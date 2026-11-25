import base64
import hashlib
import uuid
from concurrent.futures import ThreadPoolExecutor

import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError


@pytest.fixture
def bucket(aws, name):
    client = aws("s3")
    client.create_bucket(Bucket=name)
    yield client, name
    for page in client.get_paginator("list_object_versions").paginate(Bucket=name):
        objects = [{"Key": item["Key"], "VersionId": item["VersionId"]} for item in page.get("Versions", []) + page.get("DeleteMarkers", [])]
        if objects:
            client.delete_objects(Bucket=name, Delete={"Objects": objects})
    client.delete_bucket(Bucket=name)


def test_versioning_delete_markers_and_suspension(bucket):
    s3, bucket = bucket
    s3.put_object(Bucket=bucket, Key="config", Body=b"original")
    s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
    version = s3.put_object(Bucket=bucket, Key="config", Body=b"changed")["VersionId"]
    assert version != "null"
    marker = s3.delete_object(Bucket=bucket, Key="config")
    assert marker["DeleteMarker"] is True
    with pytest.raises(ClientError) as error:
        s3.get_object(Bucket=bucket, Key="config")
    assert error.value.response["Error"]["Code"] == "NoSuchKey"
    assert error.value.response["ResponseMetadata"]["HTTPHeaders"]["x-amz-delete-marker"] == "true"
    assert s3.get_object(Bucket=bucket, Key="config", VersionId=version)["Body"].read() == b"changed"
    assert s3.get_object(Bucket=bucket, Key="config", VersionId="null")["Body"].read() == b"original"
    s3.delete_object(Bucket=bucket, Key="config", VersionId=marker["VersionId"])
    assert s3.get_object(Bucket=bucket, Key="config")["Body"].read() == b"changed"
    versions = [item for page in s3.get_paginator("list_object_versions").paginate(Bucket=bucket, PaginationConfig={"PageSize": 1}) for item in page.get("Versions", [])]
    assert [item["VersionId"] for item in versions] == [version, "null"]
    assert [item["IsLatest"] for item in versions] == [True, False]
    s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Suspended"})
    assert s3.put_object(Bucket=bucket, Key="config", Body=b"suspended")["VersionId"] == "null"
    assert s3.get_object(Bucket=bucket, Key="config", VersionId="null")["Body"].read() == b"suspended"
    s3.delete_object(Bucket=bucket, Key="config")
    assert len(s3.list_object_versions(Bucket=bucket)["Versions"]) == 1
    with pytest.raises(ClientError) as error:
        s3.delete_bucket(Bucket=bucket)
    assert error.value.response["Error"]["Code"] == "BucketNotEmpty"


def test_conditional_writes_allow_only_one_lock_owner(bucket):
    s3, bucket = bucket
    def acquire(index):
        try:
            s3.put_object(Bucket=bucket, Key="terraform.tfstate.tflock", Body=str(index).encode(), IfNoneMatch="*")
            return index
        except ClientError as error:
            assert error.response["Error"]["Code"] == "PreconditionFailed"
    with ThreadPoolExecutor(max_workers=8) as pool:
        winners = [result for result in pool.map(acquire, range(8)) if result is not None]
    assert len(winners) == 1
    lock = s3.get_object(Bucket=bucket, Key="terraform.tfstate.tflock")
    assert lock["Body"].read() == str(winners[0]).encode()
    with pytest.raises(ClientError) as error:
        s3.put_object(Bucket=bucket, Key="terraform.tfstate.tflock", Body=b"overwrite", IfMatch='"wrong"')
    assert error.value.response["ResponseMetadata"]["HTTPStatusCode"] == 412
    s3.put_object(Bucket=bucket, Key="terraform.tfstate.tflock", Body=b"changed", IfMatch=lock["ETag"])


def test_checksums_ranges_metadata_copy_and_presigned_urls(bucket):
    s3, bucket = bucket
    key = "folder/λ+ space?&%.bin"
    data = b"0123456789\x00\xff"
    checksum = base64.b64encode(hashlib.sha256(data).digest()).decode()
    with pytest.raises(ClientError) as error:
        s3.put_object(Bucket=bucket, Key=key, Body=data, ChecksumSHA256=base64.b64encode(b"wrong" * 8).decode())
    assert error.value.response["Error"]["Code"] == "BadDigest"
    s3.put_object(Bucket=bucket, Key=key, Body=data, ContentType="application/octet-stream", Metadata={"source": "sdk"}, ChecksumAlgorithm="SHA256", Tagging="env=local")
    obj = s3.get_object(Bucket=bucket, Key=key, ChecksumMode="ENABLED")
    assert obj["ChecksumSHA256"] == checksum
    assert obj["ChecksumType"] == "FULL_OBJECT"
    assert obj["Metadata"] == {"source": "sdk"}
    assert obj["Body"].read() == data
    for range, expected in [("bytes=2-5", data[2:6]), ("bytes=-3", data[-3:]), ("bytes=10-", data[10:])]:
        part = s3.get_object(Bucket=bucket, Key=key, Range=range)
        assert part["ResponseMetadata"]["HTTPStatusCode"] == 206
        assert part["Body"].read() == expected
    with pytest.raises(ClientError) as error:
        s3.get_object(Bucket=bucket, Key=key, Range="bytes=999-")
    assert error.value.response["Error"]["Code"] == "InvalidRange"
    s3.copy_object(Bucket=bucket, Key="copy", CopySource={"Bucket": bucket, "Key": key})
    assert s3.get_object(Bucket=bucket, Key="copy")["Body"].read() == data
    assert s3.get_object_tagging(Bucket=bucket, Key="copy")["TagSet"] == [{"Key": "env", "Value": "local"}]
    url = s3.generate_presigned_url("get_object", Params={"Bucket": bucket, "Key": key}, ExpiresIn=60)
    assert requests.get(url, timeout=5).content == data
    with pytest.raises(ClientError) as error:
        s3.get_object(Bucket=bucket, Key=key, IfNoneMatch=obj["ETag"])
    assert error.value.response["ResponseMetadata"]["HTTPStatusCode"] == 304


def test_listing_prefixes_pagination_and_unknown_subresources(bucket):
    s3, bucket = bucket
    for key in ["a/file", "a/other", "b/λ", "last"]:
        s3.put_object(Bucket=bucket, Key=key, Body=key.encode())
    pages = list(s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Delimiter="/", PaginationConfig={"PageSize": 1}))
    assert [item["Prefix"] for page in pages for item in page.get("CommonPrefixes", [])] == ["a/", "b/"]
    assert [item["Key"] for page in pages for item in page.get("Contents", [])] == ["last"]
    assert [page["KeyCount"] for page in pages] == [1, 1, 1]
    assert s3.list_objects_v2(Bucket=bucket, MaxKeys=0)["IsTruncated"] is False
    with pytest.raises(ClientError):
        s3.put_object_acl(Bucket=bucket, Key="last", ACL="public-read")
    assert s3.get_object(Bucket=bucket, Key="last")["Body"].read() == b"last"


def test_s3_data_and_versions_survive_crash(emulator):
    process, endpoint, _ = emulator()
    s3 = boto3.client("s3", endpoint_url=endpoint, aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1", config=Config(retries={"max_attempts": 0}))
    bucket = "crash-" + uuid.uuid4().hex
    s3.create_bucket(Bucket=bucket)
    s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
    version = s3.put_object(Bucket=bucket, Key="data", Body=b"durable")["VersionId"]
    s3.delete_object(Bucket=bucket, Key="data")
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert s3.get_object(Bucket=bucket, Key="data", VersionId=version)["Body"].read() == b"durable"
    assert s3.list_object_versions(Bucket=bucket)["DeleteMarkers"][0]["IsLatest"] is True


def test_unsupported_bucket_deletion_does_not_disable_versioning(bucket):
    s3, bucket = bucket
    s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
    old = s3.put_object(Bucket=bucket, Key="retained", Body=b"old")["VersionId"]
    base = s3.meta.endpoint_url
    for query in ("versioning", "inventory", "prefix=retained"):
        response = requests.delete(f"{base}/{bucket}?{query}", timeout=5)
        assert response.status_code == 501, response.text
    assert s3.get_bucket_versioning(Bucket=bucket)["Status"] == "Enabled"
    s3.delete_object(Bucket=bucket, Key="retained")
    assert s3.get_object(Bucket=bucket, Key="retained", VersionId=old)["Body"].read() == b"old"


def test_local_account_isolation_and_legacy_presigned_url(bucket):
    s3, bucket = bucket
    s3.put_object(Bucket=bucket, Key="private", Body=b"account zero")
    other = boto3.client("s3", endpoint_url=s3.meta.endpoint_url, aws_access_key_id="111222333444", aws_secret_access_key="test", region_name="us-east-1", config=Config(signature_version="s3v4", retries={"max_attempts": 0}))
    target = "other-" + uuid.uuid4().hex
    other.create_bucket(Bucket=target)
    try:
        with pytest.raises(ClientError) as error:
            other.copy_object(Bucket=target, Key="copy", CopySource={"Bucket": bucket, "Key": "private"})
        assert error.value.response["Error"]["Code"] == "AccessDenied"
        other.put_object(Bucket=target, Key="own", Body=b"account one")
        legacy = boto3.client("s3", endpoint_url=s3.meta.endpoint_url, aws_access_key_id="111222333444", aws_secret_access_key="test", region_name="us-east-1", config=Config(signature_version="s3"))
        url = legacy.generate_presigned_url("get_object", Params={"Bucket": target, "Key": "own"})
        response = requests.get(url, timeout=5)
        assert response.content == b"account one", response.text
        with pytest.raises(ClientError) as error:
            s3.get_object(Bucket=target, Key="own")
        assert error.value.response["Error"]["Code"] == "AccessDenied"
    finally:
        other.delete_object(Bucket=target, Key="own")
        other.delete_bucket(Bucket=target)
