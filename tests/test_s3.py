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



@pytest.mark.parametrize("replacement", [{}, {"ContentType": "text/plain", "CacheControl": "no-store", "Metadata": {"new": "value"}}])
def test_copy_replacing_metadata_drops_omitted_source_headers(bucket, replacement):
    s3, bucket = bucket
    source_headers = {"ContentType": "application/json", "CacheControl": "max-age=3600", "ContentDisposition": "attachment", "ContentLanguage": "en", "ContentEncoding": "identity"}
    s3.put_object(Bucket=bucket, Key="source", Body=b"copy data", Metadata={"original": "value"}, Tagging="env=local", **source_headers)
    source = {"Bucket": bucket, "Key": "source"}
    s3.copy_object(Bucket=bucket, Key="copy", CopySource=source)
    copied = s3.head_object(Bucket=bucket, Key="copy")
    assert {key: copied[key] for key in source_headers} == source_headers
    assert copied["Metadata"] == {"original": "value"}
    s3.copy_object(Bucket=bucket, Key="replacement", CopySource=source, MetadataDirective="REPLACE", **replacement)
    result = s3.get_object(Bucket=bucket, Key="replacement")
    assert result["Body"].read() == b"copy data"
    assert result["ContentType"] == replacement.get("ContentType", "binary/octet-stream")
    assert result["Metadata"] == replacement.get("Metadata", {})
    for key in source_headers.keys() - {"ContentType"}:
        assert result.get(key) == replacement.get(key)
    assert s3.get_object_tagging(Bucket=bucket, Key="replacement")["TagSet"] == [{"Key": "env", "Value": "local"}]
    assert s3.head_object(Bucket=bucket, Key="source")["Metadata"] == {"original": "value"}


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
        assert response.status_code == (400 if query == "inventory" else 501), response.text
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


def test_multipart_rejects_invalid_completion_and_can_abort(bucket):
    s3, bucket = bucket
    upload = s3.create_multipart_upload(Bucket=bucket, Key="incomplete", ChecksumAlgorithm="SHA256")["UploadId"]
    try:
        part = s3.upload_part(Bucket=bucket, Key="incomplete", UploadId=upload, PartNumber=1, Body=b"small", ChecksumAlgorithm="SHA256")
        assert s3.list_multipart_uploads(Bucket=bucket)["Uploads"][0]["UploadId"] == upload
        with pytest.raises(ClientError) as error:
            s3.complete_multipart_upload(Bucket=bucket, Key="incomplete", UploadId=upload, MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": '"wrong"'}]})
        assert error.value.response["Error"]["Code"] == "InvalidPart"
        second = s3.upload_part(Bucket=bucket, Key="incomplete", UploadId=upload, PartNumber=2, Body=b"last", ChecksumAlgorithm="SHA256")
        with pytest.raises(ClientError) as error:
            s3.complete_multipart_upload(Bucket=bucket, Key="incomplete", UploadId=upload, MultipartUpload={"Parts": [{"PartNumber": index, "ETag": item["ETag"], "ChecksumSHA256": item["ChecksumSHA256"]} for index, item in enumerate([part, second], 1)]})
        assert error.value.response["Error"]["Code"] == "EntityTooSmall"
        pages = list(s3.get_paginator("list_parts").paginate(Bucket=bucket, Key="incomplete", UploadId=upload, PaginationConfig={"PageSize": 1}))
        assert [item["PartNumber"] for page in pages for item in page["Parts"]] == [1, 2]
        assert not s3.list_objects_v2(Bucket=bucket).get("Contents")
    finally:
        s3.abort_multipart_upload(Bucket=bucket, Key="incomplete", UploadId=upload)
    with pytest.raises(ClientError) as error:
        s3.list_parts(Bucket=bucket, Key="incomplete", UploadId=upload)
    assert error.value.response["Error"]["Code"] == "NoSuchUpload"


def test_multipart_full_object_crc_and_metadata(bucket):
    import zlib

    s3, bucket = bucket
    upload = s3.create_multipart_upload(Bucket=bucket, Key="complete", ChecksumAlgorithm="CRC32", ChecksumType="FULL_OBJECT", Metadata={"source": "multipart"}, Tagging="env=local", ContentType="text/plain")["UploadId"]
    first = b"x" * (5 * 1024 * 1024)
    last = b"last"
    parts = []
    for number, data in enumerate([first, last], 1):
        part = s3.upload_part(Bucket=bucket, Key="complete", UploadId=upload, PartNumber=number, Body=data, ChecksumAlgorithm="CRC32")
        parts.append({"PartNumber": number, "ETag": part["ETag"], "ChecksumCRC32": part["ChecksumCRC32"]})
    checksum = base64.b64encode(zlib.crc32(first + last).to_bytes(4, "big")).decode()
    s3.complete_multipart_upload(Bucket=bucket, Key="complete", UploadId=upload, MultipartUpload={"Parts": parts}, ChecksumCRC32=checksum, ChecksumType="FULL_OBJECT")
    result = s3.get_object(Bucket=bucket, Key="complete", ChecksumMode="ENABLED")
    assert result["ChecksumCRC32"] == checksum
    assert result["ChecksumType"] == "FULL_OBJECT"
    assert result["Metadata"] == {"source": "multipart"}
    assert result["ContentType"] == "text/plain"
    assert result["Body"].read() == first + last
    assert s3.get_object_tagging(Bucket=bucket, Key="complete")["TagSet"] == [{"Key": "env", "Value": "local"}]
    attributes = s3.get_object_attributes(Bucket=bucket, Key="complete", ObjectAttributes=["ObjectParts"], MaxParts=1)
    assert attributes["ObjectParts"]["TotalPartsCount"] == 2
    assert attributes["ObjectParts"]["IsTruncated"] is True
    assert attributes["ObjectParts"]["NextPartNumberMarker"] == 1


def test_incomplete_multipart_upload_survives_crash(emulator):
    process, endpoint, _ = emulator()
    s3 = boto3.client("s3", endpoint_url=endpoint, aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1", config=Config(retries={"max_attempts": 0}))
    bucket = "persistent-upload"
    s3.create_bucket(Bucket=bucket)
    s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
    upload = s3.create_multipart_upload(Bucket=bucket, Key="data", ChecksumAlgorithm="SHA256")["UploadId"]
    part = s3.upload_part(Bucket=bucket, Key="data", UploadId=upload, PartNumber=1, Body=b"persistent part", ChecksumAlgorithm="SHA256")
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert s3.list_parts(Bucket=bucket, Key="data", UploadId=upload)["Parts"][0]["ETag"] == part["ETag"]
    result = s3.complete_multipart_upload(Bucket=bucket, Key="data", UploadId=upload, MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": part["ETag"], "ChecksumSHA256": part["ChecksumSHA256"]}]})
    assert result["VersionId"] != "null"
    assert s3.get_object(Bucket=bucket, Key="data")["Body"].read() == b"persistent part"
    assert not s3.list_multipart_uploads(Bucket=bucket).get("Uploads")


def test_sdk_chunked_upload_and_invalid_trailers_preserve_existing_object(bucket):
    import io
    from botocore.httpchecksum import AwsChunkedWrapper, Crc32Checksum

    s3, bucket = bucket
    data = b"chunked AWS upload\x00\xff" * 8
    wrapped = AwsChunkedWrapper(io.BytesIO(data), checksum_cls=Crc32Checksum, checksum_name="x-amz-checksum-crc32", chunk_size=13).read()
    headers = {"Content-Encoding": "aws-chunked", "x-amz-decoded-content-length": str(len(data)), "x-amz-trailer": "x-amz-checksum-crc32", "x-amz-content-sha256": "STREAMING-UNSIGNED-PAYLOAD-TRAILER"}
    url = f"{s3.meta.endpoint_url}/{bucket}/streamed"
    response = requests.put(url, data=wrapped, headers=headers, timeout=5)
    assert response.status_code == 200, response.text
    obj = s3.get_object(Bucket=bucket, Key="streamed", ChecksumMode="ENABLED")
    assert obj["Body"].read() == data
    assert "ContentEncoding" not in obj
    assert obj["ContentLength"] == len(data)
    bad = wrapped.replace(obj["ChecksumCRC32"].encode(), b"AAAAAA==")
    for payload, request_headers, code in [(bad, headers, "BadDigest"), (wrapped[:-4], headers, "IncompleteBody"), (wrapped, {**headers, "x-amz-decoded-content-length": str(len(data) + 1)}, "IncompleteBody")]:
        response = requests.put(url, data=payload, headers=request_headers, timeout=5)
        assert response.status_code == 400, response.text
        assert f"<Code>{code}</Code>" in response.text
        assert s3.get_object(Bucket=bucket, Key="streamed")["Body"].read() == data


def test_chunked_upload_preserves_other_content_encoding_and_supports_parts(bucket):
    import gzip
    import io
    from botocore.httpchecksum import AwsChunkedWrapper, Sha256Checksum

    s3, bucket = bucket
    data = gzip.compress(b"compressed application data")
    wrapped = AwsChunkedWrapper(io.BytesIO(data), checksum_cls=Sha256Checksum, checksum_name="x-amz-checksum-sha256", chunk_size=7).read()
    headers = {"Content-Encoding": "gzip,aws-chunked", "x-amz-decoded-content-length": str(len(data)), "x-amz-trailer": "x-amz-checksum-sha256"}
    response = requests.put(f"{s3.meta.endpoint_url}/{bucket}/compressed", data=wrapped, headers=headers, timeout=5)
    assert response.status_code == 200, response.text
    obj = s3.get_object(Bucket=bucket, Key="compressed")
    assert obj["ContentEncoding"] == "gzip"
    assert obj["Body"].read() == data
    upload = s3.create_multipart_upload(Bucket=bucket, Key="multipart-stream", ChecksumAlgorithm="SHA256")["UploadId"]
    response = requests.put(f"{s3.meta.endpoint_url}/{bucket}/multipart-stream", params={"uploadId": upload, "partNumber": 1}, data=wrapped, headers={**headers, "Content-Encoding": "aws-chunked"}, timeout=5)
    assert response.status_code == 200, response.text
    s3.complete_multipart_upload(Bucket=bucket, Key="multipart-stream", UploadId=upload, MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": response.headers["etag"], "ChecksumSHA256": response.headers["x-amz-checksum-sha256"]}]})
    assert s3.get_object(Bucket=bucket, Key="multipart-stream")["Body"].read() == data


def test_multipart_copy_versions_ranges_and_failed_replacement(bucket):
    s3, bucket = bucket
    s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
    data = b"A" * (5 * 1024 * 1024) + b"copied tail"
    key = "source/λ ?%+"
    source = s3.put_object(Bucket=bucket, Key=key, Body=data)
    s3.put_object(Bucket=bucket, Key=key, Body=b"newer version")
    upload = s3.create_multipart_upload(Bucket=bucket, Key="copied", ChecksumAlgorithm="SHA256")["UploadId"]
    try:
        parts = []
        for number, (start, end) in enumerate([(0, 5 * 1024 * 1024 - 1), (5 * 1024 * 1024, len(data) - 1)], 1):
            result = s3.upload_part_copy(Bucket=bucket, Key="copied", UploadId=upload, PartNumber=number, CopySource={"Bucket": bucket, "Key": key, "VersionId": source["VersionId"]}, CopySourceRange=f"bytes={start}-{end}", CopySourceIfMatch=source["ETag"], ExpectedSourceBucketOwner="000000000000")
            assert result["CopySourceVersionId"] == source["VersionId"]
            part = result["CopyPartResult"]
            assert part["ChecksumSHA256"] == base64.b64encode(hashlib.sha256(data[start:end + 1]).digest()).decode()
            parts.append({"PartNumber": number, "ETag": part["ETag"], "ChecksumSHA256": part["ChecksumSHA256"]})
        for extra, code in [({"CopySourceIfMatch": '"wrong"'}, "PreconditionFailed"), ({"CopySourceIfNoneMatch": source["ETag"]}, "PreconditionFailed"), ({"ExpectedSourceBucketOwner": "111222333444"}, "AccessDenied"), ({"CopySourceRange": "bytes=0-999999999"}, "InvalidArgument")]:
            with pytest.raises(ClientError) as error:
                s3.upload_part_copy(Bucket=bucket, Key="copied", UploadId=upload, PartNumber=1, CopySource={"Bucket": bucket, "Key": key, "VersionId": source["VersionId"]}, **extra)
            assert error.value.response["Error"]["Code"] == code
            assert s3.list_parts(Bucket=bucket, Key="copied", UploadId=upload)["Parts"][0]["ETag"] == parts[0]["ETag"]
        s3.complete_multipart_upload(Bucket=bucket, Key="copied", UploadId=upload, MultipartUpload={"Parts": parts})
        assert s3.get_object(Bucket=bucket, Key="copied")["Body"].read() == data
    finally:
        uploads = s3.list_multipart_uploads(Bucket=bucket).get("Uploads", [])
        if any(item["UploadId"] == upload for item in uploads):
            s3.abort_multipart_upload(Bucket=bucket, Key="copied", UploadId=upload)


def test_copy_source_preconditions_preserve_destination(bucket):
    import datetime
    s3, bucket = bucket
    source = s3.put_object(Bucket=bucket, Key="source", Body=b"source")
    s3.put_object(Bucket=bucket, Key="destination", Body=b"keep")
    future = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(days=1)
    past = future - datetime.timedelta(days=2)
    for extra in [{"CopySourceIfMatch": '"wrong"'}, {"CopySourceIfNoneMatch": source["ETag"]}, {"CopySourceIfModifiedSince": future}, {"CopySourceIfUnmodifiedSince": past}]:
        with pytest.raises(ClientError) as error:
            s3.copy_object(Bucket=bucket, Key="destination", CopySource={"Bucket": bucket, "Key": "source"}, **extra)
        assert error.value.response["Error"]["Code"] == "PreconditionFailed"
        assert s3.get_object(Bucket=bucket, Key="destination")["Body"].read() == b"keep"
    s3.copy_object(Bucket=bucket, Key="destination", CopySource={"Bucket": bucket, "Key": "source"}, CopySourceIfMatch=source["ETag"], CopySourceIfUnmodifiedSince=past)
    assert s3.get_object(Bucket=bucket, Key="destination")["Body"].read() == b"source"


def test_boto3_managed_multipart_copy(bucket):
    from boto3.s3.transfer import TransferConfig
    s3, bucket = bucket
    data = b"transfer source " * (6 * 1024 * 1024 // 16)
    s3.put_object(Bucket=bucket, Key="source", Body=data)
    s3.copy({"Bucket": bucket, "Key": "source"}, bucket, "managed-copy", Config=TransferConfig(multipart_threshold=5 * 1024 * 1024, multipart_chunksize=5 * 1024 * 1024))
    assert s3.get_object(Bucket=bucket, Key="managed-copy")["Body"].read() == data


def test_part_reads_preserve_versioned_multipart_boundaries(bucket):
    s3, bucket = bucket
    s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
    upload = s3.create_multipart_upload(Bucket=bucket, Key="parts", ChecksumAlgorithm="SHA256")["UploadId"]
    bodies = [b"first" * (1024 * 1024), b"tail"]
    parts = []
    for number, data in enumerate(bodies, 1):
        part = s3.upload_part(Bucket=bucket, Key="parts", UploadId=upload, PartNumber=number, Body=data, ChecksumAlgorithm="SHA256")
        parts.append({"PartNumber": number, "ETag": part["ETag"], "ChecksumSHA256": part["ChecksumSHA256"]})
    version = s3.complete_multipart_upload(Bucket=bucket, Key="parts", UploadId=upload, MultipartUpload={"Parts": parts})["VersionId"]
    s3.put_object(Bucket=bucket, Key="parts", Body=b"new single-part version")
    offset = 0
    for number, data in enumerate(bodies, 1):
        obj = s3.get_object(Bucket=bucket, Key="parts", VersionId=version, PartNumber=number, ChecksumMode="ENABLED")
        assert obj["ResponseMetadata"]["HTTPStatusCode"] == 206
        assert obj["Body"].read() == data
        assert obj["ContentLength"] == len(data)
        assert obj["ContentRange"] == f"bytes {offset}-{offset + len(data) - 1}/{sum(map(len, bodies))}"
        assert obj["PartsCount"] == 2
        head = s3.head_object(Bucket=bucket, Key="parts", VersionId=version, PartNumber=number)
        assert head["ContentLength"] == len(data)
        assert head["PartsCount"] == 2
        offset += len(data)
    for arguments, status in [({"PartNumber": 3}, 416), ({"PartNumber": 10001}, 400), ({"PartNumber": 0}, 400), ({"PartNumber": 1, "Range": "bytes=0-1"}, 400)]:
        with pytest.raises(ClientError) as error:
            s3.get_object(Bucket=bucket, Key="parts", VersionId=version, **arguments)
        assert error.value.response["ResponseMetadata"]["HTTPStatusCode"] == status
    single = s3.get_object(Bucket=bucket, Key="parts", PartNumber=1, ChecksumMode="ENABLED")
    assert single["Body"].read() == b"new single-part version"
    assert "PartsCount" not in single
    with pytest.raises(ClientError) as error:
        s3.get_object(Bucket=bucket, Key="parts", PartNumber=2)
    assert error.value.response["Error"]["Code"] == "InvalidPartNumber"


def test_presigned_s3_service_takes_precedence_over_query_operation_names(bucket):
    from botocore.auth import SigV4QueryAuth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials

    s3, bucket = bucket
    s3.put_object(Bucket=bucket, Key='query-routing', Body=b'signed S3 object')
    for selector in ['Operation=CreateQueue&QueueName=must-not-be-created', 'Action=CreateQueue&QueueName=must-not-be-created']:
        request = AWSRequest(method='GET', url=f'{s3.meta.endpoint_url}/{bucket}/query-routing?{selector}')
        SigV4QueryAuth(Credentials('test', 'test'), 's3', 'us-east-1').add_auth(request)
        response = requests.get(request.url, timeout=5)
        # Unknown parameters remain S3 errors, rather than executing Query actions.
        assert response.status_code == 501, response.text
        assert '<Error><Code>NotImplemented</Code>' in response.text
    assert s3.get_object(Bucket=bucket, Key='query-routing')['Body'].read() == b'signed S3 object'


def test_response_overrides_preserve_object_metadata_versions_and_ranges(emulator):
    import datetime
    _,endpoint,_=emulator()
    api=boto3.client('s3',endpoint_url=endpoint,region_name='us-east-1',aws_access_key_id='test',aws_secret_access_key='test',config=Config(signature_version='s3v4',s3={'addressing_style':'path'},retries={'max_attempts':0}))
    api.create_bucket(Bucket='response-overrides')
    api.put_bucket_versioning(Bucket='response-overrides',VersioningConfiguration={'Status':'Enabled'})
    version=api.put_object(Bucket='response-overrides',Key='asset',Body=b'original',ContentType='text/plain',CacheControl='max-age=60')['VersionId']
    api.put_object(Bucket='response-overrides',Key='asset',Body=b'new',ContentType='application/octet-stream')
    fields=dict(Bucket='response-overrides',Key='asset',VersionId=version,ResponseContentType='application/custom',ResponseContentLanguage='pl',ResponseContentEncoding='identity',ResponseContentDisposition='attachment; filename="asset.bin"',ResponseCacheControl='no-store',ResponseExpires=datetime.datetime(2030,1,1,tzinfo=datetime.timezone.utc))
    expected={'content-type':'application/custom','content-language':'pl','content-encoding':'identity','content-disposition':'attachment; filename="asset.bin"','cache-control':'no-store','expires':'Tue, 01 Jan 2030 00:00:00 GMT'}
    for method in [api.get_object,api.head_object]:
        result=method(**fields,Range='bytes=1-3')
        assert result['ResponseMetadata']['HTTPStatusCode']==206
        assert result['ContentRange']=='bytes 1-3/8'
        assert all(result['ResponseMetadata']['HTTPHeaders'][k]==v for k,v in expected.items())
        if 'Body' in result:assert result['Body'].read()==b'rig'
    response=requests.get(api.generate_presigned_url('get_object',Params=fields),timeout=10)
    assert response.content==b'original' and all(response.headers[k]==v for k,v in expected.items())
    original=api.head_object(Bucket='response-overrides',Key='asset',VersionId=version)
    assert original['ContentType']=='text/plain' and original['CacheControl']=='max-age=60'
    assert api.get_object(Bucket='response-overrides',Key='asset')['Body'].read()==b'new'
    malicious={**fields,'ResponseContentType':'text/plain\r\nX-Injected: yes'}
    response=requests.get(api.generate_presigned_url('get_object',Params=malicious),timeout=10)
    assert response.status_code==400 and 'X-Injected' not in response.headers
