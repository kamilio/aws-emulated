"""S3 Express appends use the native loopback endpoint through boto3."""
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import boto3
import pytest
from botocore import UNSIGNED
from botocore.config import Config
from botocore.exceptions import ClientError

from test_s3_rename import directory_bucket


@pytest.fixture
def append_client(directory_bucket):
    endpoint, _ = directory_bucket
    return boto3.client(
        "s3", endpoint_url=endpoint, region_name="us-east-1",
        config=Config(
            signature_version=UNSIGNED, retries={"max_attempts": 0},
            s3={"addressing_style": "path", "disable_s3_express_session_auth": True},
        ),
    )


def test_binary_append_preserves_metadata_and_survives_restart(append_client, directory_bucket, emulator):
    api = append_client
    _, bucket = directory_bucket
    key = "binary.log"
    original = b"\x00initial\xff\r\n"
    suffix = b"\x80appended\x00\xfe"
    metadata = {"origin": "append-test", "purpose": "preserve"}
    created = api.put_object(
        Bucket=bucket, Key=key, Body=original, WriteOffsetBytes=0,
        Metadata=metadata, ContentType="application/octet-stream", CacheControl="max-age=123",
        ContentDisposition='attachment; filename="binary.log"',
    )
    assert created["Size"] == len(original)
    appended = api.put_object(Bucket=bucket, Key=key, Body=suffix, WriteOffsetBytes=len(original))
    assert appended["Size"] == len(original + suffix)
    for restart in (False, True):
        if restart:
            emulator.stop()
            emulator()
        stored = api.get_object(Bucket=bucket, Key=key)
        assert stored["Body"].read() == original + suffix
        assert stored["ContentLength"] == len(original + suffix)
        assert stored["Metadata"] == metadata
        assert stored["ContentType"] == "application/octet-stream"
        assert stored["CacheControl"] == "max-age=123"
        assert stored["ContentDisposition"] == 'attachment; filename="binary.log"'
        assert stored["StorageClass"] == "EXPRESS_ONEZONE"
        assert stored["ETag"] == appended["ETag"]
        listing = api.list_objects_v2(Bucket=bucket)["Contents"]
        assert [(item["Key"], item["Size"]) for item in listing] == [(key, len(original + suffix))]

    api.rename_object(Bucket=bucket, Key="renamed.log", RenameSource=key)
    final = api.put_object(
        Bucket=bucket, Key="renamed.log", Body=b"\x00after rename", WriteOffsetBytes=len(original + suffix),
    )
    assert final["Size"] == len(original + suffix + b"\x00after rename")
    renamed = api.get_object(Bucket=bucket, Key="renamed.log")
    assert renamed["Body"].read() == original + suffix + b"\x00after rename"
    assert renamed["Metadata"] == metadata
    with pytest.raises(ClientError) as missing:
        api.get_object(Bucket=bucket, Key=key)
    assert missing.value.response["Error"]["Code"] == "NoSuchKey"


def test_offset_mismatch_does_not_mutate_object(append_client, directory_bucket):
    api = append_client
    _, bucket = directory_bucket
    original = b"keep this\x00\xff"
    api.put_object(Bucket=bucket, Key="existing", Body=original, Metadata={"origin": "unchanged"})
    before = api.head_object(Bucket=bucket, Key="existing")
    for offset in (0, len(original) - 1, len(original) + 1):
        with pytest.raises(ClientError) as error:
            api.put_object(Bucket=bucket, Key="existing", Body=b"wrong", WriteOffsetBytes=offset)
        assert error.value.response["Error"]["Code"] == "InvalidWriteOffset"
        assert error.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
        after = api.get_object(Bucket=bucket, Key="existing")
        assert after["Body"].read() == original
        for field in ("ETag", "LastModified", "ContentLength", "Metadata"):
            assert after[field] == before[field]
    with pytest.raises(ClientError) as error:
        api.put_object(Bucket=bucket, Key="missing", Body=b"wrong", WriteOffsetBytes=1)
    assert error.value.response["Error"]["Code"] == "InvalidWriteOffset"
    assert [item["Key"] for item in api.list_objects_v2(Bucket=bucket)["Contents"]] == ["existing"]


def test_concurrent_same_offset_appends_have_one_winner(append_client, directory_bucket):
    api = append_client
    _, bucket = directory_bucket
    original = b"initial\x00"
    api.put_object(Bucket=bucket, Key="race", Body=original)
    barrier = Barrier(2)
    suffixes = [b"first\xff", b"second\x80"]

    def append(suffix):
        barrier.wait(timeout=5)
        try:
            return api.put_object(Bucket=bucket, Key="race", Body=suffix, WriteOffsetBytes=len(original))
        except ClientError as error:
            return error.response

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(append, suffixes))
    assert sorted(result["ResponseMetadata"]["HTTPStatusCode"] for result in results) == [200, 400]
    for suffix, result in zip(suffixes, results):
        if result["ResponseMetadata"]["HTTPStatusCode"] == 200:
            assert result["Size"] == len(original + suffix)
            stored = api.get_object(Bucket=bucket, Key="race")
            assert stored["Body"].read() == original + suffix
            assert stored["ContentLength"] == len(original + suffix)
            assert stored["ETag"] == result["ETag"]
        else:
            assert result["Error"]["Code"] == "InvalidWriteOffset"


def test_general_purpose_bucket_rejects_write_offset(append_client, name):
    api = append_client
    bucket = f"{name}-ordinary"
    api.create_bucket(Bucket=bucket)
    api.put_object(Bucket=bucket, Key="existing", Body=b"preserved")
    for key, offset in [("existing", len(b"preserved")), ("missing", 0)]:
        with pytest.raises(ClientError) as error:
            api.put_object(Bucket=bucket, Key=key, Body=b"append", WriteOffsetBytes=offset)
        assert error.value.response["Error"]["Code"] == "InvalidRequest"
        assert error.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
    assert api.get_object(Bucket=bucket, Key="existing")["Body"].read() == b"preserved"
    assert [item["Key"] for item in api.list_objects_v2(Bucket=bucket)["Contents"]] == ["existing"]


@pytest.mark.parametrize("algorithm,expected", [
    ("crc32", "cbf43926"), ("crc32c", "e3069283"), ("crc64nvme", "ae8b14860a799888"),
])
def test_crc_stream_matches_published_check_values(directory_bucket, algorithm, expected):
    import base64
    import requests

    endpoint, bucket = directory_bucket
    url = f"{endpoint}/{bucket}/crc"
    for offset in [0, 3, 6]:
        response = requests.put(url, data=b"123456789"[offset:offset + 3], timeout=5, headers={
            "x-amz-write-offset-bytes": str(offset), "x-amz-sdk-checksum-algorithm": algorithm.upper(),
        })
        assert response.status_code == 200, response.text
        assert int(response.headers["x-amz-object-size"]) == offset + 3
    result = requests.head(url, headers={"x-amz-checksum-mode": "ENABLED"}, timeout=5)
    assert base64.b64decode(result.headers[f"x-amz-checksum-{algorithm}"]).hex() == expected
    assert result.headers["x-amz-checksum-type"] == "FULL_OBJECT"


@pytest.mark.parametrize("algorithm", ["SHA1", "SHA256"])
def test_sha_append_returns_part_checksums_and_composite_attributes(append_client, directory_bucket, algorithm):
    import base64
    import hashlib

    _, bucket = directory_bucket
    obj = dict(Bucket=bucket, Key="sha")
    field = f"Checksum{algorithm}"
    parts = [b"initial", b" next", b" last"]
    digests = [hashlib.new(algorithm.lower(), part).digest() for part in parts]
    total = 0
    for part, digest in zip(parts, digests):
        response = append_client.put_object(**obj, Body=part, WriteOffsetBytes=total, ChecksumAlgorithm=algorithm)
        assert base64.b64decode(response[field]) == digest
        total += len(part)
    composite = hashlib.new(algorithm.lower(), b"".join(digests)).digest()
    attrs = append_client.get_object_attributes(**obj, ObjectAttributes=["ObjectSize", "Checksum", "ObjectParts"])
    assert attrs["ObjectSize"] == total
    assert attrs["Checksum"][field] == base64.b64encode(composite).decode()
    head = append_client.head_object(**obj, ChecksumMode="ENABLED")
    assert head[field] == attrs["Checksum"][field] + "-3"
    assert attrs["Checksum"]["ChecksumType"] == "COMPOSITE"
    assert [base64.b64decode(part[field]) for part in attrs["ObjectParts"]["Parts"]] == digests
