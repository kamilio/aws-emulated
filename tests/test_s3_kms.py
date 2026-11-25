import base64
import hashlib
import sqlite3

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError


@pytest.fixture
def encrypted(emulator):
    process, endpoint, database = emulator()
    session = boto3.Session(aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1")
    config = Config(retries={"max_attempts": 0})
    s3 = session.client("s3", endpoint_url=endpoint, config=config)
    kms = session.client("kms", endpoint_url=endpoint, config=config)
    key = kms.create_key()["KeyMetadata"]
    bucket = "encrypted-application-data"
    s3.create_bucket(Bucket=bucket)
    s3.put_bucket_encryption(Bucket=bucket, ServerSideEncryptionConfiguration={"Rules": [{"ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "aws:kms", "KMSMasterKeyID": key["Arn"]}, "BucketKeyEnabled": True}]})
    return s3, kms, key, bucket, process, database


def test_default_kms_encryption_versions_sizes_and_key_states(encrypted):
    s3, kms, key, bucket, _, database = encrypted
    s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
    payload = b"application configuration with private values"
    written = s3.put_object(Bucket=bucket, Key="config", Body=payload, ChecksumAlgorithm="SHA256")
    assert written["ServerSideEncryption"] == "aws:kms"
    assert written["SSEKMSKeyId"] == key["Arn"]
    assert written["BucketKeyEnabled"] is True
    with sqlite3.connect(database) as db:
        stored = db.execute("SELECT body FROM s3_objects WHERE key='config'").fetchone()[0]
    assert payload not in stored
    obj = s3.get_object(Bucket=bucket, Key="config", ChecksumMode="ENABLED")
    assert obj["Body"].read() == payload
    assert obj["ContentLength"] == len(payload)
    assert obj["ChecksumSHA256"] == base64.b64encode(hashlib.sha256(payload).digest()).decode()
    assert s3.get_object(Bucket=bucket, Key="config", Range="bytes=3-10")["Body"].read() == payload[3:11]
    assert s3.list_objects_v2(Bucket=bucket)["Contents"][0]["Size"] == len(payload)
    assert s3.list_object_versions(Bucket=bucket)["Versions"][0]["Size"] == len(payload)
    kms.disable_key(KeyId=key["KeyId"])
    assert s3.head_object(Bucket=bucket, Key="config")["ContentLength"] == len(payload)
    for operation in [lambda: s3.get_object(Bucket=bucket, Key="config"), lambda: s3.put_object(Bucket=bucket, Key="config", Body=b"must not replace")]:
        with pytest.raises(ClientError) as error:
            operation()
        assert error.value.response["Error"]["Code"] == "KMS.DisabledException"
    kms.enable_key(KeyId=key["KeyId"])
    assert s3.get_object(Bucket=bucket, Key="config")["Body"].read() == payload
    assert len(s3.list_object_versions(Bucket=bucket)["Versions"]) == 1
    s3.put_object(Bucket=bucket, Key="config", Body=b"explicit AES", ServerSideEncryption="AES256")
    assert s3.get_object(Bucket=bucket, Key="config")["ServerSideEncryption"] == "AES256"
    assert s3.get_object(Bucket=bucket, Key="config", VersionId=written["VersionId"])["Body"].read() == payload


def test_copy_reencrypts_and_alias_updates_preserve_old_objects(encrypted):
    s3, kms, first, bucket, _, _ = encrypted
    second = kms.create_key()["KeyMetadata"]
    kms.create_alias(AliasName="alias/application", TargetKeyId=first["KeyId"])
    s3.put_object(Bucket=bucket, Key="source", Body=b"copy me", Metadata={"app": "example"}, ServerSideEncryption="aws:kms", SSEKMSKeyId="alias/application", BucketKeyEnabled=False)
    kms.update_alias(AliasName="alias/application", TargetKeyId=second["KeyId"])
    s3.copy_object(Bucket=bucket, Key="target", CopySource={"Bucket": bucket, "Key": "source"}, ServerSideEncryption="aws:kms", SSEKMSKeyId="alias/application", BucketKeyEnabled=False)
    target = s3.get_object(Bucket=bucket, Key="target")
    assert target["SSEKMSKeyId"] == second["Arn"]
    assert target["Metadata"] == {"app": "example"}
    assert target["Body"].read() == b"copy me"
    assert s3.get_object(Bucket=bucket, Key="source")["SSEKMSKeyId"] == first["Arn"]
    s3.copy_object(Bucket=bucket, Key="plain", CopySource={"Bucket": bucket, "Key": "source"}, ServerSideEncryption="AES256")
    kms.disable_key(KeyId=first["KeyId"])
    assert s3.get_object(Bucket=bucket, Key="plain")["Body"].read() == b"copy me"
    assert s3.get_object(Bucket=bucket, Key="target")["Body"].read() == b"copy me"
    with pytest.raises(ClientError):
        s3.copy_object(Bucket=bucket, Key="target", CopySource={"Bucket": bucket, "Key": "source"}, ServerSideEncryption="AES256")
    assert s3.get_object(Bucket=bucket, Key="target")["Body"].read() == b"copy me"


def test_encrypted_multipart_and_keys_survive_crash(encrypted, emulator):
    s3, kms, key, bucket, process, database = encrypted
    s3.put_object(Bucket=bucket, Key="multipart", Body=b"previous")
    upload = s3.create_multipart_upload(Bucket=bucket, Key="multipart", ChecksumAlgorithm="SHA256")
    assert upload["SSEKMSKeyId"] == key["Arn"]
    payloads = [b"private part " * (5 * 1024 * 1024 // 13 + 1), b"final private part"]
    parts = []
    for number, payload in enumerate(payloads, 1):
        part = s3.upload_part(Bucket=bucket, Key="multipart", UploadId=upload["UploadId"], PartNumber=number, Body=payload, ChecksumAlgorithm="SHA256")
        assert part["SSEKMSKeyId"] == key["Arn"]
        parts.append({"PartNumber": number, "ETag": part["ETag"], "ChecksumSHA256": part["ChecksumSHA256"]})
    assert [part["Size"] for part in s3.list_parts(Bucket=bucket, Key="multipart", UploadId=upload["UploadId"])["Parts"]] == list(map(len, payloads))
    with sqlite3.connect(database) as db:
        stored = db.execute("SELECT body FROM s3_upload_parts ORDER BY number").fetchall()
    assert len(stored) == 2
    assert all(payload not in row[0] for payload, row in zip(payloads, stored))
    process.kill()
    process.wait(timeout=10)
    restarted, _, _ = emulator()
    kms.disable_key(KeyId=key["KeyId"])
    with pytest.raises(ClientError):
        s3.complete_multipart_upload(Bucket=bucket, Key="multipart", UploadId=upload["UploadId"], MultipartUpload={"Parts": parts})
    assert len(s3.list_parts(Bucket=bucket, Key="multipart", UploadId=upload["UploadId"])["Parts"]) == 2
    kms.enable_key(KeyId=key["KeyId"])
    assert s3.get_object(Bucket=bucket, Key="multipart")["Body"].read() == b"previous"
    completed = s3.complete_multipart_upload(Bucket=bucket, Key="multipart", UploadId=upload["UploadId"], MultipartUpload={"Parts": parts})
    assert completed["SSEKMSKeyId"] == key["Arn"]
    obj = s3.get_object(Bucket=bucket, Key="multipart", ChecksumMode="ENABLED")
    assert obj["Body"].read() == b"".join(payloads)
    assert obj["ContentLength"] == sum(map(len, payloads))

    restarted.kill()
    restarted.wait(timeout=10)
    emulator()
    for number, payload in enumerate(payloads, 1):
        obj = s3.get_object(Bucket=bucket, Key="multipart", PartNumber=number, ChecksumMode="ENABLED")
        assert obj["Body"].read() == payload
        assert obj["PartsCount"] == 2
        assert obj["SSEKMSKeyId"] == key["Arn"]
        assert s3.head_object(Bucket=bucket, Key="multipart", PartNumber=number)["ContentLength"] == len(payload)


def test_legacy_s3_schema_migrates_without_changing_objects(encrypted, emulator):
    s3, _, _, bucket, process, database = encrypted
    s3.put_object(Bucket=bucket, Key="legacy", Body=b"original bytes", ServerSideEncryption="AES256")
    upload = s3.create_multipart_upload(Bucket=bucket, Key="old-upload", ServerSideEncryption="AES256", ChecksumAlgorithm="SHA256")["UploadId"]
    part = s3.upload_part(Bucket=bucket, Key="old-upload", UploadId=upload, PartNumber=1, Body=b"old part", ChecksumAlgorithm="SHA256")
    process.terminate()
    process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute("ALTER TABLE s3_objects DROP COLUMN size")
        db.execute("ALTER TABLE s3_upload_parts DROP COLUMN size")
    emulator()
    assert s3.get_object(Bucket=bucket, Key="legacy")["Body"].read() == b"original bytes"
    assert s3.list_objects_v2(Bucket=bucket)["Contents"][0]["Size"] == 14
    assert s3.list_parts(Bucket=bucket, Key="old-upload", UploadId=upload)["Parts"][0]["Size"] == 8
    s3.complete_multipart_upload(Bucket=bucket, Key="old-upload", UploadId=upload, MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": part["ETag"], "ChecksumSHA256": part["ChecksumSHA256"]}]})
    assert s3.get_object(Bucket=bucket, Key="old-upload")["Body"].read() == b"old part"


def test_invalid_encryption_requests_preserve_existing_data(encrypted):
    s3, _, key, bucket, _, _ = encrypted
    s3.put_object(Bucket=bucket, Key="preserved", Body=b"keep this object")
    requests = [
        {"SSEKMSKeyId": key["Arn"]},
        {"ServerSideEncryption": "AES256", "SSEKMSKeyId": key["Arn"]},
        {"ServerSideEncryption": "aws:kms", "SSEKMSKeyId": "alias/missing"},
        {"ServerSideEncryption": "aws:kms", "SSEKMSKeyId": key["Arn"].replace("us-east-1", "eu-west-1")},
        {"ServerSideEncryption": "aws:kms"},
    ]
    for options in requests:
        with pytest.raises(ClientError):
            s3.put_object(Bucket=bucket, Key="preserved", Body=b"replacement", **options)
        assert s3.get_object(Bucket=bucket, Key="preserved")["Body"].read() == b"keep this object"


def test_multipart_copy_reencrypts_with_destination_key(encrypted):
    s3, kms, first, bucket, _, _ = encrypted
    second = kms.create_key()["KeyMetadata"]
    s3.put_object(Bucket=bucket, Key="source", Body=b"encrypted source")
    upload = s3.create_multipart_upload(Bucket=bucket, Key="destination", ServerSideEncryption="aws:kms", SSEKMSKeyId=second["Arn"], ChecksumAlgorithm="SHA256")["UploadId"]
    result = s3.upload_part_copy(Bucket=bucket, Key="destination", UploadId=upload, PartNumber=1, CopySource={"Bucket": bucket, "Key": "source"})
    assert result["SSEKMSKeyId"] == second["Arn"]
    part = result["CopyPartResult"]
    kms.disable_key(KeyId=first["KeyId"])
    with pytest.raises(ClientError) as error:
        s3.upload_part_copy(Bucket=bucket, Key="destination", UploadId=upload, PartNumber=1, CopySource={"Bucket": bucket, "Key": "source"})
    assert error.value.response["Error"]["Code"] == "KMS.DisabledException"
    s3.complete_multipart_upload(Bucket=bucket, Key="destination", UploadId=upload, MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": part["ETag"], "ChecksumSHA256": part["ChecksumSHA256"]}]})
    assert s3.get_object(Bucket=bucket, Key="destination")["Body"].read() == b"encrypted source"
