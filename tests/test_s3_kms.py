import base64
import hashlib
import json
import os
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
    for operation in [lambda: s3.get_object(Bucket=bucket, Key="config"),
                      lambda: s3.get_object(Bucket=bucket, Key="config", Range="bytes=0-0"),
                      lambda: s3.get_object(Bucket=bucket, Key="config", PartNumber=1),
                      lambda: s3.put_object(Bucket=bucket, Key="config", Body=b"must not replace")]:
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
        db.execute("DROP INDEX s3_objects_tiering")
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


@pytest.mark.parametrize("bucket_key", [False, True])
def test_managed_key_and_extra_context_persist_and_authenticate(encrypted, emulator, bucket_key):
    s3, kms, _, bucket, process, database = encrypted
    extra = {"application": "local development", "tenant": "123"}
    encoded = base64.b64encode(json.dumps(extra).encode()).decode()
    written = s3.put_object(Bucket=bucket, Key="managed", Body=b"managed secret", ServerSideEncryption="aws:kms", SSEKMSEncryptionContext=encoded, BucketKeyEnabled=bucket_key)
    key = kms.describe_key(KeyId="alias/aws/s3")["KeyMetadata"]
    assert key["KeyManager"] == "AWS"
    assert written["SSEKMSKeyId"] == key["Arn"]
    assert written["SSEKMSEncryptionContext"] == encoded
    with sqlite3.connect(database) as db:
        cipher = db.execute("SELECT body FROM s3_objects WHERE key='managed'").fetchone()[0]
    assert b"managed secret" not in cipher
    context = dict(extra, **{"aws:s3:arn": "arn:aws:s3:::" + bucket + ("" if bucket_key else "/managed")})
    assert kms.decrypt(CiphertextBlob=cipher, EncryptionContext=context)["Plaintext"] == b"managed secret"
    with pytest.raises(ClientError):
        kms.decrypt(CiphertextBlob=cipher, EncryptionContext={"aws:s3:arn": context["aws:s3:arn"]})
    # Copies use destination context, even when copying the source metadata.
    copied = s3.copy_object(Bucket=bucket, Key="copy", CopySource={"Bucket": bucket, "Key": "managed"}, ServerSideEncryption="aws:kms")
    assert copied["SSEKMSKeyId"] == key["Arn"]
    assert "SSEKMSEncryptionContext" not in copied
    process.kill(); process.wait(timeout=10); emulator()
    assert kms.describe_key(KeyId="alias/aws/s3")["KeyMetadata"]["Arn"] == key["Arn"]
    for name in ["managed", "copy"]:
        obj = s3.get_object(Bucket=bucket, Key=name)
        assert obj["Body"].read() == b"managed secret"
        assert "x-amz-server-side-encryption-context" not in obj["ResponseMetadata"]["HTTPHeaders"]
    for operation in [kms.disable_key, kms.schedule_key_deletion]:
        with pytest.raises(ClientError):
            operation(KeyId=key["Arn"])


def test_managed_bucket_default_and_multipart_context_survive_restart(encrypted, emulator):
    s3, kms, _, bucket, process, _ = encrypted
    s3.put_bucket_encryption(Bucket=bucket, ServerSideEncryptionConfiguration={"Rules": [{"ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "aws:kms"}}]})
    first = s3.put_object(Bucket=bucket, Key="default", Body=b"default key")
    key = kms.describe_key(KeyId="alias/aws/s3")["KeyMetadata"]
    assert first["SSEKMSKeyId"] == key["Arn"]
    extra = base64.b64encode(b'{"application":"multipart"}').decode()
    upload = s3.create_multipart_upload(Bucket=bucket, Key="multipart-context", SSEKMSEncryptionContext=extra)
    assert upload["SSEKMSEncryptionContext"] == extra
    part = s3.upload_part(Bucket=bucket, Key="multipart-context", UploadId=upload["UploadId"], PartNumber=1, Body=b"multipart secret")
    process.kill(); process.wait(timeout=10); emulator()
    completed = s3.complete_multipart_upload(Bucket=bucket, Key="multipart-context", UploadId=upload["UploadId"], MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": part["ETag"]}]})
    assert completed["SSEKMSKeyId"] == key["Arn"]
    assert "x-amz-server-side-encryption-context" not in completed["ResponseMetadata"]["HTTPHeaders"]
    assert s3.get_object(Bucket=bucket, Key="multipart-context")["Body"].read() == b"multipart secret"
    arn = key["Arn"].split(":key/")[0] + ":alias/aws/s3"
    assert s3.put_object(Bucket=bucket, Key="alias", Body=b"alias", ServerSideEncryption="aws:kms", SSEKMSKeyId=arn)["SSEKMSKeyId"] == key["Arn"]


@pytest.mark.parametrize("extra", ["!", base64.b64encode(b'[]').decode(), base64.b64encode(b'{"a":1}').decode(), base64.b64encode(b'{"aws:s3:arn":"override"}').decode(), base64.b64encode(json.dumps({"a": "x" * 8192}).encode()).decode()])
def test_invalid_context_keeps_existing_object(encrypted, extra):
    s3, _, _, bucket, _, _ = encrypted
    s3.put_object(Bucket=bucket, Key="preserved", Body=b"original")
    with pytest.raises(ClientError):
        s3.put_object(Bucket=bucket, Key="preserved", Body=b"replacement", ServerSideEncryption="aws:kms", SSEKMSEncryptionContext=extra)
    assert s3.get_object(Bucket=bucket, Key="preserved")["Body"].read() == b"original"


@pytest.mark.skipif(not os.environ.get("AWS_MOCK_S3_BINARY"), reason="Requires an S3-only binary")
def test_managed_encryption_survives_removing_and_restoring_kms(encrypted, emulator):
    s3, kms, _, bucket, process, database = encrypted
    context = base64.b64encode(b'{"application":"modular"}').decode()
    saved = s3.put_object(Bucket=bucket, Key="managed", Body=b"preserved encrypted data", ServerSideEncryption="aws:kms", SSEKMSEncryptionContext=context)
    key = saved["SSEKMSKeyId"]
    process.kill(); process.wait(timeout=10)
    reduced, _, _ = emulator(executable=os.environ["AWS_MOCK_S3_BINARY"])
    assert s3.head_object(Bucket=bucket, Key="managed")["SSEKMSKeyId"] == key
    for operation in [lambda: s3.get_object(Bucket=bucket, Key="managed"),
                      lambda: s3.get_object(Bucket=bucket, Key="managed", Range="bytes=1-3"),
                      lambda: s3.get_object(Bucket=bucket, Key="managed", PartNumber=1),
                      lambda: s3.put_object(Bucket=bucket, Key="managed", Body=b"replacement", ServerSideEncryption="aws:kms")]:
        with pytest.raises(ClientError) as error:
            operation()
        assert error.value.response["Error"]["Code"] == "NotImplemented"
    s3.put_object(Bucket=bucket, Key="plain", Body=b"S3 only", ServerSideEncryption="AES256")
    assert s3.get_object(Bucket=bucket, Key="plain")["Body"].read() == b"S3 only"
    reduced.kill(); reduced.wait(timeout=10); emulator()
    assert s3.get_object(Bucket=bucket, Key="managed")["Body"].read() == b"preserved encrypted data"
    assert kms.describe_key(KeyId="alias/aws/s3")["KeyMetadata"]["Arn"] == key


def test_imported_material_expiry_reimport_and_preserved_s3_objects(emulator):
    from test_kms_import import import_material
    process, endpoint, database = emulator()
    session = boto3.Session(aws_access_key_id='test', aws_secret_access_key='test', region_name='us-east-1')
    kms = session.client('kms', endpoint_url=endpoint, config=Config(retries={'max_attempts': 0}))
    s3 = session.client('s3', endpoint_url=endpoint, config=Config(retries={'max_attempts': 0}))
    key = kms.create_key(Origin='EXTERNAL')['KeyMetadata']['KeyId']
    material = os.urandom(32)
    import_material(kms, key, material)
    s3.create_bucket(Bucket='imported-material')
    s3.put_object(Bucket='imported-material', Key='data', Body=b'preserved object', ServerSideEncryption='aws:kms', SSEKMSKeyId=key)
    with sqlite3.connect(database) as db:
        db.execute("UPDATE kms_keys SET metadata=json_set(metadata,'$.ExpirationModel','KEY_MATERIAL_EXPIRES','$.ValidTo',0) WHERE id=?", (key,))
    # Exercise expiry through a service consumer before any KMS operation reads the key.
    for operation in [lambda: s3.get_object(Bucket='imported-material', Key='data'),
        lambda: s3.put_object(Bucket='imported-material', Key='data', Body=b'must not overwrite', ServerSideEncryption='aws:kms', SSEKMSKeyId=key)]:
        with pytest.raises(ClientError, match='KMSInvalidStateException'): operation()
    import_material(kms, key, material)
    assert s3.get_object(Bucket='imported-material', Key='data')['Body'].read() == b'preserved object'
    kms.delete_imported_key_material(KeyId=key)
    process.kill(); process.wait(timeout=15); emulator()
    with pytest.raises(ClientError, match='KMSInvalidStateException'):
        s3.get_object(Bucket='imported-material', Key='data')
    import_material(kms, key, material)
    assert s3.get_object(Bucket='imported-material', Key='data')['Body'].read() == b'preserved object'


@pytest.mark.parametrize('discovered', [False, True])
def test_empty_objects_and_multipart_with_encryption_discovery(emulator, tmp_path, discovered):
    endpoints = tmp_path / 'endpoints.json'
    endpoints.write_text(json.dumps({'pid': os.getpid(), 'services': {}}))
    process, endpoint, _ = emulator(*(['--service-endpoints', str(endpoints)] if discovered else []))
    s3 = boto3.client('s3', endpoint_url=endpoint, aws_access_key_id='test', aws_secret_access_key='test',
                     region_name='us-east-1', config=Config(retries={'max_attempts': 0}))
    bucket = 'empty-objects'
    s3.create_bucket(Bucket=bucket)
    s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={'Status': 'Enabled'})
    first = s3.put_object(Bucket=bucket, Key='empty', Body=b'', ServerSideEncryption='AES256')
    assert s3.get_object(Bucket=bucket, Key='empty')['Body'].read() == b''
    s3.copy_object(Bucket=bucket, Key='copy', CopySource={'Bucket': bucket, 'Key': 'empty'})
    upload = s3.create_multipart_upload(Bucket=bucket, Key='multipart')['UploadId']
    part = s3.upload_part(Bucket=bucket, Key='multipart', UploadId=upload, PartNumber=1, Body=b'')
    s3.complete_multipart_upload(Bucket=bucket, Key='multipart', UploadId=upload,
        MultipartUpload={'Parts': [{'PartNumber': 1, 'ETag': part['ETag']}]})
    process.terminate(); process.wait(timeout=15); emulator()
    for key in ['empty', 'copy', 'multipart']:
        response = s3.get_object(Bucket=bucket, Key=key)
        assert response['ContentLength'] == 0
        assert response['Body'].read() == b''
    assert s3.get_object(Bucket=bucket, Key='empty', VersionId=first['VersionId'])['Body'].read() == b''


def test_annotations_inherit_parent_key_and_copy_uses_destination_encryption(encrypted):
    s3, kms, key, bucket, _, database = encrypted
    s3.put_object(Bucket=bucket,Key='annotated',Body=b'parent')
    s3.put_bucket_encryption(Bucket=bucket,ServerSideEncryptionConfiguration={'Rules':[{'ApplyServerSideEncryptionByDefault':{'SSEAlgorithm':'AES256'}}]})
    annotation=dict(Bucket=bucket,Key='annotated',AnnotationName='description')
    assert s3.put_object_annotation(**annotation,AnnotationPayload=b'annotation text')['ServerSideEncryption']=='aws:kms'
    assert s3.get_object_annotation(**annotation)['AnnotationPayload'].read()==b'annotation text'
    with sqlite3.connect(database) as db:
        payload=db.execute('SELECT body FROM s3_annotations').fetchone()[0]
        assert b'annotation text' not in payload
    s3.copy_object(Bucket=bucket,Key='copy',CopySource={'Bucket':bucket,'Key':'annotated'})
    copied=s3.get_object_annotation(**{**annotation,'Key':'copy'})
    assert copied['AnnotationPayload'].read()==b'annotation text' and copied['ServerSideEncryption']=='AES256'
