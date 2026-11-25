import json

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError


@pytest.fixture
def key(aws):
    kms = aws("kms")
    key = kms.create_key(Description="local compatibility key")["KeyMetadata"]
    yield kms, key
    if kms.describe_key(KeyId=key["KeyId"])["KeyMetadata"]["KeyState"] != "PendingDeletion":
        kms.schedule_key_deletion(KeyId=key["KeyId"], PendingWindowInDays=7)


def test_kms_authenticated_ciphertext_context_and_key_states(key):
    kms, key = key
    context = {"service": "local", "tenant": "one"}
    ciphertext = kms.encrypt(KeyId=key["Arn"], Plaintext=b"secret payload", EncryptionContext=context)["CiphertextBlob"]
    assert ciphertext != b"secret payload"
    assert kms.decrypt(CiphertextBlob=ciphertext, EncryptionContext={"tenant": "one", "service": "local"})["Plaintext"] == b"secret payload"
    for blob, encryption_context in [(ciphertext[:-1] + bytes([ciphertext[-1] ^ 1]), context), (ciphertext, {"tenant": "two", "service": "local"}), (ciphertext, {})]:
        with pytest.raises(ClientError) as error:
            kms.decrypt(CiphertextBlob=blob, EncryptionContext=encryption_context)
        assert error.value.response["Error"]["Code"] == "InvalidCiphertextException"
    kms.disable_key(KeyId=key["KeyId"])
    with pytest.raises(ClientError) as error:
        kms.decrypt(CiphertextBlob=ciphertext, EncryptionContext=context)
    assert error.value.response["Error"]["Code"] == "DisabledException"
    kms.enable_key(KeyId=key["KeyId"])
    kms.schedule_key_deletion(KeyId=key["KeyId"], PendingWindowInDays=7)
    with pytest.raises(ClientError) as error:
        kms.encrypt(KeyId=key["KeyId"], Plaintext=b"blocked")
    assert error.value.response["Error"]["Code"] == "KMSInvalidStateException"
    kms.cancel_key_deletion(KeyId=key["KeyId"])
    assert kms.describe_key(KeyId=key["KeyId"])["KeyMetadata"]["KeyState"] == "Disabled"
    kms.enable_key(KeyId=key["KeyId"])
    assert kms.decrypt(CiphertextBlob=ciphertext, EncryptionContext=context)["Plaintext"] == b"secret payload"


def test_kms_alias_policy_rotation_tags_and_pagination(key, name):
    kms, key = key
    aliases = [f"alias/{name}-{index}" for index in range(3)]
    for alias in aliases:
        kms.create_alias(AliasName=alias, TargetKeyId=key["KeyId"])
    try:
        pages = list(kms.get_paginator("list_aliases").paginate(KeyId=key["KeyId"], PaginationConfig={"PageSize": 1}))
        assert [item["AliasName"] for page in pages for item in page["Aliases"]] == aliases
        alias_arn = pages[0]["Aliases"][0]["AliasArn"]
        assert kms.describe_key(KeyId=alias_arn)["KeyMetadata"]["Arn"] == key["Arn"]
        kms.tag_resource(KeyId=key["KeyId"], Tags=[{"TagKey": "owner", "TagValue": "test"}, {"TagKey": "service", "TagValue": "local"}])
        tags = [tag for page in kms.get_paginator("list_resource_tags").paginate(KeyId=key["KeyId"], PaginationConfig={"PageSize": 1}) for tag in page["Tags"]]
        assert tags == [{"TagKey": "owner", "TagValue": "test"}, {"TagKey": "service", "TagValue": "local"}]
        kms.untag_resource(KeyId=key["KeyId"], TagKeys=["owner"])
        kms.enable_key_rotation(KeyId=key["KeyId"], RotationPeriodInDays=180)
        rotation = kms.get_key_rotation_status(KeyId=key["KeyId"])
        assert rotation["KeyRotationEnabled"] is True
        assert rotation["RotationPeriodInDays"] == 180
        policy = json.loads(kms.get_key_policy(KeyId=key["KeyId"], PolicyName="default")["Policy"])
        policy["Id"] = "updated"
        kms.put_key_policy(KeyId=key["KeyId"], PolicyName="default", Policy=json.dumps(policy))
        assert json.loads(kms.get_key_policy(KeyId=key["KeyId"], PolicyName="default")["Policy"]) == policy
    finally:
        for alias in aliases:
            kms.delete_alias(AliasName=alias)


def test_kms_data_keys_and_reencrypt_with_distinct_contexts(key):
    kms, key = key
    target = kms.create_key()["KeyMetadata"]
    try:
        data_key = kms.generate_data_key(KeyId=key["KeyId"], KeySpec="AES_256", EncryptionContext={"app": "source"})
        assert len(data_key["Plaintext"]) == 32
        wrapped = kms.generate_data_key_without_plaintext(KeyId=key["KeyId"], NumberOfBytes=16)
        assert "Plaintext" not in wrapped
        assert len(kms.decrypt(CiphertextBlob=wrapped["CiphertextBlob"])["Plaintext"]) == 16
        with pytest.raises(ClientError) as error:
            kms.decrypt(CiphertextBlob=data_key["CiphertextBlob"], EncryptionContext={"app": "source"}, KeyId=target["KeyId"])
        assert error.value.response["Error"]["Code"] == "IncorrectKeyException"
        moved = kms.re_encrypt(CiphertextBlob=data_key["CiphertextBlob"], SourceKeyId=key["KeyId"], SourceEncryptionContext={"app": "source"}, DestinationKeyId=target["Arn"], DestinationEncryptionContext={"app": "target"})
        assert moved["SourceKeyId"] == key["Arn"]
        assert moved["KeyId"] == target["Arn"]
        assert kms.decrypt(CiphertextBlob=moved["CiphertextBlob"], EncryptionContext={"app": "target"})["Plaintext"] == data_key["Plaintext"]
    finally:
        kms.schedule_key_deletion(KeyId=target["KeyId"], PendingWindowInDays=7)


def test_kms_account_and_region_isolation(key, aws):
    kms, key = key
    ciphertext = kms.encrypt(KeyId=key["KeyId"], Plaintext=b"local account data")["CiphertextBlob"]
    other = boto3.client("kms", endpoint_url=kms.meta.endpoint_url, aws_access_key_id="111222333444", aws_secret_access_key="test", region_name="us-east-1", config=Config(retries={"max_attempts": 0}))
    for client in (other, aws("kms", region="eu-west-1")):
        with pytest.raises(ClientError) as error:
            client.decrypt(CiphertextBlob=ciphertext)
        assert error.value.response["Error"]["Code"] == "NotFoundException"
        with pytest.raises(ClientError):
            client.describe_key(KeyId=key["Arn"])


def test_kms_material_alias_and_ciphertext_survive_crash(emulator):
    process, endpoint, _ = emulator()
    kms = boto3.client("kms", endpoint_url=endpoint, aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1", config=Config(retries={"max_attempts": 0}))
    key = kms.create_key()["KeyMetadata"]
    kms.create_alias(AliasName="alias/persistent", TargetKeyId=key["KeyId"])
    ciphertext = kms.encrypt(KeyId="alias/persistent", Plaintext=b"survives process death", EncryptionContext={"app": "local"})["CiphertextBlob"]
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert kms.describe_key(KeyId="alias/persistent")["KeyMetadata"]["KeyId"] == key["KeyId"]
    assert kms.decrypt(CiphertextBlob=ciphertext, EncryptionContext={"app": "local"})["Plaintext"] == b"survives process death"
