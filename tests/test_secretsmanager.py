import json
import uuid

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError


@pytest.fixture
def secret(aws, name):
    client = aws("secretsmanager")
    result = client.create_secret(Name=name, SecretString="initial")
    yield client, result
    client.delete_secret(SecretId=result["ARN"], ForceDeleteWithoutRecovery=True)


def test_version_tokens_and_atomic_stage_movement(secret):
    client, created = secret
    arn = created["ARN"]
    first = created["VersionId"]
    token = str(uuid.uuid4())
    second = client.put_secret_value(SecretId=arn, SecretString="second", ClientRequestToken=token)
    assert second["VersionId"] == token
    assert client.get_secret_value(SecretId=arn, VersionStage="AWSPREVIOUS")["SecretString"] == "initial"
    repeated = client.put_secret_value(SecretId=arn, SecretString="second", ClientRequestToken=token)
    assert repeated["VersionId"] == token
    with pytest.raises(ClientError):
        client.put_secret_value(SecretId=arn, SecretString="different", ClientRequestToken=token)
    assert client.get_secret_value(SecretId=arn)["SecretString"] == "second"
    pending = client.put_secret_value(SecretId=arn, SecretString="candidate", VersionStages=["AWSPENDING"])["VersionId"]
    assert client.get_secret_value(SecretId=arn)["VersionId"] == token
    with pytest.raises(ClientError):
        client.update_secret_version_stage(SecretId=arn, VersionStage="AWSCURRENT", MoveToVersionId=pending, RemoveFromVersionId=first)
    assert client.get_secret_value(SecretId=arn)["VersionId"] == token
    client.update_secret_version_stage(SecretId=arn, VersionStage="AWSCURRENT", MoveToVersionId=pending, RemoveFromVersionId=token)
    assert client.get_secret_value(SecretId=arn)["VersionId"] == pending
    assert client.get_secret_value(SecretId=arn, VersionStage="AWSPREVIOUS")["VersionId"] == token
    assert client.get_secret_value(SecretId=arn, VersionId=first)["SecretString"] == "initial"
    with pytest.raises(ClientError):
        client.get_secret_value(SecretId=arn, VersionId=first, VersionStage="AWSCURRENT")
    pages = []
    next_token = {}
    while True:
        page = client.list_secret_version_ids(SecretId=arn, IncludeDeprecated=True, MaxResults=1, **next_token)
        pages.append(page)
        if "NextToken" not in page:
            break
        next_token = {"NextToken": page["NextToken"]}
    assert len(pages) == 3
    assert {version["VersionId"] for page in pages for version in page["Versions"]} == {first, token, pending}
    assert first not in client.describe_secret(SecretId=arn)["VersionIdsToStages"]


def test_binary_versions_and_failed_update_preserve_metadata(secret):
    client, created = secret
    arn = created["ARN"]
    payload = bytes(range(256))
    version = client.put_secret_value(SecretId=arn, SecretBinary=payload)["VersionId"]
    result = client.get_secret_value(SecretId=arn)
    assert result["SecretBinary"] == payload
    assert "SecretString" not in result
    with pytest.raises(ClientError):
        client.update_secret(SecretId=arn, Description="must roll back", SecretString="text", SecretBinary=b"bytes")
    assert "Description" not in client.describe_secret(SecretId=arn)
    assert client.get_secret_value(SecretId=arn)["VersionId"] == version
    assert "SecretBinary" not in client.describe_secret(SecretId=arn)


def test_scheduled_deletion_restore_and_rejected_updates(secret):
    client, created = secret
    arn = created["ARN"]
    deletion = client.delete_secret(SecretId=arn, RecoveryWindowInDays=7)
    assert client.describe_secret(SecretId=arn)["DeletedDate"] == deletion["DeletionDate"]
    for operation in [lambda: client.get_secret_value(SecretId=arn), lambda: client.put_secret_value(SecretId=arn, SecretString="blocked")]:
        with pytest.raises(ClientError) as error:
            operation()
        assert error.value.response["Error"]["Code"] == "InvalidRequestException"
    assert not client.list_secrets(Filters=[{"Key": "name", "Values": [created["Name"]]}])["SecretList"]
    assert len(client.list_secrets(IncludePlannedDeletion=True, Filters=[{"Key": "name", "Values": [created["Name"]]}])["SecretList"]) == 1
    client.restore_secret(SecretId=arn)
    assert client.get_secret_value(SecretId=arn)["VersionId"] == created["VersionId"]
    assert "DeletedDate" not in client.describe_secret(SecretId=arn)
    with pytest.raises(ClientError):
        client.delete_secret(SecretId=arn, ForceDeleteWithoutRecovery=True, RecoveryWindowInDays=7)
    assert client.get_secret_value(SecretId=arn)["SecretString"] == "initial"


def test_tags_filters_policies_and_value_redaction(secret):
    client, created = secret
    arn = created["ARN"]
    client.tag_resource(SecretId=arn, Tags=[{"Key": "app", "Value": "local"}, {"Key": "delete", "Value": "yes"}])
    client.untag_resource(SecretId=arn, TagKeys=["delete"])
    listed = client.list_secrets(Filters=[{"Key": "name", "Values": [created["Name"]]}, {"Key": "tag-key", "Values": ["app"]}, {"Key": "tag-value", "Values": ["local"]}])["SecretList"]
    assert len(listed) == 1
    assert listed[0]["Tags"] == [{"Key": "app", "Value": "local"}]
    assert listed[0]["SecretVersionsToStages"] == {created["VersionId"]: ["AWSCURRENT"]}
    assert "SecretString" not in listed[0]
    policy = json.dumps({"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Principal": {"AWS": "arn:aws:iam::000000000000:root"}, "Action": "secretsmanager:GetSecretValue", "Resource": "*"}]})
    client.put_resource_policy(SecretId=arn, ResourcePolicy=policy)
    assert json.loads(client.get_resource_policy(SecretId=arn)["ResourcePolicy"]) == json.loads(policy)
    with pytest.raises(ClientError):
        client.put_resource_policy(SecretId=arn, ResourcePolicy="broken JSON")
    assert client.get_resource_policy(SecretId=arn)["ResourcePolicy"] == policy
    client.delete_resource_policy(SecretId=arn)
    assert "ResourcePolicy" not in client.get_resource_policy(SecretId=arn)


def test_secrets_are_isolated_by_account_and_region(secret, aws):
    client, created = secret
    other = boto3.client("secretsmanager", endpoint_url=client.meta.endpoint_url, aws_access_key_id="111222333444", aws_secret_access_key="test", region_name="us-east-1", config=Config(retries={"max_attempts": 0}))
    for isolated in (other, aws("secretsmanager", region="eu-west-1")):
        with pytest.raises(ClientError) as error:
            isolated.get_secret_value(SecretId=created["ARN"])
        assert error.value.response["Error"]["Code"] == "ResourceNotFoundException"
        assert not isolated.list_secrets(Filters=[{"Key": "name", "Values": [created["Name"]]}])["SecretList"]


def test_secret_values_stages_and_policy_survive_crash(emulator):
    process, endpoint, _ = emulator()
    client = boto3.client("secretsmanager", endpoint_url=endpoint, aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1")
    created = client.create_secret(Name="persistent", SecretString="first")
    client.put_secret_value(SecretId=created["ARN"], SecretBinary=b"persistent binary")
    client.put_resource_policy(SecretId=created["ARN"], ResourcePolicy='{"Statement": []}')
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert client.get_secret_value(SecretId="persistent")["SecretBinary"] == b"persistent binary"
    assert client.get_secret_value(SecretId="persistent", VersionStage="AWSPREVIOUS")["SecretString"] == "first"
    assert client.get_resource_policy(SecretId="persistent")["ResourcePolicy"] == '{"Statement": []}'


def test_missing_custom_key_does_not_create_secret(aws, name):
    client = aws("secretsmanager")
    with pytest.raises(ClientError) as error:
        client.create_secret(Name=name, SecretString="value", KmsKeyId="alias/custom")
    assert error.value.response["Error"]["Code"] in ("NotImplemented", "EncryptionFailure")
    with pytest.raises(ClientError) as error:
        client.describe_secret(SecretId=name)
    assert error.value.response["Error"]["Code"] == "ResourceNotFoundException"


def test_create_retry_returns_original_secret_version(aws, name):
    client = aws("secretsmanager")
    token = str(uuid.uuid4())
    first = client.create_secret(Name=name, SecretString="same value", ClientRequestToken=token)
    try:
        retry = client.create_secret(Name=name, SecretString="same value", ClientRequestToken=token)
        assert (retry["ARN"], retry["VersionId"]) == (first["ARN"], first["VersionId"])
        with pytest.raises(ClientError):
            client.create_secret(Name=name, SecretString="different value", ClientRequestToken=token)
        assert client.get_secret_value(SecretId=first["ARN"])["SecretString"] == "same value"
    finally:
        client.delete_secret(SecretId=first["ARN"], ForceDeleteWithoutRecovery=True)
