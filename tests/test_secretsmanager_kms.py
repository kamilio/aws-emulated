import json
import sqlite3
import uuid

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError


@pytest.fixture
def clients(emulator):
    process, endpoint, database = emulator()
    session = boto3.Session(aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1")
    config = Config(retries={"max_attempts": 0})
    return session.client("secretsmanager", endpoint_url=endpoint, config=config), session.client("kms", endpoint_url=endpoint, config=config), process, database


def test_encrypted_versions_key_states_and_crash_recovery(clients, emulator):
    secrets, kms, process, database = clients
    key = kms.create_key()["KeyMetadata"]
    arn = secrets.create_secret(Name="encrypted", SecretString="first private value", KmsKeyId=key["Arn"])["ARN"]
    token = str(uuid.uuid4())
    secrets.put_secret_value(SecretId=arn, SecretBinary=b"binary private value", ClientRequestToken=token)
    secrets.put_secret_value(SecretId=arn, SecretBinary=b"binary private value", ClientRequestToken=token)
    with sqlite3.connect(database) as db:
        stored = db.execute("SELECT document FROM secret_versions WHERE arn=?", [arn]).fetchall()
    assert len(stored) == 2
    assert all("SecretString" not in value and "SecretBinary" not in value for (value,) in stored)
    assert all("private value" not in value for (value,) in stored)
    assert secrets.get_secret_value(SecretId=arn)["SecretBinary"] == b"binary private value"
    with sqlite3.connect(database) as db:
        db.execute("UPDATE secret_versions SET document=json_set(document,'$.LastAccessedDate',json_extract(document,'$.LastAccessedDate')-86400) WHERE arn=? AND id=?", (arn, token))
    kms.disable_key(KeyId=key["KeyId"])
    access_dates = {v['VersionId']: v.get('LastAccessedDate') for v in secrets.list_secret_version_ids(SecretId=arn)['Versions']}
    for operation, code in [(lambda: secrets.get_secret_value(SecretId=arn), "DecryptionFailure"), (lambda: secrets.put_secret_value(SecretId=arn, SecretString="must fail"), "EncryptionFailure")]:
        with pytest.raises(ClientError) as error:
            operation()
        assert error.value.response["Error"]["Code"] == code
    with pytest.raises(ClientError) as unread_error:
        secrets.get_secret_value(SecretId=arn, VersionStage="AWSPREVIOUS")
    assert unread_error.value.response['Error']['Code'] == 'DecryptionFailure'
    assert {v['VersionId']: v.get('LastAccessedDate') for v in secrets.list_secret_version_ids(SecretId=arn)['Versions']} == access_dates
    assert access_dates[token] is not None
    assert sum(value is not None for value in access_dates.values()) == 1
    secrets.update_secret(SecretId=arn, Description="metadata remains available")
    assert len(secrets.list_secret_version_ids(SecretId=arn)["Versions"]) == 2
    kms.enable_key(KeyId=key["KeyId"])
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert secrets.get_secret_value(SecretId=arn)["SecretBinary"] == b"binary private value"
    assert secrets.get_secret_value(SecretId=arn, VersionStage="AWSPREVIOUS")["SecretString"] == "first private value"


def test_changing_secret_key_reencrypts_active_stages_atomically(clients):
    secrets, kms, _, _ = clients
    first = kms.create_key()["KeyMetadata"]
    second = kms.create_key()["KeyMetadata"]
    created = secrets.create_secret(Name="key-change", SecretString="deprecated", KmsKeyId=first["Arn"])
    arn = created["ARN"]
    secrets.put_secret_value(SecretId=arn, SecretString="previous")
    secrets.put_secret_value(SecretId=arn, SecretString="current")
    kms.disable_key(KeyId=second["KeyId"])
    with pytest.raises(ClientError):
        secrets.update_secret(SecretId=arn, KmsKeyId=second["Arn"], Description="must not persist")
    assert secrets.describe_secret(SecretId=arn)["KmsKeyId"] == first["Arn"]
    assert "Description" not in secrets.describe_secret(SecretId=arn)
    kms.enable_key(KeyId=second["KeyId"])
    secrets.update_secret(SecretId=arn, KmsKeyId=second["Arn"])
    kms.disable_key(KeyId=first["KeyId"])
    assert secrets.get_secret_value(SecretId=arn)["SecretString"] == "current"
    assert secrets.get_secret_value(SecretId=arn, VersionStage="AWSPREVIOUS")["SecretString"] == "previous"
    with pytest.raises(ClientError):
        secrets.get_secret_value(SecretId=arn, VersionId=created["VersionId"])
    secrets.put_secret_value(SecretId=arn, SecretString="new default key")
    assert secrets.get_secret_value(SecretId=arn)["SecretString"] == "new default key"


def test_secret_ciphertext_is_bound_to_its_version(clients):
    secrets, kms, _, database = clients
    key = kms.create_key()["KeyMetadata"]
    arn = secrets.create_secret(Name="context", SecretString="first", KmsKeyId=key["Arn"])["ARN"]
    current = secrets.put_secret_value(SecretId=arn, SecretString="second")["VersionId"]
    with sqlite3.connect(database) as db:
        rows = dict(db.execute("SELECT id,document FROM secret_versions WHERE arn=?", [arn]))
        saved = rows[current]
        other = next(value for version, value in rows.items() if version != current)
        modified = json.loads(saved)
        modified["KmsCiphertext"] = json.loads(other)["KmsCiphertext"]
        db.execute("UPDATE secret_versions SET document=? WHERE arn=? AND id=?", [json.dumps(modified), arn, current])
    try:
        with pytest.raises(ClientError) as error:
            secrets.get_secret_value(SecretId=arn)
        assert error.value.response["Error"]["Code"] == "DecryptionFailure"
    finally:
        with sqlite3.connect(database) as db:
            db.execute("UPDATE secret_versions SET document=? WHERE arn=? AND id=?", [saved, arn, current])
    assert secrets.get_secret_value(SecretId=arn)["SecretString"] == "second"
