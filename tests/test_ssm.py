import base64
import concurrent.futures
import json
import sqlite3

import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError


def client(endpoint, service="ssm", account="test", region="us-east-1"):
    return boto3.client(service, endpoint_url=endpoint, aws_access_key_id=account, aws_secret_access_key="test", region_name=region, config=Config(retries={"max_attempts": 0}))


def test_parameter_versions_labels_arn_and_restart(emulator):
    process, endpoint, _ = emulator()
    ssm = client(endpoint)
    name = "/app/config/database"
    assert ssm.put_parameter(Name=name, Type="String", Value="first", Description="database endpoint")["Version"] == 1
    ssm.label_parameter_version(Name=name, ParameterVersion=1, Labels=["stable"])
    assert ssm.put_parameter(Name=name, Type="String", Value="second", Overwrite=True)["Version"] == 2
    parameter = ssm.get_parameter(Name=name)["Parameter"]
    assert parameter["Value"] == "second"
    arn = parameter["ARN"]
    for selector in (name + ":1", name + ":stable", arn + ":stable"):
        result = ssm.get_parameter(Name=selector)["Parameter"]
        assert result["Value"] == "first"
        assert result["Selector"] in (":1", ":stable")
    ssm.label_parameter_version(Name=name, ParameterVersion=2, Labels=["stable"])
    history = ssm.get_parameter_history(Name=name)["Parameters"]
    assert [value["Labels"] for value in history] == [[], ["stable"]]
    assert history[1]["Description"] == "database endpoint"
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert ssm.get_parameter(Name=arn + ":stable")["Parameter"]["Value"] == "second"
    result = ssm.unlabel_parameter_version(Name=name, ParameterVersion=2, Labels=["stable", "missing"])
    assert result["RemovedLabels"] == ["stable"]
    assert result["InvalidLabels"] == ["missing"]
    with pytest.raises(ClientError) as error:
        ssm.get_parameter(Name=name + ":stable")
    assert error.value.response["Error"]["Code"] == "ParameterVersionNotFound"


def test_paths_filters_and_bound_pagination(emulator):
    _, endpoint, _ = emulator()
    ssm = client(endpoint)
    for name, kind in [("/app/a", "String"), ("/app/b", "StringList"), ("/app/nested/c", "String"), ("/application/d", "String")]:
        ssm.put_parameter(Name=name, Type=kind, Value="one", Tags=[{"Key": "team", "Value": "dev"}])
    ssm.label_parameter_version(Name="/app/a", ParameterVersion=1, Labels=["stable"])
    ssm.put_parameter(Name="/app/a", Type="String", Value="two", Overwrite=True)
    assert [p["Name"] for p in ssm.get_parameters_by_path(Path="/app")["Parameters"]] == ["/app/a", "/app/b"]
    pages = list(ssm.get_paginator("get_parameters_by_path").paginate(Path="/app", Recursive=True, PaginationConfig={"PageSize": 1}))
    assert [p["Name"] for page in pages for p in page["Parameters"]] == ["/app/a", "/app/b", "/app/nested/c"]
    labels = ssm.get_parameters_by_path(Path="/app", ParameterFilters=[{"Key": "Label", "Values": ["stable"]}])["Parameters"]
    assert len(labels) == 1 and labels[0]["Version"] == 1 and labels[0]["Value"] == "one"
    selected = ssm.describe_parameters(ParameterFilters=[{"Key": "Name", "Option": "BeginsWith", "Values": ["/app/"]}, {"Key": "tag:team", "Values": ["dev"]}])["Parameters"]
    assert len(selected) == 3
    assert len(ssm.describe_parameters(ParameterFilters=[{"Key": "tag:team"}])["Parameters"]) == 4
    assert len(ssm.describe_parameters(ParameterFilters=[{"Key": "Path", "Values": ["/app"]}])["Parameters"]) == 2
    assert len(ssm.get_parameters_by_path(Path="/app", ParameterFilters=[{"Key": "Type", "Option": "BeginsWith", "Values": ["String"]}])["Parameters"]) == 2
    assert all("Value" not in p and "Tags" not in p for p in selected)
    token = ssm.get_parameters_by_path(Path="/app", MaxResults=1)["NextToken"]
    for arguments in ({"Path": "/application", "NextToken": token}, {"Path": "/app", "NextToken": "bad token"}):
        with pytest.raises(ClientError) as error:
            ssm.get_parameters_by_path(**arguments)
        assert error.value.response["Error"]["Code"] == "InvalidNextToken"
    with pytest.raises(ClientError) as error:
        client(endpoint, account="111222333444").get_parameters_by_path(Path="/app", NextToken=token)
    assert error.value.response["Error"]["Code"] == "InvalidNextToken"
    with pytest.raises(ClientError) as error:
        ssm.get_parameters_by_path(Path="/missing", ParameterFilters=[{"Key": "Name", "Values": ["anything"]}])
    assert error.value.response["Error"]["Code"] == "InvalidFilterKey"


def test_tags_batches_isolation_and_delete_versions(emulator):
    _, endpoint, database = emulator()
    ssm = client(endpoint)
    ssm.put_parameter(Name="/app/list", Type="StringList", Value=" first,second , third ")
    assert ssm.get_parameter(Name="/app/list")["Parameter"]["Value"] == "first,second,third"
    ssm.add_tags_to_resource(ResourceType="Parameter", ResourceId="/app/list", Tags=[{"Key": "team", "Value": "dev"}, {"Key": "env", "Value": "local"}])
    ssm.add_tags_to_resource(ResourceType="Parameter", ResourceId="/app/list", Tags=[{"Key": "team", "Value": "infra"}])
    ssm.remove_tags_from_resource(ResourceType="Parameter", ResourceId="/app/list", TagKeys=["env"])
    assert ssm.list_tags_for_resource(ResourceType="Parameter", ResourceId="/app/list")["TagList"] == [{"Key": "team", "Value": "infra"}]
    result = ssm.get_parameters(Names=["/app/list", "/missing", "/app/list:999"])
    assert len(result["Parameters"]) == 1
    assert set(result["InvalidParameters"]) == {"/missing", "/app/list:999"}
    for other in (client(endpoint, account="111222333444"), client(endpoint, region="us-west-2")):
        assert other.describe_parameters()["Parameters"] == []
        with pytest.raises(ClientError) as error:
            other.get_parameter(Name="/app/list")
        assert error.value.response["Error"]["Code"] == "ParameterNotFound"
    result = ssm.delete_parameters(Names=["/app/list", "/missing"])
    assert result["DeletedParameters"] == ["/app/list"] and result["InvalidParameters"] == ["/missing"]
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT COUNT(*) FROM ssm_versions").fetchone()[0] == 0


def test_failed_updates_are_atomic_and_version_writes_are_serialized(emulator):
    _, endpoint, _ = emulator()
    ssm = client(endpoint)
    ssm.put_parameter(Name="/counter", Type="String", Value="1", AllowedPattern="[0-9]+")
    for arguments, code in [({"Value": "invalid"}, "ParameterPatternMismatchException"), ({"Value": "2", "Tier": "Unknown"}, "ValidationException"), ({"Value": "2", "AllowedPattern": "["}, "InvalidAllowedPatternException"), ({"Value": "2", "Type": "SecureString"}, "NotImplemented")]:
        with pytest.raises(ClientError) as error:
            ssm.put_parameter(Name="/counter", Overwrite=True, **arguments)
        assert error.value.response["Error"]["Code"] == code
        assert ssm.get_parameter(Name="/counter")["Parameter"]["Version"] == 1
    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
        versions = list(pool.map(lambda index: ssm.put_parameter(Name="/counter", Type="String", Value=str(index), Overwrite=True)["Version"], range(10)))
    assert sorted(versions) == list(range(2, 12))
    assert len(ssm.get_parameter_history(Name="/counter")["Parameters"]) == 11
    with pytest.raises(ClientError) as error:
        ssm.put_parameter(Name="/counter", Type="String", Value="99")
    assert error.value.response["Error"]["Code"] == "ParameterAlreadyExists"


def test_history_retention_preserves_labeled_oldest_version(emulator):
    _, endpoint, _ = emulator()
    ssm = client(endpoint)
    ssm.put_parameter(Name="/history", Type="String", Value="first")
    ssm.label_parameter_version(Name="/history", ParameterVersion=1, Labels=["retain"])
    for number in range(2, 101):
        assert ssm.put_parameter(Name="/history", Type="String", Value=str(number), Overwrite=True)["Version"] == number
    with pytest.raises(ClientError) as error:
        ssm.put_parameter(Name="/history", Type="String", Value="rejected", Overwrite=True)
    assert error.value.response["Error"]["Code"] == "ParameterMaxVersionLimitExceeded"
    assert ssm.get_parameter(Name="/history")["Parameter"]["Value"] == "100"
    ssm.label_parameter_version(Name="/history", ParameterVersion=100, Labels=["retain"])
    assert ssm.put_parameter(Name="/history", Type="String", Value="101", Overwrite=True)["Version"] == 101
    pages = ssm.get_paginator("get_parameter_history").paginate(Name="/history")
    versions = [parameter["Version"] for page in pages for parameter in page["Parameters"]]
    assert versions == list(range(2, 102))
    assert ssm.get_parameter(Name="/history:retain")["Parameter"]["Version"] == 100


def test_secure_string_uses_kms_context_versions_and_restart(emulator):
    process, endpoint, database = emulator()
    if "kms" not in requests.get(endpoint + "/health", timeout=5).json()["services"]:
        pytest.skip("KMS feature is required")
    kms, ssm = client(endpoint, "kms"), client(endpoint)
    first, second = [kms.create_key()["KeyMetadata"]["Arn"] for _ in range(2)]
    name = "/app/password"
    ssm.put_parameter(Name=name, Type="SecureString", Value="first-secret", KeyId=first)
    ciphertext = ssm.get_parameter(Name=name)["Parameter"]
    assert ciphertext["Value"] != "first-secret"
    assert kms.decrypt(CiphertextBlob=base64.b64decode(ciphertext["Value"]), EncryptionContext={"PARAMETER_ARN": ciphertext["ARN"]})["Plaintext"] == b"first-secret"
    with pytest.raises(ClientError):
        kms.decrypt(CiphertextBlob=base64.b64decode(ciphertext["Value"]), EncryptionContext={"PARAMETER_ARN": "wrong"})
    ssm.put_parameter(Name=name, Type="SecureString", Value="second-secret", KeyId=second, Overwrite=True)
    with sqlite3.connect(database) as db:
        documents = [row[0] for row in db.execute("SELECT document FROM ssm_versions")]
        assert all("first-secret" not in doc and "second-secret" not in doc for doc in documents)
    kms.disable_key(KeyId=first)
    assert ssm.get_parameter(Name=name, WithDecryption=True)["Parameter"]["Value"] == "second-secret"
    with pytest.raises(ClientError) as error:
        ssm.get_parameter(Name=name + ":1", WithDecryption=True)
    assert error.value.response["Error"]["Code"] == "InvalidKeyId"
    assert ssm.get_parameter(Name=name + ":1")["Parameter"]["Value"] == ciphertext["Value"]
    kms.disable_key(KeyId=second)
    with pytest.raises(ClientError):
        ssm.put_parameter(Name=name, Type="SecureString", Value="failed-secret", Overwrite=True)
    assert ssm.get_parameter(Name=name)["Parameter"]["Version"] == 2
    kms.enable_key(KeyId=first)
    kms.enable_key(KeyId=second)
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert [p["Value"] for p in ssm.get_parameter_history(Name=name, WithDecryption=True)["Parameters"]] == ["first-secret", "second-secret"]


def test_reserved_names_do_not_reject_generated_stack_names(emulator):
    _, endpoint, _ = emulator()
    ssm = client(endpoint)
    for name in ("ssm-generated-stack", "/aws-app/environment"):
        ssm.put_parameter(Name=name, Type="String", Value="local")
        assert ssm.get_parameter(Name=name)["Parameter"]["Value"] == "local"
    for name in ("/aws/owned", "SSM", "/ssm/owned", "/AWS/owned"):
        with pytest.raises(ClientError) as error:
            ssm.put_parameter(Name=name, Type="String", Value="invalid")
        assert error.value.response["Error"]["Code"] == "ValidationException"


def test_pagination_decrypts_only_the_requested_page(emulator):
    _, endpoint, _ = emulator()
    if "kms" not in requests.get(endpoint + "/health", timeout=5).json()["services"]:
        pytest.skip("KMS feature is required")
    kms, ssm = client(endpoint, "kms"), client(endpoint)
    first, second = [kms.create_key()["KeyMetadata"]["Arn"] for _ in range(2)]
    ssm.put_parameter(Name="/pages/a", Type="SecureString", Value="first-page", KeyId=first)
    ssm.put_parameter(Name="/pages/z", Type="SecureString", Value="later-page", KeyId=second)
    ssm.put_parameter(Name="/history-pages", Type="SecureString", Value="first-version", KeyId=first)
    ssm.put_parameter(Name="/history-pages", Type="SecureString", Value="later-version", KeyId=second, Overwrite=True)
    kms.disable_key(KeyId=second)
    for operation, arguments, expected in [(ssm.get_parameters_by_path, {"Path": "/pages"}, "first-page"), (ssm.get_parameter_history, {"Name": "/history-pages"}, "first-version")]:
        page = operation(**arguments, MaxResults=1, WithDecryption=True)
        assert page["Parameters"][0]["Value"] == expected
        with pytest.raises(ClientError) as error:
            operation(**arguments, MaxResults=1, WithDecryption=True, NextToken=page["NextToken"])
        assert error.value.response["Error"]["Code"] == "InvalidKeyId"


def test_default_secure_string_key_is_persistent_shared_and_protected(emulator):
    process, endpoint, database = emulator()
    if "kms" not in requests.get(endpoint + "/health", timeout=5).json()["services"]:
        pytest.skip("KMS feature is required")
    kms, ssm = client(endpoint, "kms"), client(endpoint)
    catalog = {key["KeyId"] for key in kms.list_keys()["Keys"]}
    ssm.put_parameter(Name="/default-secret", Type="SecureString", Value="managed-key-secret")
    key = kms.describe_key(KeyId="alias/aws/ssm")["KeyMetadata"]
    assert key["KeyManager"] == "AWS"
    assert key["Enabled"] is True and key["KeyState"] == "Enabled"
    assert kms.get_key_rotation_status(KeyId=key["KeyId"])["KeyRotationEnabled"] is True
    alias = kms.list_aliases(KeyId=key["KeyId"])["Aliases"][0]
    for index, identifier in enumerate((alias["AliasName"], alias["AliasArn"])):
        ssm.put_parameter(Name=f"/explicit-default-{index}", Type="SecureString", KeyId=identifier, Value="same-key")
    assert {key["KeyId"] for key in kms.list_keys()["Keys"]} == catalog | {key["KeyId"]}
    assert key["KeyId"] not in catalog
    assert ssm.get_parameter_history(Name="/default-secret")["Parameters"][0]["KeyId"] == "alias/aws/ssm"
    with sqlite3.connect(database) as db:
        assert all("managed-key-secret" not in row[0] for row in db.execute("SELECT document FROM ssm_versions"))
    mutations = [
        (kms.disable_key, {}), (kms.enable_key, {}),
        (kms.schedule_key_deletion, {"PendingWindowInDays": 7}), (kms.cancel_key_deletion, {}),
        (kms.disable_key_rotation, {}), (kms.enable_key_rotation, {}),
        (kms.update_key_description, {"Description": "changed"}),
        (kms.put_key_policy, {"PolicyName": "default", "Policy": json.dumps({"Version": "2012-10-17", "Statement": []})}),
        (kms.tag_resource, {"Tags": [{"TagKey": "owner", "TagValue": "test"}]}),
        (kms.untag_resource, {"TagKeys": ["owner"]}),
    ]
    for operation, arguments in mutations:
        with pytest.raises(ClientError) as error:
            operation(KeyId=key["KeyId"], **arguments)
        assert error.value.response["Error"]["Code"] == "AccessDeniedException"
    with pytest.raises(ClientError) as error:
        kms.create_alias(AliasName="alias/customer-managed", TargetKeyId=key["KeyId"])
    assert error.value.response["Error"]["Code"] == "AccessDeniedException"
    assert kms.describe_key(KeyId="alias/aws/ssm")["KeyMetadata"] == key
    custom = kms.create_key()["KeyMetadata"]["Arn"]
    ssm.put_parameter(Name="/default-secret", Type="SecureString", KeyId=custom, Value="custom-key-secret", Overwrite=True)
    ssm.put_parameter(Name="/default-secret", Type="SecureString", KeyId="alias/aws/ssm", Value="back-to-managed", Overwrite=True)
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert kms.describe_key(KeyId="alias/aws/ssm")["KeyMetadata"]["KeyId"] == key["KeyId"]
    assert [p["Value"] for p in ssm.get_parameter_history(Name="/default-secret", WithDecryption=True)["Parameters"]] == ["managed-key-secret", "custom-key-secret", "back-to-managed"]


def test_default_parameter_keys_are_isolated_and_concurrent_creation_is_atomic(emulator):
    _, endpoint, database = emulator()
    if "kms" not in requests.get(endpoint + "/health", timeout=5).json()["services"]:
        pytest.skip("KMS feature is required")
    ssm = client(endpoint)
    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
        list(pool.map(lambda index: ssm.put_parameter(Name=f"/concurrent/{index}", Type="SecureString", Value=str(index)), range(10)))
    # ListKeys materializes the full AWS-managed catalog. Inspect the persisted
    # keys first to verify these concurrent puts created exactly one SSM key.
    with sqlite3.connect(database) as db:
        rows = db.execute("SELECT metadata FROM kms_keys").fetchall()
    assert len(rows) == 1
    arns = [json.loads(rows[0][0])["Arn"]]
    assert client(endpoint, "kms").describe_key(KeyId="alias/aws/ssm")["KeyMetadata"]["Arn"] == arns[0]
    for account, region in [("111222333444", "us-east-1"), ("test", "us-west-2")]:
        other = client(endpoint, account=account, region=region)
        other.put_parameter(Name="/isolated", Type="SecureString", Value="local")
        metadata = client(endpoint, "kms", account=account, region=region).describe_key(KeyId="alias/aws/ssm")["KeyMetadata"]
        arns.append(metadata["Arn"])
        assert other.get_parameter(Name="/isolated", WithDecryption=True)["Parameter"]["Value"] == "local"
    assert len(set(arns)) == 3
