import datetime
import json
import sqlite3
import time

import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError


def client(service, endpoint, credentials=None, account="test", signature=None):
    values = {"aws_access_key_id": account, "aws_secret_access_key": "test"}
    if credentials:
        values = {"aws_access_key_id": credentials["AccessKeyId"], "aws_secret_access_key": credentials["SecretAccessKey"], "aws_session_token": credentials.get("SessionToken")}
    config = {"retries": {"max_attempts": 0}}
    if signature:
        config["signature_version"] = signature
    return boto3.client(service, endpoint_url=endpoint, region_name="us-east-1", config=Config(**config), **values)


def trust(principal="*", conditions=None):
    statement = {"Effect": "Allow", "Principal": {"AWS": principal}, "Action": ["sts:AssumeRole", "sts:TagSession", "sts:SetSourceIdentity"]}
    if conditions:
        statement["Condition"] = conditions
    return {"Version": "2012-10-17", "Statement": [statement]}


def test_session_credentials_require_tokens_expire_and_survive_restart(emulator):
    process, endpoint, database = emulator()
    sts = client("sts", endpoint)
    credentials = sts.get_session_token(DurationSeconds=900)["Credentials"]
    session = client("sts", endpoint, credentials)
    assert session.get_caller_identity()["Account"] == "000000000000"
    lifetime = (credentials["Expiration"] - datetime.datetime.now(datetime.timezone.utc)).total_seconds()
    assert 895 <= lifetime <= 900
    for token in (None, "wrong token"):
        with pytest.raises(ClientError) as error:
            client("sts", endpoint, {**credentials, "SessionToken": token}).get_caller_identity()
        assert error.value.response["Error"]["Code"] == "InvalidClientTokenId"
    with pytest.raises(ClientError) as error:
        session.get_session_token()
    assert error.value.response["Error"]["Code"] == "AccessDenied"
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert session.get_caller_identity()["Arn"].endswith(":root")
    with sqlite3.connect(database) as db:
        db.execute("UPDATE local_credentials SET document=json_set(document,'$.Expiration',?) WHERE id=?", [time.time() - 1, credentials["AccessKeyId"]])
    with pytest.raises(ClientError) as error:
        session.get_caller_identity()
    assert error.value.response["Error"]["Code"] == "ExpiredToken"


def test_root_and_federated_session_limits(emulator):
    _, endpoint, _ = emulator()
    sts = client("sts", endpoint, account="111222333444")
    credentials = sts.get_session_token(DurationSeconds=7200)["Credentials"]
    assert 3595 <= (credentials["Expiration"] - datetime.datetime.now(datetime.timezone.utc)).total_seconds() <= 3600
    federation = sts.get_federation_token(Name="developer", DurationSeconds=7200)
    assert federation["FederatedUser"]["Arn"] == "arn:aws:sts::111222333444:federated-user/developer"
    temporary = client("sts", endpoint, federation["Credentials"])
    assert temporary.get_caller_identity()["UserId"] == "111222333444:developer"
    with pytest.raises(ClientError):
        temporary.get_federation_token(Name="again")
    invalid = requests.post(endpoint, data={"Action": "GetSessionToken", "Version": "2011-06-15", "DurationSeconds": "899"}, timeout=5)
    assert invalid.status_code == 400
    assert "ValidationError" in invalid.text


def test_assumed_role_selects_target_account_and_presigned_tokens(emulator):
    _, endpoint, _ = emulator()
    iam = client("iam", endpoint, account="111222333444")
    policy = trust("arn:aws:iam::000000000000:root", {"StringEquals": {"sts:ExternalId": "local-external-id"}})
    role = iam.create_role(RoleName="application", Path="/local/", AssumeRolePolicyDocument=json.dumps(policy))["Role"]
    iam.put_role_policy(RoleName='application',PolicyName='resources',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[
        {'Effect':'Allow','Action':'sqs:CreateQueue','Resource':'arn:aws:sqs:us-east-1:111222333444:role-owned'},
        {'Effect':'Allow','Action':['kms:CreateKey','kms:PutKeyPolicy'],'Resource':'*'},
        {'Effect':'Allow','Action':'secretsmanager:CreateSecret','Resource':'arn:aws:secretsmanager:us-east-1:111222333444:secret:role-owned-*'},
    ]}))
    assumed = client("sts", endpoint).assume_role(RoleArn=role["Arn"], RoleSessionName="developer", ExternalId="local-external-id")
    credentials = assumed["Credentials"]
    identity = client("sts", endpoint, credentials).get_caller_identity()
    assert identity["Account"] == "111222333444"
    assert identity["Arn"] == "arn:aws:sts::111222333444:assumed-role/application/developer"
    assert identity["UserId"] == role["RoleId"] + ":developer"
    s3 = client("s3", endpoint, credentials)
    s3.create_bucket(Bucket="assumed-account-data")
    s3.put_object(Bucket="assumed-account-data", Key="data", Body=b"role-owned data")
    assert client("s3", endpoint, account="111222333444").get_object(Bucket="assumed-account-data", Key="data")["Body"].read() == b"role-owned data"
    with pytest.raises(ClientError):
        client("s3", endpoint).get_object(Bucket="assumed-account-data", Key="data")
    for signature in ("s3v4", "s3"):
        signed = client("s3", endpoint, credentials, signature=signature)
        url = signed.generate_presigned_url("get_object", Params={"Bucket": "assumed-account-data", "Key": "data"})
        response = requests.get(url, timeout=5)
        assert response.content == b"role-owned data", response.text
    assert ":111222333444:" in client("kms", endpoint, credentials).create_key()["KeyMetadata"]["Arn"]
    assert ":111222333444:" in client("secretsmanager", endpoint, credentials).create_secret(Name="role-owned", SecretString="local")["ARN"]
    assert "/111222333444/" in client("sqs", endpoint, credentials).create_queue(QueueName="role-owned")["QueueUrl"]


def test_role_chaining_source_identity_and_transitive_tags(emulator):
    _, endpoint, database = emulator()
    iam = client("iam", endpoint)
    roles = [iam.create_role(RoleName=name, AssumeRolePolicyDocument=json.dumps(trust()), MaxSessionDuration=7200, Tags=[{"Key": "owner", "Value": "infrastructure"}])["Role"] for name in ("first-role", "second-role")]
    first = client("sts", endpoint).assume_role(RoleArn=roles[0]["Arn"], RoleSessionName="first", DurationSeconds=7200, SourceIdentity="original-user", Tags=[{"Key": "Team", "Value": "development"}], TransitiveTagKeys=["Team"])
    sts = client("sts", endpoint, first["Credentials"])
    with pytest.raises(ClientError) as error:
        sts.assume_role(RoleArn=roles[1]["Arn"], RoleSessionName="too-long", DurationSeconds=7200)
    assert error.value.response["Error"]["Code"] == "ValidationError"
    for arguments in [{"Tags": [{"Key": "team", "Value": "override"}]}, {"SourceIdentity": "changed-user"}]:
        with pytest.raises(ClientError):
            sts.assume_role(RoleArn=roles[1]["Arn"], RoleSessionName="invalid", **arguments)
    chained = sts.assume_role(RoleArn=roles[1]["Arn"], RoleSessionName="second", DurationSeconds=900, Tags=[{"Key": "project", "Value": "local"}])
    assert chained["SourceIdentity"] == "original-user"
    assert client("sts", endpoint, chained["Credentials"]).get_caller_identity()["Arn"].endswith("assumed-role/second-role/second")
    with sqlite3.connect(database) as db:
        record = json.loads(db.execute("SELECT document FROM local_credentials WHERE id=?", [chained["Credentials"]["AccessKeyId"]]).fetchone()[0])
    assert record["SessionTags"] == {"Team": "development", "project": "local"}
    assert record["TransitiveTagKeys"] == ["Team"]
    assert record["PrincipalTags"]["owner"] == "infrastructure"


def test_trust_conditions_denials_and_failed_issuance_are_atomic(emulator):
    _, endpoint, database = emulator()
    iam = client("iam", endpoint)
    policy = trust("arn:aws:iam::000000000000:root", {"StringEquals": {"sts:ExternalId": "expected-id"}, "StringLike": {"sts:RoleSessionName": "dev-*"}})
    policy["Statement"].append({"Effect": "Deny", "Principal": "*", "Action": "sts:AssumeRole", "Condition": {"StringEquals": {"sts:RoleSessionName": "dev-denied"}}})
    role = iam.create_role(RoleName="restricted", AssumeRolePolicyDocument=json.dumps(policy))["Role"]["Arn"]
    sts = client("sts", endpoint)
    for arguments in [{"RoleSessionName": "dev-valid"}, {"RoleSessionName": "dev-denied", "ExternalId": "expected-id"}, {"RoleSessionName": "other", "ExternalId": "expected-id"}]:
        with pytest.raises(ClientError) as error:
            sts.assume_role(RoleArn=role, **arguments)
        assert error.value.response["Error"]["Code"] == "AccessDenied"
    with pytest.raises(ClientError):
        client("sts", endpoint, account="111222333444").assume_role(RoleArn=role, RoleSessionName="dev-valid", ExternalId="expected-id")
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT COUNT(*) FROM local_credentials").fetchone()[0] == 0
    credentials = sts.assume_role(RoleArn=role, RoleSessionName="dev-valid", ExternalId="expected-id")["Credentials"]
    assert client("sts", endpoint, credentials).get_caller_identity()["Arn"].endswith("/dev-valid")
    iam.update_assume_role_policy(RoleName="restricted", PolicyDocument=json.dumps(trust(conditions={"NumericLessThan": {"aws:MultiFactorAuthAge": "300"}})))
    with pytest.raises(ClientError) as error:
        sts.assume_role(RoleArn=role, RoleSessionName="unsupported")
    assert error.value.response["Error"]["Code"] == "NotImplemented"


def test_user_sessions_preserve_identity_and_reject_unsupported_credentials(emulator):
    _, endpoint, database = emulator()
    iam = client("iam", endpoint, account="111222333444")
    user = iam.create_user(UserName="session-user")["User"]
    key = iam.create_access_key(UserName="session-user")["AccessKey"]
    sts = client("sts", endpoint, key)
    credentials = sts.get_session_token(DurationSeconds=129600)["Credentials"]
    identity = client("sts", endpoint, credentials).get_caller_identity()
    assert identity["Arn"] == user["Arn"]
    assert identity["UserId"] == user["UserId"]
    assert 129595 <= (credentials["Expiration"] - datetime.datetime.now(datetime.timezone.utc)).total_seconds() <= 129600
    iam.put_user_policy(UserName='session-user', PolicyName='federation', PolicyDocument=json.dumps({
        'Version':'2012-10-17', 'Statement':[{'Effect':'Allow','Action':'sts:GetFederationToken',
        'Resource':'arn:aws:sts::111222333444:federated-user/local-user'}]}))
    federation = sts.get_federation_token(Name="local-user")["Credentials"]
    for temporary in (credentials, federation):
        with pytest.raises(ClientError) as error:
            client("iam", endpoint, temporary).list_users()
        assert error.value.response["Error"]["Code"] == "InvalidClientTokenId"
    with sqlite3.connect(database) as db:
        count = db.execute("SELECT COUNT(*) FROM local_credentials").fetchone()[0]
    with pytest.raises(ClientError) as error:
        sts.get_session_token(SerialNumber="arn:aws:iam::111222333444:mfa/local", TokenCode="123456")
    assert error.value.response["Error"]["Code"] == "NotImplemented"
    with pytest.raises(ClientError) as error:
        sts.get_federation_token(Name="local-user", Policy=json.dumps({"Version": "2012-10-17", "Statement": []}))
    assert error.value.response["Error"]["Code"] == "MalformedPolicyDocument"
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT COUNT(*) FROM local_credentials").fetchone()[0] == count


def test_role_deletion_prevents_new_sessions_but_preserves_existing_identity(emulator):
    process, endpoint, _ = emulator()
    iam = client("iam", endpoint)
    role = iam.create_role(RoleName="ephemeral-role", AssumeRolePolicyDocument=json.dumps(trust()))["Role"]["Arn"]
    sts = client("sts", endpoint)
    credentials = sts.assume_role(RoleArn=role, RoleSessionName="existing-session")["Credentials"]
    iam.delete_role(RoleName="ephemeral-role")
    with pytest.raises(ClientError) as error:
        sts.assume_role(RoleArn=role, RoleSessionName="new-session")
    assert error.value.response["Error"]["Code"] == "AccessDenied"
    temporary = client("sts", endpoint, credentials)
    assert temporary.get_caller_identity()["Arn"].endswith("/ephemeral-role/existing-session")
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert temporary.get_caller_identity()["Arn"].endswith("/ephemeral-role/existing-session")


def test_query_json_negotiation_preserves_identity_errors_and_xml(emulator):
    from botocore.auth import SigV4Auth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials

    _, endpoint, _ = emulator()
    temporary = client("sts", endpoint).get_session_token()["Credentials"]

    def request(accept, token):
        signed = AWSRequest(method="POST", url=endpoint,
            data="Action=GetCallerIdentity&Version=2011-06-15",
            headers={"Accept": accept, "Content-Type": "application/x-www-form-urlencoded"})
        SigV4Auth(Credentials(temporary["AccessKeyId"], temporary["SecretAccessKey"], token),
                  "sts", "us-east-1").add_auth(signed)
        return requests.post(endpoint, data=signed.body, headers=dict(signed.headers), timeout=5)

    for accept in ("application/json", "application/json; charset=utf-8", "text/xml, application/json"):
        response = request(accept, temporary["SessionToken"])
        assert response.status_code == 200, response.text
        assert response.headers["content-type"] == "application/json"
        envelope = response.json()["GetCallerIdentityResponse"]
        assert envelope["GetCallerIdentityResult"]["Account"] == "000000000000"
        assert envelope["GetCallerIdentityResult"]["Arn"].endswith(":root")
        assert envelope["ResponseMetadata"]["RequestId"] == response.headers["x-amzn-requestid"]
    invalid = request("application/json", "invalid-token")
    assert invalid.status_code == 403
    assert invalid.json()["Error"]["Code"] == "InvalidClientTokenId"
    assert invalid.json()["RequestId"] == invalid.headers["x-amzn-requestid"]
    for accept in ("*/*", "text/xml", "application/json;q=0"):
        response = request(accept, temporary["SessionToken"])
        assert response.status_code == 200
        assert response.headers["content-type"] == "text/xml"
        assert "<GetCallerIdentityResult>" in response.text
    assert client("sts", endpoint, temporary).get_caller_identity()["Account"] == "000000000000"
