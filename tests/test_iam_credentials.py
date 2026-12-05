import json
import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError


def test_issued_keys_select_account_across_services_and_survive_restart(emulator):
    process, endpoint, _ = emulator()
    root = boto3.Session(aws_access_key_id="111222333444", aws_secret_access_key="test", region_name="us-east-1")
    config = Config(retries={"max_attempts": 0})
    iam = root.client("iam", endpoint_url=endpoint, config=config)
    user = iam.create_user(UserName="developer", Path="/application/")["User"]
    key = iam.create_access_key(UserName="developer")["AccessKey"]
    session = boto3.Session(aws_access_key_id=key["AccessKeyId"], aws_secret_access_key=key["SecretAccessKey"], region_name="us-east-1")
    def client(service):
        return session.client(service, endpoint_url=endpoint, config=config)
    sts = client("sts")
    assert sts.get_caller_identity()["Arn"] == user["Arn"]
    with pytest.raises(ClientError, match="AccessDenied"):
        client("iam").get_user()
    iam.put_user_policy(UserName="developer", PolicyName="read-self", PolicyDocument=json.dumps({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:GetUser","Resource":user["Arn"]}]}))
    assert client("iam").get_user()["User"]["UserId"] == user["UserId"]
    iam.put_user_policy(UserName="developer", PolicyName="queue", PolicyDocument=json.dumps({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sqs:CreateQueue","Resource":"arn:aws:sqs:us-east-1:111222333444:account-specific"}]}))
    assert client("sqs").create_queue(QueueName="account-specific")["QueueUrl"].split("/")[-2] == "111222333444"
    assert ":111222333444:" in client("kms").create_key()["KeyMetadata"]["Arn"]
    assert ":111222333444:" in client("secretsmanager").create_secret(Name="owned", SecretString="local")["ARN"]
    s3 = client("s3")
    s3.create_bucket(Bucket="issued-key-bucket")
    s3.put_object(Bucket="issued-key-bucket", Key="data", Body=b"owned data")
    assert root.client("s3", endpoint_url=endpoint).get_object(Bucket="issued-key-bucket", Key="data")["Body"].read() == b"owned data"
    url = s3.generate_presigned_url("get_object", Params={"Bucket": "issued-key-bucket", "Key": "data"})
    assert requests.get(url, timeout=5).content == b"owned data"
    used = iam.get_access_key_last_used(AccessKeyId=key["AccessKeyId"])["AccessKeyLastUsed"]
    assert used["ServiceName"] == "s3"
    assert used["Region"] == "us-east-1"
    assert "LastUsedDate" in used
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert sts.get_caller_identity()["UserId"] == user["UserId"]
    assert s3.get_object(Bucket="issued-key-bucket", Key="data")["Body"].read() == b"owned data"
    iam.update_user(UserName="developer", NewUserName="renamed", NewPath="/new/")
    assert sts.get_caller_identity()["Arn"].endswith(":user/new/renamed")
    iam.update_access_key(UserName="renamed", AccessKeyId=key["AccessKeyId"], Status="Inactive")
    with pytest.raises(ClientError) as error:
        sts.get_caller_identity()
    assert error.value.response["Error"]["Code"] == "InvalidClientTokenId"
    assert requests.get(url, timeout=5).status_code == 403
    iam.update_access_key(UserName="renamed", AccessKeyId=key["AccessKeyId"], Status="Active")
    assert requests.get(url, timeout=5).content == b"owned data"
    iam.delete_access_key(UserName="renamed", AccessKeyId=key["AccessKeyId"])
    with pytest.raises(ClientError):
        s3.get_object(Bucket="issued-key-bucket", Key="data")
    assert iam.list_access_keys(UserName="renamed")["AccessKeyMetadata"] == []


def test_unissued_fake_credentials_keep_default_account_behavior(emulator):
    _, endpoint, _ = emulator()
    session = boto3.Session(aws_access_key_id="AKIAIOSFODNN7EXAMPLE", aws_secret_access_key="local-fake-secret", region_name="us-east-1")
    assert session.client("sts", endpoint_url=endpoint).get_caller_identity()["Account"] == "000000000000"
    s3 = session.client("s3", endpoint_url=endpoint)
    s3.create_bucket(Bucket="legacy-fake-credentials")
    s3.put_object(Bucket="legacy-fake-credentials", Key="data", Body=b"fake credential compatibility")
    default = boto3.client("s3", endpoint_url=endpoint, aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1")
    assert default.get_object(Bucket="legacy-fake-credentials", Key="data")["Body"].read() == b"fake credential compatibility"
