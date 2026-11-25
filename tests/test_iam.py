import json

import boto3
import pytest
from botocore.exceptions import ClientError

TRUST = {"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Principal": {"Service": "ec2.amazonaws.com"}, "Action": "sts:AssumeRole"}]}
POLICY = {"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": "s3:GetObject", "Resource": "arn:aws:s3:::local/path+with space/*"}]}


def test_policy_versions_and_aws_managed_catalog(aws, name):
    iam = aws("iam")
    builtin = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
    policy = iam.get_policy(PolicyArn=builtin)["Policy"]
    assert policy["Path"] == "/service-role/"
    assert policy["DefaultVersionId"] == "v1"
    document = iam.get_policy_version(PolicyArn=builtin, VersionId="v1")["PolicyVersion"]["Document"]
    assert "logs:CreateLogGroup" in document["Statement"][0]["Action"]
    with pytest.raises(ClientError) as error:
        iam.get_policy(PolicyArn=builtin + "-typo")
    assert error.value.response["Error"]["Code"] == "NoSuchEntity"
    with pytest.raises(ClientError):
        iam.create_policy_version(PolicyArn=builtin, PolicyDocument=json.dumps(POLICY))
    arn = iam.create_policy(PolicyName=name, PolicyDocument=json.dumps(POLICY))["Policy"]["Arn"]
    try:
        for index in range(2, 6):
            version = iam.create_policy_version(PolicyArn=arn, PolicyDocument=json.dumps(POLICY), SetAsDefault=True)
            assert version["PolicyVersion"]["VersionId"] == f"v{index}"
        with pytest.raises(ClientError) as error:
            iam.create_policy_version(PolicyArn=arn, PolicyDocument=json.dumps(POLICY))
        assert error.value.response["Error"]["Code"] == "LimitExceeded"
        assert iam.get_policy_version(PolicyArn=arn, VersionId="v5")["PolicyVersion"]["Document"] == POLICY
        with pytest.raises(ClientError):
            iam.delete_policy_version(PolicyArn=arn, VersionId="v5")
        pages = list(iam.get_paginator("list_policy_versions").paginate(PolicyArn=arn, PaginationConfig={"PageSize": 2}))
        assert len(pages) == 3
        iam.set_default_policy_version(PolicyArn=arn, VersionId="v1")
        for index in range(2, 6):
            iam.delete_policy_version(PolicyArn=arn, VersionId=f"v{index}")
        assert iam.create_policy_version(PolicyArn=arn, PolicyDocument=json.dumps(POLICY))["PolicyVersion"]["VersionId"] == "v6"
        iam.delete_policy_version(PolicyArn=arn, VersionId="v6")
    finally:
        iam.delete_policy(PolicyArn=arn)


def test_profile_role_dependencies_and_inline_document_round_trip(aws, name):
    iam = aws("iam")
    iam.create_role(RoleName=name, Path="/application/", AssumeRolePolicyDocument=json.dumps(TRUST), Tags=[{"Key": "app", "Value": "local"}])
    iam.create_instance_profile(InstanceProfileName=name, Path="/application/")
    try:
        iam.add_role_to_instance_profile(InstanceProfileName=name, RoleName=name)
        profile = iam.get_instance_profile(InstanceProfileName=name)["InstanceProfile"]
        assert profile["Roles"][0]["RoleName"] == name
        assert profile["Roles"][0]["AssumeRolePolicyDocument"] == TRUST
        assert iam.list_instance_profiles_for_role(RoleName=name)["InstanceProfiles"][0]["InstanceProfileName"] == name
        for operation in [lambda: iam.delete_role(RoleName=name), lambda: iam.delete_instance_profile(InstanceProfileName=name)]:
            with pytest.raises(ClientError) as error:
                operation()
            assert error.value.response["Error"]["Code"] == "DeleteConflict"
        iam.put_role_policy(RoleName=name, PolicyName="inline", PolicyDocument=json.dumps(POLICY))
        assert iam.get_role_policy(RoleName=name, PolicyName="inline")["PolicyDocument"] == POLICY
        with pytest.raises(ClientError):
            iam.put_role_policy(RoleName=name, PolicyName="inline", PolicyDocument="bad JSON")
        assert iam.get_role_policy(RoleName=name, PolicyName="inline")["PolicyDocument"] == POLICY
        iam.delete_role_policy(RoleName=name, PolicyName="inline")
    finally:
        iam.remove_role_from_instance_profile(InstanceProfileName=name, RoleName=name)
        iam.delete_instance_profile(InstanceProfileName=name)
        iam.delete_role(RoleName=name)


def test_user_and_group_rename_preserve_membership(aws, name):
    iam = aws("iam")
    iam.create_user(UserName=name)
    iam.create_group(GroupName=name)
    iam.add_user_to_group(GroupName=name, UserName=name)
    renamed = name + "-new"
    iam.update_group(GroupName=name, NewGroupName=renamed, NewPath="/new/")
    iam.update_user(UserName=name, NewUserName=renamed, NewPath="/new/")
    try:
        group = iam.get_group(GroupName=renamed)
        assert group["Group"]["Path"] == "/new/"
        assert group["Users"][0]["UserName"] == renamed
        assert iam.list_groups_for_user(UserName=renamed)["Groups"][0]["GroupName"] == renamed
        with pytest.raises(ClientError):
            iam.delete_user(UserName=renamed)
    finally:
        iam.remove_user_from_group(GroupName=renamed, UserName=renamed)
        iam.delete_user(UserName=renamed)
        iam.delete_group(GroupName=renamed)


def test_iam_is_global_within_account_and_partition(aws, name):
    iam = aws("iam")
    iam.create_user(UserName=name)
    try:
        assert aws("iam", region="eu-west-1").get_user(UserName=name)["User"]["UserName"] == name
        other = boto3.client("iam", endpoint_url=iam.meta.endpoint_url, aws_access_key_id="111222333444", aws_secret_access_key="test", region_name="us-east-1")
        with pytest.raises(ClientError):
            other.get_user(UserName=name)
        with pytest.raises(ClientError):
            aws("iam", region="cn-north-1").get_user(UserName=name)
    finally:
        iam.delete_user(UserName=name)


def test_roles_policies_and_profiles_survive_crash(emulator):
    process, endpoint, _ = emulator()
    iam = boto3.client("iam", endpoint_url=endpoint, aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1")
    iam.create_role(RoleName="persistent-role", AssumeRolePolicyDocument=json.dumps(TRUST))
    iam.put_role_policy(RoleName="persistent-role", PolicyName="access", PolicyDocument=json.dumps(POLICY))
    iam.create_instance_profile(InstanceProfileName="persistent-profile")
    iam.add_role_to_instance_profile(InstanceProfileName="persistent-profile", RoleName="persistent-role")
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert iam.get_role_policy(RoleName="persistent-role", PolicyName="access")["PolicyDocument"] == POLICY
    assert iam.get_instance_profile(InstanceProfileName="persistent-profile")["InstanceProfile"]["Roles"][0]["RoleName"] == "persistent-role"


def test_conflicting_query_members_fail_without_creating_user(aws, name):
    import requests
    iam = aws("iam")
    result = requests.post(iam.meta.endpoint_url, data={"Action": "CreateUser", "Version": "2010-05-08", "UserName": name, "Tags.member.1": "conflict", "Tags.member.1.Key": "tag", "Tags.member.1.Value": "value"}, timeout=5)
    assert result.status_code == 400
    assert "ValidationError" in result.text
    with pytest.raises(ClientError) as error:
        iam.get_user(UserName=name)
    assert error.value.response["Error"]["Code"] == "NoSuchEntity"
