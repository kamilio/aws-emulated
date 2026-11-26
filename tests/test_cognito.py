import os

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError


def client(endpoint, region="us-east-1", account="123456789012"):
    return boto3.client("cognito-idp", endpoint_url=endpoint, region_name=region,
                        aws_access_key_id=account, aws_secret_access_key="local",
                        config=Config(retries={"max_attempts": 0}, parameter_validation=False))


def failure(code, operation, **kwargs):
    with pytest.raises(ClientError) as error:
        operation(**kwargs)
    assert error.value.response["Error"]["Code"] == code


def test_pool_client_configuration_scope_and_restart(emulator):
    binary = os.environ.get("AWS_MOCK_COGNITO_BINARY")
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint)
    pool = api.create_user_pool(PoolName="application", DeletionProtection="ACTIVE", Schema=[{
        "Name": "tenant", "AttributeDataType": "String", "Mutable": True,
        "StringAttributeConstraints": {"MinLength": "1", "MaxLength": "64"},
    }], UserPoolTags={"Name": "initial"})["UserPool"]
    identifier = pool["Id"]
    assert pool["Arn"] == f"arn:aws:cognito-idp:us-east-1:123456789012:userpool/{identifier}"
    assert any(a["Name"] == "custom:tenant" for a in pool["SchemaAttributes"])
    app = api.create_user_pool_client(UserPoolId=identifier, ClientName="application", GenerateSecret=True,
                                     ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
                                     ReadAttributes=["custom:tenant"], WriteAttributes=["custom:tenant"])["UserPoolClient"]
    assert "TokenValidityUnits" not in app
    app_id = app["ClientId"]
    assert len(app["ClientSecret"]) >= 32
    listed = api.list_user_pool_clients(UserPoolId=identifier, MaxResults=1)["UserPoolClients"]
    assert listed == [{"ClientId": app_id, "UserPoolId": identifier, "ClientName": "application"}]
    failure("InvalidParameterException", api.delete_user_pool, UserPoolId=identifier)
    for other in [client(endpoint, region="us-west-2"), client(endpoint, account="999999999999")]:
        failure("ResourceNotFoundException", other.describe_user_pool, UserPoolId=identifier)
        assert not other.list_user_pools(MaxResults=60)["UserPools"]
    other_pool = api.create_user_pool(PoolName="other")["UserPool"]["Id"]
    failure("ResourceNotFoundException", api.describe_user_pool_client, UserPoolId=other_pool, ClientId=app_id)
    failure("InvalidParameterException", api.update_user_pool_client, UserPoolId=identifier, ClientId=app_id,
            AccessTokenValidity=1, TokenValidityUnits={"AccessToken": "seconds"})
    assert api.describe_user_pool_client(UserPoolId=identifier, ClientId=app_id)["UserPoolClient"]["ClientSecret"] == app["ClientSecret"]
    api.tag_resource(ResourceArn=pool["Arn"], Tags={"Name": "updated", "Environment": "local"})
    api.untag_resource(ResourceArn=pool["Arn"], TagKeys=["Environment"])
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    assert api.list_tags_for_resource(ResourceArn=pool["Arn"])["Tags"] == {"Name": "updated"}
    assert api.describe_user_pool_client(UserPoolId=identifier, ClientId=app_id)["UserPoolClient"]["ClientSecret"] == app["ClientSecret"]
    assert "TokenValidityUnits" not in api.describe_user_pool_client(UserPoolId=identifier, ClientId=app_id)["UserPoolClient"]
    updated = api.update_user_pool_client(UserPoolId=identifier, ClientId=app_id,
        AccessTokenValidity=5, TokenValidityUnits={"AccessToken": "minutes"})["UserPoolClient"]
    assert updated["TokenValidityUnits"]["AccessToken"] == "minutes"
    updated = api.update_user_pool_client(UserPoolId=identifier, ClientId=app_id)["UserPoolClient"]
    assert "TokenValidityUnits" not in updated and updated["AccessTokenValidity"] == 1
    page = api.list_user_pools(MaxResults=1)
    assert len(page["UserPools"]) == 1
    next_page = api.list_user_pools(MaxResults=1, NextToken=page["NextToken"])
    assert {page["UserPools"][0]["Id"], next_page["UserPools"][0]["Id"]} == {identifier, other_pool}
    api.update_user_pool(UserPoolId=identifier, DeletionProtection="INACTIVE")
    assert api.describe_user_pool(UserPoolId=identifier)["UserPool"]["SchemaAttributes"] == pool["SchemaAttributes"]
    api.delete_user_pool(UserPoolId=identifier)
    failure("ResourceNotFoundException", api.describe_user_pool_client, UserPoolId=identifier, ClientId=app_id)
    api.delete_user_pool(UserPoolId=other_pool)


def test_pool_validation_leaves_no_partial_resources(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_COGNITO_BINARY"))
    api = client(endpoint)
    for params in [
        {"Policies": {"PasswordPolicy": {"MinimumLength": 5}}},
        {"Schema": [{"Name": "tenant", "AttributeDataType": "String", "Required": True}]},
        {"UserPoolTags": {"aws:forbidden": "local"}},
        {"AliasAttributes": ["email"], "UsernameAttributes": ["email"]},
    ]:
        failure("InvalidParameterException", api.create_user_pool, PoolName="invalid", **params)
    failure("NotImplemented", api.create_user_pool, PoolName="unsupported", MfaConfiguration="ON")
    assert not api.list_user_pools(MaxResults=60)["UserPools"]


def test_custom_schema_additions_validate_and_commit_atomically(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_COGNITO_BINARY"))
    api = client(endpoint)
    pool = api.create_user_pool(PoolName="schema")["UserPool"]["Id"]
    attribute = {"Name": "department", "AttributeDataType": "String", "Mutable": True,
                 "StringAttributeConstraints": {"MinLength": "1", "MaxLength": "64"}}
    api.add_custom_attributes(UserPoolId=pool, CustomAttributes=[attribute])
    before = api.describe_user_pool(UserPoolId=pool)["UserPool"]["SchemaAttributes"]
    assert any(a["Name"] == "custom:department" for a in before)
    failure("InvalidParameterException", api.add_custom_attributes, UserPoolId=pool,
            CustomAttributes=[dict(attribute, Name="location"), attribute])
    failure("InvalidParameterException", api.add_custom_attributes, UserPoolId=pool,
            CustomAttributes=[{"Name": "large", "AttributeDataType": "Number", "NumberAttributeConstraints": {
                "MinValue": "9007199254740993", "MaxValue": "9007199254740992"}}])
    failure("InvalidParameterException", api.add_custom_attributes, UserPoolId=pool,
            CustomAttributes=[dict(attribute, Name="bounds", StringAttributeConstraints={"MinLength": "65", "MaxLength": "64"})])
    assert api.describe_user_pool(UserPoolId=pool)["UserPool"]["SchemaAttributes"] == before
    api.delete_user_pool(UserPoolId=pool)


@pytest.mark.parametrize('minutes', [2, 16])
def test_client_session_bounds_precede_resource_lookup_and_leave_config_unchanged(emulator, minutes):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_COGNITO_BINARY"))
    api = client(endpoint)
    pool = api.create_user_pool(PoolName='sessions')['UserPool']['Id']
    app = api.create_user_pool_client(UserPoolId=pool, ClientName='app', AuthSessionValidity=10)['UserPoolClient']
    for request in [
        lambda: api.create_user_pool_client(UserPoolId='us-east-1_missing', ClientName='app', AuthSessionValidity=minutes),
        lambda: api.update_user_pool_client(UserPoolId=pool, ClientId=app['ClientId'], ClientName='changed', AuthSessionValidity=minutes),
    ]:
        with pytest.raises(ClientError) as error: request()
        assert error.value.response['Error']['Code'] == 'InvalidParameterException'
        assert "at 'authSessionValidity' failed to satisfy constraint" in error.value.response['Error']['Message']
        assert api.describe_user_pool_client(UserPoolId=pool, ClientId=app['ClientId'])['UserPoolClient'] == app
    api.delete_user_pool(UserPoolId=pool)
