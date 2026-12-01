import json
import os

import pytest

from test_rds import error
from test_sns import client

ROOT = 'arn:aws:iam::000000000000:root'


def document(principal=ROOT, effect='Allow', **fields):
    return json.dumps({'Version': '2012-10-17', 'Statement': {
        'Effect': effect, 'Principal': {'AWS': principal},
        'Action': 'secretsmanager:GetSecretValue', 'Resource': '*', **fields}})


def start(emulator):
    return emulator(executable=os.environ.get('AWS_MOCK_SECRETS_BINARY'))


@pytest.mark.parametrize('principal', ['*', {'AWS': '*'}, [ROOT, '*'], {'AWS': [ROOT, '*']}, {'Service': ['lambda.amazonaws.com', '*']}])
def test_validation_reports_wildcard_allow_principals(emulator, principal):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'secretsmanager')
    policy = json.loads(document())
    policy['Statement']['Principal'] = principal
    result = api.validate_resource_policy(ResourcePolicy=json.dumps(policy))
    assert result['PolicyValidationPassed'] is False
    assert [finding['CheckName'] for finding in result['ValidationErrors']] == ['REFLEXIVE_PRINCIPAL_CHECK']
    assert result['ValidationErrors'][0]['ErrorMessage']
    assert api.list_secrets()['SecretList'] == []


def test_validation_supports_scoped_and_deny_statements_and_detects_not_principal_grants(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'secretsmanager')
    for policy in [document(), document([ROOT, 'arn:aws:iam::111111111111:root']), document('*', effect='Deny')]:
        result = api.validate_resource_policy(ResourcePolicy=policy)
        assert result['PolicyValidationPassed'] is True
        assert result['ValidationErrors'] == []
    policy = json.loads(document())
    statement = policy['Statement']
    statement['NotPrincipal'] = statement.pop('Principal')
    assert not api.validate_resource_policy(ResourcePolicy=json.dumps(policy))['PolicyValidationPassed']
    statement['NotPrincipal'] = '*'
    assert api.validate_resource_policy(ResourcePolicy=json.dumps(policy))['PolicyValidationPassed']
    policy['Statement'] = [json.loads(document())['Statement'], json.loads(document('*'))['Statement']]
    assert not api.validate_resource_policy(ResourcePolicy=json.dumps(policy))['PolicyValidationPassed']


def test_policy_blocking_preserves_previous_policy_and_replicas_across_restart(emulator):
    process, endpoint, _ = start(emulator)
    api = client(endpoint, 'secretsmanager')
    replica = client(endpoint, 'secretsmanager', region='eu-west-1')
    secret = api.create_secret(Name='guarded-policy', SecretString='private', AddReplicaRegions=[{'Region': 'eu-west-1'}])
    arn = secret['ARN']
    policy = document()
    result = api.put_resource_policy(SecretId=arn, ResourcePolicy=policy, BlockPublicPolicy=True)
    assert result['ARN'] == arn and result['Name'] == 'guarded-policy'
    assert api.validate_resource_policy(SecretId=arn[:-7], ResourcePolicy=policy)['PolicyValidationPassed']
    error('PublicPolicyException', api.put_resource_policy, SecretId=arn, ResourcePolicy=document('*'), BlockPublicPolicy=True)
    error('MalformedPolicyDocumentException', api.put_resource_policy, SecretId=arn, ResourcePolicy='invalid JSON', BlockPublicPolicy=True)
    for target in [api, replica]:
        assert target.get_resource_policy(SecretId='guarded-policy')['ResourcePolicy'] == policy
    process.kill(); process.wait(timeout=10); start(emulator)
    assert api.get_resource_policy(SecretId=arn)['ResourcePolicy'] == policy
    # The flag controls the individual request; its default remains false.
    api.put_resource_policy(SecretId=arn, ResourcePolicy=document('*'))
    assert not api.validate_resource_policy(SecretId=arn, ResourcePolicy=api.get_resource_policy(SecretId=arn)['ResourcePolicy'])['PolicyValidationPassed']
    api.put_resource_policy(SecretId=arn, ResourcePolicy=policy, BlockPublicPolicy=True)
    api.delete_resource_policy(SecretId=arn)
    assert 'ResourcePolicy' not in api.get_resource_policy(SecretId=arn)
    assert 'ResourcePolicy' not in replica.get_resource_policy(SecretId='guarded-policy')


@pytest.mark.parametrize('policy', ['not JSON', 'null', '[]', '{}', '{"Statement":42}', '{"Statement":[true]}'])
def test_validation_rejects_malformed_policy_documents(emulator, policy):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'secretsmanager')
    error('MalformedPolicyDocumentException', api.validate_resource_policy, ResourcePolicy=policy)


def test_validation_checks_optional_secret_scope_and_document_length(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'secretsmanager')
    arn = api.create_secret(Name='policy-scope')['ARN']
    error('ResourceNotFoundException', api.validate_resource_policy, SecretId='missing', ResourcePolicy=document())
    other = client(endpoint, 'secretsmanager', account='111111111111')
    error('ResourceNotFoundException', other.validate_resource_policy, SecretId=arn, ResourcePolicy=document())
    for policy in [' ', document() + ' ' * 20480]:
        error('InvalidParameterException', api.validate_resource_policy, ResourcePolicy=policy)
    assert api.validate_resource_policy(SecretId=arn, ResourcePolicy=document())['PolicyValidationPassed']
    assert 'ResourcePolicy' not in api.get_resource_policy(SecretId=arn)
