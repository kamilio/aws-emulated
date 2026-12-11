"""Federation without session policies cannot inherit its issuer's IAM allows.

https://docs.aws.amazon.com/STS/latest/APIReference/API_GetFederationToken.html
Direct grants to a federated-session ARN are covered by the resource-policy suites.
"""
import json
import os

import pytest
from botocore.exceptions import ClientError

from test_discovered_credentials import api
from test_discovered_logs import services
from test_iam_authorization import grant, policy


@pytest.fixture(params=['combined', 'independent'])
def owners(request, emulator, services):
    if request.param == 'combined':
        binary = os.environ.get('AWS_MOCK_FEDERATION_BINARY')
        if not binary:
            pytest.skip('Set AWS_MOCK_FEDERATION_BINARY to cli,iam,sts,sqs,logs,aps,kms,secretsmanager')
        _, endpoint, _ = emulator(executable=binary)
        endpoints = dict.fromkeys(['iam', 'sts', 'sqs', 'logs', 'aps'], endpoint)
    else:
        endpoints = {name: services(name)[1] for name in ['iam', 'sts', 'sqs', 'logs', 'aps']}
    iam = api('iam', endpoints['iam'])
    iam.create_user(UserName='issuer')
    key = iam.create_access_key(UserName='issuer')['AccessKey']
    iam.put_user_policy(UserName='issuer', PolicyName='access', PolicyDocument=policy(grant('*')))
    return endpoints, key, request.param


def write(service, client, name):
    if service == 'sqs':
        return client.create_queue(QueueName=name)
    if service == 'logs':
        return client.create_log_group(logGroupName=name)
    return client.create_workspace(alias=name)


def names(service, client):
    if service == 'sqs':
        return [url.rsplit('/', 1)[-1] for url in client.list_queues().get('QueueUrls', [])]
    if service == 'logs':
        return [group['logGroupName'] for group in client.describe_log_groups()['logGroups']]
    return [workspace['alias'] for workspace in client.list_workspaces()['workspaces']]


@pytest.mark.parametrize('service', ['sqs', 'logs', 'aps'])
@pytest.mark.parametrize('issuer', ['user', 'root'])
def test_federation_without_policy_cannot_read_or_write(owners, service, issuer):
    endpoints, key, _ = owners
    sdk = 'amp' if service == 'aps' else service
    root = api(sdk, endpoints[service])
    sts = api('sts', endpoints['sts'], key if issuer == 'user' else None)
    write(service, root, 'existing')
    federated = sts.get_federation_token(Name='no-session-policy')['Credentials']
    caller = api(sdk, endpoints[service], federated)
    for operation in [lambda: names(service, caller), lambda: write(service, caller, 'forbidden')]:
        with pytest.raises(ClientError) as caught:
            operation()
        assert caught.value.response['Error']['Code'] in ['AccessDenied', 'AccessDeniedException'], caught.value.response
    assert names(service, root) == ['existing']
    # Ordinary user/root sessions retain their identity permissions.
    session = sts.get_session_token()['Credentials']
    ordinary = api(sdk, endpoints[service], session)
    write(service, ordinary, 'ordinary-session')
    assert set(names(service, ordinary)) == {'existing', 'ordinary-session'}


def test_direct_session_grant_is_local_to_the_resource(owners, services):
    endpoints, key, mode = owners
    if mode == 'combined':
        endpoint = endpoints['sts']
    else:
        services('kms')
        _, endpoint, _ = services('secretsmanager')
    root = api('secretsmanager', endpoint)
    secret = root.create_secret(Name='direct-session-grant', SecretString='value')['ARN']
    session = api('sts', endpoints['sts'], key).get_federation_token(Name='direct-grant')
    caller = api('secretsmanager', endpoint, session['Credentials'])
    with pytest.raises(ClientError) as caught:
        caller.get_secret_value(SecretId=secret)
    assert caught.value.response['Error']['Code'] == 'AccessDeniedException'
    root.put_resource_policy(SecretId=secret, ResourcePolicy=json.dumps({
        'Version':'2012-10-17', 'Statement':[{'Effect':'Allow',
        'Principal':{'AWS':session['FederatedUser']['Arn']},
        'Action':'secretsmanager:GetSecretValue', 'Resource':secret}]}))
    assert caller.get_secret_value(SecretId=secret)['SecretString'] == 'value'
    with pytest.raises(ClientError) as caught:
        api('sqs', endpoints['sqs'], session['Credentials']).create_queue(QueueName='forbidden')
    assert caught.value.response['Error']['Code'] in ['AccessDenied', 'AccessDeniedException']
    api('iam', endpoints['iam']).put_user_policy(UserName='issuer', PolicyName='deny',
        PolicyDocument=policy(grant('secretsmanager:GetSecretValue', secret, effect='Deny')))
    with pytest.raises(ClientError) as caught:
        caller.get_secret_value(SecretId=secret)
    assert caught.value.response['Error']['Code'] == 'AccessDeniedException'
