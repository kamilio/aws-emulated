"""Parameter Store admission and caller KMS permissions across service owners.

AWS contracts:
https://docs.aws.amazon.com/systems-manager/latest/userguide/sysman-paramstore-access.html
https://docs.aws.amazon.com/systems-manager/latest/userguide/secure-string-parameter-kms-encryption.html
"""
import base64
import os

import pytest
from botocore.exceptions import ClientError

from test_discovered_credentials import ACCOUNT, api
from test_discovered_logs import services
from test_iam_authorization import grant, policy


@pytest.fixture(params=['combined', 'independent', 'mixed'])
def owners(request, emulator, services, tmp_path):
    if request.param == 'combined':
        binary = os.environ.get('AWS_MOCK_SSM_IAM_BINARY')
        if not binary:
            pytest.skip('Set AWS_MOCK_SSM_IAM_BINARY to cli,ssm,kms,iam,sts')
        process, endpoint, database = emulator(executable=binary)
        ie = ke = endpoint
    else:
        _, ie, _ = services('iam')
        if request.param == 'independent':
            _, ke, _ = services('kms')
            process, endpoint, database = services('ssm')
        else:
            binary = os.environ.get('AWS_MOCK_SSM_KMS_BINARY')
            if not binary:
                pytest.skip('Set AWS_MOCK_SSM_KMS_BINARY to cli,ssm,kms')
            process, endpoint, database = emulator(
                '--service-endpoints', str(tmp_path / 'endpoints.json'), executable=binary)
            ke = endpoint
    iam = api('iam', ie)
    iam.create_user(UserName='caller')
    credentials = iam.create_access_key(UserName='caller')['AccessKey']
    root = api('ssm', endpoint)
    kms = api('kms', ke)
    key = kms.create_key()['KeyMetadata']['Arn']
    root.put_parameter(Name='/app/password', Type='SecureString', KeyId=key, Value='original')
    root.put_parameter(Name='/app/plain', Type='String', Value='plain')
    return dict(iam=iam, root=root, caller=api('ssm', endpoint, credentials), kms=kms,
                direct=api('kms', ke, credentials), key=key, process=process,
                database=database, endpoint=endpoint, credentials=credentials, mode=request.param)


def arn(name):
    return f'arn:aws:ssm:us-east-1:{ACCOUNT}:parameter/{name.lstrip("/")}'


def permission(o, *statements):
    o['iam'].put_user_policy(UserName='caller', PolicyName='access', PolicyDocument=policy(*statements))


def via(o, actions):
    return grant(actions, o['key'], {'StringEquals': {
        'kms:ViaService': 'ssm.us-east-1.amazonaws.com',
        'kms:CallerAccount': ACCOUNT,
        'kms:EncryptionContext:PARAMETER_ARN': arn('/app/password'),
    }})


def denied(call, **kwargs):
    with pytest.raises(ClientError) as caught:
        call(**kwargs)
    assert caught.value.response['Error']['Code'] == 'AccessDeniedException', caught.value.response


def test_unprivileged_parameter_requests_do_not_read_or_mutate(owners):
    o = owners
    for call, fields in [
        (o['caller'].get_parameter, dict(Name='/app/plain')),
        (o['caller'].get_parameter, dict(Name='/missing')),
        (o['caller'].get_parameters, dict(Names=['/app/plain'])),
        (o['caller'].get_parameter_history, dict(Name='/app/plain')),
        (o['caller'].get_parameters_by_path, dict(Path='/app', Recursive=True)),
        (o['caller'].describe_parameters, {}),
        (o['caller'].put_parameter, dict(Name='/app/plain', Value='denied', Overwrite=True)),
        (o['caller'].delete_parameter, dict(Name='/app/plain')),
        (o['caller'].delete_parameters, dict(Names=['/app/plain'])),
        (o['caller'].label_parameter_version, dict(Name='/app/plain', Labels=['denied'])),
        (o['caller'].add_tags_to_resource, dict(ResourceType='Parameter', ResourceId='/app/plain', Tags=[{'Key':'denied','Value':'yes'}])),
        (o['caller'].list_tags_for_resource, dict(ResourceType='Parameter', ResourceId='/app/plain')),
    ]:
        denied(call, **fields)
    assert o['root'].get_parameter(Name='/app/plain')['Parameter']['Value'] == 'plain'
    assert o['root'].get_parameter_history(Name='/app/plain')['Parameters'][0]['Labels'] == []


def test_ssm_permission_does_not_bypass_kms(owners):
    o = owners
    permission(o, grant('ssm:*'))
    assert o['caller'].get_parameter(Name='/app/password')['Parameter']['Value'] != 'original'
    denied(o['caller'].get_parameter, Name='/app/password', WithDecryption=True)
    denied(o['caller'].put_parameter, Name='/app/password', Value='denied', Overwrite=True)
    assert o['root'].get_parameter(Name='/app/password', WithDecryption=True)['Parameter']['Value'] == 'original'
    permission(o, grant('ssm:*'), via(o, 'kms:Decrypt'))
    assert o['caller'].get_parameter(Name='/app/password', WithDecryption=True)['Parameter']['Value'] == 'original'
    denied(o['caller'].put_parameter, Name='/app/password', Value='denied', Overwrite=True)
    permission(o, grant('ssm:*'), via(o, 'kms:Encrypt'))
    o['caller'].put_parameter(Name='/app/password', Value='written', Overwrite=True)
    denied(o['caller'].get_parameter, Name='/app/password', WithDecryption=True)
    assert o['root'].get_parameter(Name='/app/password', WithDecryption=True)['Parameter']['Value'] == 'written'


def test_each_retrieval_action_and_requested_path_are_authorized(owners):
    o = owners
    permission(o, grant('ssm:GetParameter', arn('/app/plain')))
    for name in ['/app/plain', '/app/plain:1', arn('/app/plain'), arn('/app/plain') + ':1']:
        assert o['caller'].get_parameter(Name=name)['Parameter']['Value'] == 'plain'
    denied(o['caller'].get_parameters, Names=['/app/plain'])
    denied(o['caller'].get_parameter_history, Name='/app/plain')
    permission(o, grant('ssm:GetParametersByPath', arn('/app')),
               grant('ssm:GetParameter*', arn('/app/plain'), effect='Deny'))
    assert len(o['caller'].get_parameters_by_path(Path='/app', Recursive=True)['Parameters']) == 2
    denied(o['caller'].get_parameters_by_path, Path='/', Recursive=True)
    permission(o, grant('ssm:GetParameterHistory', arn('/app/plain')),
               grant('ssm:GetParameter', '*', effect='Deny'))
    assert o['caller'].get_parameter_history(Name='/app/plain')['Parameters'][0]['Value'] == 'plain'


def test_kms_applies_to_all_decrypted_reads(owners):
    o = owners
    permission(o, grant('ssm:*'))
    calls = [(o['caller'].get_parameters, dict(Names=['/app/plain', '/app/password'])),
             (o['caller'].get_parameters_by_path, dict(Path='/app', Recursive=True)),
             (o['caller'].get_parameter_history, dict(Name='/app/password'))]
    for call, fields in calls:
        denied(call, **fields, WithDecryption=True)
    permission(o, grant('ssm:*'), via(o, 'kms:Decrypt'))
    for call, fields in calls:
        assert 'original' in [p['Value'] for p in call(**fields, WithDecryption=True)['Parameters']]
    ciphertext = base64.b64decode(o['root'].get_parameter(Name='/app/password')['Parameter']['Value'])
    denied(o['direct'].decrypt, CiphertextBlob=ciphertext, EncryptionContext={'PARAMETER_ARN':arn('/app/password')})


def test_managed_key_requires_no_extra_allow_but_respects_deny(owners):
    o = owners
    permission(o, grant('ssm:*'))
    o['caller'].put_parameter(Name='/managed', Type='SecureString', Value='managed')
    assert o['caller'].get_parameter(Name='/managed', WithDecryption=True)['Parameter']['Value'] == 'managed'
    permission(o, grant('ssm:*'), grant('kms:Decrypt', effect='Deny'))
    denied(o['caller'].get_parameter, Name='/managed', WithDecryption=True)
    assert o['caller'].get_parameter(Name='/managed')['Parameter']['Type'] == 'SecureString'


def test_resource_request_tags_and_overwrite_conditions(owners):
    o = owners
    permission(o, grant('ssm:PutParameter', arn('/tagged'), {'StringEquals':{'aws:RequestTag/team':'dev'}}))
    denied(o['caller'].put_parameter, Name='/tagged', Type='String', Value='wrong', Tags=[{'Key':'team','Value':'prod'}])
    o['caller'].put_parameter(Name='/tagged', Type='String', Value='tagged', Tags=[{'Key':'team','Value':'dev'}])
    permission(o, grant('ssm:GetParameter', '*', {'StringEquals':{'ssm:resourceTag/team':'dev'}}))
    assert o['caller'].get_parameter(Name='/tagged')['Parameter']['Value'] == 'tagged'
    denied(o['caller'].get_parameter, Name='/app/plain')
    o['root'].remove_tags_from_resource(ResourceType='Parameter', ResourceId='/tagged', TagKeys=['team'])
    denied(o['caller'].get_parameter, Name='/tagged')
    permission(o, grant('ssm:PutParameter', '*', {'Bool':{'ssm:Overwrite':'false'}}))
    o['caller'].put_parameter(Name='/new', Type='String', Value='new')
    denied(o['caller'].put_parameter, Name='/new', Value='changed', Overwrite=True)
    permission(o, grant('ssm:PutParameter', '*', {'StringEquals': {'ssm:Policies':'false'}}))
    o['caller'].put_parameter(Name='/no-policies', Type='String', Value='value', Policies='[]')
    denied(o['caller'].put_parameter, Name='/with-policies', Type='String', Value='value',
           Policies='[{"Type":"NoChangeNotification","Version":"1.0","Attributes":{"After":"1","Unit":"Days"}}]')


def test_policy_revocation_and_access_key_revocation(owners):
    o = owners
    permission(o, grant('ssm:GetParameter', arn('/app/plain')))
    assert o['caller'].get_parameter(Name='/app/plain')['Parameter']['Value'] == 'plain'
    o['iam'].delete_user_policy(UserName='caller', PolicyName='access')
    denied(o['caller'].get_parameter, Name='/app/plain')
    permission(o, grant('ssm:*'))
    o['iam'].update_access_key(UserName='caller', AccessKeyId=o['credentials']['AccessKeyId'], Status='Inactive')
    with pytest.raises(ClientError) as caught:
        o['caller'].get_parameter(Name='/app/plain')
    assert caught.value.response['Error']['Code'] == 'InvalidClientTokenId'


def test_grant_constraints_and_revocation(owners):
    o = owners
    permission(o, grant('ssm:*'))
    identity = o['iam'].get_user(UserName='caller')['User']['Arn']
    g = o['kms'].create_grant(KeyId=o['key'], GranteePrincipal=identity, Operations=['Decrypt'],
                              Constraints={'EncryptionContextEquals': {'PARAMETER_ARN': arn('/app/password')}})
    assert o['caller'].get_parameter(Name='/app/password', WithDecryption=True)['Parameter']['Value'] == 'original'
    o['root'].put_parameter(Name='/other', Type='SecureString', KeyId=o['key'], Value='other')
    denied(o['caller'].get_parameter, Name='/other', WithDecryption=True)
    o['kms'].revoke_grant(KeyId=o['key'], GrantId=g['GrantId'])
    denied(o['caller'].get_parameter, Name='/app/password', WithDecryption=True)


def test_boundary_and_recursive_condition(owners):
    o = owners
    permission(o, grant('ssm:*'), via(o, 'kms:Decrypt'))
    boundary = o['iam'].create_policy(PolicyName='boundary', PolicyDocument=policy(
        grant(['ssm:GetParameter', 'kms:Decrypt']),
        grant('ssm:GetParametersByPath', '*', {'Bool': {'ssm:Recursive': 'false'}})))['Policy']['Arn']
    o['iam'].put_user_permissions_boundary(UserName='caller', PermissionsBoundary=boundary)
    assert o['caller'].get_parameter(Name='/app/password', WithDecryption=True)['Parameter']['Value'] == 'original'
    assert len(o['caller'].get_parameters_by_path(Path='/app')['Parameters']) == 2
    denied(o['caller'].get_parameters_by_path, Path='/app', Recursive=True)
    denied(o['caller'].delete_parameter, Name='/app/plain')


def test_role_sessions_preserve_tokens_and_role_permissions(owners, services):
    o = owners
    trust = dict(Effect='Allow', Principal={'AWS':f'arn:aws:iam::{ACCOUNT}:root'}, Action='sts:AssumeRole')
    role = o['iam'].create_role(RoleName='reader', AssumeRolePolicyDocument=policy(trust))['Role']['Arn']
    o['iam'].put_role_policy(RoleName='reader', PolicyName='access',
                            PolicyDocument=policy(grant('ssm:GetParameter'), via(o, 'kms:Decrypt')))
    if o['mode'] == 'combined':
        endpoint = o['endpoint']
    else:
        _, endpoint, _ = services('sts')
    credentials = api('sts', endpoint).assume_role(RoleArn=role, RoleSessionName='limited')['Credentials']
    caller = api('ssm', o['endpoint'], credentials)
    assert caller.get_parameter(Name='/app/password', WithDecryption=True)['Parameter']['Value'] == 'original'
    denied(caller.get_parameters, Names=['/app/plain'])
    denied(caller.put_parameter, Name='/app/plain', Value='no', Overwrite=True)
    with pytest.raises(ClientError) as caught:
        api('ssm', o['endpoint'], dict(credentials, SessionToken='wrong')).get_parameter(Name='/app/plain')
    assert caught.value.response['Error']['Code'] == 'InvalidClientTokenId'


def test_public_parameters_require_their_own_resource_permission(owners):
    o = owners
    name = '/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64'
    resource = 'arn:aws:ssm:us-east-1::parameter' + name
    denied(o['caller'].get_parameter, Name=name)
    permission(o, grant('ssm:GetParameter', resource))
    for requested in [name, resource, resource + ':1']:
        assert o['caller'].get_parameter(Name=requested)['Parameter']['Value'].startswith('ami-')


def test_mixed_secret_references_keep_distinct_permissions(owners, services, tmp_path):
    from test_service_discovery import publish
    o = owners
    if o['mode'] == 'combined':
        endpoint = o['endpoint']
    else:
        services.endpoints['kms'] = o['kms'].meta.endpoint_url
        _, endpoint, _ = services('secretsmanager')
        publish(tmp_path, services.endpoints)
    secret = api('secretsmanager', endpoint).create_secret(Name='reference', SecretString='secret')['ARN']
    name = '/aws/reference/secretsmanager/reference'
    permission(o, grant('secretsmanager:GetSecretValue', secret))
    assert o['caller'].get_parameters(Names=[name], WithDecryption=True)['Parameters'][0]['Value'] == 'secret'
    denied(o['caller'].get_parameters, Names=[name, '/app/plain'], WithDecryption=True)
    permission(o, grant('secretsmanager:GetSecretValue', secret), grant('ssm:GetParameters', arn('/app/plain')))
    result = o['caller'].get_parameters(Names=[name, '/app/plain'], WithDecryption=True)
    assert {p['Value'] for p in result['Parameters']} == {'plain', 'secret'}
    denied(o['caller'].get_parameter, Name='/app/plain')


@pytest.mark.parametrize('action', ['Encrypt', 'Decrypt'])
@pytest.mark.parametrize('change', ['tags', 'policy'])
def test_remote_dependency_rechecks_ssm_admission(services, tmp_path, action, change):
    from concurrent.futures import ThreadPoolExecutor
    from test_secretsmanager_discovered_writes import delayed_kms
    _, ie, _ = services('iam')
    _, ke, _ = services('kms')
    _, endpoint, _ = services('ssm')
    iam = api('iam', ie)
    iam.create_user(UserName='caller')
    credentials = iam.create_access_key(UserName='caller')['AccessKey']
    root, caller = api('ssm', endpoint), api('ssm', endpoint, credentials)
    root.put_parameter(Name='/raced', Type='SecureString', Value='original', Tags=[{'Key':'team','Value':'dev'}])
    iam.put_user_policy(UserName='caller', PolicyName='access', PolicyDocument=policy(
        grant('ssm:*', '*', {'StringEquals': {'aws:ResourceTag/team':'dev'}})))
    with delayed_kms(services, tmp_path, ke, action=action) as (accepted, release), ThreadPoolExecutor() as pool:
        if action == 'Encrypt':
            pending = pool.submit(denied, caller.put_parameter, Name='/raced', Value='forbidden', Overwrite=True)
        else:
            pending = pool.submit(denied, caller.get_parameter, Name='/raced', WithDecryption=True)
        assert accepted.wait(5)
        if change == 'tags':
            root.remove_tags_from_resource(ResourceType='Parameter', ResourceId='/raced', TagKeys=['team'])
        else:
            iam.delete_user_policy(UserName='caller', PolicyName='access')
        release.set()
        pending.result(timeout=10)
    result = root.get_parameter(Name='/raced', WithDecryption=True)['Parameter']
    assert (result['Value'], result['Version']) == ('original', 1)


def test_independent_iam_outage_never_falls_back_to_bootstrap(services):
    process, ie, _ = services('iam')
    _, endpoint, _ = services('ssm')
    iam = api('iam', ie)
    iam.create_user(UserName='caller')
    credentials = iam.create_access_key(UserName='caller')['AccessKey']
    iam.put_user_policy(UserName='caller', PolicyName='access', PolicyDocument=policy(grant('ssm:*')))
    root, caller = api('ssm', endpoint), api('ssm', endpoint, credentials)
    root.put_parameter(Name='/outage', Type='String', Value='value')
    assert caller.get_parameter(Name='/outage')['Parameter']['Value'] == 'value'
    process.terminate()
    process.wait(timeout=20)
    with pytest.raises(ClientError) as caught:
        caller.get_parameter(Name='/outage')
    assert caught.value.response['Error']['Code'] in ['AccessDeniedException', 'InvalidClientTokenId', 'InternalError']
    assert root.get_parameter(Name='/outage')['Parameter']['Value'] == 'value'
    services('iam')
    assert caller.get_parameter(Name='/outage')['Parameter']['Value'] == 'value'
