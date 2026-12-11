"""STS issuance combines caller policies with role trust without gating authentication.

https://docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRole.html
https://docs.aws.amazon.com/STS/latest/APIReference/API_GetSessionToken.html
https://docs.aws.amazon.com/service-authorization/latest/reference/list_awssecuritytokenservice.html
"""
import json
import os
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from test_discovered_credentials import api, error, ACCOUNT
from test_discovered_logs import services
from test_iam_authorization import grant, policy
from test_sts import trust
from test_secretsmanager_discovered_writes import delayed_kms
from test_service_discovery import publish


@pytest.fixture(params=['combined', 'independent'])
def owners(request, emulator, services):
    if request.param == 'combined':
        process, endpoint, database = emulator()
        iam = api('iam', endpoint)
    else:
        _, endpoint, _ = services('iam')
        iam = api('iam', endpoint)
        process, endpoint, database = services('sts')
    user = iam.create_user(UserName='caller', Tags=[{'Key':'Team', 'Value':'dev'}])['User']
    key = iam.create_access_key(UserName='caller')['AccessKey']
    return dict(iam=iam, sts=api('sts', endpoint, key), root=api('sts', endpoint),
        user=user, key=key, process=process, database=database, mode=request.param)


def permission(owners, *statements):
    owners['iam'].put_user_policy(UserName='caller', PolicyName='sessions', PolicyDocument=policy(*statements))


def role(owners, principal=None, account=ACCOUNT, **kwargs):
    iam = api('iam', owners['iam'].meta.endpoint_url, account=account)
    return iam.create_role(RoleName='target', AssumeRolePolicyDocument=json.dumps(
        trust(principal or owners['user']['Arn'])), **kwargs)['Role']


def assume(owners, target, **kwargs):
    return owners['sts'].assume_role(RoleArn=target['Arn'], RoleSessionName='developer', **kwargs)


def count(owners):
    with sqlite3.connect(owners['database']) as db:
        return db.execute("SELECT count(*) FROM local_credentials WHERE id LIKE 'ASIA%'").fetchone()[0]


def test_federation_requires_exact_resource_grants_and_observes_revocation(owners):
    sts = owners['sts']
    error('AccessDenied', sts.get_federation_token, Name='developer')
    assert count(owners) == 0
    arn = f'arn:aws:sts::{ACCOUNT}:federated-user/developer'
    permission(owners, grant('sts:GetFederationToken', arn))
    assert sts.get_federation_token(Name='developer')['FederatedUser']['Arn'] == arn
    error('AccessDenied', sts.get_federation_token, Name='other')
    permission(owners, grant('sts:GetFederationToken', arn), grant('sts:GetFederationToken', arn, effect='Deny'))
    error('AccessDenied', sts.get_federation_token, Name='developer')
    assert count(owners) == 1


def test_authentication_apis_ignore_permission_denies(owners):
    permission(owners, grant('sts:*', effect='Deny'))
    sts = owners['sts']
    assert sts.get_caller_identity()['Arn'] == owners['user']['Arn']
    credentials = sts.get_session_token()['Credentials']
    caller = api('sts', sts.meta.endpoint_url, credentials)
    assert caller.get_caller_identity()['Arn'] == owners['user']['Arn']
    error('AccessDenied', sts.get_federation_token, Name='denied')
    error('AccessDenied', caller.get_session_token)


def test_direct_user_trust_does_not_override_explicit_identity_denies(owners):
    target = role(owners)
    assert assume(owners, target)['Credentials']
    permission(owners, grant('sts:AssumeRole', target['Arn'], effect='Deny'))
    error('AccessDenied', assume, owners=owners, target=target)
    assert count(owners) == 1


def test_account_trust_needs_identity_permission(owners):
    target = role(owners, principal=f'arn:aws:iam::{ACCOUNT}:root')
    error('AccessDenied', assume, owners=owners, target=target)
    permission(owners, grant('sts:AssumeRole', target['Arn']))
    assert assume(owners, target)['Credentials']
    owners['iam'].delete_user_policy(UserName='caller', PolicyName='sessions')
    error('AccessDenied', assume, owners=owners, target=target)
    assert count(owners) == 1


def test_cross_account_direct_trust_still_needs_caller_grants(owners):
    target = role(owners, account='444455556666')
    error('AccessDenied', assume, owners=owners, target=target)
    permission(owners, grant('sts:AssumeRole', target['Arn']))
    result = assume(owners, target)
    assert ':444455556666:' in result['AssumedRoleUser']['Arn']
    permission(owners, grant('sts:AssumeRole', target['Arn']), grant('sts:AssumeRole', target['Arn'], effect='Deny'))
    error('AccessDenied', assume, owners=owners, target=target)
    assert count(owners) == 1


def test_boundaries_limit_account_delegation_but_not_direct_user_implicit_grants(owners):
    target = role(owners)
    boundary = owners['iam'].create_policy(PolicyName='boundary', PolicyDocument=policy(grant('sqs:*')))['Policy']['Arn']
    owners['iam'].put_user_permissions_boundary(UserName='caller', PermissionsBoundary=boundary)
    assert assume(owners, target)['Credentials']
    owners['iam'].update_assume_role_policy(RoleName='target', PolicyDocument=json.dumps(trust(f'arn:aws:iam::{ACCOUNT}:root')))
    permission(owners, grant('sts:AssumeRole', target['Arn']))
    error('AccessDenied', assume, owners=owners, target=target)
    owners['iam'].create_policy_version(PolicyArn=boundary, SetAsDefault=True, PolicyDocument=policy(grant('sts:*')))
    assert assume(owners, target)['Credentials']
    owners['iam'].update_assume_role_policy(RoleName='target', PolicyDocument=json.dumps(trust(owners['user']['Arn'])))
    owners['iam'].create_policy_version(PolicyArn=boundary, SetAsDefault=True,
        PolicyDocument=policy(grant('*'), grant('sts:AssumeRole', target['Arn'], effect='Deny')))
    error('AccessDenied', assume, owners=owners, target=target)
    assert count(owners) == 2


def test_assume_role_checks_tag_and_source_identity_permissions(owners):
    target = role(owners, principal=f'arn:aws:iam::{ACCOUNT}:root')
    permission(owners, grant('sts:AssumeRole', target['Arn']))
    args = dict(SourceIdentity='developer', Tags=[{'Key':'Team', 'Value':'dev'}], TransitiveTagKeys=['Team'])
    error('AccessDenied', assume, owners=owners, target=target, **args)
    permission(owners, grant(['sts:AssumeRole', 'sts:TagSession', 'sts:SetSourceIdentity'], target['Arn'], {
        'StringEquals':{'sts:SourceIdentity':'developer', 'aws:RequestTag/Team':'${aws:PrincipalTag/Team}'},
        'ForAllValues:StringEquals':{'sts:TransitiveTagKeys':['Team'], 'aws:TagKeys':['Team']}}))
    assert assume(owners, target, **args)['SourceIdentity'] == 'developer'
    for action in ['sts:TagSession', 'sts:SetSourceIdentity']:
        permission(owners, grant('sts:*', target['Arn']), grant(action, target['Arn'], effect='Deny'))
        error('AccessDenied', assume, owners=owners, target=target, **args)
    assert count(owners) == 1


def test_federation_tagging_needs_its_own_grant(owners):
    arn = f'arn:aws:sts::{ACCOUNT}:federated-user/developer'
    permission(owners, grant('sts:GetFederationToken', arn))
    args = dict(Name='developer', Tags=[{'Key':'Team', 'Value':'dev'}])
    error('AccessDenied', owners['sts'].get_federation_token, **args)
    permission(owners, grant(['sts:GetFederationToken','sts:TagSession'], arn,
        {'StringEquals':{'aws:RequestTag/Team':'${aws:PrincipalTag/Team}'}, 'ForAllValues:StringEquals':{'aws:TagKeys':['Team']}}))
    assert owners['sts'].get_federation_token(**args)['Credentials']
    error('AccessDenied', owners['sts'].get_federation_token, Name='developer', Tags=[{'Key':'Team','Value':'prod'}])
    assert count(owners) == 1


def test_group_managed_policies_and_federation_boundaries_are_current(owners):
    iam = owners['iam']
    arn = f'arn:aws:sts::{ACCOUNT}:federated-user/developer'
    managed = iam.create_policy(PolicyName='sessions', PolicyDocument=policy(grant('sts:GetFederationToken', arn)))['Policy']['Arn']
    iam.create_group(GroupName='issuers')
    iam.attach_group_policy(GroupName='issuers', PolicyArn=managed)
    iam.add_user_to_group(GroupName='issuers', UserName='caller')
    assert owners['sts'].get_federation_token(Name='developer')['Credentials']
    boundary = iam.create_policy(PolicyName='boundary', PolicyDocument=policy(grant('sqs:*')))['Policy']['Arn']
    iam.put_user_permissions_boundary(UserName='caller', PermissionsBoundary=boundary)
    error('AccessDenied', owners['sts'].get_federation_token, Name='developer')
    iam.create_policy_version(PolicyArn=boundary, SetAsDefault=True, PolicyDocument=policy(grant('sts:*')))
    assert owners['sts'].get_federation_token(Name='developer')['Credentials']
    iam.create_policy_version(PolicyArn=managed, SetAsDefault=True, PolicyDocument=policy(grant('sts:GetFederationToken', arn, effect='Deny')))
    error('AccessDenied', owners['sts'].get_federation_token, Name='developer')
    assert count(owners) == 2


def test_role_and_direct_session_trust_distinguish_implicit_boundary_denies(owners):
    iam = owners['iam']
    caller = iam.create_role(RoleName='actor', AssumeRolePolicyDocument=json.dumps(trust()))['Role']
    boundary = iam.create_policy(PolicyName='boundary', PolicyDocument=policy(grant('sqs:*')))['Policy']['Arn']
    iam.put_role_permissions_boundary(RoleName='actor', PermissionsBoundary=boundary)
    issued = owners['root'].assume_role(RoleArn=caller['Arn'], RoleSessionName='actor')
    session = api('sts', owners['sts'].meta.endpoint_url, issued['Credentials'])
    target = role(owners, principal=caller['Arn'])
    args = dict(RoleArn=target['Arn'], RoleSessionName='chained')
    error('AccessDenied', session.assume_role, **args)
    iam.update_assume_role_policy(RoleName='target', PolicyDocument=json.dumps(trust(issued['AssumedRoleUser']['Arn'])))
    assert session.assume_role(**args)['Credentials']
    iam.create_policy_version(PolicyArn=boundary, SetAsDefault=True,
        PolicyDocument=policy(grant('*'), grant('sts:AssumeRole', target['Arn'], effect='Deny')))
    error('AccessDenied', session.assume_role, **args)


def test_trust_and_identity_conditions_use_actual_role_tags_and_peer(owners):
    target = role(owners, Tags=[{'Key':'Team','Value':'dev'}])
    conditions = {'StringEquals':{'iam:ResourceTag/Team':'${aws:PrincipalTag/Team}',
        'sts:RoleSessionName':'developer', 'aws:PrincipalType':'User'},
        'IpAddress':{'aws:SourceIp':'127.0.0.1/32'}}
    owners['iam'].update_assume_role_policy(RoleName='target', PolicyDocument=json.dumps(trust(owners['user']['Arn'], conditions)))
    assert assume(owners, target)['Credentials']
    owners['iam'].tag_role(RoleName='target', Tags=[{'Key':'Team','Value':'prod'}])
    error('AccessDenied', assume, owners=owners, target=target)
    owners['iam'].tag_role(RoleName='target', Tags=[{'Key':'Team','Value':'dev'}])
    permission(owners, grant('sts:AssumeRole', target['Arn'], {'IpAddress':{'aws:SourceIp':'127.0.0.1/32'}}, effect='Deny'))
    owners['sts'].meta.events.register('before-send.sts.AssumeRole',
        lambda request, **_: request.headers.update({'X-Forwarded-For':'203.0.113.1','X-Real-IP':'203.0.113.1'}))
    error('AccessDenied', assume, owners=owners, target=target)


def test_root_still_requires_trust_and_honors_explicit_trust_denies(owners):
    target = role(owners)
    args = dict(RoleArn=target['Arn'], RoleSessionName='root')
    error('AccessDenied', owners['root'].assume_role, **args)
    document = trust(f'arn:aws:iam::{ACCOUNT}:root', {'StringEquals':{'aws:PrincipalType':'Account'}})
    owners['iam'].update_assume_role_policy(RoleName='target', PolicyDocument=json.dumps(document))
    assert owners['root'].assume_role(**args)['Credentials']
    document['Statement'].append({'Effect':'Deny', 'Principal':'*', 'Action':'sts:AssumeRole'})
    owners['iam'].update_assume_role_policy(RoleName='target', PolicyDocument=json.dumps(document))
    error('AccessDenied', owners['root'].assume_role, **args)


def test_federation_session_tags_override_issuer_tags_on_resource_grants(owners, services):
    if owners['mode'] == 'independent':
        services('kms')
        _, endpoint, _ = services('secretsmanager')
    else:
        endpoint = owners['sts'].meta.endpoint_url
    secret = api('secretsmanager', endpoint)
    arn = secret.create_secret(Name='tagged-session', SecretString='allowed')['ARN']
    permission(owners, grant(['sts:GetFederationToken','sts:TagSession']))
    tagged = owners['sts'].get_federation_token(Name='tagged', Tags=[{'Key':'Team','Value':'prod'}])
    secret.put_resource_policy(SecretId=arn, ResourcePolicy=policy({'Effect':'Allow',
        'Principal':{'AWS':tagged['FederatedUser']['Arn']}, 'Action':'secretsmanager:GetSecretValue',
        'Resource':arn, 'Condition':{'StringEquals':{'aws:PrincipalTag/Team':'prod'}}}))
    assert api('secretsmanager', endpoint, tagged['Credentials']).get_secret_value(SecretId=arn)['SecretString'] == 'allowed'
    untagged = owners['sts'].get_federation_token(Name='tagged')['Credentials']
    error('AccessDeniedException', api('secretsmanager', endpoint, untagged).get_secret_value, SecretId=arn)


def test_remote_policy_ownership_survives_module_changes_and_outages(services, emulator, tmp_path):
    ip, endpoint, _ = services('iam')
    iam = api('iam', endpoint)
    user = iam.create_user(UserName='caller')['User']
    key = iam.create_access_key(UserName='caller')['AccessKey']
    iam.put_user_policy(UserName='caller', PolicyName='sessions', PolicyDocument=policy(grant('sts:GetFederationToken')))
    process, endpoint, database = emulator('--service-endpoints', str(tmp_path/'endpoints.json'),
        executable=os.environ['AWS_MOCK_STS_BINARY'])
    sts = api('sts', endpoint, key)
    assert sts.get_federation_token(Name='before')['Credentials']
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='iam_resources'").fetchall()
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator()
    # Adding IAM locally must not move an existing issuer's policy authority.
    api('iam', endpoint).create_user(UserName='caller')
    iam.put_user_policy(UserName='caller', PolicyName='sessions', PolicyDocument=policy(grant('sts:GetFederationToken', effect='Deny')))
    error('AccessDenied', sts.get_federation_token, Name='after')
    process.kill(); process.wait(timeout=10)
    emulator(executable=os.environ['AWS_MOCK_STS_BINARY'])
    ip.kill(); ip.wait(timeout=10)
    error('InternalError', sts.get_federation_token, Name='offline')
    # Authentication needs the credential owner, so use a locally issued session here.
    root = api('sts', endpoint)
    assert root.get_session_token()['Credentials']
    services('iam')
    iam.delete_user_policy(UserName='caller', PolicyName='sessions')
    error('AccessDenied', sts.get_federation_token, Name='revoked')
    publish(tmp_path, {})
    error('ServiceDisabled', sts.get_federation_token, Name='undiscovered')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT source FROM sts_iam_sources WHERE identity_id=?', [user['UserId']]).fetchone() == ('iam',)


def test_policy_lookup_does_not_lock_sts_and_rechecks_session_expiration(services, tmp_path):
    _, endpoint, _ = services('iam')
    iam = api('iam', endpoint)
    first = iam.create_role(RoleName='first', AssumeRolePolicyDocument=json.dumps(trust()))['Role']
    second = iam.create_role(RoleName='second', AssumeRolePolicyDocument=json.dumps(trust(first['Arn'])))['Role']
    _, endpoint, database = services('sts')
    root = api('sts', endpoint)
    credentials = root.assume_role(RoleArn=first['Arn'], RoleSessionName='expiring')['Credentials']
    with sqlite3.connect(database) as db:
        db.execute("UPDATE local_credentials SET document=json_set(document,'$.Expiration',?) WHERE id=?",
            [time.time()+1.5, credentials['AccessKeyId']])
    with delayed_kms(services, tmp_path, iam.meta.endpoint_url, action='GetFunctionUrlPolicies', service='iam') as (accepted, release), ThreadPoolExecutor() as pool:
        pending = pool.submit(api('sts', endpoint, credentials).assume_role,
            RoleArn=second['Arn'], RoleSessionName='expired')
        assert accepted.wait(5)
        assert root.get_session_token()['Credentials']
        time.sleep(1.6)
        release.set()
        error('ExpiredToken', pending.result, timeout=10)
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT count(*) FROM local_credentials WHERE json_extract(document,'$.Arn') LIKE '%/second/%'").fetchone()[0] == 0


def test_forbidden_federation_assumption_does_not_need_an_iam_owner(services):
    _, endpoint, _ = services('sts')
    credentials = api('sts', endpoint).get_federation_token(Name='federated')['Credentials']
    caller = api('sts', endpoint, credentials)
    error('AccessDenied', caller.assume_role, RoleArn=f'arn:aws:iam::{ACCOUNT}:role/unavailable', RoleSessionName='denied')


def test_local_caller_policies_remain_authoritative_after_removing_iam(services, emulator, tmp_path):
    remote_process, endpoint, _ = services('iam')
    remote = api('iam', endpoint)
    remote.create_user(UserName='caller')
    remote.put_user_policy(UserName='caller', PolicyName='sessions', PolicyDocument=policy(grant('sts:*')))
    process, endpoint, database = emulator('--service-endpoints', str(tmp_path/'endpoints.json'))
    local = api('iam', endpoint)
    user = local.create_user(UserName='caller')['User']
    key = local.create_access_key(UserName='caller')['AccessKey']
    local.put_user_policy(UserName='caller', PolicyName='sessions', PolicyDocument=policy(grant('sts:GetFederationToken')))
    sts = api('sts', endpoint, key)
    assert sts.get_federation_token(Name='before')['Credentials']
    local.put_user_policy(UserName='caller', PolicyName='sessions', PolicyDocument=policy(grant('sts:*', effect='Deny')))
    process.kill(); process.wait(timeout=10)
    emulator(executable=os.environ['AWS_MOCK_STS_BINARY'])
    error('AccessDenied', sts.get_federation_token, Name='after')
    remote_process.kill(); remote_process.wait(timeout=10)
    error('AccessDenied', sts.get_federation_token, Name='offline')
    assert sts.get_session_token()['Credentials']
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT source FROM sts_iam_sources WHERE identity_id=?', [user['UserId']]).fetchone() == ('local',)
