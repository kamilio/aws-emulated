"""Role trust and session issuance across independent IAM, STS and consumers."""
import json
import sqlite3

import pytest

from test_discovered_logs import services
from test_discovered_credentials import api, issuer, error, ACCOUNT
from test_sts import trust


def test_remote_role_cross_account_identity_and_real_queue_traffic(services):
    _, iam, iamdb, user, key = issuer(services)
    target = '444455556666'
    owner = api('iam', iam.meta.endpoint_url, account=target)
    role = owner.create_role(RoleName='application', Path='/local/', AssumeRolePolicyDocument=json.dumps(trust(user['Arn'])))['Role']
    iam.put_user_policy(UserName='developer', PolicyName='assumption', PolicyDocument=json.dumps({
        'Version':'2012-10-17', 'Statement':[{'Effect':'Allow','Action':'sts:AssumeRole','Resource':role['Arn']}]}))
    _, endpoint, stsdb = services('sts')
    sts = api('sts', endpoint, key)
    owner.put_role_policy(RoleName='application',PolicyName='queue-test',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':['sqs:CreateQueue','sqs:GetQueueAttributes','sqs:SendMessage','sqs:ReceiveMessage'],'Resource':f'arn:aws:sqs:us-east-1:{target}:role-owned'}]}))
    credentials = sts.assume_role(RoleArn=role['Arn'], RoleSessionName='developer')['Credentials']
    identity = api('sts', endpoint, credentials).get_caller_identity()
    assert identity['Account'] == target
    assert identity['Arn'] == f'arn:aws:sts::{target}:assumed-role/application/developer'
    assert identity['UserId'] == role['RoleId'] + ':developer'
    _, endpoint, _ = services('sqs')
    sqs = api('sqs', endpoint, credentials)
    url = sqs.create_queue(QueueName='role-owned')['QueueUrl']
    sqs.send_message(QueueUrl=url, MessageBody='assumed remotely')
    assert sqs.receive_message(QueueUrl=url)['Messages'][0]['Body'] == 'assumed remotely'
    assert not api('sqs', endpoint).list_queues().get('QueueUrls')
    with sqlite3.connect(stsdb) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='iam_resources'").fetchone()
    with sqlite3.connect(iamdb) as db:
        assert not db.execute('SELECT id FROM local_credentials WHERE id=?', [credentials['AccessKeyId']]).fetchone()
    error('AccessDenied', sts.assume_role, RoleArn=role['Arn'].replace('/local/', '/wrong/'), RoleSessionName='wrong-path')


def setup(services, policy=None, **kwargs):
    process, endpoint, _ = services('iam')
    iam = api('iam', endpoint)
    role = iam.create_role(RoleName='application', AssumeRolePolicyDocument=json.dumps(policy or trust()), **kwargs)['Role']
    sts_process, endpoint, db = services('sts')
    return iam, api('sts', endpoint), role, db, process, sts_process


def saved(db, key):
    with sqlite3.connect(db) as sql:
        return json.loads(sql.execute('SELECT document FROM local_credentials WHERE id=?', [key]).fetchone()[0])


@pytest.mark.parametrize('region,partition', [('cn-north-1', 'aws-cn'), ('us-gov-west-1', 'aws-us-gov')])
def test_remote_roles_preserve_partitions_and_reject_other_accounts(services, region, partition):
    _, endpoint, _ = services('iam')
    iam = api('iam', endpoint, region=region)
    role = iam.create_role(RoleName='regional', Path='/path/', AssumeRolePolicyDocument=json.dumps(trust(f'arn:{partition}:iam::{ACCOUNT}:root')))['Role']
    _, endpoint, _ = services('sts')
    sts = api('sts', endpoint, region=region)
    credentials = sts.assume_role(RoleArn=role['Arn'], RoleSessionName='regional')['Credentials']
    assert api('sts', endpoint, credentials, region=region).get_caller_identity()['Arn'] == f'arn:{partition}:sts::{ACCOUNT}:assumed-role/regional/regional'
    error('AccessDenied', api('sts', endpoint, region=region, account='444455556666').assume_role, RoleArn=role['Arn'], RoleSessionName='wrong-caller')
    error('AccessDenied', sts.assume_role, RoleArn=role['Arn'].replace(ACCOUNT, '444455556666'), RoleSessionName='wrong-target')
    error('ValidationError', api('sts', endpoint).assume_role, RoleArn=role['Arn'], RoleSessionName='wrong-partition')


def test_chaining_inherits_tags_source_identity_and_duration_limits(services):
    iam, sts, first, db, _, _ = setup(services, MaxSessionDuration=7200, Tags=[{'Key':'owner','Value':'R&D + local'}])
    second = iam.create_role(RoleName='second', MaxSessionDuration=7200, AssumeRolePolicyDocument=json.dumps(trust(first['Arn'], {'StringEquals': {'aws:PrincipalTag/Team':'development'}})))['Role']
    initial = sts.assume_role(RoleArn=first['Arn'], RoleSessionName='first', DurationSeconds=7200, SourceIdentity='original', Tags=[{'Key':'Team','Value':'development'}], TransitiveTagKeys=['Team'])
    assert saved(db, initial['Credentials']['AccessKeyId'])['PrincipalTags']['owner'] == 'R&D + local'
    chained = api('sts', sts.meta.endpoint_url, initial['Credentials'])
    for kwargs in [{'DurationSeconds':7200}, {'SourceIdentity':'changed'}, {'Tags':[{'Key':'team','Value':'override'}]}]:
        error('ValidationError', chained.assume_role, RoleArn=second['Arn'], RoleSessionName='invalid', **kwargs)
    result = chained.assume_role(RoleArn=second['Arn'], RoleSessionName='second', DurationSeconds=900, Tags=[{'Key':'project','Value':'local'}])
    assert result['SourceIdentity'] == 'original'
    record = saved(db, result['Credentials']['AccessKeyId'])
    assert record['SessionTags'] == {'Team':'development','project':'local'}
    assert record['TransitiveTagKeys'] == ['Team']
    for omitted in ['sts:TagSession', 'sts:SetSourceIdentity']:
        policy = trust(first['Arn'])
        policy['Statement'][0]['Action'].remove(omitted)
        iam.update_assume_role_policy(RoleName='second', PolicyDocument=json.dumps(policy))
        error('AccessDenied', chained.assume_role, RoleArn=second['Arn'], RoleSessionName='missing-permission')
    error('AccessDenied', chained.get_session_token)
    federation = sts.get_federation_token(Name='federated')['Credentials']
    error('AccessDenied', api('sts', sts.meta.endpoint_url, federation).assume_role, RoleArn=first['Arn'], RoleSessionName='federated')


def test_trust_updates_deletion_and_recreation_are_observed(services):
    policy = trust(f'arn:aws:iam::{ACCOUNT}:root', {'StringEquals': {'sts:ExternalId':'expected+id'}, 'StringLike': {'sts:RoleSessionName':'dev-*'}})
    policy['Statement'].append({'Effect':'Deny','Principal':'*','Action':'sts:AssumeRole','Condition':{'StringEquals':{'sts:RoleSessionName':'dev-denied'}}})
    iam, sts, role, db, _, _ = setup(services, policy, MaxSessionDuration=7200)
    for args in [{'RoleSessionName':'dev-valid'}, {'RoleSessionName':'dev-denied','ExternalId':'expected+id'}, {'RoleSessionName':'other','ExternalId':'expected+id'}]:
        error('AccessDenied', sts.assume_role, RoleArn=role['Arn'], **args)
    credentials = sts.assume_role(RoleArn=role['Arn'], RoleSessionName='dev-valid', ExternalId='expected+id', DurationSeconds=7200)['Credentials']
    iam.update_role(RoleName='application', MaxSessionDuration=3600)
    error('ValidationError', sts.assume_role, RoleArn=role['Arn'], RoleSessionName='dev-valid', ExternalId='expected+id', DurationSeconds=7200)
    iam.update_assume_role_policy(RoleName='application', PolicyDocument=json.dumps(trust(conditions={'NumericLessThan':{'aws:MultiFactorAuthAge':'300'}})))
    error('NotImplemented', sts.assume_role, RoleArn=role['Arn'], RoleSessionName='unsupported')
    iam.delete_role(RoleName='application')
    error('AccessDenied', sts.assume_role, RoleArn=role['Arn'], RoleSessionName='deleted')
    assert api('sts', sts.meta.endpoint_url, credentials).get_caller_identity()['UserId'].startswith(role['RoleId'])
    replacement = iam.create_role(RoleName='application', AssumeRolePolicyDocument=json.dumps(trust()))['Role']
    result = sts.assume_role(RoleArn=role['Arn'], RoleSessionName='replacement')
    assert replacement['RoleId'] != role['RoleId']
    assert result['AssumedRoleUser']['AssumedRoleId'] == replacement['RoleId'] + ':replacement'
    with sqlite3.connect(db) as sql:
        assert sql.execute('SELECT arn FROM sts_remote_roles').fetchall() == [(role['Arn'],)]


def test_outages_restarts_and_removed_discovery_do_not_rebind_roles(services):
    iam, sts, role, _, issuer_process, process = setup(services)
    credentials = sts.assume_role(RoleArn=role['Arn'], RoleSessionName='original')['Credentials']
    issuer_process.kill(); issuer_process.wait(timeout=10)
    error('InternalError', sts.assume_role, RoleArn=role['Arn'], RoleSessionName='offline')
    assert api('sts', sts.meta.endpoint_url, credentials).get_caller_identity()['Account'] == ACCOUNT
    process.kill(); process.wait(timeout=10)
    services('iam'); process, _, _ = services('sts', discovery=False)
    error('ServiceDisabled', sts.assume_role, RoleArn=role['Arn'], RoleSessionName='no-discovery')
    assert api('sts', sts.meta.endpoint_url, credentials).get_caller_identity()['Account'] == ACCOUNT
    process.kill(); process.wait(timeout=10); services('sts')
    assert sts.assume_role(RoleArn=role['Arn'], RoleSessionName='recovered')['AssumedRoleUser']['Arn'].endswith('/recovered')


@pytest.mark.parametrize('table', ['sts_remote_roles', 'local_credentials'])
def test_failed_issuance_rolls_back_remote_binding_and_credentials(services, table):
    _, sts, role, db, _, _ = setup(services)
    with sqlite3.connect(db) as sql:
        sql.execute(f"CREATE TRIGGER fail_issuance BEFORE INSERT ON {table} BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError', sts.assume_role, RoleArn=role['Arn'], RoleSessionName='failed')
    with sqlite3.connect(db) as sql:
        assert sql.execute('SELECT count(*) FROM local_credentials').fetchone()[0] == 0
        assert sql.execute('SELECT count(*) FROM sts_remote_roles').fetchone()[0] == 0
        sql.execute('DROP TRIGGER fail_issuance')
    assert sts.assume_role(RoleArn=role['Arn'], RoleSessionName='recovered')['Credentials']


def test_delayed_iam_snapshot_does_not_lock_sts_or_cache_trust(services, tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from test_secretsmanager_discovered_writes import delayed_kms
    iam, sts, role, _, _, _ = setup(services)
    with delayed_kms(services, tmp_path, iam.meta.endpoint_url, action='GetRole', service='iam') as (accepted, release), ThreadPoolExecutor() as pool:
        future = pool.submit(sts.assume_role, RoleArn=role['Arn'], RoleSessionName='in-flight')
        try:
            assert accepted.wait(5)
            # A real write to STS succeeds while its other request waits on IAM.
            assert sts.get_session_token(DurationSeconds=900)['Credentials']
            iam.update_assume_role_policy(RoleName='application', PolicyDocument=json.dumps(trust('arn:aws:iam::999999999999:root')))
        finally:
            release.set()
        assert future.result(timeout=5)['Credentials']
    error('AccessDenied', sts.assume_role, RoleArn=role['Arn'], RoleSessionName='after-update')


def test_local_catalog_remains_authoritative_after_removing_iam(emulator, services, tmp_path):
    import os
    legacy = os.environ.get('AWS_MOCK_CREDENTIAL_LEGACY_BINARY')
    if not legacy: pytest.skip('Set AWS_MOCK_CREDENTIAL_LEGACY_BINARY')
    _, endpoint, _ = services('iam')
    remote = api('iam', endpoint)
    for name in ['application', 'deleted']:
        remote.create_role(RoleName=name, AssumeRolePolicyDocument=json.dumps(trust()))
    process, endpoint, db = emulator('--service-endpoints', str(tmp_path/'endpoints.json'), executable=legacy)
    iam = api('iam', endpoint)
    local = iam.create_role(RoleName='application', AssumeRolePolicyDocument=json.dumps(trust()), Tags=[{'Key':'owner','Value':'local'}])['Role']
    iam.create_role(RoleName='deleted', AssumeRolePolicyDocument=json.dumps(trust()))
    iam.delete_role(RoleName='deleted')
    process.kill(); process.wait(timeout=10)
    emulator(executable=os.environ['AWS_MOCK_STS_BINARY'])
    sts = api('sts', endpoint)
    result = sts.assume_role(RoleArn=local['Arn'], RoleSessionName='local')
    assert result['AssumedRoleUser']['AssumedRoleId'] == local['RoleId'] + ':local'
    assert saved(db, result['Credentials']['AccessKeyId'])['PrincipalTags'] == {'owner':'local'}
    error('AccessDenied', sts.assume_role, RoleArn=local['Arn'].replace('application','deleted'), RoleSessionName='deleted')
    error('AccessDenied', sts.assume_role, RoleArn=local['Arn'].replace('role/', 'role/wrong/'), RoleSessionName='wrong-path')
    with sqlite3.connect(db) as sql:
        assert sql.execute('SELECT count(*) FROM sts_remote_roles').fetchone()[0] == 0


def test_remote_role_binding_survives_adding_local_iam(emulator, services, tmp_path):
    import os
    full = os.environ.get('AWS_MOCK_CREDENTIAL_FULL_BINARY')
    if not full: pytest.skip('Set AWS_MOCK_CREDENTIAL_FULL_BINARY')
    _, remote_endpoint, _ = services('iam')
    remote = api('iam', remote_endpoint)
    role = remote.create_role(RoleName='application', AssumeRolePolicyDocument=json.dumps(trust()))['Role']
    process, endpoint, _ = emulator('--service-endpoints', str(tmp_path/'endpoints.json'), executable=os.environ['AWS_MOCK_STS_BINARY'])
    sts = api('sts', endpoint)
    assert sts.assume_role(RoleArn=role['Arn'], RoleSessionName='before')['Credentials']
    process.kill(); process.wait(timeout=10)
    emulator(executable=full)
    local = api('iam', endpoint)
    shadow = local.create_role(RoleName='application', AssumeRolePolicyDocument=json.dumps(trust()))['Role']
    assert shadow['RoleId'] != role['RoleId']
    result = sts.assume_role(RoleArn=role['Arn'], RoleSessionName='after')
    assert result['AssumedRoleUser']['AssumedRoleId'] == role['RoleId'] + ':after'
    remote.delete_role(RoleName='application')
    error('AccessDenied', sts.assume_role, RoleArn=role['Arn'], RoleSessionName='remote-deleted')
    new = local.create_role(RoleName='new-local', AssumeRolePolicyDocument=json.dumps(trust()))['Role']
    assert sts.assume_role(RoleArn=new['Arn'], RoleSessionName='local')['AssumedRoleUser']['AssumedRoleId'] == new['RoleId'] + ':local'
