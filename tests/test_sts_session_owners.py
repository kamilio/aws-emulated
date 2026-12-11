"""STS session restrictions must survive calls to a second STS process.

https://docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRole.html
https://docs.aws.amazon.com/STS/latest/APIReference/API_GetSessionToken.html
https://docs.aws.amazon.com/STS/latest/APIReference/API_GetFederationToken.html
"""
import datetime
import json
import os
import sqlite3

import pytest
import requests

from test_discovered_credentials import api, error, ACCOUNT
from test_discovered_logs import services
from test_sts import trust


@pytest.fixture
def owners(services, emulator, tmp_path):
    _, endpoint, _ = services('iam')
    iam = api('iam', endpoint)
    iam.create_user(UserName='issuer')
    key = iam.create_access_key(UserName='issuer')['AccessKey']
    iam.put_user_policy(UserName='issuer', PolicyName='sessions', PolicyDocument=json.dumps({
        'Version':'2012-10-17', 'Statement':[{'Effect':'Allow', 'Action':'sts:*', 'Resource':'*'}]}))
    role = iam.create_role(RoleName='first', MaxSessionDuration=7200,
        AssumeRolePolicyDocument=json.dumps(trust()))['Role']
    target = iam.create_role(RoleName='second', MaxSessionDuration=7200,
        AssumeRolePolicyDocument=json.dumps(trust()))['Role']
    process, endpoint, database = services('sts')
    sts = api('sts', endpoint)
    _, receiver, receiver_db = emulator('--service-endpoints', str(tmp_path/'endpoints.json'),
        executable=os.environ['AWS_MOCK_STS_BINARY'])
    return dict(iam=iam, sts=sts, key=key, role=role, target=target, receiver=receiver,
        database=database, receiver_db=receiver_db, process=process)


def empty(database):
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM local_credentials').fetchone()[0] == 0
        assert db.execute('SELECT count(*) FROM sts_remote_roles').fetchone()[0] == 0


def role_session(owners):
    return owners['sts'].assume_role(RoleArn=owners['role']['Arn'], RoleSessionName='original',
        SourceIdentity='original-user', Tags=[{'Key':'Team', 'Value':'development'},
            {'Key':'FirstOnly', 'Value':'not-transitive'}],
        TransitiveTagKeys=['Team'])['Credentials']


@pytest.mark.parametrize('kind', ['root-session', 'user-session', 'federation', 'role'])
@pytest.mark.parametrize('operation', ['get_session_token', 'get_federation_token'])
def test_temporary_credentials_cannot_mint_long_term_only_sessions(owners, kind, operation):
    sts = owners['sts']
    if kind == 'root-session':
        credentials = sts.get_session_token()['Credentials']
    elif kind == 'user-session':
        credentials = api('sts', sts.meta.endpoint_url, owners['key']).get_session_token()['Credentials']
    elif kind == 'federation':
        credentials = sts.get_federation_token(Name='federated')['Credentials']
    else:
        credentials = role_session(owners)
    caller = api('sts', owners['receiver'], credentials)
    assert caller.get_caller_identity()['Account'] == ACCOUNT
    args = {'Name':'forbidden'} if operation == 'get_federation_token' else {}
    error('AccessDenied', getattr(caller, operation), **args)
    empty(owners['receiver_db'])


def test_federation_cannot_assume_roles_through_another_issuer(owners):
    credentials = owners['sts'].get_federation_token(Name='federated')['Credentials']
    caller = api('sts', owners['receiver'], credentials)
    error('AccessDenied', caller.assume_role, RoleArn=owners['target']['Arn'], RoleSessionName='forbidden')
    empty(owners['receiver_db'])


@pytest.mark.parametrize('issuer', ['root', 'user'])
def test_ordinary_sessions_can_assume_roles_without_the_chaining_limit(owners, issuer):
    sts = owners['sts'] if issuer == 'root' else api('sts', owners['sts'].meta.endpoint_url, owners['key'])
    credentials = sts.get_session_token()['Credentials']
    caller = api('sts', owners['receiver'], credentials)
    result = caller.assume_role(RoleArn=owners['target']['Arn'], RoleSessionName='allowed', DurationSeconds=7200)
    lifetime = (result['Credentials']['Expiration'] - datetime.datetime.now(datetime.timezone.utc)).total_seconds()
    assert 7190 <= lifetime <= 7200


@pytest.mark.parametrize('args', [
    {'DurationSeconds':7200}, {'SourceIdentity':'changed-user'},
    {'Tags':[{'Key':'team', 'Value':'override'}]},
])
def test_role_chaining_restrictions_do_not_depend_on_the_issuer(owners, args):
    caller = api('sts', owners['receiver'], role_session(owners))
    error('ValidationError', caller.assume_role, RoleArn=owners['target']['Arn'],
        RoleSessionName='forbidden', **args)
    empty(owners['receiver_db'])


def test_resolution_exposes_session_metadata_without_credential_secrets(owners):
    credentials = role_session(owners)
    response = requests.post(owners['sts'].meta.endpoint_url, timeout=5,
        headers={'x-amz-target':'AwsEmulatedCredentials.Resolve',
            'authorization':f'AWS4-HMAC-SHA256 Credential={ACCOUNT}/19700101/us-east-1/sts/aws4_request'},
        json={'AccessKeyId':credentials['AccessKeyId'], 'SessionToken':credentials['SessionToken'], 'SigningService':'sts'})
    assert response.status_code == 200, response.text
    identity = response.json()
    assert not {'AccessKeyId', 'SecretAccessKey', 'SessionToken'} & identity.keys()
    assert identity['SessionTags'] == {'Team':'development', 'FirstOnly':'not-transitive'}
    assert identity['TransitiveTagKeys'] == ['Team']
    assert identity['SourceIdentity'] == 'original-user'


@pytest.mark.parametrize('field', ['SessionTags', 'TransitiveTagKeys'])
def test_missing_owner_metadata_cannot_silently_drop_session_restrictions(owners, field):
    credentials = role_session(owners)
    with sqlite3.connect(owners['database']) as db:
        db.execute('UPDATE local_credentials SET document=json_remove(document,?) WHERE id=?',
            ['$.'+field, credentials['AccessKeyId']])
    caller = api('sts', owners['receiver'], credentials)
    error('NotImplemented', caller.assume_role, RoleArn=owners['target']['Arn'], RoleSessionName='incomplete')
    empty(owners['receiver_db'])


def test_chaining_retains_role_trust_tags_and_source_identity(owners, emulator):
    credentials = role_session(owners)
    owners['iam'].update_assume_role_policy(RoleName='second', PolicyDocument=json.dumps(
        trust(owners['role']['Arn'], {'StringEquals':{
            'aws:PrincipalTag/Team':'development', 'sts:SourceIdentity':'original-user'},
            'Bool':{'aws:MultiFactorAuthPresent':'false'}})))
    caller = api('sts', owners['receiver'], credentials)
    for name in ['first-call', 'after-restart']:
        result = caller.assume_role(RoleArn=owners['target']['Arn'], RoleSessionName=name,
            Tags=[{'Key':'project', 'Value':'local'}], DurationSeconds=900)
        assert result['SourceIdentity'] == 'original-user'
        with sqlite3.connect(owners['receiver_db']) as db:
            assert not db.execute('SELECT id FROM local_credentials WHERE id=?', [credentials['AccessKeyId']]).fetchall()
            stored = json.loads(db.execute('SELECT document FROM local_credentials WHERE id=?',
                [result['Credentials']['AccessKeyId']]).fetchone()[0])
        assert stored['SessionTags'] == {'Team':'development', 'project':'local'}
        assert stored['TransitiveTagKeys'] == ['Team']
        assert stored['PrincipalTags'] == {'Team':'development', 'project':'local'}
        assert api('sts', owners['receiver'], result['Credentials']).get_caller_identity()['Arn'].endswith('/'+name)
        if name == 'first-call':
            emulator.stop()
            emulator(executable=os.environ['AWS_MOCK_STS_BINARY'])
    owners['process'].kill()
    owners['process'].wait(timeout=10)
    error('InternalError', caller.assume_role, RoleArn=owners['target']['Arn'], RoleSessionName='offline')
