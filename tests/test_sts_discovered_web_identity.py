"""Signed web identity tokens with independent IAM, STS and resource services."""
import json
import sqlite3

import pytest

from test_apigatewayv2_jwt import issuer
from test_discovered_logs import services
from test_sts_web_identity import setup, assume, rejected
from test_sts import client


def test_independent_oidc_role_issues_scoped_credentials(services, issuer):
    _, iam_endpoint, iamdb = services('iam')
    iam, provider, role, _ = setup(iam_endpoint, issuer.url)
    iam.put_role_policy(RoleName=role['RoleName'],PolicyName='queue-test',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':['sqs:CreateQueue','sqs:GetQueueAttributes','sqs:SendMessage','sqs:ReceiveMessage'],'Resource':'arn:aws:sqs:us-east-1:111222333444:web-identity'}]}))
    _, endpoint, db = services('sts')
    result = assume(endpoint, role, issuer.token(), DurationSeconds=7200)
    assert result['Provider'] == issuer.url
    assert result['Audience'] == 'application'
    assert result['SubjectFromWebIdentityToken'] == 'developer'
    credentials = result['Credentials']
    identity = client('sts', endpoint, credentials).get_caller_identity()
    assert identity['Account'] == '111222333444'
    assert identity['UserId'] == role['RoleId'] + ':developer-session'
    _, endpoint, _ = services('sqs')
    sqs = client('sqs', endpoint, credentials)
    queue = sqs.create_queue(QueueName='web-identity')['QueueUrl']
    sqs.send_message(QueueUrl=queue, MessageBody='signed web identity')
    assert sqs.receive_message(QueueUrl=queue)['Messages'][0]['Body'] == 'signed web identity'
    with sqlite3.connect(db) as sql:
        assert not sql.execute("SELECT name FROM sqlite_master WHERE name IN ('iam_resources','iam_oidc_providers')").fetchall()
        record = json.loads(sql.execute('SELECT document FROM local_credentials WHERE id=?', [credentials['AccessKeyId']]).fetchone()[0])
        assert record['PrincipalTags'] == {'Owner':'development'}
    with sqlite3.connect(iamdb) as sql:
        assert not sql.execute('SELECT id FROM local_credentials WHERE id=?', [credentials['AccessKeyId']]).fetchone()


def independent(services, issuer):
    iam_process, iam_endpoint, _ = services('iam')
    iam, provider, role, policy = setup(iam_endpoint, issuer.url)
    sts_process, endpoint, db = services('sts')
    return iam, provider, role, policy, endpoint, db, iam_process, sts_process


def empty(db):
    with sqlite3.connect(db) as sql:
        assert sql.execute('SELECT count(*) FROM local_credentials').fetchone()[0] == 0
        assert sql.execute('SELECT count(*) FROM sts_remote_roles').fetchone()[0] == 0


@pytest.mark.parametrize('curve,algorithm,hash_type,size', [
    ('P-256', 'ES256', 'SHA256', 32), ('P-384', 'ES384', 'SHA384', 48), ('P-521', 'ES512', 'SHA512', 66),
])
def test_independent_ecdsa_signatures_and_key_rotation(services, issuer, curve, algorithm, hash_type, size):
    import time
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.asymmetric import ec, rsa
    from cryptography.hazmat.primitives.asymmetric.utils import decode_dss_signature
    from test_apigatewayv2_jwt import encoded, public_key
    _, _, role, _, endpoint, _, _, _ = independent(services, issuer)
    key = ec.generate_private_key({'P-256':ec.SECP256R1, 'P-384':ec.SECP384R1, 'P-521':ec.SECP521R1}[curve]())
    numbers = key.public_key().public_numbers()
    issuer.keys = [{'kty':'EC','kid':'elliptic','crv':curve,'x':encoded(numbers.x.to_bytes(size,'big')),'y':encoded(numbers.y.to_bytes(size,'big')),'alg':algorithm,'use':'sig'}]
    body = encoded({'alg':algorithm,'kid':'elliptic'}) + '.' + encoded({'iss':issuer.url,'aud':'application','sub':'developer','exp':time.time()+600})
    r, s = decode_dss_signature(key.sign(body.encode(), ec.ECDSA(getattr(hashes,hash_type)())))
    assert assume(endpoint, role, body+'.'+encoded(r.to_bytes(size,'big')+s.to_bytes(size,'big')))['Audience'] == 'application'
    rejected(endpoint, role, body+'.'+encoded(b'\x00'*(size*2)))
    replacement = rsa.generate_private_key(public_exponent=65537,key_size=2048)
    issuer.keys = [public_key(replacement,'rotated')]
    for algorithm in ['RS256','RS384','RS512']:
        assert assume(endpoint, role, issuer.token(signing_key=replacement,header={'alg':algorithm,'kid':'rotated'}))['Credentials']
    rejected(endpoint, role, issuer.token())


def test_rejected_tokens_never_persist_sessions_or_bindings(services, issuer):
    import time
    from cryptography.hazmat.primitives.asymmetric import rsa
    _, _, role, _, endpoint, db, _, _ = independent(services, issuer)
    wrong = rsa.generate_private_key(public_exponent=65537,key_size=2048)
    for token in [issuer.token(signing_key=wrong), issuer.token({'aud':'wrong'}),
                  issuer.token({'iss':issuer.url.replace('http:', 'https:')}), issuer.token({'iat':time.time()+60}),
                  issuer.token(header={'alg':'HS256'}), issuer.token(header={'kid':'unknown'}), 'dummy-token']:
        rejected(endpoint, role, token)
    rejected(endpoint, role, issuer.token({'sub':'wrong'}), code='AccessDenied')
    rejected(endpoint, role, issuer.token({'exp':time.time()-1}), code='ExpiredToken')
    rejected(endpoint, role, issuer.token(), code='MalformedPolicyDocument', Policy='{}')
    empty(db)


@pytest.mark.parametrize('mutation,code', [
    ('audience','InvalidIdentityToken'), ('provider','InvalidIdentityToken'), ('thumbprint','InvalidIdentityToken'),
    ('trust','AccessDenied'), ('role','AccessDenied'), ('duration','ValidationError'), ('outage','InternalError'),
])
def test_iam_rechecked_after_issuer_io_without_blocking_sts(services, issuer, mutation, code):
    from concurrent.futures import ThreadPoolExecutor
    import time
    from botocore.exceptions import ClientError
    iam, provider, role, policy, endpoint, db, iam_process, _ = independent(services, issuer)
    issuer.delay = 1.5
    with ThreadPoolExecutor() as pool:
        future = pool.submit(assume, endpoint, role, issuer.token(), DurationSeconds=7200)
        deadline = time.monotonic()+4
        while '/jwks' not in issuer.requests and time.monotonic()<deadline: time.sleep(.01)
        assert '/jwks' in issuer.requests
        # This writes STS while the web-identity request is waiting for the issuer.
        credentials = client('sts', endpoint).get_session_token(DurationSeconds=900)['Credentials']
        if mutation == 'audience': iam.remove_client_id_from_open_id_connect_provider(OpenIDConnectProviderArn=provider, ClientID='application')
        elif mutation == 'provider': iam.delete_open_id_connect_provider(OpenIDConnectProviderArn=provider)
        elif mutation == 'thumbprint': iam.update_open_id_connect_provider_thumbprint(OpenIDConnectProviderArn=provider, ThumbprintList=['a'*40])
        elif mutation == 'trust':
            policy['Statement'][0]['Effect'] = 'Deny'
            iam.update_assume_role_policy(RoleName=role['RoleName'], PolicyDocument=json.dumps(policy))
        elif mutation == 'role': iam.delete_role(RoleName=role['RoleName'])
        elif mutation == 'duration': iam.update_role(RoleName=role['RoleName'], MaxSessionDuration=3600)
        else: iam_process.kill(); iam_process.wait(timeout=10)
        with pytest.raises(ClientError) as caught: future.result(timeout=10)
        assert caught.value.response['Error']['Code'] == code, caught.value.response
    with sqlite3.connect(db) as sql:
        assert sql.execute('SELECT id FROM local_credentials').fetchall() == [(credentials['AccessKeyId'],)]
        assert not sql.execute('SELECT arn FROM sts_remote_roles').fetchall()


def test_expiration_is_rechecked_after_slow_verification(services, issuer):
    import time
    _, _, role, _, endpoint, db, _, _ = independent(services, issuer)
    issuer.delay = 1
    rejected(endpoint, role, issuer.token({'exp':time.time()+.5}), code='ExpiredToken')
    empty(db)


@pytest.mark.parametrize('mutation,code', [('expiry','ExpiredToken'), ('provider','InvalidIdentityToken')])
def test_managed_policy_lookup_cannot_skip_final_oidc_validation(services, issuer, tmp_path, mutation, code):
    from concurrent.futures import ThreadPoolExecutor
    import time
    from botocore.exceptions import ClientError
    from test_secretsmanager_discovered_writes import delayed_kms
    from test_iam_authorization import policy, grant
    iam, provider, role, _, endpoint, db, _, _ = independent(services, issuer)
    arn = iam.create_policy(PolicyName='scope', PolicyDocument=policy(grant('sqs:*')))['Policy']['Arn']
    expiration = time.time()+2
    token = issuer.token({'exp':expiration}) if mutation == 'expiry' else issuer.token()
    with delayed_kms(services, tmp_path, iam.meta.endpoint_url, action='GetFunctionUrlPolicies', service='iam') as (accepted, release):
        with ThreadPoolExecutor() as pool:
            future = pool.submit(assume, endpoint, role, token, PolicyArns=[{'arn':arn}])
            try:
                assert accepted.wait(5), 'Session policy lookup did not reach IAM'
                if mutation == 'expiry': time.sleep(max(0, expiration-time.time())+.1)
                else: iam.delete_open_id_connect_provider(OpenIDConnectProviderArn=provider)
            finally: release.set()
            with pytest.raises(ClientError) as caught: future.result(timeout=10)
            assert caught.value.response['Error']['Code'] == code, caught.value.response
    empty(db)


@pytest.mark.parametrize('region,partition', [('cn-north-1','aws-cn'), ('us-gov-west-1','aws-us-gov')])
def test_unsigned_requests_scope_iam_lookup_and_sessions(services, issuer, region, partition):
    from test_discovered_credentials import api, error
    _, iam_endpoint, _ = services('iam')
    iam = api('iam', iam_endpoint, account='111222333444', region=region)
    provider = iam.create_open_id_connect_provider(Url=issuer.url, ClientIDList=['application'])['OpenIDConnectProviderArn']
    policy = {'Version':'2012-10-17','Statement':[{'Effect':'Allow','Principal':{'Federated':provider},'Action':'sts:AssumeRoleWithWebIdentity'}]}
    role = iam.create_role(RoleName='partition-role', AssumeRolePolicyDocument=json.dumps(policy))['Role']
    _, endpoint, _ = services('sts')
    credentials = assume(endpoint, role, issuer.token())['Credentials']
    assert api('sts', endpoint, credentials, region=region).get_caller_identity()['Arn'] == f'arn:{partition}:sts::111222333444:assumed-role/partition-role/developer-session'
    error('InvalidClientTokenId', api('sts', endpoint, credentials).get_caller_identity)
    wrong = dict(role, Arn=role['Arn'].replace('111222333444','999999999999'))
    rejected(endpoint, wrong, issuer.token(), code='AccessDenied')


def test_source_identity_and_role_chaining_use_remote_trust(services, issuer):
    from test_sts import trust
    from test_discovered_credentials import error
    iam, provider, role, policy, endpoint, db, _, _ = independent(services, issuer)
    token = issuer.token({'https://aws.amazon.com/source_identity':'external-developer'})
    rejected(endpoint, role, token, code='AccessDenied')
    policy['Statement'][0]['Action'] = ['sts:AssumeRoleWithWebIdentity','sts:SetSourceIdentity']
    iam.update_assume_role_policy(RoleName=role['RoleName'], PolicyDocument=json.dumps(policy))
    result = assume(endpoint, role, token)
    assert result['SourceIdentity'] == 'external-developer'
    target = iam.create_role(RoleName='chain-target', MaxSessionDuration=7200, AssumeRolePolicyDocument=json.dumps(trust(role['Arn'], {'StringEquals':{'aws:PrincipalTag/Owner':'development'}})))['Role']
    sts = client('sts', endpoint, result['Credentials'])
    error('ValidationError', sts.assume_role, RoleArn=target['Arn'], RoleSessionName='too-long', DurationSeconds=7200)
    chained = sts.assume_role(RoleArn=target['Arn'], RoleSessionName='chained', DurationSeconds=900)
    assert chained['SourceIdentity'] == 'external-developer'
    assert chained['AssumedRoleUser']['AssumedRoleId'] == target['RoleId'] + ':chained'


@pytest.mark.parametrize('table', ['sts_remote_roles','local_credentials'])
def test_failed_session_writes_do_not_bind_remote_roles(services, issuer, table):
    _, _, role, _, endpoint, db, _, _ = independent(services, issuer)
    with sqlite3.connect(db) as sql:
        sql.execute(f"CREATE TRIGGER reject_session BEFORE INSERT ON {table} BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    token = issuer.token()
    rejected(endpoint, role, token, code='InternalError')
    empty(db)
    with sqlite3.connect(db) as sql: sql.execute('DROP TRIGGER reject_session')
    assert assume(endpoint, role, token)['Credentials']
    for path in [db, db.with_name(db.name+'-wal'), db.parent/'server.log']:
        if path.exists(): assert token.encode() not in path.read_bytes()


def test_outages_restarts_and_removed_discovery_preserve_authority(services, issuer):
    iam, provider, role, _, endpoint, _, iam_process, sts_process = independent(services, issuer)
    credentials = assume(endpoint, role, issuer.token())['Credentials']
    issuer.available = False
    rejected(endpoint, role, issuer.token(), code='IDPCommunicationError')
    issuer.available = True
    iam_process.kill(); iam_process.wait(timeout=10)
    rejected(endpoint, role, issuer.token(), code='InternalError')
    assert client('sts', endpoint, credentials).get_caller_identity()['Account'] == '111222333444'
    sts_process.kill(); sts_process.wait(timeout=10)
    services('iam'); sts_process, _, _ = services('sts', discovery=False)
    rejected(endpoint, role, issuer.token(), code='ServiceDisabled')
    sts_process.kill(); sts_process.wait(timeout=10); services('sts')
    assert assume(endpoint, role, issuer.token())['Credentials']
    iam.delete_open_id_connect_provider(OpenIDConnectProviderArn=provider)
    rejected(endpoint, role, issuer.token())
    assert client('sts', endpoint, credentials).get_caller_identity()['Account'] == '111222333444'


def test_private_provider_lookup_preserves_scheme_and_account_scope(services, issuer):
    import requests
    _, endpoint, _ = services('iam')
    _, provider, _, _ = setup(endpoint, issuer.url)
    def read(account):
        return requests.post(endpoint, json={'OpenIDConnectProviderArn':provider}, headers={
            'x-amz-target':'AwsEmulatedIam.GetWebIdentityProvider',
            'authorization':f'AWS4-HMAC-SHA256 Credential={account}/19700101/us-east-1/iam/aws4_request',
        }, timeout=5)
    result = read('111222333444')
    assert result.status_code == 200
    assert result.json()['Issuer'] == issuer.url
    assert result.json()['ClientIDList'] == ['application']
    foreign = read('999999999999')
    assert foreign.status_code == 400 and foreign.json()['__type'] == 'ValidationError'
    assert 'Issuer' not in foreign.json()


def test_remote_binding_survives_adding_local_role_and_provider(emulator, services, issuer, tmp_path):
    import os
    full = os.environ.get('AWS_MOCK_WEB_IDENTITY_FULL_BINARY')
    if not full: pytest.skip('Set AWS_MOCK_WEB_IDENTITY_FULL_BINARY')
    _, remote_endpoint, _ = services('iam')
    remote, provider, role, _ = setup(remote_endpoint, issuer.url)
    process, endpoint, _ = emulator('--service-endpoints', str(tmp_path/'endpoints.json'), executable=os.environ['AWS_MOCK_STS_BINARY'])
    assert assume(endpoint, role, issuer.token())['Credentials']
    process.kill(); process.wait(timeout=10); emulator(executable=full)
    _, _, shadow, _ = setup(endpoint, issuer.url)
    assert shadow['RoleId'] != role['RoleId']
    assert assume(endpoint, role, issuer.token())['AssumedRoleUser']['AssumedRoleId'] == role['RoleId'] + ':developer-session'
    remote.delete_open_id_connect_provider(OpenIDConnectProviderArn=provider)
    rejected(endpoint, role, issuer.token())


def test_legacy_catalog_remains_authoritative_after_removing_iam(emulator, services, issuer, tmp_path):
    import os
    legacy = os.environ.get('AWS_MOCK_WEB_IDENTITY_LEGACY_BINARY')
    if not legacy: pytest.skip('Set AWS_MOCK_WEB_IDENTITY_LEGACY_BINARY')
    _, remote_endpoint, _ = services('iam')
    setup(remote_endpoint, issuer.url)
    process, endpoint, db = emulator('--service-endpoints', str(tmp_path/'endpoints.json'), executable=legacy)
    iam, provider, role, _ = setup(endpoint, issuer.url)
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator(executable=os.environ['AWS_MOCK_STS_BINARY'])
    assert assume(endpoint, role, issuer.token())['AssumedRoleUser']['AssumedRoleId'] == role['RoleId'] + ':developer-session'
    with sqlite3.connect(db) as sql: assert not sql.execute('SELECT arn FROM sts_remote_roles').fetchall()
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator(executable=legacy)
    iam.delete_open_id_connect_provider(OpenIDConnectProviderArn=provider)
    process.kill(); process.wait(timeout=10); emulator(executable=os.environ['AWS_MOCK_STS_BINARY'])
    rejected(endpoint, role, issuer.token())
