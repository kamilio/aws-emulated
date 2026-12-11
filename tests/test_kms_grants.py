import concurrent.futures
import os
import sqlite3

import pytest
import requests
from botocore.exceptions import ClientError
from test_kms_mac import client


PRINCIPAL = 'arn:aws:iam::000000000000:role/application'
RETIRING = 'arn:aws:iam::000000000000:role/operator'


def start(emulator):
    return emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))


def test_named_retry_tokens_concurrency_restart_and_cascade(emulator):
    process, endpoint, database = start(emulator)
    api = client(endpoint)
    key = api.create_key()['KeyMetadata']
    request = dict(KeyId=key['Arn'], GranteePrincipal=PRINCIPAL, RetiringPrincipal=RETIRING,
        Name='named-retry', Operations=['Encrypt', 'Decrypt'],
        Constraints={'EncryptionContextSubset': {'tenant': 'local'}})
    def create(index):
        return api.create_grant(**dict(request, Operations=['Decrypt', 'Encrypt'] if index % 2 else ['Encrypt', 'Decrypt']))
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        responses = list(pool.map(create, range(16)))
    assert len({r['GrantId'] for r in responses}) == 1
    assert len({r['GrantToken'] for r in responses}) == 16
    grant = api.list_grants(KeyId=key['KeyId'])['Grants'][0]
    assert grant['KeyId'] == key['Arn'] and grant['GrantId'] == responses[0]['GrantId']
    assert grant['IssuingAccount'] == 'arn:aws:iam::000000000000:root'
    assert grant['Constraints'] == request['Constraints']
    assert grant['GranteePrincipal'] == PRINCIPAL and grant['RetiringPrincipal'] == RETIRING
    assert grant['Operations'] == ['Decrypt', 'Encrypt'] and grant['Name'] == request['Name']
    assert 'GrantToken' not in grant
    retry = api.create_grant(**dict(request, Constraints={**request['Constraints'], 'EncryptionContextEquals': {}}))
    assert retry['GrantId'] == grant['GrantId']
    assert api.list_grants(KeyId=key['KeyId'])['Grants'] == [grant]
    process.kill(); process.wait(timeout=10); start(emulator)
    assert api.list_grants(KeyId=key['Arn'])['Grants'] == [grant]
    assert api.list_retirable_grants(RetiringPrincipal=RETIRING)['Grants'] == [grant]
    # The first token remains valid after fifteen retries and a crash.
    api.retire_grant(GrantToken=responses[0]['GrantToken'])
    assert api.list_grants(KeyId=key['KeyId'])['Grants'] == []
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM kms_grant_tokens').fetchone()[0] == 0
    recreated = api.create_grant(**request)
    for response in responses:
        with pytest.raises(ClientError, match='InvalidGrantTokenException'):
            api.retire_grant(GrantToken=response['GrantToken'])
    assert len(api.list_grants(KeyId=key['Arn'])['Grants']) == 1
    # Reversing token use also works: the latest retry token can retire the grant.
    latest = api.create_grant(**request)
    api.retire_grant(GrantToken=latest['GrantToken'], KeyId=key['Arn'], GrantId=recreated['GrantId'])
    unnamed = dict(request); del unnamed['Name']
    a, b = api.create_grant(**unnamed), api.create_grant(**unnamed)
    assert a['GrantId'] != b['GrantId']
    api.schedule_key_deletion(KeyId=key['KeyId'], PendingWindowInDays=7)
    with sqlite3.connect(database) as db:
        db.execute("UPDATE kms_keys SET metadata=json_set(metadata,'$.DeletionDate',0) WHERE id=?", (key['KeyId'],))
    assert api.list_retirable_grants(RetiringPrincipal=RETIRING)['Grants'] == []
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM kms_grants').fetchone()[0] == 0
        assert db.execute('SELECT COUNT(*) FROM kms_grant_tokens').fetchone()[0] == 0


def test_grants_cannot_be_removed_via_another_key_account_or_region(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    first, second = [api.create_key()['KeyMetadata'] for _ in range(2)]
    grant = api.create_grant(KeyId=first['KeyId'], GranteePrincipal=PRINCIPAL, Operations=['Encrypt'])
    for operation in [api.revoke_grant, api.retire_grant]:
        with pytest.raises(ClientError, match='NotFoundException'):
            operation(KeyId=second['Arn'], GrantId=grant['GrantId'])
    for args in [{'KeyId': second['Arn']}, {'GrantId': 'f' * 64}]:
        with pytest.raises(ClientError, match='NotFoundException'):
            api.retire_grant(GrantToken=grant['GrantToken'], **args)
    for other in [client(endpoint, account='999999999999'), client(endpoint, region='eu-west-1')]:
        other_key = other.create_key()['KeyMetadata']['KeyId']
        assert other.list_retirable_grants(RetiringPrincipal=RETIRING)['Grants'] == []
        for identifier in [first['KeyId'], first['Arn'], other_key]:
            with pytest.raises(ClientError, match='AccessDeniedException' if other.meta.region_name=='us-east-1' and identifier.startswith('arn:') else 'NotFoundException'):
                other.revoke_grant(KeyId=identifier, GrantId=grant['GrantId'])
        with pytest.raises(ClientError, match='AccessDeniedException' if other.meta.region_name=='us-east-1' else 'InvalidGrantTokenException'):
            other.retire_grant(GrantToken=grant['GrantToken'])
    assert api.list_grants(KeyId=first['KeyId'])['Grants'][0]['GrantId'] == grant['GrantId']
    api.disable_key(KeyId=first['KeyId'])
    with pytest.raises(ClientError, match='DisabledException'):
        api.create_grant(KeyId=first['KeyId'], GranteePrincipal=PRINCIPAL, Operations=['Encrypt'])
    # Management stays available when cryptographic use is disabled or pending deletion.
    api.schedule_key_deletion(KeyId=first['KeyId'], PendingWindowInDays=7)
    with pytest.raises(ClientError, match='KMSInvalidStateException'):
        api.create_grant(KeyId=first['KeyId'], GranteePrincipal=PRINCIPAL, Operations=['Encrypt'])
    api.revoke_grant(KeyId=first['Arn'], GrantId=grant['GrantId'])
    assert api.list_grants(KeyId=first['KeyId'])['Grants'] == []
    with pytest.raises(ClientError, match='NotFoundException'):
        api.revoke_grant(KeyId=first['KeyId'], GrantId=grant['GrantId'])


def test_grant_filters_pagination_scope_and_deleting_previous_page(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    keys = [api.create_key()['KeyMetadata'] for _ in range(2)]
    expected = {}
    for key in keys:
        for index in range(7):
            response = api.create_grant(KeyId=key['KeyId'], GranteePrincipal=PRINCIPAL,
                RetiringPrincipal=RETIRING, Operations=['DescribeKey'], Name=f'page-{index}')
            expected[response['GrantId']] = key['KeyId']
    assert api.list_grants(KeyId=keys[0]['Arn'], GranteePrincipal=RETIRING)['Grants'] == []
    for grant_id, key_id in expected.items():
        grants = api.list_grants(KeyId=key_id, GrantId=grant_id, GranteePrincipal=PRINCIPAL)['Grants']
        assert [grant['GrantId'] for grant in grants] == [grant_id]
    for operation, args in [(api.list_grants, {'KeyId': keys[0]['Arn']}),
                            (api.list_retirable_grants, {'RetiringPrincipal': RETIRING})]:
        all_grants = operation(**args)['Grants']
        page = operation(**args, Limit=2)
        assert page['Truncated'] and page['Grants'] == all_grants[:2]
        marker = page['NextMarker']
        for grant in page['Grants']:
            api.revoke_grant(KeyId=grant['KeyId'], GrantId=grant['GrantId'])
        remaining = []
        while marker:
            page = operation(**args, Limit=3, Marker=marker)
            remaining += page['Grants']
            marker = page.get('NextMarker')
        assert remaining == all_grants[2:]
        assert page['Truncated'] is False and 'NextMarker' not in page
    page = api.list_grants(KeyId=keys[1]['KeyId'], Limit=1)
    marker = page['NextMarker']
    for args in [{'KeyId': keys[0]['KeyId']}, {'KeyId': keys[1]['KeyId'], 'GranteePrincipal': PRINCIPAL}]:
        with pytest.raises(ClientError, match='InvalidMarkerException'):
            api.list_grants(**args, Marker=marker)
    with pytest.raises(ClientError, match='InvalidMarkerException'):
        api.list_retirable_grants(RetiringPrincipal=RETIRING, Marker=marker)
    for invalid in ['', 'bad-token', 'e30=']:
        with pytest.raises(ClientError, match='InvalidMarkerException'):
            api.list_grants(KeyId=keys[1]['KeyId'], Marker=invalid)
    for limit in [0, 1001, -1]:
        with pytest.raises(ClientError, match='ValidationException'):
            api.list_grants(KeyId=keys[1]['KeyId'], Limit=limit)
    assert len(api.list_grants(KeyId=keys[1]['KeyId'], Limit=1000)['Grants']) > 0


def test_same_name_changed_parameters_and_key_usage_validation(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    keys = [api.create_key(KeySpec=spec, KeyUsage=usage)['KeyMetadata'] for spec, usage in [
        ('SYMMETRIC_DEFAULT', 'ENCRYPT_DECRYPT'), ('RSA_2048', 'ENCRYPT_DECRYPT'),
        ('ECC_NIST_P256', 'SIGN_VERIFY'), ('HMAC_256', 'GENERATE_VERIFY_MAC')]]
    allowed = [
        ['Encrypt', 'Decrypt', 'ReEncryptFrom', 'ReEncryptTo', 'GenerateDataKey', 'GenerateDataKeyWithoutPlaintext', 'GenerateDataKeyPair', 'GenerateDataKeyPairWithoutPlaintext'],
        ['Encrypt', 'Decrypt', 'ReEncryptFrom', 'ReEncryptTo', 'GetPublicKey'],
        ['Sign', 'Verify', 'GetPublicKey'], ['GenerateMac', 'VerifyMac']]
    for key, operations in zip(keys, allowed):
        request = dict(KeyId=key['Arn'], GranteePrincipal=PRINCIPAL, Name='same-name', Operations=operations)
        original = api.create_grant(**request)
        changed = api.create_grant(**dict(request, Operations=['DescribeKey']))
        assert changed['GrantId'] != original['GrantId']
        assert len(api.list_grants(KeyId=key['Arn'])['Grants']) == 2
        assert api.create_grant(**request)['GrantId'] == original['GrantId']
        assert api.create_grant(**request, Constraints={'EncryptionContextEquals': {}, 'EncryptionContextSubset': {}})['GrantId'] == original['GrantId']
        for invalid in set(sum(allowed, []) + ['DeleteKey', 'DeriveSharedSecret']) - set(operations):
            with pytest.raises(ClientError, match='ValidationException'):
                api.create_grant(**dict(request, Operations=[invalid]))
        if key != keys[0]:
            with pytest.raises(ClientError, match='ValidationException'):
                api.create_grant(**request, Constraints={'EncryptionContextEquals': {'a': 'b'}})
    alias = 'alias/grants'
    api.create_alias(AliasName=alias, TargetKeyId=keys[0]['KeyId'])
    alias_arn = api.list_aliases(KeyId=keys[0]['KeyId'])['Aliases'][0]['AliasArn']
    for identifier in [alias, alias_arn]:
        with pytest.raises(ClientError, match='InvalidArnException'):
            api.create_grant(KeyId=identifier, GranteePrincipal=PRINCIPAL, Operations=['DescribeKey'])
        with pytest.raises(ClientError, match='InvalidArnException'):
            api.list_grants(KeyId=identifier)


def test_raw_grant_validation_is_atomic_and_supports_service_principals(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    key = api.create_key()['KeyMetadata']['KeyId']
    request = dict(KeyId=key, GranteePrincipal=PRINCIPAL, Operations=['Encrypt'])
    for changes in [
        {'Name': ''}, {'Name': 'x' * 257}, {'Name': 'bad name'}, {'Name': 1},
        {'Operations': []}, {'Operations': ['unknown']}, {'Operations': [1]},
        {'GranteePrincipal': ''}, {'GranteePrincipal': 'invalid'}, {'GranteePrincipal': None},
        {'GranteeServicePrincipal': 'ec2.amazonaws.com'},
        {'RetiringPrincipal': RETIRING, 'RetiringServicePrincipal': 'ec2.amazonaws.com'},
        {'Constraints': []}, {'Constraints': {'Unknown': {}}},
        {'Constraints': {'EncryptionContextEquals': {'a': 1}}},
        {'Constraints': {'EncryptionContextEquals': {str(i): 'v' for i in range(9)}}},
        {'Constraints': {'EncryptionContextEquals': {'a': 'x' * 384}}},
        {'Constraints': {'SourceArn': 'invalid'}},
        {'GrantTokens': ['']}, {'GrantTokens': ['x'] * 11}, {'GrantTokens': 'token'},
    ]:
        response = requests.post(endpoint, headers={'X-Amz-Target': 'TrentService.CreateGrant'}, json=dict(request, **changes), timeout=10)
        assert response.status_code == 400, (changes, response.text)
        assert response.json()['__type'].split('#')[-1] in ['ValidationException', 'InvalidArnException']
        assert api.list_grants(KeyId=key)['Grants'] == []
    service = dict(KeyId=key, GranteeServicePrincipal='ec2.amazonaws.com',
        RetiringServicePrincipal='ec2.amazonaws.com', Operations=['DescribeKey'],
        Constraints={'SourceArn': 'arn:aws:ec2:us-east-1:000000000000:instance/i-local'})
    response = requests.post(endpoint, headers={'X-Amz-Target': 'TrentService.CreateGrant'}, json=service, timeout=10)
    assert response.status_code == 200, response.text
    grant_id = response.json()['GrantId']
    raw = requests.post(endpoint, headers={'X-Amz-Target': 'TrentService.ListGrants'}, json={'KeyId': key}, timeout=10).json()['Grants'][0]
    assert raw['GranteeServicePrincipal'] == raw['RetiringServicePrincipal'] == 'ec2.amazonaws.com'
    assert raw['Constraints'] == service['Constraints'] and 'GrantToken' not in raw
    assert api.list_grants(KeyId=key, GranteeServicePrincipal='ec2.amazonaws.com')['Grants'][0]['GrantId'] == grant_id
    assert api.list_grants(KeyId=key, GranteeServicePrincipal='s3.amazonaws.com')['Grants'] == []
    assert api.list_retirable_grants(RetiringServicePrincipal='ec2.amazonaws.com')['Grants'][0]['GrantId'] == grant_id
    assert api.list_retirable_grants(RetiringServicePrincipal='s3.amazonaws.com')['Grants'] == []
    with pytest.raises(ClientError, match='ValidationException'):
        api.list_retirable_grants(RetiringPrincipal=RETIRING, RetiringServicePrincipal='ec2.amazonaws.com')
    with pytest.raises(ClientError, match='ValidationException'):
        api.list_grants(KeyId=key, GranteePrincipal=PRINCIPAL, GranteeServicePrincipal='ec2.amazonaws.com')
    api.retire_grant(KeyId=key, GrantId=grant_id)
    for omitted in ['Constraints', 'RetiringServicePrincipal']:
        invalid = dict(service); del invalid[omitted]
        response = requests.post(endpoint, headers={'X-Amz-Target': 'TrentService.CreateGrant'}, json=invalid, timeout=10)
        assert response.status_code == 400, response.text
    assert api.list_grants(KeyId=key)['Grants'] == []
