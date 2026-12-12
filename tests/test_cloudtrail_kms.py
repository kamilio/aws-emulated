"""KMS audit records follow the public AWS CloudTrail examples, including account copies."""
import base64
import json
import sqlite3

import pytest
from botocore.exceptions import ClientError

from test_cloudtrail_metadata import find, history
from test_discovered_logs import services, until
from test_discovered_credentials import api, ACCOUNT
from test_kms_authorization import resource
from test_iam_authorization import policy

OWNER = '444455556666'


@pytest.fixture(params=[False, True], ids=['combined', 'independent'])
def audit_stack(request, emulator, services):
    if request.param:
        cp, ce, ctdb = services('cloudtrail')
        kp, ke, database = services('kms')
    else:
        kp, ke, database = emulator()
        cp, ce, ctdb = kp, ke, database
    owner = api('kms', ke, account=OWNER)
    key = owner.create_key()['KeyMetadata']['Arn']
    owner.put_key_policy(KeyId=key, PolicyName='default', Policy=policy(
        resource(f'arn:aws:iam::{OWNER}:root'), resource(f'arn:aws:iam::{ACCOUNT}:root')))
    return dict(owner=owner, caller=api('kms', ke), key=key, audit=api('cloudtrail', ce),
                owner_audit=api('cloudtrail', ce, account=OWNER), kp=kp, cp=cp,
                database=database, ctdb=ctdb, independent=request.param)


def copies(s, response, action, keys):
    request_id = response['ResponseMetadata']['RequestId']
    caller = until(lambda: find(s['audit'], request_id))
    owner = until(lambda: find(s['owner_audit'], request_id))
    assert caller['sharedEventID'] == owner['sharedEventID']
    assert caller['eventID'] != owner['eventID']
    for account, event in [(ACCOUNT, caller), (OWNER, owner)]:
        assert event['recipientAccountId'] == account
        assert event['userIdentity']['accountId'] == ACCOUNT
        assert event['eventSource'] == 'kms.amazonaws.com' and event['eventName'] == action
        assert event['eventCategory'] == 'Management' and event['managementEvent']
        assert {r['ARN'] for r in event['resources']} == set(keys)
        assert all(r['type'] == 'AWS::KMS::Key' and r['accountId'] == r['ARN'].split(':')[4] for r in event['resources'])
        assert event['sourceIPAddress'] == '127.0.0.1' and 'Boto3' in event['userAgent']
    for audit in [s['audit'], s['owner_audit']]:
        assert sum(e['requestID'] == request_id for e in history(audit)) == 1
    return caller, owner


def test_foreign_crypto_copies_and_ciphertext_inference(audit_stack):
    s = audit_stack
    s['owner'].create_alias(AliasName='alias/shared', TargetKeyId=s['key'])
    alias = f'arn:aws:kms:us-east-1:{OWNER}:alias/shared'
    context = {'Department': 'Engineering', 'Plaintext': 'a context key is not a protocol field'}
    encrypted = s['caller'].encrypt(KeyId=alias, Plaintext=b'never audit this plaintext', EncryptionContext=context)
    for event in copies(s, encrypted, 'Encrypt', [s['key']]):
        assert event['readOnly'] and event['responseElements'] is None
        assert event['requestParameters']['keyId'] == alias
        assert event['requestParameters']['encryptionContext'] == context
        assert 'plaintext' not in event['requestParameters']
        assert base64.b64encode(b'never audit this plaintext').decode() not in json.dumps(event)
    decrypted = s['caller'].decrypt(CiphertextBlob=encrypted['CiphertextBlob'], EncryptionContext=context)
    assert decrypted['Plaintext'] == b'never audit this plaintext'
    for event in copies(s, decrypted, 'Decrypt', [s['key']]):
        assert event['readOnly'] and event['responseElements'] is None
        assert 'ciphertextBlob' not in event['requestParameters']


def test_access_denied_only_reaches_caller_and_regions_stay_isolated(audit_stack):
    s = audit_stack
    s['owner'].put_key_policy(KeyId=s['key'], PolicyName='default', Policy=policy(resource(f'arn:aws:iam::{OWNER}:root')))
    with pytest.raises(ClientError) as caught:
        s['caller'].encrypt(KeyId=s['key'], Plaintext=b'secret rejected payload')
    assert caught.value.response['Error']['Code'] == 'AccessDeniedException'
    rid = caught.value.response['ResponseMetadata']['RequestId']
    event = until(lambda: find(s['audit'], rid))
    assert event['errorCode'] == 'AccessDeniedException' and event['readOnly']
    assert 'sharedEventID' not in event and event['responseElements'] is None
    assert 'secret rejected payload' not in json.dumps(event)
    # A later request from this source flushes the ordered remote handoff queue.
    barrier = s['caller'].list_keys()['ResponseMetadata']['RequestId']
    until(lambda: find(s['audit'], barrier))
    assert find(s['owner_audit'], rid) is None
    assert api('cloudtrail', s['audit'].meta.endpoint_url, region='eu-west-1').lookup_events()['Events'] == []
    assert api('cloudtrail', s['audit'].meta.endpoint_url, account='777788889999').lookup_events()['Events'] == []


def test_management_aliases_and_grants_retain_resolved_key(audit_stack):
    s = audit_stack
    c = s['caller']; key = c.create_key()['KeyMetadata']['Arn']
    second = c.create_key()['KeyMetadata']['Arn']
    def check(response, expected):
        e = until(lambda: find(s['audit'], response['ResponseMetadata']['RequestId']))
        assert 'sharedEventID' not in e and not e['readOnly']
        assert e['responseElements']['keyId'] == expected
        assert expected in [r['ARN'] for r in e['resources']]
        assert e['eventCategory'] == 'Management'
        return e
    check(c.create_alias(AliasName='alias/move', TargetKeyId=key), key)
    e = check(c.update_alias(AliasName='alias/move', TargetKeyId=second), second)
    assert key not in json.dumps(e['resources'])
    check(c.delete_alias(AliasName='alias/move'), second)
    check(c.disable_key(KeyId=key), key)
    check(c.enable_key(KeyId=key), key)
    check(c.enable_key_rotation(KeyId=key), key)
    check(c.tag_resource(KeyId=key, Tags=[{'TagKey':'Team', 'TagValue':'app'}]), key)
    check(c.untag_resource(KeyId=key, TagKeys=['Team']), key)
    grant = c.create_grant(KeyId=s['key'], GranteePrincipal=f'arn:aws:iam::{ACCOUNT}:root', Operations=['Encrypt'])
    for e in copies(s, grant, 'CreateGrant', [s['key']]):
        assert e['responseElements']['grantId'] == grant['GrantId']
        assert e['responseElements']['keyId'] == s['key']
        assert grant['GrantToken'] not in json.dumps(e)
    retired = c.retire_grant(GrantToken=grant['GrantToken'])
    for e in copies(s, retired, 'RetireGrant', [s['key']]):
        assert grant['GrantToken'] not in json.dumps(e)
        assert not e['readOnly']


def test_reencrypt_copies_include_both_key_owners(audit_stack):
    s = audit_stack
    third_account = '777788889999'
    third = api('kms', s['caller'].meta.endpoint_url, account=third_account)
    target = third.create_key()['KeyMetadata']['Arn']
    third.put_key_policy(KeyId=target, PolicyName='default', Policy=policy(resource(f'arn:aws:iam::{third_account}:root'), resource(f'arn:aws:iam::{ACCOUNT}:root')))
    blob = s['caller'].encrypt(KeyId=s['key'], Plaintext=b'reencrypt private bytes')['CiphertextBlob']
    moved = s['caller'].re_encrypt(CiphertextBlob=blob, DestinationKeyId=target)
    a, b = copies(s, moved, 'ReEncrypt', [s['key'], target])
    audit = api('cloudtrail', s['audit'].meta.endpoint_url, account=third_account)
    c = until(lambda: find(audit, moved['ResponseMetadata']['RequestId']))
    assert a['sharedEventID'] == c['sharedEventID']
    assert len({e['eventID'] for e in [a,b,c]}) == 3
    assert c['recipientAccountId'] == third_account and c['readOnly']
    assert all(e['responseElements'] is None for e in [a,b,c])


def test_data_keys_signatures_and_macs_do_not_enter_audit(audit_stack):
    s = audit_stack
    def safe(response, action, key):
        for e in copies(s, response, action, [key]):
            assert e['readOnly'] and e['responseElements'] is None
            raw = json.dumps(e)
            for field in ['Plaintext','CiphertextBlob','PrivateKeyPlaintext','PrivateKeyCiphertextBlob','Signature','Mac']:
                if response.get(field): assert base64.b64encode(response[field]).decode() not in raw
            assert not {'message','signature','mac','plaintext','ciphertextBlob'} & set(e['requestParameters'] or {})
    safe(s['caller'].generate_data_key(KeyId=s['key'], KeySpec='AES_256'), 'GenerateDataKey', s['key'])
    safe(s['caller'].generate_data_key_without_plaintext(KeyId=s['key'], NumberOfBytes=19), 'GenerateDataKeyWithoutPlaintext', s['key'])
    safe(s['caller'].generate_data_key_pair(KeyId=s['key'], KeyPairSpec='ECC_NIST_P256'), 'GenerateDataKeyPair', s['key'])
    for spec, usage in [('ECC_NIST_P256','SIGN_VERIFY'), ('HMAC_256','GENERATE_VERIFY_MAC')]:
        key = s['owner'].create_key(KeySpec=spec, KeyUsage=usage)['KeyMetadata']['Arn']
        s['owner'].put_key_policy(KeyId=key, PolicyName='default', Policy=policy(resource(f'arn:aws:iam::{OWNER}:root'),resource(f'arn:aws:iam::{ACCOUNT}:root')))
        if usage == 'SIGN_VERIFY':
            response = s['caller'].sign(KeyId=key, Message=b'private signed message', SigningAlgorithm='ECDSA_SHA_256')
            safe(response, 'Sign', key)
            safe(s['caller'].verify(KeyId=key, Message=b'private signed message', Signature=response['Signature'], SigningAlgorithm='ECDSA_SHA_256'), 'Verify', key)
        else:
            response = s['caller'].generate_mac(KeyId=key, Message=b'private mac message', MacAlgorithm='HMAC_SHA_256')
            safe(response, 'GenerateMac', key)
            safe(s['caller'].verify_mac(KeyId=key, Message=b'private mac message', Mac=response['Mac'], MacAlgorithm='HMAC_SHA_256'), 'VerifyMac', key)


def test_unknown_and_malformed_fields_are_not_audit_payloads(audit_stack):
    import requests
    s = audit_stack
    headers = {'x-amz-target':'TrentService.Encrypt', 'authorization':f'AWS4-HMAC-SHA256 Credential={ACCOUNT}/20261212/us-east-1/kms/aws4_request, Signature=local', 'user-agent':'kms-audit-raw'}
    for key_id in [s['key'], {'Secret':'nested malformed credential'}]:
        response = requests.post(s['caller'].meta.endpoint_url, headers=headers, json={
            'KeyId':key_id, 'Plaintext':base64.b64encode(b'private raw input').decode(),
            'Unknown':{'Secret':'unknown field secret'}, 'EncryptionAlgorithm':'SYMMETRIC_DEFAULT'}, timeout=10)
        e = until(lambda: find(s['audit'], response.headers['x-amzn-requestid']))
        assert e['userAgent'] == 'kms-audit-raw' and e['sourceIPAddress'] == '127.0.0.1'
        raw = json.dumps(e)
        for secret in ['nested malformed credential', 'unknown field secret', base64.b64encode(b'private raw input').decode()]:
            assert secret not in raw
    own = s['caller'].create_key()['KeyMetadata']['Arn']
    response = s['caller'].get_key_policy(KeyId=own, PolicyName='default')
    e = until(lambda: find(s['audit'], response['ResponseMetadata']['RequestId']))
    assert e['responseElements'] is None and e['readOnly']
    assert response['Policy'] not in json.dumps(e)


def test_owner_outage_persists_both_copies_and_replay_is_idempotent(services):
    cp, ce, _ = services('cloudtrail')
    kp, ke, database = services('kms')
    owner = api('kms', ke, account=OWNER); caller = api('kms', ke)
    key = owner.create_key()['KeyMetadata']['Arn']
    response = owner.put_key_policy(KeyId=key, PolicyName='default', Policy=policy(resource(f'arn:aws:iam::{OWNER}:root'),resource(f'arn:aws:iam::{ACCOUNT}:root')))
    owner_audit = api('cloudtrail', ce, account=OWNER); audit = api('cloudtrail', ce)
    until(lambda: find(owner_audit, response['ResponseMetadata']['RequestId']))
    cp.kill(); cp.wait(timeout=10)
    response = caller.encrypt(KeyId=key, Plaintext=b'offline private payload')
    rid = response['ResponseMetadata']['RequestId']
    with sqlite3.connect(database) as db:
        rows = db.execute('SELECT account,document FROM cloudtrail_capture_pending').fetchall()
    records = [(account,json.loads(raw)) for account,raw in rows if json.loads(raw)['requestID'] == rid]
    assert {a for a,_ in records} == {ACCOUNT, OWNER}
    assert len({e['sharedEventID'] for _,e in records}) == 1
    saved = {e['eventID'] for _,e in records}
    kp.kill(); kp.wait(timeout=10)
    services('kms'); services('cloudtrail')
    for account, original in records:
        client = audit if account == ACCOUNT else owner_audit
        assert until(lambda: find(client,rid)) == original
    until(lambda: sqlite3.connect(database).execute('SELECT count(*) FROM cloudtrail_capture_pending').fetchone()[0] == 0)
    # Recreate a lost acknowledgement; CloudTrail must deduplicate by persisted event ID.
    with sqlite3.connect(database) as db:
        for account,event in records:
            db.execute('INSERT INTO cloudtrail_capture_pending VALUES(?,?,?,?)', (event['eventID'],account,'us-east-1',json.dumps(event)))
    until(lambda: sqlite3.connect(database).execute('SELECT count(*) FROM cloudtrail_capture_pending').fetchone()[0] == 0)
    assert {e['eventID'] for client in [audit,owner_audit] for e in history(client) if e['requestID'] == rid} == saved
    assert sum(e['requestID'] == rid for client in [audit,owner_audit] for e in history(client)) == 2


def test_user_identity_is_the_caller_in_both_accounts(audit_stack, services):
    from test_iam_authorization import grant
    s = audit_stack
    if s['independent']:
        _, ie, _ = services('iam')
    else:
        ie = s['caller'].meta.endpoint_url
    iam = api('iam', ie)
    user = iam.create_user(UserName='audited-user')['User']
    creds = iam.create_access_key(UserName='audited-user')['AccessKey']
    iam.put_user_policy(UserName='audited-user', PolicyName='kms', PolicyDocument=policy(grant('kms:Encrypt',s['key'])))
    caller = api('kms',s['caller'].meta.endpoint_url,creds)
    response = caller.encrypt(KeyId=s['key'],Plaintext=b'user data')
    for e in copies(s,response,'Encrypt',[s['key']]):
        identity = e['userIdentity']
        assert identity['type'] == 'IAMUser' and identity['principalId'] == user['UserId']
        assert identity['arn'] == user['Arn'] and identity['accessKeyId'] == creds['AccessKeyId']
        assert creds['SecretAccessKey'] not in json.dumps(e)


def test_read_selectors_and_kms_exclusion_apply_to_owner_delivery(audit_stack, services, name):
    from test_cloudtrail import delivered
    s = audit_stack
    if s['independent']:
        _, se, _ = services('s3')
    else:
        se = s['caller'].meta.endpoint_url
    s3 = api('s3',se,account=OWNER)
    s3.create_bucket(Bucket=name)
    audit = s['owner_audit']
    audit.create_trail(Name=name,S3BucketName=name)
    audit.put_event_selectors(TrailName=name,EventSelectors=[{'ReadWriteType':'ReadOnly','IncludeManagementEvents':True}])
    audit.start_logging(Name=name)
    encrypted = s['caller'].encrypt(KeyId=s['key'],Plaintext=b'logged crypto')
    records = until(lambda: delivered(s3,name,'Encrypt'))
    assert len(records) == 1
    assert records[0][1]['requestID'] == encrypted['ResponseMetadata']['RequestId']
    assert records[0][1]['recipientAccountId'] == OWNER
    assert records[0][1]['sharedEventID'] == find(s['audit'],encrypted['ResponseMetadata']['RequestId'])['sharedEventID']
    s['owner'].disable_key(KeyId=s['key'])
    with pytest.raises(ClientError) as caught:
        s['caller'].encrypt(KeyId=s['key'],Plaintext=b'disabled key')
    assert caught.value.response['Error']['Code'] == 'DisabledException'
    for e in copies(s,caught.value.response,'Encrypt',[s['key']]):
        assert e['errorCode'] == 'DisabledException' and e['readOnly']
    until(lambda: len(delivered(s3,name,'Encrypt')) == 2)
    s['owner'].enable_key(KeyId=s['key'])
    audit.put_event_selectors(TrailName=name,EventSelectors=[{'ReadWriteType':'All','IncludeManagementEvents':True,'ExcludeManagementEventSources':['kms.amazonaws.com']}])
    excluded = s['caller'].encrypt(KeyId=s['key'],Plaintext=b'excluded from trail')
    copies(s,excluded,'Encrypt',[s['key']])  # Exclusion never suppresses Event History.
    def drained():
        with sqlite3.connect(s['ctdb']) as db:
            return db.execute('SELECT count(*) FROM cloudtrail_deliveries').fetchone()[0] == 0
    until(drained)
    assert len(delivered(s3,name,'Encrypt')) == 2
    assert delivered(s3,name,'DisableKey') == []


def test_concurrent_crypto_keeps_request_context_and_account_pairs(audit_stack):
    from concurrent.futures import ThreadPoolExecutor
    s = audit_stack
    def encrypt(index):
        response = s['caller'].encrypt(KeyId=s['key'],Plaintext=f'private-{index}'.encode(),EncryptionContext={'Request':str(index)})
        return response, index
    with ThreadPoolExecutor(max_workers=8) as pool:
        responses = list(pool.map(encrypt,range(16)))
    ids = set()
    for response,index in responses:
        for e in copies(s,response,'Encrypt',[s['key']]):
            assert e['requestParameters']['encryptionContext'] == {'Request':str(index)}
            ids.add(e['eventID'])
    assert len(ids) == 32


def test_malformed_foreign_arn_does_not_resolve_or_notify_an_owner(audit_stack):
    s = audit_stack
    for identifier in [s['key'].replace(':key/', ':'), s['key'].replace(':aws:', ':aws-cn:'), s['key'].replace(':us-east-1:', ':eu-west-1:')]:
        with pytest.raises(ClientError) as caught:
            s['caller'].describe_key(KeyId=identifier)
        assert caught.value.response['Error']['Code'] == 'NotFoundException'
        rid = caught.value.response['ResponseMetadata']['RequestId']
        e = until(lambda: find(s['audit'],rid))
        assert e['resources'] == [] and 'sharedEventID' not in e
        barrier = s['caller'].list_keys()['ResponseMetadata']['RequestId']
        until(lambda: find(s['audit'],barrier))
        assert find(s['owner_audit'],rid) is None
