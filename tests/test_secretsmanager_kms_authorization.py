"""Secrets Manager envelope encryption and caller KMS admission across owners."""
import base64
import json
import os
import sqlite3

import pytest
from botocore.exceptions import ClientError
from test_discovered_credentials import api, ACCOUNT
from test_discovered_logs import services
from test_iam_authorization import policy, grant


@pytest.fixture(params=['combined', 'independent', 'mixed'])
def owners(request, emulator, services, tmp_path):
    mode = request.param
    if mode == 'combined':
        binary = os.environ.get('AWS_MOCK_SECRETS_KMS_IAM_BINARY')
        if not binary: pytest.skip('Set AWS_MOCK_SECRETS_KMS_IAM_BINARY to cli,secretsmanager,kms,iam,sts')
        process, endpoint, database = emulator(executable=binary)
        ie = ke = endpoint
    else:
        _, ie, _ = services('iam')
        if mode == 'independent':
            _, ke, _ = services('kms')
            process, endpoint, database = services('secretsmanager')
        else:
            binary = os.environ.get('AWS_MOCK_SECRETS_KMS_BINARY')
            if not binary: pytest.skip('Set AWS_MOCK_SECRETS_KMS_BINARY to cli,secretsmanager,kms')
            process, endpoint, database = emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=binary)
            ke = endpoint
    iam = api('iam',ie); kms = api('kms',ke); root = api('secretsmanager',endpoint)
    user = iam.create_user(UserName='caller')['User']
    credentials = iam.create_access_key(UserName='caller')['AccessKey']
    key = kms.create_key()['KeyMetadata']['Arn']
    secret = root.create_secret(Name='protected',KmsKeyId=key,SecretString='original')
    return dict(iam=iam,kms=kms,root=root,caller=api('secretsmanager',endpoint,credentials),
                direct=api('kms',ke,credentials),key=key,user=user,secret=secret,
                process=process,database=database,mode=mode,endpoint=endpoint,credentials=credentials)


def permission(o, *kms_statements):
    o['iam'].put_user_policy(UserName='caller',PolicyName='access',PolicyDocument=policy(grant('secretsmanager:*'),*kms_statements))


def via(o,actions,key=None):
    return grant(actions,key or o['key'],{'StringEquals':{'kms:ViaService':'secretsmanager.us-east-1.amazonaws.com','kms:CallerAccount':ACCOUNT}})


def denied(call, **kwargs):
    with pytest.raises(ClientError) as caught:call(**kwargs)
    assert caught.value.response['Error']['Code']=='AccessDeniedException',caught.value.response


def test_secret_permission_does_not_bypass_kms(owners):
    o=owners; permission(o)
    denied(o['caller'].get_secret_value,SecretId=o['secret']['ARN'])
    denied(o['caller'].put_secret_value,SecretId=o['secret']['ARN'],SecretString='denied')
    assert o['root'].get_secret_value(SecretId=o['secret']['ARN'])['SecretString']=='original'
    permission(o,via(o,'kms:Decrypt'))
    assert o['caller'].get_secret_value(SecretId=o['secret']['ARN'])['SecretString']=='original'
    denied(o['caller'].put_secret_value,SecretId=o['secret']['ARN'],SecretString='still denied')
    permission(o,via(o,'kms:GenerateDataKey'))
    o['caller'].put_secret_value(SecretId=o['secret']['ARN'],SecretString='allowed write')
    denied(o['caller'].get_secret_value,SecretId=o['secret']['ARN'])


def test_key_establishment_validation_and_no_describe_dependency(owners):
    o=owners; caller=o['caller']
    permission(o,via(o,'kms:GenerateDataKey'))
    denied(caller.create_secret,Name='unvalidated',KmsKeyId=o['key'])
    permission(o,via(o,['kms:GenerateDataKey','kms:Decrypt']))
    denied(o['direct'].describe_key,KeyId=o['key'])
    created=caller.create_secret(Name='validated',KmsKeyId=o['key'],SecretString='value')
    assert caller.get_secret_value(SecretId=created['ARN'])['SecretString']=='value'
    denied(o['direct'].generate_data_key,KeyId=o['key'],KeySpec='AES_256',EncryptionContext={'SecretARN':created['ARN'],'SecretVersionId':created['VersionId']})


def test_envelope_persistence_and_context_binding(owners):
    o=owners; version=o['secret']['VersionId']; arn=o['secret']['ARN']
    with sqlite3.connect(o['database']) as db:
        stored=json.loads(db.execute('SELECT document FROM secret_versions WHERE arn=? AND id=?',(arn,version)).fetchone()[0])
    assert 'KmsDataKey' in stored
    assert 'SecretString' not in stored
    key=o['kms'].decrypt(KeyId=o['key'],CiphertextBlob=base64.b64decode(stored['KmsDataKey']),EncryptionContext={'SecretARN':arn,'SecretVersionId':version})['Plaintext']
    assert len(key)==32
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    ciphertext=base64.b64decode(stored['KmsCiphertext'])
    context=json.dumps({'SecretARN':arn,'SecretVersionId':version},sort_keys=True,separators=(',',':')).encode()
    assert json.loads(AESGCM(key).decrypt(ciphertext[:12],ciphertext[12:],context))=={'SecretString':'original'}
    for path in [o['database'],o['database'].with_name(o['database'].name+'-wal')]:
        if path.exists():assert key not in path.read_bytes()


def test_idempotent_retry_requires_decrypt_but_fresh_write_does_not(owners):
    o=owners; token='f'*32; fields=dict(SecretId=o['secret']['ARN'],SecretString='fresh',ClientRequestToken=token)
    permission(o,via(o,'kms:GenerateDataKey'))
    assert o['caller'].put_secret_value(**fields)['VersionId']==token
    denied(o['caller'].put_secret_value,**fields)
    permission(o,via(o,'kms:Decrypt'))
    assert o['caller'].put_secret_value(**fields)['VersionId']==token


def test_managed_key_via_service_and_explicit_deny(owners):
    o=owners; permission(o)
    secret=o['caller'].create_secret(Name='managed',KmsKeyId='alias/aws/secretsmanager',SecretString='managed value')
    assert o['caller'].get_secret_value(SecretId=secret['ARN'])['SecretString']=='managed value'
    denied(o['direct'].generate_data_key,KeyId='alias/aws/secretsmanager',KeySpec='AES_256')
    permission(o,grant('kms:Decrypt',effect='Deny'))
    denied(o['caller'].get_secret_value,SecretId=secret['ARN'])


def test_rekey_preserves_previous_key_access_without_reencrypting_payload(owners):
    o=owners; arn=o['secret']['ARN']; second=o['kms'].create_key()['KeyMetadata']['Arn']
    with sqlite3.connect(o['database']) as db:
        before=json.loads(db.execute('SELECT document FROM secret_versions WHERE arn=? AND id=?',(arn,o['secret']['VersionId'])).fetchone()[0])
    permission(o,via(o,'kms:Decrypt'),via(o,['kms:GenerateDataKey','kms:Decrypt','kms:Encrypt'],second))
    o['caller'].update_secret(SecretId=arn,KmsKeyId=second)
    with sqlite3.connect(o['database']) as db:
        after=json.loads(db.execute('SELECT document FROM secret_versions WHERE arn=? AND id=?',(arn,o['secret']['VersionId'])).fetchone()[0])
    assert after['KmsCiphertext']==before['KmsCiphertext']
    assert after['KmsPreviousKeys']==[{'KmsKeyId':o['key'],'KmsDataKey':before['KmsDataKey']}]
    permission(o,via(o,'kms:Decrypt'))
    assert o['caller'].get_secret_value(SecretId=arn)['SecretString']=='original'
    permission(o,via(o,'kms:Decrypt',second))
    assert o['caller'].get_secret_value(SecretId=arn)['SecretString']=='original'
    o['root'].put_secret_value(SecretId=arn,SecretString='new key only')
    permission(o,via(o,'kms:Decrypt'))
    denied(o['caller'].get_secret_value,SecretId=arn)
    assert o['caller'].get_secret_value(SecretId=arn,VersionStage='AWSPREVIOUS')['SecretString']=='original'


def test_rekey_without_old_decrypt_leaves_existing_versions_on_old_key(owners):
    o=owners; arn=o['secret']['ARN']; second=o['kms'].create_key()['KeyMetadata']['Arn']
    permission(o,via(o,['kms:GenerateDataKey','kms:Decrypt','kms:Encrypt'],second))
    o['caller'].update_secret(SecretId=arn,KmsKeyId=second)
    assert o['root'].describe_secret(SecretId=arn)['KmsKeyId']==second
    denied(o['caller'].get_secret_value,SecretId=arn)
    assert o['root'].get_secret_value(SecretId=arn)['SecretString']=='original'
    o['caller'].put_secret_value(SecretId=arn,SecretString='new value')
    assert o['caller'].get_secret_value(SecretId=arn)['SecretString']=='new value'


def test_rekey_without_new_encrypt_keeps_existing_versions_and_encrypts_new_values(owners):
    o=owners; arn=o['secret']['ARN']; second=o['kms'].create_key()['KeyMetadata']['Arn']
    with sqlite3.connect(o['database']) as db:
        before=db.execute('SELECT id,document FROM secret_versions WHERE arn=?',(arn,)).fetchall()
    permission(o,via(o,'kms:Decrypt'),via(o,['kms:GenerateDataKey','kms:Decrypt'],second))
    o['caller'].update_secret(SecretId=arn,KmsKeyId=second)
    assert o['root'].describe_secret(SecretId=arn)['KmsKeyId']==second
    with sqlite3.connect(o['database']) as db:
        assert db.execute('SELECT id,document FROM secret_versions WHERE arn=?',(arn,)).fetchall()==before
    permission(o,via(o,['kms:GenerateDataKey','kms:Decrypt'],second))
    denied(o['caller'].get_secret_value,SecretId=arn)
    o['caller'].put_secret_value(SecretId=arn,SecretString='new value')
    assert o['caller'].get_secret_value(SecretId=arn)['SecretString']=='new value'
    denied(o['caller'].get_secret_value,SecretId=arn,VersionStage='AWSPREVIOUS')


def test_legacy_ciphertext_survives_upgrade_and_rekey(emulator):
    legacy=os.environ.get('AWS_MOCK_LEGACY_SECRETS_KMS_BINARY')
    current=os.environ.get('AWS_MOCK_SECRETS_KMS_IAM_BINARY')
    if not legacy or not current:pytest.skip('Set old and current combined binaries')
    process,endpoint,database=emulator(executable=legacy)
    kms=api('kms',endpoint); root=api('secretsmanager',endpoint); iam=api('iam',endpoint)
    key=kms.create_key()['KeyMetadata']['Arn']; next_key=kms.create_key()['KeyMetadata']['Arn']
    secret=root.create_secret(Name='legacy',KmsKeyId=key,SecretString='\x01'*65536)
    iam.create_user(UserName='legacy-reader'); credentials=iam.create_access_key(UserName='legacy-reader')['AccessKey']
    iam.put_user_policy(UserName='legacy-reader',PolicyName='old-key',PolicyDocument=policy(grant('secretsmanager:GetSecretValue'),grant('kms:Decrypt',key)))
    with sqlite3.connect(database) as db:
        before=json.loads(db.execute('SELECT document FROM secret_versions WHERE arn=?',(secret['ARN'],)).fetchone()[0])
    assert 'KmsDataKey' not in before
    process.terminate();process.wait(timeout=20);emulator(executable=current)
    caller=api('secretsmanager',endpoint,credentials)
    assert caller.get_secret_value(SecretId=secret['ARN'])['SecretString']=='\x01'*65536
    root.update_secret(SecretId=secret['ARN'],KmsKeyId=next_key)
    with sqlite3.connect(database) as db:
        after=json.loads(db.execute('SELECT document FROM secret_versions WHERE arn=?',(secret['ARN'],)).fetchone()[0])
    assert 'KmsDataKey' in after
    assert after['KmsPreviousKeys']==[{'KmsKeyId':key,'KmsCiphertext':before['KmsCiphertext']}]
    assert caller.get_secret_value(SecretId=secret['ARN'])['SecretString']=='\x01'*65536
    assert root.get_secret_value(SecretId=secret['ARN'])['SecretString']=='\x01'*65536


def test_validation_context_is_distinct_from_value_context(owners):
    o=owners
    permission(o,grant(['kms:GenerateDataKey','kms:Decrypt'],o['key'],{'StringEquals':{'kms:EncryptionContext:SecretVersionId':'RequestToValidateKeyAccess'}}))
    created=o['caller'].create_secret(Name='metadata-only',KmsKeyId=o['key'])
    assert created['ARN']
    denied(o['caller'].create_secret,Name='value-denied',KmsKeyId=o['key'],SecretString='no')
    assert 'value-denied' not in [s['Name'] for s in o['root'].list_secrets()['SecretList']]
    denied(o['caller'].put_secret_value,SecretId=created['ARN'],SecretString='no')


def test_kms_grant_context_and_revocation_apply_through_secrets(owners):
    o=owners; permission(o)
    g=o['kms'].create_grant(KeyId=o['key'],GranteePrincipal=o['user']['Arn'],Operations=['Decrypt'],Constraints={'EncryptionContextSubset':{'SecretARN':o['secret']['ARN']}})
    assert o['caller'].get_secret_value(SecretId=o['secret']['ARN'])['SecretString']=='original'
    other=o['root'].create_secret(Name='other-secret',KmsKeyId=o['key'],SecretString='other')['ARN']
    denied(o['caller'].get_secret_value,SecretId=other)
    o['kms'].revoke_grant(KeyId=o['key'],GrantId=g['GrantId'])
    denied(o['caller'].get_secret_value,SecretId=o['secret']['ARN'])


def test_batch_reports_per_secret_kms_denial(owners):
    o=owners; permission(o,via(o,'kms:Decrypt'))
    other_key=o['kms'].create_key()['KeyMetadata']['Arn']
    other=o['root'].create_secret(Name='other-key',KmsKeyId=other_key,SecretString='denied')['ARN']
    result=o['caller'].batch_get_secret_value(SecretIdList=[o['secret']['ARN'],other])
    assert [v['SecretString'] for v in result['SecretValues']]==['original']
    assert [(e['SecretId'],e['ErrorCode']) for e in result['Errors']]==[(other,'AccessDeniedException')]


def test_replication_checks_regional_kms_permissions(owners):
    o=owners; arn=o['secret']['ARN']; region='us-west-2'
    regional=api('kms',o['kms'].meta.endpoint_url,region=region)
    target=regional.create_key()['KeyMetadata']['Arn']
    permission(o,via(o,'kms:Decrypt'))
    fields=dict(SecretId=arn,AddReplicaRegions=[{'Region':region,'KmsKeyId':target}])
    result=o['caller'].replicate_secret_to_regions(**fields)
    assert result['ReplicationStatus'][0]['Status']=='Failed'
    permission(o,via(o,'kms:Decrypt'),grant('kms:GenerateDataKey',target,{'StringEquals':{'kms:ViaService':'secretsmanager.us-west-2.amazonaws.com','aws:RequestedRegion':region}}))
    result=o['caller'].replicate_secret_to_regions(**fields)
    assert result['ReplicationStatus'][0]['Status']=='InSync'
    replica=api('secretsmanager',o['endpoint'],region=region)
    assert replica.get_secret_value(SecretId='protected')['SecretString']=='original'
