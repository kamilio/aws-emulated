"""Default service keys follow AWS CreateSecret, UpdateSecret and DescribeSecret rules."""
import json
import os
import sqlite3

import pytest
from test_secretsmanager_kms_authorization import owners, permission, denied
from test_iam_authorization import grant, policy
from test_discovered_logs import services
from test_discovered_credentials import api
from botocore.exceptions import ClientError


@pytest.mark.parametrize('selection', [None, '', 'alias/aws/secretsmanager', 'arn'])
def test_default_key_encrypts_values_and_is_omitted_from_metadata(owners, selection):
    o=owners
    if selection=='arn':
        selection=o['kms'].describe_key(KeyId='alias/aws/secretsmanager')['KeyMetadata']['Arn']
    fields={} if selection is None else {'KmsKeyId':selection}
    created=o['root'].create_secret(Name='default-key',SecretString='default encryption required',**fields)
    arn=created['ARN']
    with sqlite3.connect(o['database']) as db:
        stored=json.loads(db.execute('SELECT document FROM secret_versions WHERE arn=?',(arn,)).fetchone()[0])
    assert 'SecretString' not in stored and 'KmsDataKey' in stored
    key=o['kms'].describe_key(KeyId=stored['KmsKeyId'])['KeyMetadata']
    assert key['KeyManager']=='AWS'
    assert o['root'].get_secret_value(SecretId=arn)['SecretString']=='default encryption required'
    assert 'KmsKeyId' not in o['root'].describe_secret(SecretId=arn)
    assert 'KmsKeyId' not in o['root'].list_secrets(Filters=[{'Key':'name','Values':['default-key']}])['SecretList'][0]
    permission(o,grant('kms:Decrypt',effect='Deny'))
    denied(o['caller'].get_secret_value,SecretId=arn)


def test_empty_update_returns_to_default_key_and_preserves_versions(owners):
    o=owners; arn=o['secret']['ARN']
    o['root'].update_secret(SecretId=arn,KmsKeyId='')
    assert 'KmsKeyId' not in o['root'].describe_secret(SecretId=arn)
    o['kms'].disable_key(KeyId=o['key'])
    assert o['root'].get_secret_value(SecretId=arn)['SecretString']=='original'
    o['root'].put_secret_value(SecretId=arn,SecretBinary=b'new default value')
    assert o['root'].get_secret_value(SecretId=arn)['SecretBinary']==b'new default value'
    assert o['root'].get_secret_value(SecretId=arn,VersionStage='AWSPREVIOUS')['SecretString']=='original'


def test_missing_default_key_owner_fails_without_storing_plaintext(services):
    _,endpoint,database=services('secretsmanager')
    root=api('secretsmanager',endpoint)
    with pytest.raises(ClientError,match='EncryptionFailure'):
        root.create_secret(Name='unavailable',SecretString='must never be persisted')
    assert root.list_secrets()['SecretList']==[]
    target,_,_=services('kms')
    secret=root.create_secret(Name='available',SecretString='original')
    with sqlite3.connect(database) as db:
        before=db.execute('SELECT document FROM secret_versions').fetchall()
    target.terminate();target.wait(timeout=10)
    with pytest.raises(ClientError,match='EncryptionFailure'):
        root.update_secret(SecretId=secret['ARN'],Description='must roll back',SecretString='must never be persisted')
    assert 'Description' not in root.describe_secret(SecretId=secret['ARN'])
    assert 'KmsKeyId' not in root.describe_secret(SecretId=secret['ARN'])
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT document FROM secret_versions').fetchall()==before
    services('kms')
    assert root.get_secret_value(SecretId=secret['ARN'])['SecretString']=='original'


def test_legacy_plaintext_is_readable_and_new_versions_are_encrypted(emulator):
    legacy=os.environ.get('AWS_MOCK_LEGACY_SECRETS_KMS_BINARY')
    current=os.environ.get('AWS_MOCK_SECRETS_KMS_IAM_BINARY')
    if not legacy or not current:pytest.skip('Set old and current combined binaries')
    process,endpoint,database=emulator(executable=legacy)
    root=api('secretsmanager',endpoint)
    secret=root.create_secret(Name='legacy-default',SecretString='old plaintext')
    process.terminate();process.wait(timeout=10);emulator(executable=current)
    assert root.get_secret_value(SecretId=secret['ARN'])['SecretString']=='old plaintext'
    new=root.put_secret_value(SecretId=secret['ARN'],SecretString='new encrypted value')
    with sqlite3.connect(database) as db:
        stored=json.loads(db.execute('SELECT document FROM secret_versions WHERE arn=? AND id=?',(secret['ARN'],new['VersionId'])).fetchone()[0])
    assert 'SecretString' not in stored and 'KmsDataKey' in stored
    root.update_secret(SecretId=secret['ARN'],KmsKeyId='')
    with sqlite3.connect(database) as db:
        assert all('KmsDataKey' in json.loads(row[0]) for row in db.execute('SELECT document FROM secret_versions WHERE arn=?',(secret['ARN'],)))
    assert root.get_secret_value(SecretId=secret['ARN'],VersionStage='AWSPREVIOUS')['SecretString']=='old plaintext'


def test_adding_kms_module_keeps_independent_key_ownership(emulator,services,tmp_path):
    standalone=os.environ.get('AWS_MOCK_SECRETSMANAGER_BINARY')
    combined=os.environ.get('AWS_MOCK_SECRETS_KMS_BINARY')
    if not standalone or not combined:pytest.skip('Set standalone and combined binaries')
    target,key_endpoint,_=services('kms')
    process,endpoint,_=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=standalone)
    root=api('secretsmanager',endpoint);kms=api('kms',key_endpoint)
    first=root.create_secret(Name='remote',SecretString='original')
    process.terminate();process.wait(timeout=10);process,_,_=emulator(executable=combined)
    assert root.create_secret(Name='remote',SecretString='original',ClientRequestToken=first['VersionId'])['ARN']==first['ARN']
    assert root.get_secret_value(SecretId='remote')['SecretString']=='original'
    root.put_secret_value(SecretId='remote',SecretString='updated')
    key=kms.create_key()['KeyMetadata']['Arn']
    root.update_secret(SecretId='remote',KmsKeyId=key)
    assert root.get_secret_value(SecretId='remote',VersionStage='AWSPREVIOUS')['SecretString']=='original'
    result=root.replicate_secret_to_regions(SecretId='remote',AddReplicaRegions=[{'Region':'us-west-2'}])
    assert result['ReplicationStatus'][0]['Status']=='InSync'
    replica=api('secretsmanager',endpoint,region='us-west-2')
    assert replica.get_secret_value(SecretId='remote')['SecretString']=='updated'
    root.create_secret(Name='local',SecretString='local value')
    result=root.batch_get_secret_value(SecretIdList=['remote','local'])
    assert {v['Name']:v['SecretString'] for v in result['SecretValues']}=={'remote':'updated','local':'local value'}
    target.terminate();target.wait(timeout=10)
    assert root.describe_secret(SecretId='remote')['KmsKeyId']==key
    with pytest.raises(ClientError):root.get_secret_value(SecretId='remote')
    assert root.get_secret_value(SecretId='local')['SecretString']=='local value'
    services('kms')
    assert root.get_secret_value(SecretId='remote')['SecretString']=='updated'
    process.terminate();process.wait(timeout=10)
    emulator('--endpoint-file',str(tmp_path/'offline.json'),executable=combined)
    assert root.describe_secret(SecretId='remote')['KmsKeyId']==key
    root.update_secret(SecretId='remote',Description='metadata remains available')
    assert root.describe_secret(SecretId='remote')['Description']=='metadata remains available'
    with pytest.raises(ClientError):root.get_secret_value(SecretId='remote')


@pytest.mark.parametrize('encrypted',[False,True])
def test_legacy_rekey_without_encrypt_permission_preserves_existing_bytes(emulator,encrypted):
    legacy=os.environ.get('AWS_MOCK_LEGACY_SECRETS_KMS_BINARY')
    current=os.environ.get('AWS_MOCK_SECRETS_KMS_IAM_BINARY')
    if not legacy or not current:pytest.skip('Set old and current combined binaries')
    process,endpoint,database=emulator(executable=legacy)
    kms=api('kms',endpoint);root=api('secretsmanager',endpoint);iam=api('iam',endpoint)
    old=kms.create_key()['KeyMetadata']['Arn'];new=kms.create_key()['KeyMetadata']['Arn']
    fields={'KmsKeyId':old} if encrypted else {}
    secret=root.create_secret(Name='legacy-no-encrypt',SecretString='old value',**fields)
    iam.create_user(UserName='updater');credentials=iam.create_access_key(UserName='updater')['AccessKey']
    iam.put_user_policy(UserName='updater',PolicyName='rekey',PolicyDocument=policy(
        grant('secretsmanager:*'),grant('kms:Decrypt',old),grant(['kms:Decrypt','kms:GenerateDataKey'],new)))
    with sqlite3.connect(database) as db:
        before=db.execute('SELECT id,document FROM secret_versions').fetchall()
    process.terminate();process.wait(timeout=10);emulator(executable=current)
    caller=api('secretsmanager',endpoint,credentials)
    caller.update_secret(SecretId=secret['ARN'],KmsKeyId=new)
    assert root.describe_secret(SecretId=secret['ARN'])['KmsKeyId']==new
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT id,document FROM secret_versions').fetchall()==before
    assert caller.get_secret_value(SecretId=secret['ARN'])['SecretString']=='old value'
    caller.put_secret_value(SecretId=secret['ARN'],SecretString='new value')
    assert caller.get_secret_value(SecretId=secret['ARN'])['SecretString']=='new value'
