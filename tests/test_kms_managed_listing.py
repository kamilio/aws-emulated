"""Predefined aliases are discoverable before AWS creates their managed keys."""
import os
import sqlite3

import pytest
from botocore.exceptions import ClientError
from test_kms_mac import client


def test_listing_does_not_create_keys_and_describe_binds_only_selected_alias(emulator):
    binary=os.environ.get('AWS_MOCK_KMS_BINARY')
    process,endpoint,database=emulator(executable=binary)
    api=client(endpoint)
    assert api.list_keys()['Keys']==[]
    aliases=[alias for page in api.get_paginator('list_aliases').paginate(PaginationConfig={'PageSize':7}) for alias in page['Aliases']]
    assert aliases and all('TargetKeyId' not in alias for alias in aliases)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM kms_keys').fetchone()[0]==0
        assert db.execute('SELECT count(*) FROM kms_aliases').fetchone()[0]==0
    process.terminate();process.wait(timeout=10);emulator(executable=binary)
    assert api.list_aliases()['Aliases']==aliases
    key=api.describe_key(KeyId='alias/aws/rds')['KeyMetadata']
    assert api.list_keys()['Keys']==[{'KeyId':key['KeyId'],'KeyArn':key['Arn']}]
    bound=api.list_aliases(KeyId=key['Arn'])['Aliases']
    assert len(bound)==1 and bound[0]['AliasName']=='alias/aws/rds'
    assert bound[0]['TargetKeyId']==key['KeyId']
    assert [a for a in api.list_aliases()['Aliases'] if a['AliasName']!='alias/aws/rds']==[a for a in aliases if a['AliasName']!='alias/aws/rds']
    assert client(endpoint,region='eu-west-1').list_keys()['Keys']==[]
    assert all('TargetKeyId' not in a for a in client(endpoint,account='111122223333').list_aliases()['Aliases'])


def test_alias_listing_works_when_key_creation_is_unavailable(emulator):
    _,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api=client(endpoint)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_keys BEFORE INSERT ON kms_keys BEGIN SELECT RAISE(ABORT,'key creation unavailable'); END")
    assert api.list_keys()['Keys']==[]
    assert any(a['AliasName']=='alias/aws/secretsmanager' for a in api.list_aliases()['Aliases'])
    with pytest.raises(ClientError):api.describe_key(KeyId='alias/aws/secretsmanager')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM kms_keys').fetchone()[0]==0


def test_alias_page_limits_differ_from_key_limits(emulator):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api=client(endpoint);key=api.create_key()['KeyMetadata']['KeyId']
    for index in range(105):api.create_alias(AliasName=f'alias/page-{index:03}',TargetKeyId=key)
    first=api.list_aliases(KeyId=key)
    assert len(first['Aliases'])==50 and first['Truncated']
    assert len(api.list_aliases(KeyId=key,Limit=100)['Aliases'])==100
    for limit in [101,1000]:
        with pytest.raises(ClientError,match='ValidationException'):api.list_aliases(Limit=limit)
    assert len(api.list_keys(Limit=1000)['Keys'])==1


def test_alias_filters_do_not_materialize_predefined_keys(emulator):
    _,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api=client(endpoint)
    for identifier in ['alias/aws/s3','arn:aws:kms:us-east-1:000000000000:alias/aws/s3']:
        with pytest.raises(ClientError):api.list_aliases(KeyId=identifier)
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM kms_keys').fetchone()[0]==0


def test_alias_pages_merge_bound_and_predefined_names_across_restart(emulator):
    binary=os.environ.get('AWS_MOCK_KMS_BINARY')
    process,endpoint,_=emulator(executable=binary);api=client(endpoint)
    names={a['AliasName'] for a in api.list_aliases()['Aliases']}
    key=api.create_key()['KeyMetadata']['KeyId']
    for i in range(32):
        name=f'alias/{"a" if i%2 else "z"}-{i:03}'
        api.create_alias(AliasName=name,TargetKeyId=key);names.add(name)
    first=api.list_aliases(Limit=7)
    seen=[a['AliasName'] for a in first['Aliases']]
    managed=api.describe_key(KeyId='alias/aws/s3')['KeyMetadata']['KeyId']
    process.terminate();process.wait(timeout=10);emulator(executable=binary)
    marker=first['NextMarker']
    while marker:
        page=api.list_aliases(Limit=7,Marker=marker)
        assert len(page['Aliases'])<=7
        for alias in page['Aliases']:
            if alias['AliasName']=='alias/aws/s3':assert alias['TargetKeyId']==managed
        seen.extend(a['AliasName'] for a in page['Aliases'])
        marker=page.get('NextMarker')
    assert seen==sorted(names)
    assert len(api.list_keys()['Keys'])==2


def test_existing_managed_keys_and_ciphertext_survive_upgrade(emulator):
    old=os.environ.get('AWS_MOCK_LEGACY_KMS_BINARY');current=os.environ.get('AWS_MOCK_KMS_BINARY')
    if not old or not current:pytest.skip('Set old and current KMS binaries')
    process,endpoint,_=emulator(executable=old);api=client(endpoint)
    aliases=api.list_aliases()['Aliases'];keys=api.list_keys()['Keys']
    assert all('TargetKeyId' in a for a in aliases)
    encrypted=api.encrypt(KeyId='alias/aws/s3',Plaintext=b'existing managed key ciphertext')['CiphertextBlob']
    process.terminate();process.wait(timeout=10);emulator(executable=current)
    assert api.list_aliases()['Aliases']==aliases
    assert api.list_keys()['Keys']==keys
    assert api.decrypt(CiphertextBlob=encrypted)['Plaintext']==b'existing managed key ciphertext'
