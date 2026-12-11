import concurrent.futures
import json
import os
import sqlite3

import pytest
from botocore.exceptions import ClientError
from test_kms_mac import client


SERVICES = {'elasticfilesystem','kinesisvideo','glue','acm','ebs','s3','sqs','sns','ses','ssm','redshift','codeartifact','rds','dynamodb','lambda','secretsmanager','es','kinesis','kafka','backup','ecr','fsx','dms','codecommit','workspaces'}


def test_managed_namespace_discovery_crypto_pagination_and_restart(emulator):
    binary=os.environ.get('AWS_MOCK_KMS_BINARY')
    process,endpoint,_=emulator(executable=binary)
    api=client(endpoint)
    pages=list(api.get_paginator('list_aliases').paginate(PaginationConfig={'PageSize':7}))
    aliases=[row for page in pages for row in page['Aliases']]
    assert {row['AliasName'] for row in aliases}=={'alias/aws/'+service for service in SERVICES}
    assert api.list_keys()['Keys']==[]
    assert all('TargetKeyId' not in alias for alias in aliases)
    ciphertexts=[]
    for alias in aliases:
        key=api.describe_key(KeyId=alias['AliasArn'])['KeyMetadata']
        assert key['KeyManager']=='AWS'
        assert key['Origin']=='AWS_KMS' and key['KeySpec']=='SYMMETRIC_DEFAULT' and key['Enabled']
        status=api.get_key_rotation_status(KeyId=key['KeyId'])
        assert status['KeyRotationEnabled'] and status['RotationPeriodInDays']==365
        ciphertext=api.encrypt(KeyId=alias['AliasName'],Plaintext=alias['AliasName'].encode())['CiphertextBlob']
        assert api.decrypt(CiphertextBlob=ciphertext)['Plaintext']==alias['AliasName'].encode()
        ciphertexts.append((ciphertext,alias['AliasName']))
    aliases=api.list_aliases()['Aliases'];keys=api.list_keys()['Keys']
    assert {row['KeyId'] for row in keys}=={row['TargetKeyId'] for row in aliases}
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    assert api.list_aliases()['Aliases']==aliases
    assert api.list_keys()['Keys']==keys
    for ciphertext,name in ciphertexts:assert api.decrypt(CiphertextBlob=ciphertext)['Plaintext']==name.encode()


def test_reserved_alias_lookup_is_lazy_scoped_and_rejects_owned_key_names(emulator):
    _,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api=client(endpoint)
    for alias in ['alias/aws/eks','alias/aws/elasticache','alias/aws/not-a-service']:
        with pytest.raises(ClientError,match='NotFoundException'):api.describe_key(KeyId=alias)
    with sqlite3.connect(database) as db:assert db.execute('SELECT COUNT(*) FROM kms_keys').fetchone()==(0,)
    metadata=api.describe_key(KeyId='alias/aws/ebs')['KeyMetadata']
    assert metadata['KeyManager']=='AWS'
    with sqlite3.connect(database) as db:assert db.execute('SELECT COUNT(*) FROM kms_keys').fetchone()==(1,)
    policy=json.loads(api.get_key_policy(KeyId=metadata['KeyId'],PolicyName='default')['Policy'])
    assert policy['Statement'][0]['Condition']['StringEquals']['kms:ViaService']=='ec2.us-east-1.amazonaws.com'
    foreign=client(endpoint,account='111111111111',region='eu-west-1')
    with pytest.raises(ClientError,match='NotFoundException'):foreign.describe_key(KeyId=metadata['Arn'])
    local_other=foreign.describe_key(KeyId='alias/aws/ebs')['KeyMetadata']
    china=client(endpoint,region='cn-north-1').describe_key(KeyId='alias/aws/ebs')['KeyMetadata']
    assert len({metadata['KeyId'],local_other['KeyId'],china['KeyId']})==3
    assert china['Arn'].startswith('arn:aws-cn:kms:cn-north-1:')
    policy=json.loads(client(endpoint,region='cn-north-1').get_key_policy(KeyId=china['KeyId'],PolicyName='default')['Policy'])
    assert policy['Statement'][0]['Condition']['StringEquals']['kms:ViaService']=='ec2.cn-north-1.amazonaws.com.cn'


def test_managed_creation_is_atomic_under_concurrency_and_failed_alias_storage(emulator):
    _,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api=client(endpoint)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_managed_alias BEFORE INSERT ON kms_aliases BEGIN SELECT RAISE(ABORT,'injected'); END")
    with pytest.raises(ClientError):api.describe_key(KeyId='alias/aws/s3')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM kms_keys').fetchone()==(0,)
        db.execute('DROP TRIGGER reject_managed_alias')
    def read(index):
        c=client(endpoint)
        if index%2:return c.describe_key(KeyId='alias/aws/s3')['KeyMetadata']['KeyId']
        return next(row.get('TargetKeyId') for row in c.list_aliases()['Aliases'] if row['AliasName']=='alias/aws/s3')
    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:
        assert len(set(pool.map(read,range(24)))-{None})==1
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM kms_keys').fetchone()==(1,)
        assert db.execute('SELECT COUNT(*) FROM kms_aliases').fetchone()==(1,)


def test_managed_keys_are_immutable_and_customer_aliases_cannot_point_to_them(emulator):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api=client(endpoint);key=api.describe_key(KeyId='alias/aws/s3')['KeyMetadata']['KeyId']
    for operation,options in [(api.enable_key,{}),(api.disable_key,{}),(api.schedule_key_deletion,{}),
        (api.enable_key_rotation,{}),(api.disable_key_rotation,{}),(api.rotate_key_on_demand,{}),
        (api.update_key_description,{'Description':'changed'}),(api.tag_resource,{'Tags':[{'TagKey':'x','TagValue':'y'}]}),
        (api.untag_resource,{'TagKeys':['x']}),(api.put_key_policy,{'Policy':'{"Statement":[]}'})]:
        with pytest.raises(ClientError,match='AccessDeniedException'):operation(KeyId=key,**options)
    with pytest.raises(ClientError,match='AccessDeniedException'):api.create_alias(AliasName='alias/customer',TargetKeyId=key)
    for operation,options in [(api.create_alias,{'TargetKeyId':key}),(api.update_alias,{'TargetKeyId':key}),(api.delete_alias,{})]:
        with pytest.raises(ClientError,match='ValidationException'):operation(AliasName='alias/aws/s3',**options)
