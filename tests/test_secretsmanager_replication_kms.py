import json
import os
import sqlite3

import pytest
from botocore.exceptions import ClientError
from test_sns import client


def test_replica_encryption_uses_regional_keys_preserves_old_values_on_failure_and_retries(emulator):
    binary=os.environ.get('AWS_MOCK_SECRETS_BINARY')
    process,endpoint,database=emulator(executable=binary)
    api=client(endpoint,'secretsmanager');replica=client(endpoint,'secretsmanager',region='eu-west-1')
    other=client(endpoint,'secretsmanager',region='ap-southeast-1')
    kms=client(endpoint,'kms');regional_kms=client(endpoint,'kms',region='eu-west-1')
    key=kms.create_key()['KeyMetadata']['Arn'];regional_key=regional_kms.create_key()['KeyMetadata']['Arn']
    secret=api.create_secret(Name='encrypted-replica',SecretString='sensitive-original-payload',KmsKeyId=key,AddReplicaRegions=[{'Region':'eu-west-1','KmsKeyId':regional_key},{'Region':'ap-southeast-1'}])
    assert all(status['Status']=='InSync' for status in secret['ReplicationStatus'])
    assert replica.describe_secret(SecretId='encrypted-replica')['KmsKeyId']==regional_key
    default=other.describe_secret(SecretId='encrypted-replica')['KmsKeyId']
    assert default.startswith('arn:aws:kms:ap-southeast-1:')
    assert client(endpoint,'kms',region='ap-southeast-1').describe_key(KeyId=default)['KeyMetadata']['KeyManager']=='AWS'
    with sqlite3.connect(database) as db:
        values=list(db.execute('SELECT document FROM secret_versions'))
        assert len(values)==3 and all('sensitive-original-payload' not in value[0] for value in values)
        assert all('KmsCiphertext' in json.loads(value[0]) and 'SecretString' not in json.loads(value[0]) for value in values)
    kms.disable_key(KeyId=key)
    assert replica.get_secret_value(SecretId='encrypted-replica')['SecretString']=='sensitive-original-payload'
    kms.enable_key(KeyId=key);regional_kms.disable_key(KeyId=regional_key)
    api.put_secret_value(SecretId=secret['ARN'],SecretString='sensitive-updated-payload')
    status={row['Region']:row['Status'] for row in api.describe_secret(SecretId=secret['ARN'])['ReplicationStatus']}
    assert status=={'eu-west-1':'Failed','ap-southeast-1':'InSync'}
    regional_kms.enable_key(KeyId=regional_key)
    assert replica.get_secret_value(SecretId='encrypted-replica')['SecretString']=='sensitive-original-payload'
    api.replicate_secret_to_regions(SecretId=secret['ARN'],AddReplicaRegions=[{'Region':'eu-west-1','KmsKeyId':regional_key}])
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    for target in [api,replica,other]:assert target.get_secret_value(SecretId='encrypted-replica')['SecretString']=='sensitive-updated-payload'


def test_forced_replica_encryption_failure_restores_unrelated_secret_and_ciphertext_is_region_bound(emulator):
    _,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_SECRETS_BINARY'))
    api=client(endpoint,'secretsmanager');replica=client(endpoint,'secretsmanager',region='eu-west-1')
    kms=client(endpoint,'kms');key=kms.create_key(MultiRegion=True)['KeyMetadata']['KeyId']
    kms.replicate_key(KeyId=key,ReplicaRegion='eu-west-1')
    source=api.create_secret(Name='encrypted-conflict',SecretString='source',KmsKeyId=key)
    original=replica.create_secret(Name='encrypted-conflict',SecretString='preserved')
    result=api.replicate_secret_to_regions(SecretId=source['ARN'],AddReplicaRegions=[{'Region':'eu-west-1','KmsKeyId':'alias/missing'}],ForceOverwriteReplicaSecret=True)
    assert result['ReplicationStatus'][0]['Status']=='Failed'
    assert replica.get_secret_value(SecretId=original['ARN'])['SecretString']=='preserved'
    api.replicate_secret_to_regions(SecretId=source['ARN'],AddReplicaRegions=[{'Region':'eu-west-1','KmsKeyId':key}],ForceOverwriteReplicaSecret=True)
    regional=source['ARN'].replace(':us-east-1:',':eu-west-1:')
    with sqlite3.connect(database) as db:
        document=db.execute('SELECT document FROM secret_versions WHERE arn=?',(source['ARN'],)).fetchone()[0]
        db.execute('UPDATE secret_versions SET document=? WHERE arn=?',(document,regional))
    with pytest.raises(ClientError,match='DecryptionFailure'):replica.get_secret_value(SecretId=regional)
    assert api.get_secret_value(SecretId=source['ARN'])['SecretString']=='source'
