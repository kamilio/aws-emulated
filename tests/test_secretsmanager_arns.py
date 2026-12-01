import os

import pytest
import requests

from test_rds import error
from test_sns import client


@pytest.mark.parametrize('region,partition', [('us-east-1', 'aws'), ('us-gov-west-1', 'aws-us-gov'), ('cn-north-1', 'aws-cn')])
def test_partial_arn_lifecycle_keeps_full_identity_and_scope(emulator, region, partition):
    binary = os.environ.get('AWS_MOCK_SECRETS_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint, 'secretsmanager', region=region)
    name = 'application/nested/database'
    created = api.create_secret(Name=name, SecretString='initial')
    arn = created['ARN']
    partial = arn[:-7]
    assert partial == f'arn:{partition}:secretsmanager:{region}:000000000000:secret:{name}'
    assert api.get_secret_value(SecretId=partial)['SecretString'] == 'initial'
    assert api.describe_secret(SecretId=partial)['ARN'] == arn
    assert api.batch_get_secret_value(SecretIdList=[partial])['SecretValues'][0]['ARN'] == arn
    second = api.put_secret_value(SecretId=partial, SecretString='updated')
    assert second['ARN'] == arn
    api.update_secret(SecretId=partial, Description='via partial ARN')
    api.tag_resource(SecretId=partial, Tags=[{'Key': 'app', 'Value': 'local'}])
    assert api.describe_secret(SecretId=arn)['Description'] == 'via partial ARN'
    assert api.describe_secret(SecretId=arn)['Tags'] == [{'Key': 'app', 'Value': 'local'}]
    assert api.get_secret_value(SecretId=partial, VersionStage='AWSPREVIOUS')['VersionId'] == created['VersionId']
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    assert api.get_secret_value(SecretId=partial)['VersionId'] == second['VersionId']
    for invalid in [partial.replace(':000000000000:', ':111111111111:'),
                    partial.replace(f':{region}:', ':eu-west-1:'),
                    partial.replace(':secretsmanager:', ':ssm:'),
                    partial.replace(f'arn:{partition}:', 'arn:invalid:'),
                    partial[:-1], partial + '-wrong-suffix']:
        error('ResourceNotFoundException', api.get_secret_value, SecretId=invalid)
    other = client(endpoint, 'secretsmanager', account='111111111111', region=region)
    other.create_secret(Name=name, SecretString='private other account')
    error('ResourceNotFoundException', other.get_secret_value, SecretId=partial)
    api.delete_secret(SecretId=partial, RecoveryWindowInDays=7)
    error('InvalidRequestException', api.get_secret_value, SecretId=partial)
    api.restore_secret(SecretId=partial)
    assert api.get_secret_value(SecretId=partial)['SecretString'] == 'updated'
    api.delete_secret(SecretId=partial, ForceDeleteWithoutRecovery=True)
    error('ResourceNotFoundException', api.describe_secret, SecretId=partial)
    assert other.get_secret_value(SecretId=name)['SecretString'] == 'private other account'


def test_exact_full_arn_wins_over_another_secrets_partial_arn(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_SECRETS_BINARY'))
    api = client(endpoint, 'secretsmanager')
    original = api.create_secret(Name='original', SecretString='first')
    collision = api.create_secret(Name=original['ARN'].split(':secret:')[1], SecretString='second')
    assert collision['ARN'][:-7] == original['ARN']
    assert api.get_secret_value(SecretId=original['ARN'])['SecretString'] == 'first'
    assert api.get_secret_value(SecretId=collision['ARN'])['SecretString'] == 'second'
    api.put_secret_value(SecretId=original['ARN'], SecretString='changed first')
    assert api.get_secret_value(SecretId=collision['ARN'])['SecretString'] == 'second'
    assert api.describe_secret(SecretId=original['ARN'])['Name'] == 'original'


def test_partial_arn_decrypts_with_the_stored_full_arn_context(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_SECRETS_BINARY'))
    if 'kms' not in requests.get(endpoint + '/health', timeout=5).json()['services']:
        pytest.skip('KMS is not selected')
    api = client(endpoint, 'secretsmanager')
    kms = client(endpoint, 'kms')
    key = kms.create_key()['KeyMetadata']['KeyId']
    created = api.create_secret(Name='encrypted-arn', SecretString='protected', KmsKeyId=key)
    partial = created['ARN'][:-7]
    assert api.get_secret_value(SecretId=partial)['SecretString'] == 'protected'
    api.put_secret_value(SecretId=partial, SecretBinary=b'\x00\xffciphertext')
    assert api.batch_get_secret_value(SecretIdList=[partial])['SecretValues'][0]['SecretBinary'] == b'\x00\xffciphertext'
