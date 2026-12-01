import os
import sqlite3

import pytest
import requests
from botocore.exceptions import ClientError

from test_sns import client


def start(emulator):
    return emulator(executable=os.environ.get('AWS_MOCK_SECRETS_BINARY'))


def test_batch_values_partial_errors_access_dates_and_isolation(emulator):
    process, endpoint, _ = start(emulator)
    api = client(endpoint, 'secretsmanager')
    first = api.create_secret(Name='first', SecretString='old')
    latest = api.put_secret_value(SecretId='first', SecretString='new')
    binary = api.create_secret(Name='binary', SecretBinary=b'\x00\xffbinary')
    api.create_secret(Name='no-value')
    api.create_secret(Name='deleted', SecretString='must not leak')
    api.delete_secret(SecretId='deleted', RecoveryWindowInDays=7)
    other = client(endpoint, 'secretsmanager', account='111111111111')
    other_arn = other.create_secret(Name='foreign', SecretString='other account')['ARN']
    ids = [first['ARN'], 'missing', 'binary', 'no-value', 'deleted', other_arn]
    result = api.batch_get_secret_value(SecretIdList=ids)
    values = {v['Name']: v for v in result['SecretValues']}
    assert values['first']['SecretString'] == 'new'
    assert values['first']['VersionId'] == latest['VersionId']
    assert values['first']['VersionStages'] == ['AWSCURRENT']
    assert values['binary']['SecretBinary'] == b'\x00\xffbinary'
    assert values['binary']['VersionId'] == binary['VersionId']
    assert {v['SecretId']: v['ErrorCode'] for v in result['Errors']} == {
        'missing': 'ResourceNotFoundException', 'no-value': 'ResourceNotFoundException',
        'deleted': 'InvalidRequestException', other_arn: 'ResourceNotFoundException'}
    versions = api.list_secret_version_ids(SecretId='first')['Versions']
    assert {v['VersionId'] for v in versions if 'LastAccessedDate' in v} == {latest['VersionId']}
    assert 'LastAccessedDate' not in api.describe_secret(SecretId='deleted')
    assert 'LastAccessedDate' not in other.describe_secret(SecretId=other_arn)
    assert client(endpoint, 'secretsmanager', region='eu-west-1').batch_get_secret_value(SecretIdList=[first['ARN']])['SecretValues'] == []
    process.kill(); process.wait(timeout=10); start(emulator)
    result = api.batch_get_secret_value(SecretIdList=['first', 'binary'])
    assert {v['Name']: v for v in result['SecretValues']} == values


def test_batch_filters_page_before_accessing_values_and_continue_after_errors(emulator):
    process, endpoint, state = start(emulator)
    api = client(endpoint, 'secretsmanager')
    for name in ['prefix-a', 'prefix-b', 'prefix-c', 'prefix-d', 'prefix-e']:
        api.create_secret(Name=name, **({} if name == 'prefix-b' else {'SecretString': name}))
    api.create_secret(Name='excluded', SecretString='hidden')
    api.create_secret(Name='prefix-deleted', SecretString='hidden')
    api.delete_secret(SecretId='prefix-deleted', RecoveryWindowInDays=7)
    with sqlite3.connect(state) as db:
        db.execute("UPDATE secrets SET document=json_set(document,'$.CreatedDate',1700000000)")
    options = {'Filters': [{'Key': 'name', 'Values': ['prefix-']}], 'MaxResults': 2}
    first = api.batch_get_secret_value(**options)
    assert [v['Name'] for v in first['SecretValues']] == ['prefix-a']
    assert first['Errors'][0]['ErrorCode'] == 'ResourceNotFoundException'
    assert first['Errors'][0]['SecretId'] == api.describe_secret(SecretId='prefix-b')['ARN']
    assert 'NextToken' in first
    for name in ['prefix-c', 'prefix-d', 'prefix-e', 'excluded', 'prefix-deleted']:
        assert 'LastAccessedDate' not in api.describe_secret(SecretId=name)
    process.kill(); process.wait(timeout=10); start(emulator)
    second = api.batch_get_secret_value(**options, NextToken=first['NextToken'])
    assert [v['Name'] for v in second['SecretValues']] == ['prefix-c', 'prefix-d']
    assert second['Errors'] == []
    last = api.batch_get_secret_value(**options, NextToken=second['NextToken'])
    assert [v['Name'] for v in last['SecretValues']] == ['prefix-e']
    assert 'NextToken' not in last
    assert api.batch_get_secret_value(**options, NextToken='999')['SecretValues'] == []
    assert api.batch_get_secret_value(Filters=[{'Key': 'name', 'Values': ['absent']}])['SecretValues'] == []
    assert len(api.batch_get_secret_value(Filters=[])['SecretValues']) == 5


def test_batch_failed_metadata_writes_rollback_only_the_failed_entry(emulator):
    _, endpoint, state = start(emulator)
    api = client(endpoint, 'secretsmanager')
    for name in ['before', 'rejected', 'after']:
        api.create_secret(Name=name, SecretString=name)
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER reject_one_read BEFORE UPDATE ON secrets WHEN OLD.name='rejected' BEGIN SELECT RAISE(ABORT,'injected metadata failure'); END")
    result = api.batch_get_secret_value(SecretIdList=['before', 'rejected', 'after'])
    assert [v['Name'] for v in result['SecretValues']] == ['before', 'after']
    assert result['Errors'][0]['SecretId'] == 'rejected'
    assert result['Errors'][0]['ErrorCode'] == 'InternalServiceError'
    assert 'LastAccessedDate' not in api.describe_secret(SecretId='rejected')
    assert 'LastAccessedDate' not in api.list_secret_version_ids(SecretId='rejected')['Versions'][0]
    assert all('LastAccessedDate' in api.describe_secret(SecretId=name) for name in ['before', 'after'])
    with sqlite3.connect(state) as db:
        db.execute('DROP TRIGGER reject_one_read')
    assert api.batch_get_secret_value(SecretIdList=['rejected'])['Errors'] == []


def test_batch_kms_failure_does_not_discard_successful_entries(emulator):
    _, endpoint, _ = start(emulator)
    if 'kms' not in requests.get(endpoint + '/health', timeout=5).json()['services']:
        pytest.skip('KMS is not selected')
    api = client(endpoint, 'secretsmanager')
    kms = client(endpoint, 'kms')
    key = kms.create_key()['KeyMetadata']['KeyId']
    api.create_secret(Name='encrypted', SecretString='protected', KmsKeyId=key)
    api.create_secret(Name='plain', SecretString='readable')
    kms.disable_key(KeyId=key)
    result = api.batch_get_secret_value(SecretIdList=['encrypted', 'plain'])
    assert [v['SecretString'] for v in result['SecretValues']] == ['readable']
    assert result['Errors'][0]['ErrorCode'] == 'DecryptionFailure'
    assert 'LastAccessedDate' not in api.describe_secret(SecretId='encrypted')
    kms.enable_key(KeyId=key)
    assert api.batch_get_secret_value(SecretIdList=['encrypted'])['SecretValues'][0]['SecretString'] == 'protected'


def test_all_filters_share_word_prefixes_and_negation_between_list_and_batch(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'secretsmanager')
    api.create_secret(Name='appDatabase99', SecretString='one', Description='Production credentials', Tags=[{'Key': 'TeamName', 'Value': 'PlatformOps'}])
    api.create_secret(Name='other', SecretString='two', Description='Development')
    for value, expected in [('database', {'appDatabase99'}), ('9', {'appDatabase99'}),
                            ('CREDENTIAL', {'appDatabase99'}), ('ops', {'appDatabase99'}),
                            ('name', {'appDatabase99'}), ('base', set()),
                            ('missing-Production', {'appDatabase99'}), ('!platform', {'other'}),
                            ('', {'other', 'appDatabase99'})]:
        filters = [{'Key': 'all', 'Values': [value]}]
        assert {v['Name'] for v in api.list_secrets(Filters=filters)['SecretList']} == expected
        assert {v['Name'] for v in api.batch_get_secret_value(Filters=filters)['SecretValues']} == expected
    filters = [{'Key': 'all', 'Values': ['database', 'other']}, {'Key': 'description', 'Values': ['!Production']}]
    assert [v['Name'] for v in api.batch_get_secret_value(Filters=filters)['SecretValues']] == ['other']


@pytest.mark.parametrize('payload,code', [
    ({}, 'InvalidParameterException'),
    ({'SecretIdList': ['x'], 'Filters': []}, 'InvalidParameterException'),
    ({'SecretIdList': []}, 'InvalidParameterException'),
    ({'SecretIdList': ['x'] * 21}, 'InvalidParameterException'),
    ({'SecretIdList': ['x', 'x']}, 'InvalidParameterException'),
    ({'SecretIdList': [None]}, 'InvalidParameterException'),
    ({'SecretIdList': ['x'], 'MaxResults': 1}, 'InvalidParameterException'),
    ({'SecretIdList': ['x'], 'NextToken': '1'}, 'InvalidParameterException'),
    ({'Filters': [], 'MaxResults': 21}, 'InvalidParameterException'),
    ({'Filters': [], 'MaxResults': 0}, 'InvalidParameterException'),
    ({'Filters': [], 'MaxResults': '2'}, 'InvalidParameterException'),
    ({'Filters': [], 'NextToken': '-1'}, 'InvalidNextTokenException'),
    ({'Filters': [], 'NextToken': 'not-a-token'}, 'InvalidNextTokenException'),
    ({'Filters': [], 'NextToken': 1}, 'InvalidNextTokenException'),
    ({'Filters': [{'Key': 'invalid', 'Values': ['x']}]}, 'InvalidParameterException'),
    ({'Filters': [{'Key': 'name', 'Values': []}]}, 'InvalidParameterException'),
    ({'Filters': [{'Key': 'name', 'Values': ['x']}] * 11}, 'InvalidParameterException'),
])
def test_batch_validates_inputs_even_on_empty_catalog(emulator, payload, code):
    _, endpoint, _ = start(emulator)
    response = requests.post(endpoint, json=payload, headers={
        'Content-Type': 'application/x-amz-json-1.1',
        'X-Amz-Target': 'secretsmanager.BatchGetSecretValue'}, timeout=5)
    assert response.status_code == 400, response.text
    assert response.json()['__type'] == code


def test_duplicate_batch_ids_fail_before_any_value_is_read(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'secretsmanager')
    api.create_secret(Name='duplicate', SecretString='private')
    with pytest.raises(ClientError, match='InvalidParameterException'):
        api.batch_get_secret_value(SecretIdList=['duplicate', 'duplicate'])
    assert 'LastAccessedDate' not in api.describe_secret(SecretId='duplicate')
    assert 'LastAccessedDate' not in api.list_secret_version_ids(SecretId='duplicate')['Versions'][0]
