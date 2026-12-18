"""Scheduled Logs delivery requires both accounts to authorize S3 and KMS writes."""
import copy
import json

import pytest
from botocore.exceptions import ClientError

from test_discovered_credentials import api as account_client
from test_logs_scheduled_destination_roles import destinations, allow, policy, statuses
from test_logs_scheduled_delivery import create, history, trigger
from test_logs_scheduled_lookup import next_history, rows, update

FOREIGN = '444455556666'


@pytest.fixture
def foreign_destination(destinations, name):
    logs, iam, _, database, config, table_arn = destinations
    s3 = account_client('s3', logs.meta.endpoint_url, account=FOREIGN)
    bucket = name + '-foreign'
    s3.create_bucket(Bucket=bucket)
    config['s3Configuration'].update(
        destinationIdentifier=f's3://{bucket}/results', ownerAccountId=FOREIGN)
    write = {**allow('s3:PutObject', f'arn:aws:s3:::{bucket}/results/*'),
        'Condition': {'StringEquals': {'aws:ResourceAccount': FOREIGN}}}
    policy(iam, 'scheduled_s3', [write])
    bucket_policy = {'Version': '2012-10-17', 'Statement': [{
        **allow('s3:PutObject', f'arn:aws:s3:::{bucket}/results/*'),
        'Principal': {'AWS': config['s3Configuration']['roleArn']}}]}
    s3.put_bucket_policy(Bucket=bucket, Policy=json.dumps(bucket_policy))
    return logs, iam, s3, database, config, table_arn, bucket, write, bucket_policy


@pytest.mark.parametrize('denial', [
    'bucket_revoke', 'bucket_deny', 'bucket_role', 'bucket_prefix', 'identity_missing',
    'identity_prefix', 'identity_owner', 'owner_mismatch',
])
def test_foreign_bucket_rechecks_both_policies_and_owner(foreign_destination, name, denial):
    logs, iam, s3, database, config, table_arn, bucket, write, bucket_policy = foreign_destination
    if denial == 'bucket_deny':
        del config['s3Configuration']['ownerAccountId']
    identifier = create(logs, name, config)
    trigger(database)
    first = history(logs, identifier)
    assert statuses(first) == {'S3': 'COMPLETE', 'LOOKUP_TABLE': 'COMPLETE'}, first
    objects = s3.list_objects_v2(Bucket=bucket)['Contents']
    assert len(objects) == 1
    key = objects[0]['Key']
    assert key.startswith('results/')
    assert json.loads(s3.get_object(Bucket=bucket, Key=key)['Body'].read()) == [
        {'text': 'alpha'}, {'text': 'beta'}]

    changed = copy.deepcopy(bucket_policy)
    if denial == 'bucket_revoke':
        s3.delete_bucket_policy(Bucket=bucket)
    elif denial.startswith('bucket_'):
        if denial == 'bucket_deny':
            changed['Statement'].append({**changed['Statement'][0], 'Effect': 'Deny'})
        elif denial == 'bucket_role':
            changed['Statement'][0]['Principal']['AWS'] = config['lookupTableConfiguration']['roleArn']
        else:
            changed['Statement'][0]['Resource'] = f'arn:aws:s3:::{bucket}/elsewhere/*'
        s3.put_bucket_policy(Bucket=bucket, Policy=json.dumps(changed))
    elif denial == 'identity_missing':
        iam.delete_role_policy(RoleName='scheduled_s3', PolicyName='destination')
    elif denial.startswith('identity_'):
        changed = copy.deepcopy(write)
        if denial == 'identity_prefix':
            changed['Resource'] = f'arn:aws:s3:::{bucket}/elsewhere/*'
        else:
            changed['Condition']['StringEquals']['aws:ResourceAccount'] = '999999999999'
        policy(iam, 'scheduled_s3', [changed])
    else:
        config['s3Configuration']['ownerAccountId'] = '999999999999'
    update(logs, identifier, name, config, "fields text | filter text = 'beta'")
    trigger(database)
    second = next_history(logs, identifier, first['queryId'])
    assert statuses(second) == {'S3': 'FAILED', 'LOOKUP_TABLE': 'COMPLETE'}, second
    assert rows(logs, table_arn) == [{'text': 'beta'}]
    assert [obj['Key'] for obj in s3.list_objects_v2(Bucket=bucket)['Contents']] == [key]

    s3.put_bucket_policy(Bucket=bucket, Policy=json.dumps(bucket_policy))
    policy(iam, 'scheduled_s3', [write])
    config['s3Configuration']['ownerAccountId'] = FOREIGN
    update(logs, identifier, name, config, "fields text | filter text = 'beta'")
    trigger(database)
    third = next_history(logs, identifier, second['queryId'])
    assert statuses(third) == {'S3': 'COMPLETE', 'LOOKUP_TABLE': 'COMPLETE'}, third
    assert len(s3.list_objects_v2(Bucket=bucket)['Contents']) == 2


@pytest.mark.parametrize('key_source', ['explicit', 'bucket_default', 'bucket_key'])
@pytest.mark.parametrize('denial', ['key_policy', 'identity'])
def test_foreign_bucket_owner_key_requires_both_policies(foreign_destination, name, key_source, denial):
    logs, iam, s3, database, config, table_arn, bucket, write, _ = foreign_destination
    kms = account_client('kms', logs.meta.endpoint_url, account=FOREIGN)
    key = kms.create_key()['KeyMetadata']['Arn']
    owner = {**allow('kms:*', '*'), 'Principal': {'AWS': f'arn:aws:iam::{FOREIGN}:root'}}
    context = f'arn:aws:s3:::{bucket}' if key_source == 'bucket_key' else f'arn:aws:s3:::{bucket}/results/*'
    generate = {**allow('kms:GenerateDataKey', key), 'Condition': {
        'StringEquals': {'kms:ViaService': 's3.us-east-1.amazonaws.com'},
        'StringLike': {'kms:EncryptionContext:aws:s3:arn': context}}}
    shared = {**generate, 'Resource': '*',
        'Principal': {'AWS': config['s3Configuration']['roleArn']}}
    key_policy = {'Version': '2012-10-17', 'Statement': [owner, shared]}
    kms.put_key_policy(KeyId=key, PolicyName='default', Policy=json.dumps(key_policy))
    policy(iam, 'scheduled_s3', [write, generate])
    if key_source == 'explicit':
        config['s3Configuration']['kmsKeyId'] = key
    else:
        s3.put_bucket_encryption(Bucket=bucket, ServerSideEncryptionConfiguration={
            'Rules': [{'BucketKeyEnabled': key_source == 'bucket_key',
                'ApplyServerSideEncryptionByDefault': {
                    'SSEAlgorithm': 'aws:kms', 'KMSMasterKeyID': key}}]})
    identifier = create(logs, name, config)
    trigger(database)
    first = history(logs, identifier)
    assert statuses(first) == {'S3': 'COMPLETE', 'LOOKUP_TABLE': 'COMPLETE'}, first
    objects = s3.list_objects_v2(Bucket=bucket)['Contents']
    assert len(objects) == 1
    target = {'Bucket': bucket, 'Key': objects[0]['Key']}
    result = s3.get_object(**target)
    assert result['SSEKMSKeyId'] == key
    assert result['ServerSideEncryption'] == 'aws:kms'
    assert result['BucketKeyEnabled'] == (key_source == 'bucket_key')
    assert json.loads(result['Body'].read()) == [{'text': 'alpha'}, {'text': 'beta'}]

    if denial == 'key_policy':
        kms.put_key_policy(KeyId=key, PolicyName='default', Policy=json.dumps({
            'Version': '2012-10-17', 'Statement': [owner]}))
    else:
        policy(iam, 'scheduled_s3', [write])
    update(logs, identifier, name, config, "fields text | filter text = 'beta'")
    trigger(database)
    second = next_history(logs, identifier, first['queryId'])
    assert statuses(second) == {'S3': 'FAILED', 'LOOKUP_TABLE': 'COMPLETE'}, second
    assert rows(logs, table_arn) == [{'text': 'beta'}]
    assert [obj['Key'] for obj in s3.list_objects_v2(Bucket=bucket)['Contents']] == [target['Key']]

    kms.put_key_policy(KeyId=key, PolicyName='default', Policy=json.dumps(key_policy))
    policy(iam, 'scheduled_s3', [write, generate])
    trigger(database)
    third = next_history(logs, identifier, second['queryId'])
    assert statuses(third) == {'S3': 'COMPLETE', 'LOOKUP_TABLE': 'COMPLETE'}, third
    assert len(s3.list_objects_v2(Bucket=bucket)['Contents']) == 2


@pytest.mark.parametrize('key_source', ['explicit', 'bucket_default', 'bucket_key', 'query_account'])
def test_third_account_key_separates_delivery_and_bucket_owner_reads(foreign_destination, name, key_source, emulator):
    logs, iam, s3, database, config, table_arn, bucket, write, _ = foreign_destination
    key_account = '000000000000' if key_source == 'query_account' else '777788889999'
    kms = account_client('kms', logs.meta.endpoint_url, account=key_account)
    key = kms.create_key()['KeyMetadata']['Arn']
    owner = {**allow('kms:*', '*'), 'Principal': {'AWS': f'arn:aws:iam::{key_account}:root'}}
    context = f'arn:aws:s3:::{bucket}' if key_source == 'bucket_key' else f'arn:aws:s3:::{bucket}/results/*'
    generate = {**allow('kms:GenerateDataKey', key), 'Condition': {
        'StringEquals': {'kms:ViaService': 's3.us-east-1.amazonaws.com'},
        'StringLike': {'kms:EncryptionContext:aws:s3:arn': context}}}
    shared = {**generate, 'Resource': '*',
        'Principal': {'AWS': config['s3Configuration']['roleArn']}}
    key_policy = {'Version': '2012-10-17', 'Statement': [owner, shared]}
    kms.put_key_policy(KeyId=key, PolicyName='default', Policy=json.dumps(key_policy))
    policy(iam, 'scheduled_s3', [write, generate])
    if key_source in ('explicit', 'query_account'):
        config['s3Configuration']['kmsKeyId'] = key
    else:
        s3.put_bucket_encryption(Bucket=bucket, ServerSideEncryptionConfiguration={
            'Rules': [{'BucketKeyEnabled': key_source == 'bucket_key', 'ApplyServerSideEncryptionByDefault': {
                'SSEAlgorithm': 'aws:kms', 'KMSMasterKeyID': key}}]})
    identifier = create(logs, name, config)
    trigger(database)
    first = history(logs, identifier)
    assert statuses(first) == {'S3': 'COMPLETE', 'LOOKUP_TABLE': 'COMPLETE'}, first
    objects = s3.list_objects_v2(Bucket=bucket)['Contents']
    assert len(objects) == 1
    target = {'Bucket': bucket, 'Key': objects[0]['Key']}
    with pytest.raises(ClientError, match='AccessDenied'):
        s3.get_object(**target)

    decrypt = {**allow('kms:Decrypt', '*'),
        'Principal': {'AWS': f'arn:aws:iam::{FOREIGN}:root'}, 'Condition': generate['Condition']}
    readable_policy = {**key_policy, 'Statement': [owner, shared, decrypt]}
    kms.put_key_policy(KeyId=key, PolicyName='default', Policy=json.dumps(readable_policy))
    emulator.stop()
    emulator()
    result = s3.get_object(**target)
    assert result['SSEKMSKeyId'] == key
    assert result['ServerSideEncryption'] == 'aws:kms'
    body = result['Body'].read()
    assert json.loads(body) == [{'text': 'alpha'}, {'text': 'beta'}]

    kms.put_key_policy(KeyId=key, PolicyName='default', Policy=json.dumps(key_policy))
    with pytest.raises(ClientError, match='AccessDenied'):
        s3.get_object(**target)
    with pytest.raises(ClientError, match='AccessDenied'):
        s3.get_object(**target, Range='bytes=0-3')
    kms.put_key_policy(KeyId=key, PolicyName='default', Policy=json.dumps(readable_policy))
    assert s3.get_object(**target)['Body'].read() == body
    assert s3.get_object(**target, Range='bytes=0-3')['Body'].read() == body[:4]

    remaining = [owner, decrypt]
    if key_source == 'query_account':
        # The owner root statement delegates to IAM in the query account.
        remaining.append({**shared, 'Effect': 'Deny'})
    kms.put_key_policy(KeyId=key, PolicyName='default', Policy=json.dumps({
        'Version': '2012-10-17', 'Statement': remaining}))
    update(logs, identifier, name, config, "fields text | filter text = 'beta'")
    trigger(database)
    second = next_history(logs, identifier, first['queryId'])
    assert statuses(second) == {'S3': 'FAILED', 'LOOKUP_TABLE': 'COMPLETE'}, second
    assert rows(logs, table_arn) == [{'text': 'beta'}]
    assert [obj['Key'] for obj in s3.list_objects_v2(Bucket=bucket)['Contents']] == [target['Key']]
    assert s3.get_object(**target)['Body'].read() == body

    kms.put_key_policy(KeyId=key, PolicyName='default', Policy=json.dumps(readable_policy))
    trigger(database)
    third = next_history(logs, identifier, second['queryId'])
    assert statuses(third) == {'S3': 'COMPLETE', 'LOOKUP_TABLE': 'COMPLETE'}, third
    assert len(s3.list_objects_v2(Bucket=bucket)['Contents']) == 2


def test_foreign_bucket_requires_a_resolved_role(emulator, name):
    from test_logs import client, setup
    from test_logs_insights import put
    from test_logs_scheduled_delivery import destination

    _, endpoint, database = emulator()
    logs = client(endpoint)
    setup(logs, name)
    put(logs, name, [{'text': 'local'}])
    s3 = account_client('s3', endpoint, account=FOREIGN)
    s3.create_bucket(Bucket=name)
    config = destination(name)
    config['s3Configuration']['ownerAccountId'] = FOREIGN
    identifier = create(logs, name, config)
    trigger(database)
    result = history(logs, identifier)
    assert statuses(result) == {'S3': 'FAILED'}, result
    assert s3.list_objects_v2(Bucket=name)['KeyCount'] == 0
