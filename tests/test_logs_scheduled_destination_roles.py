"""Scheduled destinations authorize each write with their own Logs service role."""
import copy
import json

import pytest
from botocore.exceptions import ClientError

from test_discovered_logs import services
from test_logs import client, setup
from test_logs_authorization import arn, owners
from test_logs_scheduled_unmask import run
from test_logs_insights import put
from test_logs_scheduled_delivery import create, history, service, trigger
from test_logs_scheduled_lookup import next_history, rows, update


def trust(principal='logs.amazonaws.com'):
    return json.dumps({'Version': '2012-10-17', 'Statement': [{
        'Effect': 'Allow', 'Principal': {'Service': principal},
        'Action': 'sts:AssumeRole'}]})


def policy(iam, name, statements):
    iam.put_role_policy(RoleName=name, PolicyName='destination',
        PolicyDocument=json.dumps({'Version': '2012-10-17', 'Statement': statements}))


def allow(action, resource):
    return {'Effect': 'Allow', 'Action': action, 'Resource': resource}


@pytest.fixture
def destinations(emulator, name):
    _, endpoint, database = emulator()
    api = client(endpoint)
    iam = service(endpoint, 'iam')
    s3 = service(endpoint, 's3')
    account = service(endpoint, 'sts').get_caller_identity()['Account']
    setup(api, name)
    put(api, name, [{'text': 'alpha'}, {'text': 'beta'}])
    s3.create_bucket(Bucket=name)
    table = name.replace('-', '_')
    table_arn = f'arn:aws:logs:us-east-1:{account}:lookup-table:{table}'
    roles = {}
    for role in ['scheduled_s3', 'scheduled_lookup']:
        roles[role] = iam.create_role(RoleName=role,
            AssumeRolePolicyDocument=trust())['Role']['Arn']
    policy(iam, 'scheduled_s3', [allow('s3:PutObject', f'arn:aws:s3:::{name}/results/*')])
    policy(iam, 'scheduled_lookup', [
        allow(['logs:CreateLookupTable', 'logs:UpdateLookupTable'], table_arn),
        allow('logs:GetQueryResults', '*')])
    config = {
        's3Configuration': {'destinationIdentifier': f's3://{name}/results',
            'roleArn': roles['scheduled_s3'], 'ownerAccountId': account},
        'lookupTableConfiguration': {'tableName': table,
            'roleArn': roles['scheduled_lookup']},
    }
    return api, iam, s3, database, config, table_arn


def statuses(run):
    assert run['executionStatus'] == 'Complete', run
    return {item['destinationType']: item['status'] for item in run['destinations']}


@pytest.mark.parametrize('key_source', ['explicit', 'bucket_default', 'bucket_key'])
@pytest.mark.parametrize('denial', ['missing', 'key_scope', 'via_service', 'context', 'deny', 'disabled'])
def test_scheduled_s3_kms_permissions_and_key_state(destinations, name, key_source, denial):
    api, iam, s3, database, config, table_arn = destinations
    kms = service(api.meta.endpoint_url, 'kms')
    key = kms.create_key()['KeyMetadata']['Arn']
    default_key = key
    if key_source == 'explicit':
        config['s3Configuration']['kmsKeyId'] = key
        # An explicit destination key overrides even an unusable bucket default.
        default_key = kms.create_key()['KeyMetadata']['Arn']
        kms.disable_key(KeyId=default_key)
    s3.put_bucket_encryption(Bucket=name, ServerSideEncryptionConfiguration={
        'Rules': [{'BucketKeyEnabled': key_source == 'bucket_key', 'ApplyServerSideEncryptionByDefault': {
            'SSEAlgorithm': 'aws:kms', 'KMSMasterKeyID': default_key}}]})
    write = {**allow('s3:PutObject', f'arn:aws:s3:::{name}/results/*'),
        'Condition': {'StringEquals': {
            'aws:ResourceAccount': config['s3Configuration']['ownerAccountId']}}}
    context = f'arn:aws:s3:::{name}' if key_source == 'bucket_key' else f'arn:aws:s3:::{name}/results/*'
    generate = {**allow('kms:GenerateDataKey', key), 'Condition': {
        'StringEquals': {'kms:ViaService': 's3.us-east-1.amazonaws.com'},
        'StringLike': {'kms:EncryptionContext:aws:s3:arn': context}}}
    policy(iam, 'scheduled_s3', [write, generate])
    identifier = create(api, name, config)
    trigger(database)
    first = history(api, identifier)
    assert statuses(first) == {'S3': 'COMPLETE', 'LOOKUP_TABLE': 'COMPLETE'}, first
    assert rows(api, table_arn) == [{'text': 'alpha'}, {'text': 'beta'}]
    objects = s3.list_objects_v2(Bucket=name)['Contents']
    assert len(objects) == 1
    target = {'Bucket': name, 'Key': objects[0]['Key']}
    assert target['Key'].startswith('results/')
    for result in [s3.head_object(**target), s3.get_object(**target)]:
        assert result['ServerSideEncryption'] == 'aws:kms'
        assert result['SSEKMSKeyId'] == key
        assert result['BucketKeyEnabled'] == (key_source == 'bucket_key')
        if 'Body' in result:
            assert json.loads(result['Body'].read()) == [{'text': 'alpha'}, {'text': 'beta'}]

    changed = copy.deepcopy(generate)
    statements = [write, changed]
    if denial == 'missing':
        statements = [write]
    elif denial == 'key_scope':
        changed['Resource'] = kms.create_key()['KeyMetadata']['Arn']
    elif denial == 'via_service':
        changed['Condition']['StringEquals']['kms:ViaService'] = 'logs.us-east-1.amazonaws.com'
    elif denial == 'context':
        changed['Condition']['StringLike']['kms:EncryptionContext:aws:s3:arn'] = f'arn:aws:s3:::{name}/elsewhere/*'
    elif denial == 'deny':
        statements.append({**allow('kms:GenerateDataKey', key), 'Effect': 'Deny'})
    else:
        kms.disable_key(KeyId=key)
        with pytest.raises(ClientError):
            s3.get_object(**target)
    policy(iam, 'scheduled_s3', statements)
    update(api, identifier, name, config, "fields text | filter text = 'beta'")
    trigger(database)
    second = next_history(api, identifier, first['queryId'])
    assert statuses(second) == {'S3': 'FAILED', 'LOOKUP_TABLE': 'COMPLETE'}, second
    assert rows(api, table_arn) == [{'text': 'beta'}]
    assert [obj['Key'] for obj in s3.list_objects_v2(Bucket=name)['Contents']] == [target['Key']]

    if denial == 'disabled':
        kms.enable_key(KeyId=key)
    policy(iam, 'scheduled_s3', [write, generate])
    trigger(database)
    third = next_history(api, identifier, second['queryId'])
    assert statuses(third) == {'S3': 'COMPLETE', 'LOOKUP_TABLE': 'COMPLETE'}, third
    objects = s3.list_objects_v2(Bucket=name)['Contents']
    assert len(objects) == 2
    for obj in objects:
        result = s3.get_object(Bucket=name, Key=obj['Key'])
        assert result['ServerSideEncryption'] == 'aws:kms'
        assert result['SSEKMSKeyId'] == key
        assert json.loads(result['Body'].read()) == (
            [{'text': 'alpha'}, {'text': 'beta'}] if obj['Key'] == target['Key'] else [{'text': 'beta'}])


def test_destination_roles_allow_scoped_create_and_update(destinations, name):
    api, iam, s3, database, config, table_arn = destinations
    policy(iam, 'scheduled_s3', [{**allow('s3:PutObject', f'arn:aws:s3:::{name}/results/*'),
        'Condition': {'StringEquals': {'aws:ResourceAccount': config['s3Configuration']['ownerAccountId']}}}])
    arn = create(api, name, config)
    trigger(database)
    first = history(api, arn)
    assert statuses(first) == {'S3': 'COMPLETE', 'LOOKUP_TABLE': 'COMPLETE'}, first
    assert rows(api, table_arn) == [{'text': 'alpha'}, {'text': 'beta'}]
    # Once the table exists only UpdateLookupTable is needed on its exact ARN.
    policy(iam, 'scheduled_lookup', [allow('logs:UpdateLookupTable', table_arn),
        allow('logs:GetQueryResults', '*')])
    update(api, arn, name, config, "fields text | filter text = 'beta'")
    trigger(database)
    second = next_history(api, arn, first['queryId'])
    assert statuses(second) == {'S3': 'COMPLETE', 'LOOKUP_TABLE': 'COMPLETE'}, second
    assert rows(api, table_arn) == [{'text': 'beta'}]
    objects = s3.list_objects_v2(Bucket=name)['Contents']
    assert len(objects) == 2
    assert all(obj['Key'].startswith('results/') for obj in objects)
    bodies = [json.loads(s3.get_object(Bucket=name, Key=obj['Key'])['Body'].read())
              for obj in objects]
    assert [{'text': 'alpha'}, {'text': 'beta'}] in bodies
    assert [{'text': 'beta'}] in bodies


@pytest.mark.parametrize('denial', ['table_scope', 'get_results', 'create'])
def test_lookup_create_denial_does_not_block_s3(destinations, name, denial):
    api, iam, s3, database, config, table_arn = destinations
    statements = [allow('logs:CreateLookupTable',
                        table_arn + '_other' if denial == 'table_scope' else table_arn)]
    if denial != 'get_results':
        statements.append(allow('logs:GetQueryResults', '*'))
    if denial == 'create':
        statements[0]['Action'] = 'logs:UpdateLookupTable'
    policy(iam, 'scheduled_lookup', statements)
    arn = create(api, name, config)
    trigger(database)
    run = history(api, arn)
    assert statuses(run) == {'S3': 'COMPLETE', 'LOOKUP_TABLE': 'FAILED'}, run
    assert api.describe_lookup_tables()['lookupTables'] == []
    assert len(s3.list_objects_v2(Bucket=name)['Contents']) == 1


@pytest.mark.parametrize('denial', [
    's3_account', 's3_prefix', 's3_deny', 's3_trust', 'lookup_scope', 'lookup_update',
    'lookup_get_results', 'lookup_trust',
])
def test_destination_permission_changes_are_independent(destinations, name, denial):
    api, iam, s3, database, config, table_arn = destinations
    arn = create(api, name, config)
    trigger(database)
    first = history(api, arn)
    assert statuses(first) == {'S3': 'COMPLETE', 'LOOKUP_TABLE': 'COMPLETE'}, first
    original = api.get_lookup_table(lookupTableArn=table_arn)['tableBody']
    if denial == 's3_account':
        policy(iam, 'scheduled_s3', [{**allow('s3:PutObject', '*'),
            'Condition': {'StringEquals': {'aws:ResourceAccount': '999999999999'}}}])
    elif denial == 's3_prefix':
        policy(iam, 'scheduled_s3', [allow('s3:PutObject', f'arn:aws:s3:::{name}/elsewhere/*')])
    elif denial == 's3_deny':
        policy(iam, 'scheduled_s3', [allow('s3:PutObject', '*'),
            {'Effect': 'Deny', 'Action': 's3:PutObject',
             'Resource': f'arn:aws:s3:::{name}/results/*'}])
    elif denial.endswith('_trust'):
        role = 'scheduled_s3' if denial == 's3_trust' else 'scheduled_lookup'
        iam.update_assume_role_policy(RoleName=role,
            PolicyDocument=trust('lambda.amazonaws.com'))
    else:
        statements = [allow('logs:CreateLookupTable' if denial == 'lookup_update'
                            else 'logs:UpdateLookupTable',
                            table_arn + '_other' if denial == 'lookup_scope' else table_arn)]
        if denial != 'lookup_get_results':
            statements.append(allow('logs:GetQueryResults', '*'))
        policy(iam, 'scheduled_lookup', statements)
    update(api, arn, name, config, "fields text | filter text = 'beta'")
    trigger(database)
    second = next_history(api, arn, first['queryId'])
    s3_failed = denial.startswith('s3_')
    assert statuses(second) == {
        'S3': 'FAILED' if s3_failed else 'COMPLETE',
        'LOOKUP_TABLE': 'COMPLETE' if s3_failed else 'FAILED'}, second
    assert len(s3.list_objects_v2(Bucket=name)['Contents']) == (1 if s3_failed else 2)
    if s3_failed:
        assert rows(api, table_arn) == [{'text': 'beta'}]
    else:
        assert api.get_lookup_table(lookupTableArn=table_arn)['tableBody'] == original
    # Restoring trust must make the next run deliver again with the same role ARN.
    if denial.endswith('_trust'):
        iam.update_assume_role_policy(RoleName=role, PolicyDocument=trust())
        trigger(database)
        third = next_history(api, arn, second['queryId'])
        assert statuses(third) == {'S3': 'COMPLETE', 'LOOKUP_TABLE': 'COMPLETE'}, third
        assert rows(api, table_arn) == [{'text': 'beta'}]


def test_lookup_refresh_rechecks_destination_results_permission(owners, name):
    logs, iam = owners['logs'], owners['iam']
    setup(logs, name)
    put(logs, name, [{'text': 'first'}])
    query = iam.create_role(RoleName='query', AssumeRolePolicyDocument=trust())['Role']['Arn']
    delivery = iam.create_role(RoleName='delivery', AssumeRolePolicyDocument=trust())['Role']['Arn']
    policy(iam, 'query', [allow(['logs:StartQuery', 'logs:GetQueryResults'], arn(name) + ':*')])
    table = name.replace('-', '_')
    writes = allow(['logs:CreateLookupTable', 'logs:UpdateLookupTable'], '*')
    policy(iam, 'delivery', [writes, allow('logs:GetQueryResults', '*')])
    identifier = logs.create_scheduled_query(name=name, queryLanguage='CWLI',
        queryString='fields text', logGroupIdentifiers=[name], startTimeOffset=3600,
        scheduleExpression='cron(0 0 1 1 ? 2199)', executionRoleArn=query,
        destinationConfiguration={'lookupTableConfiguration': {
            'tableName': table, 'roleArn': delivery}})['scheduledQueryArn']
    first = run(owners, identifier)
    assert statuses(first) == {'LOOKUP_TABLE': 'COMPLETE'}, first
    table_arn = first['destinations'][0]['processedIdentifier']
    put(logs, name, [{'text': 'second'}])
    policy(iam, 'delivery', [writes])
    second = run(owners, identifier)
    assert statuses(second) == {'LOOKUP_TABLE': 'FAILED'}, second
    assert rows(logs, table_arn) == [{'text': 'first'}]
