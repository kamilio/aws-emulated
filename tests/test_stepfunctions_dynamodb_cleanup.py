import json

import pytest

from test_sns import client as service
from test_stepfunctions import client, machine, start, finished, history


def task(operation, parameters, **options):
    return dict(Type='Task', Resource='arn:aws:states:::aws-sdk:dynamodb:' + operation,
                Parameters=parameters, **options)


def setup(endpoint):
    ddb = service(endpoint, 'dynamodb')
    ddb.create_table(TableName='records', BillingMode='PAY_PER_REQUEST',
        KeySchema=[{'AttributeName': 'pk', 'KeyType': 'HASH'},
                   {'AttributeName': 'sk', 'KeyType': 'RANGE'}],
        AttributeDefinitions=[{'AttributeName': 'pk', 'AttributeType': 'S'},
                              {'AttributeName': 'sk', 'AttributeType': 'S'}])
    items = [{'pk': {'S': 'cleanup'}, 'sk': {'S': str(i)},
              'value': {'N': str(i)}} for i in range(5)]
    for item in items:
        ddb.put_item(TableName='records', Item=item)
    return ddb, items


@pytest.mark.parametrize('operation', ['query', 'scan'])
def test_sdk_paginated_reads_preserve_dynamodb_keys_and_values(emulator, operation):
    _, endpoint, _ = emulator()
    _, items = setup(endpoint)
    api = client(endpoint)
    parameters = {'TableName': 'records', 'Limit': 2, 'ConsistentRead': True}
    if operation == 'query':
        parameters.update(KeyConditionExpression='pk = :pk',
                          ExpressionAttributeValues={':pk': {'S': 'cleanup'}})
    arn = machine(api, {'Read': task(operation, {'TableName.$': '$.TableName',
        **{key + '.$': '$.' + key for key in parameters if key != 'TableName'}}, End=True)})['stateMachineArn']
    page = json.loads(finished(api, start(api, arn, parameters))['output'])
    pages = [page]
    cursor_parameters = {key + '.$': '$.' + key for key in parameters}
    cursor_parameters['ExclusiveStartKey.$'] = '$.ExclusiveStartKey'
    next_arn = machine(api, {'Read': task(operation, cursor_parameters, End=True)},
                       name='next-page')['stateMachineArn']
    for _ in range(3):
        if not page.get('LastEvaluatedKey'):
            break
        assert set(page['LastEvaluatedKey']) == {'pk', 'sk'}
        page = json.loads(finished(api, start(api, next_arn,
            {**parameters, 'ExclusiveStartKey': page['LastEvaluatedKey']}))['output'])
        pages.append(page)
    assert not page.get('LastEvaluatedKey')
    assert [page['Count'] for page in pages] == [2, 2, 1]
    assert [page['ScannedCount'] for page in pages] == [2, 2, 1]
    assert sorted([item for page in pages for item in page['Items']],
                  key=lambda item: item['sk']['S']) == items


def test_sdk_cleanup_deletes_only_one_bounded_query_page(emulator):
    _, endpoint, _ = emulator()
    ddb, items = setup(endpoint)
    api = client(endpoint)
    states = {
        'Read': task('query', {'TableName': 'records', 'Limit': 2,
            'KeyConditionExpression': 'pk = :pk',
            'ExpressionAttributeValues': {':pk': {'S': 'cleanup'}}},
            ResultPath='$.page', Next='Requests'),
        'Requests': {'Type': 'Map', 'ItemsPath': '$.page.Items',
            'Iterator': {'StartAt': 'Key', 'States': {
                'Key': {'Type': 'Pass', 'Parameters': {'DeleteRequest': {'Key': {
                    'pk.$': '$.pk', 'sk.$': '$.sk'}}}, 'End': True}}},
            'ResultPath': '$.requests', 'Next': 'Delete'},
        'Delete': task('batchWriteItem', {'RequestItems': {'records.$': '$.requests'}},
                       ResultPath='$.deleted', Next='Verify'),
        'Verify': task('batchGetItem', {'RequestItems': {'records': {
            'Keys': [{'pk': item['pk'], 'sk': item['sk']} for item in items],
            'ConsistentRead': True}}}, ResultPath='$.remaining', End=True),
    }
    arn = machine(api, states)['stateMachineArn']
    execution = start(api, arn)
    output = json.loads(finished(api, execution)['output'])
    assert output['page']['Items'] == items[:2]
    assert output['page']['LastEvaluatedKey'] == {'pk': items[1]['pk'], 'sk': items[1]['sk']}
    assert output['deleted'].get('UnprocessedItems', {}) == {}
    assert output['remaining'].get('UnprocessedKeys', {}) == {}
    assert sorted(output['remaining']['Responses']['records'], key=lambda item: item['sk']['S']) == items[2:]
    assert sorted(ddb.scan(TableName='records', ConsistentRead=True)['Items'],
                  key=lambda item: item['sk']['S']) == items[2:]
    assert sum(event['type'] == 'TaskSucceeded' for event in history(api, execution)) == 3


def test_sdk_transaction_cleanup_rolls_back_and_catches_dynamodb_prefix(emulator):
    _, endpoint, _ = emulator()
    ddb, items = setup(endpoint)
    api = client(endpoint)
    keys = [{'pk': item['pk'], 'sk': item['sk']} for item in items[:2]]
    actions = [{'Delete': {'TableName': 'records', 'Key': keys[0]}},
               {'Delete': {'TableName': 'records', 'Key': keys[1],
                           'ConditionExpression': '#value = :expected',
                           'ExpressionAttributeNames': {'#value': 'value'},
                           'ExpressionAttributeValues': {':expected': {'N': '99'}}}}]
    states = {
        'Delete': task('transactWriteItems', {'TransactItems.$': '$.actions'},
            ResultPath='$.deleted', Next='Read',
            Catch=[{'ErrorEquals': ['DynamoDb.TransactionCanceledException'],
                    'ResultPath': '$.failure', 'Next': 'Read'}]),
        'Read': task('transactGetItems', {'TransactItems': [
            {'Get': {'TableName': 'records', 'Key': key}} for key in keys]},
            ResultPath='$.read', End=True),
    }
    arn = machine(api, states)['stateMachineArn']
    execution = start(api, arn, {'actions': actions})
    output = json.loads(finished(api, execution)['output'])
    assert output['failure']['Error'] == 'DynamoDb.TransactionCanceledException'
    assert output['read']['Responses'] == [{'Item': item} for item in items[:2]]
    assert ddb.get_item(TableName='records', Key=keys[0], ConsistentRead=True)['Item'] == items[0]
    failed = [event['taskFailedEventDetails'] for event in history(api, execution)
              if event['type'] == 'TaskFailed']
    assert len(failed) == 1 and failed[0]['error'] == 'DynamoDb.TransactionCanceledException'
    actions[1]['Delete']['ExpressionAttributeValues'][':expected'] = {'N': '1'}
    output = json.loads(finished(api, start(api, arn, {'actions': actions}))['output'])
    assert 'failure' not in output
    assert output['read']['Responses'] == [{}, {}]
    assert sorted(ddb.scan(TableName='records', ConsistentRead=True)['Items'],
                  key=lambda item: item['sk']['S']) == items[2:]


def test_transaction_rolls_back_with_failed_workflow_checkpoint(emulator):
    import sqlite3
    from test_scheduler import wait

    process, endpoint, database = emulator()
    ddb, items = setup(endpoint)
    api = client(endpoint)
    key = {name: items[0][name] for name in ('pk', 'sk')}
    update = {'TableName': 'records', 'Key': key, 'UpdateExpression': 'ADD attempts :one',
              'ExpressionAttributeValues': {':one': {'N': '1'}}}
    arn = machine(api, {'Increment': task('transactWriteItems',
        {'TransactItems': [{'Update': update}]}, End=True)})['stateMachineArn']
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TRIGGER reject_history BEFORE INSERT ON stepfunctions_history
            WHEN json_extract(NEW.document,'$.type')='TaskSucceeded'
            BEGIN SELECT RAISE(ABORT,'reject workflow write checkpoint'); END""")
    execution = start(api, arn)
    wait(lambda: 'reject workflow write checkpoint' in (database.parent / 'server.log').read_text())
    assert ddb.get_item(TableName='records', Key=key)['Item'] == items[0]
    process.kill()
    process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_history')
    emulator()
    finished(api, execution)
    assert ddb.get_item(TableName='records', Key=key)['Item'] == {**items[0], 'attempts': {'N': '1'}}
