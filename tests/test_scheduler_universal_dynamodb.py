"""Universal DynamoDB writes use native item, batch and transaction semantics."""
import json

import pytest
from botocore.exceptions import ClientError

from test_dynamodb import table
from test_scheduler import config, execute, execution_role, records, wait
from test_sns import client, messages, queue

TARGET = 'arn:aws:scheduler:::aws-sdk:dynamodb:'


def universal(name, operation, payload):
    request = config(name, target=TARGET + operation)
    request['Target']['Input'] = json.dumps(payload)
    return request


def setup(emulator):
    process, endpoint, database = emulator()
    execution_role(endpoint)
    client(endpoint, 'iam').put_role_policy(
        RoleName='scheduler', PolicyName='dynamodb',
        PolicyDocument=json.dumps({'Version': '2012-10-17', 'Statement': [
            {'Effect': 'Allow', 'Action': 'dynamodb:*', 'Resource': '*'}]}))
    return process, endpoint, database


def test_universal_dynamodb_put_update_delete_context_and_restart(emulator):
    process, endpoint, database = setup(emulator)
    scheduler, ddb = [client(endpoint, service) for service in ('scheduler', 'dynamodb')]
    table(ddb)
    key = {'pk': {'S': 'context'}}
    item = {**key, 'schedule': {'S': '<aws.scheduler.schedule-arn>'},
            'execution': {'S': '<aws.scheduler.execution-id>'},
            'attempt': {'N': '<aws.scheduler.attempt-number>'},
            'scheduled': {'S': '<aws.scheduler.scheduled-time>'},
            'binary': {'B': 'AP8Q'}, 'large': {'N': '9007199254740993'},
            'document': {'M': {'text': {'S': 'λ café'}, 'values': {'L': [{'BOOL': True}, {'NULL': True}]}}}}
    request = universal('put', 'putItem', {'TableName': 'records', 'Item': item,
                                         'ConditionExpression': 'attribute_not_exists(pk)'})
    request['Target']['Input'] = request['Target']['Input'].replace('<', r'\u003c').replace('>', r'\u003e')
    schedule = scheduler.create_schedule(**request)['ScheduleArn']
    stored = wait(lambda: ddb.get_item(TableName='records', Key=key).get('Item'))
    assert stored['schedule'] == {'S': schedule}
    assert stored['execution']['S'] and stored['scheduled']['S'].endswith('Z')
    assert stored['attempt'] == {'N': '1'} and stored['binary'] == {'B': b'\x00\xff\x10'}
    assert stored['large'] == item['large'] and stored['document'] == item['document']
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
    process.terminate()
    process.wait(timeout=30)
    emulator()
    assert scheduler.get_schedule(Name='put')['Target']['Input'] == request['Target']['Input']
    assert ddb.get_item(TableName='records', Key=key)['Item'] == stored
    scheduler.create_schedule(**universal('update', 'updateItem', {
        'TableName': 'records', 'Key': key, 'UpdateExpression': 'SET #doc.#text=:text ADD #n :one',
        'ConditionExpression': '#n = :before',
        'ExpressionAttributeNames': {'#doc': 'document', '#text': 'text', '#n': 'large'},
        'ExpressionAttributeValues': {':text': {'S': 'attempt-<aws.scheduler.attempt-number>'},
                                      ':one': {'N': '1'}, ':before': item['large']}}))
    wait(lambda: ddb.get_item(TableName='records', Key=key)['Item']['large'] == {'N': '9007199254740994'})
    updated = ddb.get_item(TableName='records', Key=key)['Item']
    assert updated['document']['M']['text'] == {'S': 'attempt-1'}
    assert updated['binary'] == stored['binary']
    scheduler.create_schedule(**universal('delete', 'deleteItem', {
        'TableName': 'records', 'Key': key, 'ConditionExpression': '#n=:expected',
        'ExpressionAttributeNames': {'#n': 'large'},
        'ExpressionAttributeValues': {':expected': {'N': '9007199254740994'}}}))
    wait(lambda: 'Item' not in ddb.get_item(TableName='records', Key=key))
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))


def test_universal_dynamodb_batch_multiple_tables_and_native_binary(emulator):
    _, endpoint, database = setup(emulator)
    scheduler, ddb = [client(endpoint, service) for service in ('scheduler', 'dynamodb')]
    for name in ('first', 'second'):
        table(ddb, name)
        ddb.put_item(TableName=name, Item={'pk': {'S': 'delete'}})
    payload = {'RequestItems': {name: [
        {'DeleteRequest': {'Key': {'pk': {'S': 'delete'}}}},
        {'PutRequest': {'Item': {'pk': {'S': 'attempt-<aws.scheduler.attempt-number>'},
                                  'data': {'B': 'AP8Q'}}}}] for name in ('first', 'second')}}
    scheduler.create_schedule(**universal('batch', 'batchWriteItem', payload))
    for name in ('first', 'second'):
        wait(lambda: ddb.get_item(TableName=name, Key={'pk': {'S': 'attempt-1'}}).get('Item'))
        assert ddb.scan(TableName=name)['Items'] == [{'pk': {'S': 'attempt-1'}, 'data': {'B': b'\x00\xff\x10'}}]
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))


def test_universal_dynamodb_transaction_mixed_actions_and_idempotency(emulator):
    _, endpoint, database = setup(emulator)
    scheduler, ddb = [client(endpoint, service) for service in ('scheduler', 'dynamodb')]
    table(ddb)
    for name in ('counter', 'delete'):
        ddb.put_item(TableName='records', Item={'pk': {'S': name}, 'n': {'N': '1'}})
    payload = {'ClientRequestToken': 'scheduled-transaction', 'TransactItems': [
        {'ConditionCheck': {'TableName': 'records', 'Key': {'pk': {'S': 'guard'}},
                            'ConditionExpression': 'attribute_not_exists(pk)'}},
        {'Put': {'TableName': 'records', 'Item': {'pk': {'S': 'created'},
                                                'attempt': {'S': '<aws.scheduler.attempt-number>'}}}},
        {'Update': {'TableName': 'records', 'Key': {'pk': {'S': 'counter'}},
                    'UpdateExpression': 'ADD n :one', 'ExpressionAttributeValues': {':one': {'N': '1'}}}},
        {'Delete': {'TableName': 'records', 'Key': {'pk': {'S': 'delete'}}}}]}
    scheduler.create_schedule(**universal('transaction', 'transactWriteItems', payload))
    wait(lambda: ddb.get_item(TableName='records', Key={'pk': {'S': 'created'}}).get('Item'))
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
    assert ddb.get_item(TableName='records', Key={'pk': {'S': 'created'}})['Item']['attempt'] == {'S': '1'}
    assert 'Item' not in ddb.get_item(TableName='records', Key={'pk': {'S': 'delete'}})
    ddb.transact_write_items(**json.loads(json.dumps(payload).replace('<aws.scheduler.attempt-number>', '1')))
    assert ddb.get_item(TableName='records', Key={'pk': {'S': 'counter'}})['Item']['n'] == {'N': '2'}


@pytest.mark.parametrize('operation', ['putItem', 'updateItem', 'deleteItem', 'transactWriteItems'])
def test_universal_dynamodb_conditional_failure_dead_letter_preserves_items(emulator, operation):
    _, endpoint, database = setup(emulator)
    scheduler, ddb, sqs = [client(endpoint, service) for service in ('scheduler', 'dynamodb', 'sqs')]
    table(ddb)
    key = {'pk': {'S': 'existing'}}
    original = {**key, 'value': {'S': 'before'}}
    ddb.put_item(TableName='records', Item=original)
    payload = {'TableName': 'records', 'ConditionExpression': 'attribute_not_exists(pk)'}
    if operation == 'putItem':
        payload['Item'] = {**key, 'value': {'S': 'attempt-<aws.scheduler.attempt-number>'}}
    elif operation == 'transactWriteItems':
        payload = {'TransactItems': [
            {'Put': {'TableName': 'records', 'Item': {'pk': {'S': 'must-not-exist'}}}},
            {'Delete': dict(payload, Key=key)}]}
    else:
        payload['Key'] = key
        if operation == 'updateItem':
            payload.update(UpdateExpression='SET #v=:v', ExpressionAttributeNames={'#v': 'value'},
                           ExpressionAttributeValues={':v': {'S': 'attempt-<aws.scheduler.attempt-number>'}})
    dead, arn = queue(sqs, 'dynamodb-dead')
    request = universal('conditional', operation, payload)
    request['Target'].update(DeadLetterConfig={'Arn': arn}, RetryPolicy={'MaximumRetryAttempts': 0})
    schedule = scheduler.create_schedule(**request)['ScheduleArn']
    letter, = messages(sqs, dead, wait=10)
    assert json.loads(letter['Body']) == json.loads(request['Target']['Input'].replace('<aws.scheduler.attempt-number>', '1'))
    attributes = {key: value['StringValue'] for key, value in letter['MessageAttributes'].items()}
    assert attributes['TARGET_ARN'] == TARGET + operation and attributes['SCHEDULE_ARN'] == schedule
    assert attributes['ERROR_CODE'] == ('TransactionCanceledException' if operation == 'transactWriteItems'
                                       else 'ConditionalCheckFailedException')
    assert attributes['RETRY_ATTEMPTS'] == '0'
    assert attributes['EXHAUSTED_RETRY_CONDITION'] == 'MaximumRetryAttempts'
    assert ddb.scan(TableName='records')['Items'] == [original]
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))


def test_invalid_write_shapes_and_read_actions_leave_no_schedule(emulator):
    _, endpoint, _ = setup(emulator)
    scheduler = client(endpoint, 'scheduler')
    key = {'pk': {'S': 'example'}}
    for operation, payload in [
        ('putItem', {'TableName': 'records'}),
        ('updateItem', {'Key': key}),
        ('deleteItem', {'TableName': 'records', 'Key': []}),
        ('batchWriteItem', {'RequestItems': {}}),
        ('transactWriteItems', {'TransactItems': []}),
        ('getItem', {'TableName': 'records', 'Key': key}),
        ('scan', {'TableName': 'records'}),
        ('extra:putItem', {'TableName': 'records', 'Item': key}),
    ]:
        request = universal('invalid', operation, payload)
        request['State'] = 'DISABLED'
        with pytest.raises(ClientError):
            scheduler.create_schedule(**request)
    assert scheduler.list_schedules()['Schedules'] == []


def test_write_retries_after_restart_when_table_becomes_available(emulator):
    process, endpoint, database = setup(emulator)
    scheduler, ddb = [client(endpoint, service) for service in ('scheduler', 'dynamodb')]
    key = {'pk': {'S': 'retry'}}
    request = universal('retry', 'putItem', {
        'TableName': 'later', 'Item': dict(key, attempt={'N': '<aws.scheduler.attempt-number>'})})
    scheduler.create_schedule(**request)
    wait(lambda: records(database, 'SELECT id FROM scheduler_deliveries WHERE attempts=1'))
    execute(database, 'UPDATE scheduler_deliveries SET available=available+3600')
    process.terminate()
    process.wait(timeout=30)
    emulator()
    table(ddb, 'later')
    execute(database, 'UPDATE scheduler_deliveries SET available=0')
    item = wait(lambda: ddb.get_item(TableName='later', Key=key).get('Item'))
    assert item == dict(key, attempt={'N': '2'})
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
