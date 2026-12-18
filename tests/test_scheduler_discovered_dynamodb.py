"""Scheduler universal writes reach an independent DynamoDB process."""
import json

import pytest

from test_discovered_logs import services
from test_dynamodb import table
from test_scheduler import config, execution_role, records, wait
from test_sns import client, messages, queue


@pytest.fixture
def scheduled(services):
    _, endpoint, _ = services('iam')
    services('sts')
    role = execution_role(endpoint)
    iam = client(endpoint, 'iam')
    _, endpoint, _ = services('dynamodb')
    dynamodb = client(endpoint, 'dynamodb')
    arn = table(dynamodb)['TableArn']
    iam.put_role_policy(RoleName='scheduler', PolicyName='dynamodb', PolicyDocument=json.dumps({
        'Version': '2012-10-17', 'Statement': [{'Effect': 'Allow',
            'Action': ['dynamodb:PutItem', 'dynamodb:UpdateItem'], 'Resource': arn}]}))
    _, endpoint, database = services('scheduler')
    return client(endpoint, 'scheduler'), dynamodb, database, role


def universal(name, operation, role, **payload):
    request = config(name, target='arn:aws:scheduler:::aws-sdk:dynamodb:' + operation)
    request['Target'].update(RoleArn=role, Input=json.dumps(dict(TableName='records', **payload)))
    return request


def test_put_and_update_items_in_standalone_dynamodb(scheduled):
    scheduler, dynamodb, database, role = scheduled
    key = {'pk': {'S': 'scheduled'}}
    request = universal('put', 'putItem', role, Item=dict(key, count={'N': '1'},
        schedule={'S': '<aws.scheduler.schedule-arn>'}, attempt={'S': '<aws.scheduler.attempt-number>'}),
        ConditionExpression='attribute_not_exists(pk)')
    arn = scheduler.create_schedule(**request)['ScheduleArn']
    item = wait(lambda: dynamodb.get_item(TableName='records', Key=key, ConsistentRead=True).get('Item'))
    assert item == dict(key, count={'N': '1'}, schedule={'S': arn}, attempt={'S': '1'})
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))

    scheduler.create_schedule(**universal('update', 'updateItem', role, Key=key,
        UpdateExpression='SET #count = #count + :increment',
        ConditionExpression='#count = :previous', ExpressionAttributeNames={'#count': 'count'},
        ExpressionAttributeValues={':increment': {'N': '2'}, ':previous': {'N': '1'}}))
    wait(lambda: dynamodb.get_item(TableName='records', Key=key, ConsistentRead=True)['Item']['count'] == {'N': '3'})
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
    assert dynamodb.get_item(TableName='records', Key=key)['Item'] == dict(
        key, count={'N': '3'}, schedule={'S': arn}, attempt={'S': '1'})
    assert not records(database, "SELECT name FROM sqlite_master WHERE name IN ('dynamodb_tables', 'dynamodb_items')")


@pytest.mark.parametrize('operation', ['putItem', 'updateItem'])
def test_conditional_failure_reaches_standalone_dead_letter_queue(scheduled, services, operation):
    scheduler, dynamodb, database, role = scheduled
    _, endpoint, _ = services('sqs')
    sqs = client(endpoint, 'sqs')
    url, arn = queue(sqs, 'dead')
    item = {'pk': {'S': 'existing'}, 'value': {'S': 'original'}}
    dynamodb.put_item(TableName='records', Item=item)
    if operation == 'putItem':
        payload = {'Item': dict(item, value={'S': 'replacement'})}
    else:
        payload = {'Key': {'pk': item['pk']}, 'UpdateExpression': 'SET #value = :replacement',
                   'ExpressionAttributeNames': {'#value': 'value'},
                   'ExpressionAttributeValues': {':replacement': {'S': 'replacement'}}}
    request = universal('conditional', operation, role,
                        ConditionExpression='attribute_not_exists(pk)', **payload)
    request['Target'].update(DeadLetterConfig={'Arn': arn}, RetryPolicy={'MaximumRetryAttempts': 0})
    scheduler.create_schedule(**request)
    message = messages(sqs, url, wait=5)[0]
    assert message['MessageAttributes']['ERROR_CODE']['StringValue'] == 'ConditionalCheckFailedException'
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
    assert dynamodb.get_item(TableName='records', Key={'pk': item['pk']})['Item'] == item


def test_schedule_role_cannot_delete_with_only_put_and_update_grants(scheduled, services):
    scheduler, dynamodb, database, role = scheduled
    _, endpoint, _ = services('sqs')
    sqs = client(endpoint, 'sqs')
    url, arn = queue(sqs, 'denied')
    key = {'pk': {'S': 'protected'}}
    dynamodb.put_item(TableName='records', Item=key)
    request = universal('denied', 'deleteItem', role, Key=key)
    request['Target'].update(DeadLetterConfig={'Arn': arn}, RetryPolicy={'MaximumRetryAttempts': 0})
    scheduler.create_schedule(**request)
    letter, = messages(sqs, url, wait=5)
    assert letter['MessageAttributes']['ERROR_CODE']['StringValue'] == 'AccessDeniedException'
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
    assert dynamodb.get_item(TableName='records', Key=key)['Item'] == key
