"""Standard workflows dispatch DynamoDB SDK operations through the native catalog."""
import json

import pytest
from botocore.exceptions import ClientError

from test_stepfunctions import client, machine, start, finished, history, service


def test_sdk_table_lifecycle_and_ttl(emulator):
    _, endpoint, _ = emulator()
    api, ddb = client(endpoint), service(endpoint, 'dynamodb')
    states = {
        'Create': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:dynamodb:createTable',
                   'Parameters': {'TableName.$': '$.table', 'BillingMode': 'PAY_PER_REQUEST',
                                  'KeySchema': [{'AttributeName': 'pk', 'KeyType': 'HASH'}],
                                  'AttributeDefinitions': [{'AttributeName': 'pk', 'AttributeType': 'S'}]},
                   'ResultPath': '$.created', 'Next': 'Describe'},
        'Describe': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:dynamodb:describeTable',
                     'Parameters': {'TableName.$': '$.table'}, 'ResultPath': '$.described', 'Next': 'List'},
        'List': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:dynamodb:listTables',
                 'Parameters': {}, 'ResultPath': '$.listed', 'Next': 'EnableTTL'},
        'EnableTTL': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:dynamodb:updateTimeToLive',
                      'Parameters': {'TableName.$': '$.table',
                                     'TimeToLiveSpecification': {'Enabled': True, 'AttributeName': 'expires'}},
                      'ResultPath': '$.enabled', 'Next': 'DescribeTTL'},
        'DescribeTTL': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:dynamodb:describeTimeToLive',
                        'Parameters': {'TableName.$': '$.table'}, 'ResultPath': '$.ttl', 'Next': 'Delete'},
        'Delete': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:dynamodb:deleteTable',
                   'Parameters': {'TableName.$': '$.table'}, 'ResultPath': '$.deleted', 'Next': 'ListAfter'},
        'ListAfter': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:dynamodb:listTables',
                      'Parameters': {}, 'ResultPath': '$.remaining', 'End': True},
    }
    arn = machine(api, states, type='STANDARD')['stateMachineArn']
    execution = start(api, arn, {'table': 'catalog-records'})
    output = json.loads(finished(api, execution)['output'])
    assert output['created']['TableDescription']['TableName'] == 'catalog-records'
    assert output['described']['Table']['KeySchema'] == [{'AttributeName': 'pk', 'KeyType': 'HASH'}]
    assert output['listed']['TableNames'] == ['catalog-records']
    assert output['enabled']['TimeToLiveSpecification'] == {'Enabled': True, 'AttributeName': 'expires'}
    assert output['ttl']['TimeToLiveDescription'] == {'TimeToLiveStatus': 'ENABLED', 'AttributeName': 'expires'}
    assert output['deleted']['TableDescription']['TableName'] == 'catalog-records'
    assert output['remaining']['TableNames'] == []
    assert ddb.list_tables()['TableNames'] == []
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        ddb.describe_table(TableName='catalog-records')
    assert len([event for event in history(api, execution) if event['type'] == 'TaskSucceeded']) == 7


def test_sdk_partiql_writes_and_reads_native_attribute_values(emulator):
    _, endpoint, _ = emulator()
    api, ddb = client(endpoint), service(endpoint, 'dynamodb')
    ddb.create_table(TableName='records', BillingMode='PAY_PER_REQUEST',
                     KeySchema=[{'AttributeName': 'pk', 'KeyType': 'HASH'}],
                     AttributeDefinitions=[{'AttributeName': 'pk', 'AttributeType': 'S'}])
    states = {
        'Insert': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:dynamodb:executeStatement',
                   'Parameters': {'Statement': 'INSERT INTO "records" VALUE {\'pk\':?,\'count\':?}',
                                  'Parameters': [{'S.$': '$.key'}, {'N': '17'}]},
                   'ResultPath': None, 'Next': 'Select'},
        'Select': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:dynamodb:executeStatement',
                   'Parameters': {'Statement': 'SELECT * FROM "records" WHERE pk=?',
                                  'Parameters': [{'S.$': '$.key'}], 'ConsistentRead': True},
                   'End': True},
    }
    arn = machine(api, states, type='STANDARD')['stateMachineArn']
    execution = start(api, arn, {'key': 'record-1'})
    expected = {'pk': {'S': 'record-1'}, 'count': {'N': '17'}}
    assert json.loads(finished(api, execution)['output'])['Items'] == [expected]
    assert ddb.get_item(TableName='records', Key={'pk': {'S': 'record-1'}}, ConsistentRead=True)['Item'] == expected
    assert len([event for event in history(api, execution) if event['type'] == 'TaskSucceeded']) == 2


@pytest.mark.parametrize('resource', [
    'arn:aws:states:::aws-sdk:dynamodb:unknownCatalogOperation',
    'arn:aws:states:::dynamodb:query',
])
def test_unknown_sdk_operation_and_unsupported_optimized_query_are_rejected(emulator, resource):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    with pytest.raises(ClientError, match='NotImplemented'):
        machine(api, {'Unsupported': {'Type': 'Task', 'Resource': resource,
                                     'Parameters': {'TableName': 'records'}, 'End': True}}, type='STANDARD')
    assert api.list_state_machines()['stateMachines'] == []


def test_sdk_dynamodb_resource_names_match_installed_model(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    operations = service(endpoint, 'dynamodb').meta.service_model.operation_names
    states = {}
    for i, operation in enumerate(operations):
        action = operation[0].lower() + operation[1:]
        states[operation] = {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:dynamodb:' + action}
        if i:
            states[operations[i - 1]]['Next'] = operation
    states[operations[-1]]['End'] = True
    definition = json.dumps({'StartAt': operations[0], 'States': states})
    result = api.validate_state_machine_definition(definition=definition)
    assert result['result'] == 'OK', result


@pytest.mark.parametrize('kind', ['STANDARD', 'EXPRESS'])
def test_sdk_endpoint_matches_running_dynamodb_listener(emulator, kind):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    expected = service(endpoint, 'dynamodb').describe_endpoints()['Endpoints']
    assert expected[0]['Address'] == endpoint.split('://', 1)[1]
    arn = machine(api, {'Discover': {'Type': 'Task', 'End': True,
        'Resource': 'arn:aws:states:::aws-sdk:dynamodb:describeEndpoints'}}, type=kind)['stateMachineArn']
    if kind == 'EXPRESS':
        result = api.start_sync_execution(stateMachineArn=arn)
    else:
        result = finished(api, start(api, arn))
    assert json.loads(result['output'])['Endpoints'] == expected
