"""Step Functions shares native transactions with the independent Data API owner."""
import json
import os
import sqlite3

import pytest

from test_discovered_logs import services
from test_rds_data import database, execute, failure
from test_rds_instances import postgres
from test_stepfunctions import client, finished, history, machine, start
from test_stepfunctions_rds_data import task

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1',
                              reason='Requires native PostgreSQL')


@pytest.mark.parametrize('operation,status,count', [
    ('commitTransaction', 'Transaction Committed', 2),
    ('rollbackTransaction', 'Rollback Complete', 0),
])
def test_workflow_and_sdk_share_native_transaction(database, services, operation, status, count):
    worker, endpoint, state = services('states')
    api = client(endpoint)
    request = database['request']
    parameters = dict(ResourceArn=request['resourceArn'], SecretArn=request['secretArn'], Database='app')
    execute(database, 'CREATE TABLE items(id integer PRIMARY KEY)')
    arn = machine(api, {'Begin': task('beginTransaction', parameters, End=True)}, name='begin')['stateMachineArn']
    transaction = json.loads(finished(api, start(api, arn))['output'])['TransactionId']
    # The transaction belongs to the Data API and survives workflow worker restarts.
    worker.terminate()
    worker.wait(timeout=20)
    _, endpoint, _ = services('states')
    api = client(endpoint)
    execute(database, 'INSERT INTO items VALUES (1)', transactionId=transaction)
    assert execute(database, 'SELECT count(*) FROM items')['records'] == [[{'longValue': 0}]]

    arn = machine(api, {
        'Batch': task('batchExecuteStatement', {**parameters, 'TransactionId.$': '$.transaction',
            'Sql': 'INSERT INTO items VALUES (:id)',
            'ParameterSets': [[{'Name': 'id', 'Value': {'LongValue': 2}}]]},
            ResultPath='$.batch', Next='Read'),
        'Read': task('executeStatement', {**parameters, 'TransactionId.$': '$.transaction',
            'Sql': 'SELECT id FROM items ORDER BY id'}, ResultPath='$.read', End=True),
    }, name='write-read')['stateMachineArn']
    output = json.loads(finished(api, start(api, arn, {'transaction': transaction}))['output'])
    assert output['batch']['UpdateResults'] == [{'GeneratedFields': []}]
    assert output['read']['Records'] == [[{'LongValue': 1}], [{'LongValue': 2}]]
    assert execute(database, 'SELECT id FROM items ORDER BY id', transactionId=transaction)['records'] == [
        [{'longValue': 1}], [{'longValue': 2}]]
    assert execute(database, 'SELECT count(*) FROM items')['records'] == [[{'longValue': 0}]]

    arn = machine(api, {'Finish': task(operation, {
        'ResourceArn': request['resourceArn'], 'SecretArn': request['secretArn'],
        'TransactionId': transaction}, End=True)}, name='finish')['stateMachineArn']
    assert json.loads(finished(api, start(api, arn))['output']) == {'TransactionStatus': status}
    assert execute(database, 'SELECT count(*) FROM items')['records'] == [[{'longValue': count}]]
    failure('TransactionNotFoundException', database['api'].execute_statement,
            **request, sql='SELECT 1', transactionId=transaction)
    with sqlite3.connect(state) as connection:
        assert not connection.execute("SELECT name FROM sqlite_master WHERE name LIKE 'rdsdata_%' OR name='rds_resources' OR name='secrets'").fetchall()


def test_remote_sql_error_keeps_service_prefix_and_catch_history(database, services):
    _, endpoint, _ = services('states')
    api = client(endpoint)
    request = database['request']
    error = 'RdsData.DatabaseErrorException'
    arn = machine(api, {
        'Query': task('executeStatement', dict(ResourceArn=request['resourceArn'],
            SecretArn=request['secretArn'], Database='app', Sql='SELECT * FROM missing_table'),
            Catch=[{'ErrorEquals': [error], 'ResultPath': '$.failure', 'Next': 'Caught'}], Next='Unexpected'),
        'Caught': {'Type': 'Pass', 'End': True},
        'Unexpected': {'Type': 'Fail'},
    })['stateMachineArn']
    execution = start(api, arn, {'preserved': 42})
    output = json.loads(finished(api, execution)['output'])
    assert output['preserved'] == 42
    assert output['failure']['Error'] == error
    assert 'missing_table' in output['failure']['Cause']
    failed = [event['taskFailedEventDetails'] for event in history(api, execution) if event['type'] == 'TaskFailed']
    assert len(failed) == 1
    assert failed[0]['error'] == error and 'missing_table' in failed[0]['cause']


@pytest.mark.parametrize('owner', ['rds_process', 'process'])
def test_owner_outage_fails_workflow_without_local_fallback(database, services, owner):
    _, endpoint, _ = services('states')
    api = client(endpoint)
    request = database['request']
    arn = machine(api, {'Query': task('executeStatement', dict(ResourceArn=request['resourceArn'],
        SecretArn=request['secretArn'], Database='app', Sql='SELECT 42'), End=True)})['stateMachineArn']
    assert json.loads(finished(api, start(api, arn))['output'])['Records'] == [[{'LongValue': 42}]]
    database[owner].terminate()
    database[owner].wait(timeout=20)
    result = finished(api, start(api, arn), 'FAILED')
    assert result['error'] == 'RdsData.ServiceUnavailableError'
    assert result['cause']
