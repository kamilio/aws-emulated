"""Step Functions SDK tasks against native Aurora MySQL through the Data API."""
import json
import os

import pytest
from botocore.exceptions import ClientError

from test_rds_mysql import PASSWORD, mysql, sql
from test_scheduler import execution_role, wait
from test_scheduler_universal_states import universal
from test_sns import client as service
from test_stepfunctions import client, finished, history, machine, start, wait_for_history

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_MYSQL') != '1',
                              reason='Requires native MySQL 8 and client tools')


def task(operation, parameters, **options):
    return dict(Type='Task', Resource='arn:aws:states:::aws-sdk:rdsdata:' + operation,
                Parameters=parameters, **options)


@pytest.fixture
def database(emulator, mysql):
    process, endpoint, state = emulator('--mysql-server', mysql[0], '--mysql-client', mysql[1])
    rds, secrets = service(endpoint, 'rds'), service(endpoint, 'secretsmanager')
    cluster = rds.create_db_cluster(DBClusterIdentifier='workflow-data', Engine='aurora-mysql',
        MasterUsername='developer', MasterUserPassword=PASSWORD, DatabaseName='app',
        EnableHttpEndpoint=True, BackupRetentionPeriod=1)['DBCluster']
    try:
        secret = secrets.create_secret(Name='workflow-database', SecretString=json.dumps({
            'username': 'developer', 'password': PASSWORD}))['ARN']
        try:
            yield dict(api=client(endpoint), endpoint=endpoint, process=process,
                parameters=dict(ResourceArn=cluster['DBClusterArn'], SecretArn=secret, Database='app'),
                state=state, address=dict(Address=cluster['Endpoint'], Port=3306))
        finally:
            secrets.delete_secret(SecretId=secret, ForceDeleteWithoutRecovery=True)
    finally:
        rds.delete_db_cluster(DBClusterIdentifier='workflow-data', SkipFinalSnapshot=True)


def test_bounded_cleanup_uses_real_mysql_and_preserves_parameters(database, mysql):
    api, parameters = database['api'], database['parameters']
    sql(mysql, database['state'], database['address'],
        'CREATE TABLE jobs(id INT PRIMARY KEY, expired BOOLEAN); '
        'INSERT INTO jobs VALUES(1,TRUE),(2,TRUE),(3,TRUE),(4,FALSE)')
    arn = machine(api, {
        'Delete': task('executeStatement', {**parameters,
            'Sql': 'DELETE FROM jobs WHERE expired=:expired ORDER BY id LIMIT 2',
            'Parameters': [{'Name': 'expired', 'Value': {'BooleanValue': True}}]},
            ResultPath='$.deleted', Next='More'),
        'More': {'Type': 'Choice', 'Choices': [{'Variable': '$.deleted.NumberOfRecordsUpdated',
            'NumericGreaterThan': 0, 'Next': 'Delete'}], 'Default': 'Read'},
        'Read': task('executeStatement', {**parameters, 'Sql': 'SELECT id FROM jobs ORDER BY id',
            'IncludeResultMetadata': True}, ResultPath='$.remaining', Next='Literal'),
        'Literal': task('executeStatement', {**parameters, 'Sql': 'SELECT :text, :bytes, :nothing',
            'Parameters': [{'Name': 'text', 'Value': {'StringValue.$': '$.text'}},
                           {'Name': 'bytes', 'Value': {'BlobValue': 'AP8='}},
                           {'Name': 'nothing', 'Value': {'IsNull': True}}]},
            ResultPath='$.literal', End=True),
    })['stateMachineArn']
    value = "quoted'; DELETE FROM jobs; -- MixedCase"
    endpoint = database['endpoint']
    execution_role(endpoint)
    scheduler = service(endpoint, 'scheduler')
    scheduler.create_schedule(**universal('cleanup', arn, Input=json.dumps({'text': value})))
    runs = wait(lambda: api.list_executions(stateMachineArn=arn)['executions'])
    execution = runs[0]['executionArn']
    output = json.loads(finished(api, execution, timeout=30)['output'])
    assert output['remaining']['Records'] == [[{'LongValue': 4}]]
    assert output['remaining']['ColumnMetadata'][0]['Name'] == 'id'
    assert output['literal']['Records'] == [[{'StringValue': value}, {'BlobValue': 'AP8='}, {'IsNull': True}]]
    assert sql(mysql, database['state'], database['address'], 'SELECT id FROM jobs') == '4'
    events = history(api, execution)
    deleted = [json.loads(event['taskSucceededEventDetails']['output'])['NumberOfRecordsUpdated']
               for event in events if event['type'] == 'TaskSucceeded'
               and 'NumberOfRecordsUpdated' in json.loads(event['taskSucceededEventDetails']['output'])]
    assert deleted[:3] == [2, 1, 0]
    assert sum(event['type'] == 'TaskSucceeded' for event in events) == 5
    scheduled = [event['taskScheduledEventDetails'] for event in events if event['type'] == 'TaskScheduled']
    assert all(event['resource'] == 'executeStatement' for event in scheduled)
    assert json.loads(scheduled[-1]['parameters'])['Parameters'][0]['Value']['StringValue'] == value


def test_batch_commit_and_rollback_have_native_effects(database, mysql):
    api, parameters = database['api'], database['parameters']
    sql(mysql, database['state'], database['address'],
        'CREATE TABLE jobs(id INT AUTO_INCREMENT PRIMARY KEY, label VARCHAR(80) UNIQUE)')
    finish = {key: value for key, value in parameters.items() if key != 'Database'}
    arn = machine(api, {
        'Begin': task('beginTransaction', parameters, ResultPath='$.transaction', Next='Batch'),
        'Batch': task('batchExecuteStatement', {**parameters,
            'TransactionId.$': '$.transaction.TransactionId',
            'Sql': 'INSERT INTO jobs(label) VALUES(:label)', 'ParameterSets.$': '$.rows'},
            ResultPath='$.batch', Next='Commit'),
        'Commit': task('commitTransaction', {**finish, 'TransactionId.$': '$.transaction.TransactionId'},
            ResultPath='$.commit', Next='BeginRollback'),
        'BeginRollback': task('beginTransaction', parameters, ResultPath='$.rollbackTransaction', Next='Insert'),
        'Insert': task('executeStatement', {**parameters,
            'TransactionId.$': '$.rollbackTransaction.TransactionId',
            'Sql': "INSERT INTO jobs(label) VALUES('discarded')"}, ResultPath=None, Next='Rollback'),
        'Rollback': task('rollbackTransaction', {**finish,
            'TransactionId.$': '$.rollbackTransaction.TransactionId'}, ResultPath='$.rollback', Next='Read'),
        'Read': task('executeStatement', {**parameters, 'Sql': 'SELECT label FROM jobs ORDER BY id'},
            ResultPath='$.rows', End=True),
    })['stateMachineArn']
    execution = start(api, arn, {'rows': [[{'Name': 'label', 'Value': {'StringValue': label}}]
                                        for label in ['first', 'second']]})
    output = json.loads(finished(api, execution, timeout=30)['output'])
    assert output['batch']['UpdateResults'] == [
        {'GeneratedFields': [{'LongValue': 1}]}, {'GeneratedFields': [{'LongValue': 2}]}]
    assert output['commit']['TransactionStatus'] == 'Transaction Committed'
    assert output['rollback']['TransactionStatus'] == 'Rollback Complete'
    assert output['rows']['Records'] == [[{'StringValue': 'first'}], [{'StringValue': 'second'}]]
    assert sql(mysql, database['state'], database['address'], 'SELECT label FROM jobs ORDER BY id') == 'first\nsecond'
    assert sum(event['type'] == 'TaskSucceeded' for event in history(api, execution)) == 7


def test_service_error_retries_across_restart_then_catches(database, emulator):
    api = database['api']
    error = 'RdsData.DatabaseErrorException'
    arn = machine(api, {
        'Read': task('executeStatement', {**database['parameters'], 'Sql': 'SELECT * FROM missing_table'},
            Retry=[{'ErrorEquals': [error], 'IntervalSeconds': 3, 'MaxAttempts': 2, 'BackoffRate': 1}],
            Catch=[{'ErrorEquals': [error], 'ResultPath': '$.failure', 'Next': 'Caught'}], Next='Unexpected'),
        'Caught': {'Type': 'Pass', 'End': True},
        'Unexpected': {'Type': 'Fail'},
    })['stateMachineArn']
    execution = start(api, arn, {'preserved': 'input'})
    wait_for_history(api, execution, 'TaskFailed')
    database['process'].terminate()
    database['process'].wait(timeout=30)
    emulator()
    output = json.loads(finished(api, execution, timeout=30)['output'])
    assert output['preserved'] == 'input'
    assert output['failure']['Error'] == error
    assert 'missing_table' in output['failure']['Cause']
    failed = [event['taskFailedEventDetails'] for event in history(api, execution) if event['type'] == 'TaskFailed']
    assert len(failed) == 3
    assert all(event['error'] == error and 'missing_table' in event['cause'] for event in failed)


@pytest.mark.parametrize('operation,extra,error', [
    ('executeStatement', {'Sql': '   '}, 'ValidationException'),
    ('executeStatement', {'Sql': 'SELECT :missing'}, 'BadRequestException'),
    ('executeStatement', {'Sql': 'SELECT 1', 'TransactionId': 'missing'}, 'TransactionNotFoundException'),
    ('batchExecuteStatement', {'Sql': 'SELECT :n', 'ParameterSets': [[]]}, 'BadRequestException'),
])
def test_malformed_requests_are_catchable_service_errors(database, operation, extra, error):
    api = database['api']
    error = 'RdsData.' + error
    arn = machine(api, {
        'Call': task(operation, {**database['parameters'], **extra}, Next='Unexpected',
            Catch=[{'ErrorEquals': [error], 'Next': 'Caught'}]),
        'Caught': {'Type': 'Pass', 'End': True},
        'Unexpected': {'Type': 'Fail'},
    })['stateMachineArn']
    execution = start(api, arn)
    output = json.loads(finished(api, execution, timeout=30)['output'])
    assert output['Error'] == error
    assert output['Cause']
    failed = [event['taskFailedEventDetails'] for event in history(api, execution) if event['type'] == 'TaskFailed']
    assert len(failed) == 1 and failed[0]['error'] == error


@pytest.mark.parametrize('operation', ['executeSql', 'missingOperation'])
def test_unsupported_sdk_operations_are_rejected(emulator, operation):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    with pytest.raises(ClientError, match='NotImplemented'):
        machine(api, {'Call': task(operation, {}, End=True)})
    assert api.list_state_machines()['stateMachines'] == []
