"""Step Functions Data API transactions against native Aurora PostgreSQL."""
import json
import os

import pytest

from test_rds_clusters import create, sql
from test_rds_instances import postgres
from test_sns import client as service
from test_stepfunctions import client, finished, history, machine, start
from test_stepfunctions_rds_data import task

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1',
                              reason='Requires native PostgreSQL')


@pytest.fixture
def database(emulator, postgres):
    _, endpoint, state = emulator('--postgres-bin', str(postgres))
    rds, secrets = service(endpoint, 'rds'), service(endpoint, 'secretsmanager')
    cluster = create(rds, 'workflow-data', EnableHttpEndpoint=True)
    try:
        secret = secrets.create_secret(Name='workflow-database', SecretString=json.dumps({
            'username': 'developer', 'password': "local'pass\\word1"}))['ARN']
        try:
            yield dict(api=client(endpoint), cluster=cluster, state=state,
                parameters=dict(ResourceArn=cluster['DBClusterArn'], SecretArn=secret, Database='app'))
        finally:
            secrets.delete_secret(SecretId=secret, ForceDeleteWithoutRecovery=True)
    finally:
        rds.delete_db_cluster(DBClusterIdentifier='workflow-data', SkipFinalSnapshot=True)


def test_commit_error_rollback_and_json_preserve_native_rows(database, postgres):
    api, parameters = database['api'], database['parameters']
    sql(postgres, database['cluster'], database['state'],
        'CREATE TABLE jobs(id INTEGER PRIMARY KEY, label TEXT)')
    finish = {key: value for key, value in parameters.items() if key != 'Database'}
    error = 'RdsData.DatabaseErrorException'
    arn = machine(api, {
        'Begin': task('beginTransaction', parameters, ResultPath='$.transaction', Next='Batch'),
        'Batch': task('batchExecuteStatement', {**parameters,
            'TransactionId.$': '$.transaction.TransactionId',
            'Sql': 'INSERT INTO jobs VALUES(:id,:label)', 'ParameterSets.$': '$.rows'},
            ResultPath='$.batch', Next='Commit'),
        'Commit': task('commitTransaction', {**finish, 'TransactionId.$': '$.transaction.TransactionId'},
            ResultPath='$.commit', Next='BeginRollback'),
        'BeginRollback': task('beginTransaction', parameters, ResultPath='$.rollbackTransaction', Next='Insert'),
        'Insert': task('executeStatement', {**parameters,
            'TransactionId.$': '$.rollbackTransaction.TransactionId',
            'Sql': "INSERT INTO jobs VALUES(3,'discarded')"}, ResultPath=None, Next='Duplicate'),
        'Duplicate': task('executeStatement', {**parameters,
            'TransactionId.$': '$.rollbackTransaction.TransactionId',
            'Sql': "INSERT INTO jobs VALUES(1,'duplicate')"}, Next='Unexpected',
            Catch=[{'ErrorEquals': [error], 'ResultPath': '$.failure', 'Next': 'Rollback'}]),
        'Rollback': task('rollbackTransaction', {**finish,
            'TransactionId.$': '$.rollbackTransaction.TransactionId'}, ResultPath='$.rollback', Next='Read'),
        'Read': task('executeStatement', {**parameters,
            'Sql': 'SELECT id AS "jobId", label AS "MixedCase", label AS lower FROM jobs ORDER BY id',
            'FormatRecordsAs': 'JSON', 'IncludeResultMetadata': True}, ResultPath='$.read', End=True),
        'Unexpected': {'Type': 'Fail'},
    })['stateMachineArn']
    labels = ["quoted'; DELETE FROM jobs; -- MixedCase", 'second']
    execution = start(api, arn, {'rows': [
        [{'Name': 'id', 'Value': {'LongValue': index}},
         {'Name': 'label', 'Value': {'StringValue': label}}]
        for index, label in enumerate(labels, 1)]})
    output = json.loads(finished(api, execution, timeout=30)['output'])
    assert output['batch']['UpdateResults'] == [{'GeneratedFields': []}, {'GeneratedFields': []}]
    assert output['commit']['TransactionStatus'] == 'Transaction Committed'
    assert output['failure']['Error'] == error
    assert 'duplicate key' in output['failure']['Cause']
    assert output['rollback']['TransactionStatus'] == 'Rollback Complete'
    assert json.loads(output['read']['FormattedRecords']) == [
        {'jobId': index, 'MixedCase': label, 'lower': label} for index, label in enumerate(labels, 1)]
    assert not output['read'].get('Records') and not output['read'].get('ColumnMetadata')
    assert sql(postgres, database['cluster'], database['state'],
        'SELECT id, label FROM jobs ORDER BY id') == '1|' + labels[0] + '\n2|second'
    events = history(api, execution)
    failed = [event['taskFailedEventDetails'] for event in events if event['type'] == 'TaskFailed']
    assert len(failed) == 1 and failed[0]['error'] == error
    assert sum(event['type'] == 'TaskSucceeded' for event in events) == 7


def test_connector_payload_limit_precedes_result_selection(database):
    api = database['api']
    arn = machine(api, {
        'Read': task('executeStatement', {**database['parameters'],
            'Sql': "SELECT repeat('x', 50000) FROM generate_series(1,6)"},
            ResultSelector={'summary': 'small'}, End=True,
            Catch=[{'ErrorEquals': ['States.ALL'], 'Next': 'Unexpected'}]),
        'Unexpected': {'Type': 'Succeed'},
    })['stateMachineArn']
    execution = start(api, arn)
    assert finished(api, execution, 'FAILED')['error'] == 'States.DataLimitExceeded'
    assert not any(event['type'] == 'TaskSucceeded' for event in history(api, execution))
