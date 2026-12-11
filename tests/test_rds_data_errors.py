"""AWS modeled Data API failures through real PostgreSQL/MySQL connections.

Contracts: rds-data service model, Data API troubleshooting guide, and native
MySQL InnoDB deadlock rollback behavior. No AWS credentials are required.
"""
import concurrent.futures
import json
import os

import boto3
import pytest
import requests
from botocore.config import Config

from test_discovered_logs import services, until
from test_rds_instances import postgres
from test_rds_mysql import mysql
from test_rds_data import database as postgres_database, execute, failure, begin
from test_rds_data_mysql import database as mysql_database
from test_rds_data_results import database


def check_error(code, call, **kwargs):
    response = failure(code, call, **kwargs)
    model = call.__self__.meta.service_model.shape_for(code)
    assert response['ResponseMetadata']['HTTPStatusCode'] == model.metadata['error']['httpStatusCode'], response
    assert response['ResponseMetadata']['HTTPHeaders']['x-amzn-errortype'] == code
    assert response['ResponseMetadata']['RequestId']
    return response


def test_stopped_database_is_retryable_and_recovers(database):
    rds = database['rds']
    if database['engine'] == 'postgres':
        stop, start = rds.stop_db_instance, rds.start_db_instance
        identifier = dict(DBInstanceIdentifier='application')
    else:
        stop, start = rds.stop_db_cluster, rds.start_db_cluster
        identifier = dict(DBClusterIdentifier='data-api')
    execute(database, 'CREATE TABLE durable(id INTEGER PRIMARY KEY)')
    execute(database, 'INSERT INTO durable VALUES(42)')
    stop(**identifier)
    api, request = database['api'], database['request']
    for operation, fields in [(api.begin_transaction, {}), (api.execute_statement, dict(sql='SELECT 1')),
                              (api.batch_execute_statement, dict(sql='INSERT INTO durable VALUES(43)', parameterSets=[[]]))]:
        check_error('DatabaseUnavailableException', operation, **request, **fields)
    retrying = boto3.client('rds-data', endpoint_url=api.meta.endpoint_url, region_name='us-east-1',
        aws_access_key_id='test', aws_secret_access_key='test',
        config=Config(retries={'mode': 'standard', 'total_max_attempts': 3}))
    response = check_error('DatabaseUnavailableException', retrying.execute_statement, **request, sql='SELECT 1')
    assert response['ResponseMetadata']['RetryAttempts'] == 2
    start(**identifier)
    assert execute(database, 'SELECT id FROM durable')['records'] == [[{'longValue': 42}]]


def test_missing_endpoint_and_schema_validation(database):
    api, request = database['api'], database['request']
    unknown = dict(request, resourceArn='arn:aws:rds:us-east-1:000000000000:cluster:missing')
    for operation, fields in [(api.begin_transaction, {}), (api.execute_statement, dict(sql='SELECT 1')),
                              (api.batch_execute_statement, dict(sql='INSERT INTO absent VALUES(1)', parameterSets=[[]]))]:
        check_error('HttpEndpointNotEnabledException', operation, **unknown, **fields)
    execute(database, 'CREATE TABLE guarded(id INTEGER)')
    for schema in ['', 'public']:
        response = failure('ValidationException', api.execute_statement, **request, schema=schema, sql='INSERT INTO guarded VALUES(1)')
        assert response['ResponseMetadata']['HTTPStatusCode'] == 400
    assert execute(database, 'SELECT count(*) FROM guarded')['records'] == [[{'longValue': 0}]]
    # schema isn't a CommitTransaction member, so it is an ignored unknown field there.
    transaction = begin(database)
    execute(database, 'INSERT INTO guarded VALUES(1)', transactionId=transaction)
    response = requests.post(api.meta.endpoint_url + '/CommitTransaction', json=dict(request, transactionId=transaction, schema='ignored'), timeout=5)
    assert response.status_code == 200, response.text
    assert execute(database, 'SELECT count(*) FROM guarded')['records'] == [[{'longValue': 1}]]


def test_secret_and_login_failures_keep_distinct_error_classes(database):
    api, request = database['api'], database['request']
    original = database['secrets'].get_secret_value(SecretId=request['secretArn'])['SecretString']
    for value, code in [('not json', 'InvalidSecretException'), ('{}', 'InvalidSecretException'),
                        (json.dumps(dict(username='developer', password='wrong-password')), 'DatabaseErrorException')]:
        database['secrets'].put_secret_value(SecretId=request['secretArn'], SecretString=value)
        response = check_error(code, api.execute_statement, **request, sql='SELECT 1')
        assert 'wrong-password' not in response['Error']['Message']
    database['secrets'].put_secret_value(SecretId=request['secretArn'], SecretString=original)
    check_error('DatabaseErrorException', api.execute_statement, **dict(request, database='missing_database'), sql='SELECT 1')
    assert execute(database, 'SELECT 1')['records'] == [[{'longValue': 1}]]


def test_lost_native_session_rolls_back_and_invalidates_transaction(database):
    api, request = database['api'], database['request']
    execute(database, 'CREATE TABLE interrupted(id INTEGER)')
    transaction = begin(database)
    execute(database, 'INSERT INTO interrupted VALUES(1)', transactionId=transaction)
    pg = database['engine'] == 'postgres'
    connection_id = execute(database, 'SELECT pg_backend_pid()' if pg else 'SELECT CONNECTION_ID()', transactionId=transaction)['records'][0][0]['longValue']
    statement = 'SELECT pg_sleep(20)::text' if pg else 'SELECT SLEEP(20)'
    observed = f"SELECT count(*) FROM pg_stat_activity WHERE pid={connection_id} AND wait_event='PgSleep'" if pg else f"SELECT count(*) FROM information_schema.processlist WHERE ID={connection_id} AND STATE='User sleep'"
    with concurrent.futures.ThreadPoolExecutor() as pool:
        pending = pool.submit(check_error, 'DatabaseUnavailableException', api.execute_statement, **request, sql=statement, transactionId=transaction)
        until(lambda: execute(database, observed)['records'] == [[{'longValue': 1}]])
        execute(database, f'SELECT pg_terminate_backend({connection_id})' if pg else f'KILL CONNECTION {connection_id}')
        pending.result(timeout=5)
    check_error('TransactionNotFoundException', api.execute_statement, **request, sql='SELECT 1', transactionId=transaction)
    assert execute(database, 'SELECT count(*) FROM interrupted')['records'] == [[{'longValue': 0}]]


def test_rds_owner_outage_is_service_unavailable(database, services):
    execute(database, 'SELECT 1')
    database['rds_process'].terminate()
    database['rds_process'].wait(timeout=15)
    check_error('ServiceUnavailableError', database['api'].execute_statement, **database['request'], sql='SELECT 1')
    services('rds')
    assert execute(database, 'SELECT 2')['records'] == [[{'longValue': 2}]]


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_MYSQL') != '1', reason='Requires native MySQL')
@pytest.mark.parametrize('batch', [False, True])
def test_mysql_deadlock_cannot_turn_transaction_writes_into_autocommits(mysql_database, batch):
    database = mysql_database
    api, request = database['api'], database['request']
    execute(database, 'CREATE TABLE escaped_writes(id INTEGER)')
    execute(database, 'CREATE TABLE locked(id INT PRIMARY KEY, value INT)')
    execute(database, 'INSERT INTO locked VALUES(1,0),(2,0),(3,0),(4,0)')
    first, victim = begin(database), begin(database)
    execute(database, 'UPDATE locked SET value=value+1 WHERE id IN (1,3,4)', transactionId=first)
    execute(database, 'UPDATE locked SET value=value+1 WHERE id=2', transactionId=victim)
    connection_id = execute(database, 'SELECT CONNECTION_ID()', transactionId=first)['records'][0][0]['longValue']
    with concurrent.futures.ThreadPoolExecutor() as pool:
        pending = pool.submit(execute, database, 'UPDATE locked SET value=value+1 WHERE id=2', transactionId=first)
        until(lambda: execute(database, f"SELECT count(*) FROM information_schema.processlist WHERE ID={connection_id} AND INFO='UPDATE locked SET value=value+1 WHERE id=2'")['records'] == [[{'longValue': 1}]])
        operation = api.batch_execute_statement if batch else api.execute_statement
        fields = dict(parameterSets=[[]]) if batch else {}
        response = check_error('DatabaseErrorException', operation, **request, **fields, sql='UPDATE locked SET value=value+1 WHERE id=1', transactionId=victim)
        assert 'SQLSTATE: 40001' in response['Error']['Message']
        assert pending.result(timeout=5)['numberOfRecordsUpdated'] == 1
    check_error('TransactionNotFoundException', api.execute_statement, **request, sql='INSERT INTO escaped_writes VALUES(5)', transactionId=victim)
    finish = {k: v for k, v in request.items() if k != 'database'}
    check_error('TransactionNotFoundException', api.commit_transaction, **finish, transactionId=victim)
    api.commit_transaction(**finish, transactionId=first)
    assert execute(database, 'SELECT count(*) FROM escaped_writes')['records'] == [[{'longValue': 0}]]
    assert execute(database, 'SELECT id,value FROM locked ORDER BY id')['records'] == [[{'longValue': n}, {'longValue': 1}] for n in range(1,5)]


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')
def test_postgres_connection_limit_is_retryable(postgres_database):
    database = postgres_database
    execute(database, "CREATE ROLE limited LOGIN PASSWORD 'limited-password' CONNECTION LIMIT 1")
    secret = database['secrets'].create_secret(Name='limited', SecretString=json.dumps(dict(username='limited', password='limited-password')))['ARN']
    limited = dict(database, request=dict(database['request'], secretArn=secret))
    transaction = begin(limited)
    response = check_error('DatabaseUnavailableException', database['api'].execute_statement, **limited['request'], sql='SELECT 1')
    assert 'SQLSTATE: 53300' in response['Error']['Message']
    database['api'].rollback_transaction(**{k: v for k, v in limited['request'].items() if k != 'database'}, transactionId=transaction)
    assert execute(limited, 'SELECT 42')['records'] == [[{'longValue': 42}]]
