"""Native execution across the real 45-second Data API response deadline.

Contract: AWS ExecuteStatement continueAfterTimeout and StatementTimeoutException.
"""
import json
import socket
import time
from urllib.parse import urlsplit

import boto3
import pytest
from botocore.config import Config
import requests
from botocore.exceptions import ClientError

from test_discovered_logs import services
from test_rds_instances import postgres
from test_rds_mysql import mysql
from test_rds_data import database as postgres_database, execute, failure, begin
from test_rds_data_mysql import database as mysql_database
from test_rds_data_results import database
from test_sns import client


@pytest.fixture(autouse=True)
def response_timeout(database):
    database['api'] = boto3.client('rds-data', endpoint_url=database['api'].meta.endpoint_url,
        aws_access_key_id='test', aws_secret_access_key='test', region_name='us-east-1',
        config=Config(read_timeout=65, retries={'max_attempts': 0}))


def sleeping_insert(database, seconds):
    if database['engine'] == 'postgres':
        return f'INSERT INTO continued SELECT 1 FROM pg_sleep({seconds})'
    return f'INSERT INTO continued SELECT 1 WHERE SLEEP({seconds})=0'


def count(database, **kwargs):
    return execute(database, 'SELECT count(*) FROM continued', **kwargs)['records'][0][0]['longValue']


def until(check, seconds=20):
    deadline = time.monotonic() + seconds
    while True:
        result = check()
        if result: return result
        assert time.monotonic() < deadline, 'Continued SQL did not finish'
        time.sleep(.1)


def test_quick_continuation_and_timeout_setting_restored(database):
    transaction = begin(database)
    setting = "SELECT current_setting('statement_timeout')" if database['engine'] == 'postgres' else 'SELECT @@SESSION.max_execution_time'
    field = 'stringValue' if database['engine'] == 'postgres' else 'longValue'
    for continuation, expected in [(True, '0'), (False, '45s'), (True, '0'), (None, '45s')]:
        if database['engine'] == 'mysql': expected = 0 if expected == '0' else 45000
        options = {} if continuation is None else dict(continueAfterTimeout=continuation)
        assert execute(database, setting, transactionId=transaction, **options)['records'][0][0][field] == expected
    endpoint = database['api'].meta.endpoint_url
    for value in ['true', 1, None]:
        response = requests.post(endpoint + '/Execute', json=dict(database['request'], sql='SELECT 1', continueAfterTimeout=value), timeout=5)
        assert response.status_code == 400 and 'must be boolean' in response.json()['message']
    execute(database, 'CREATE TABLE ignored(id INTEGER)')
    response = requests.post(endpoint + '/BatchExecute', json=dict(database['request'], sql='INSERT INTO ignored VALUES (1)',
        parameterSets=[[]], continueAfterTimeout='ignored'), timeout=5)
    assert response.status_code == 200, response.text


@pytest.mark.parametrize('transactional', [False, True])
def test_write_continues_after_response_timeout(database, transactional):
    execute(database, 'CREATE TABLE continued(id INTEGER PRIMARY KEY)')
    transaction = begin(database) if transactional else None
    options = dict(transactionId=transaction) if transaction else {}
    connection_id = None
    if transaction:
        statement = 'SELECT pg_backend_pid()' if database['engine'] == 'postgres' else 'SELECT CONNECTION_ID()'
        connection_id = execute(database, statement, **options)['records'][0][0]['longValue']
    started = time.monotonic()
    response = failure('StatementTimeoutException', database['api'].execute_statement, **database['request'],
        sql=sleeping_insert(database, 50), continueAfterTimeout=True, **options)
    assert 44 < time.monotonic() - started < 49
    assert response['dbConnectionId'] > 0
    if connection_id: assert response['dbConnectionId'] == connection_id
    assert count(database) == 0
    if transaction:
        failure('DatabaseErrorException', database['api'].execute_statement, **database['request'], sql='SELECT 1', **options)
        finish = {k: v for k, v in database['request'].items() if k != 'database'}
        for operation in [database['api'].commit_transaction, database['api'].rollback_transaction]:
            failure('DatabaseErrorException', operation, **finish, **options)
        def finished():
            try: return count(database, **options) == 1
            except ClientError as error:
                assert error.response['Error']['Code'] == 'DatabaseErrorException'
                return False
        until(finished)
        assert count(database) == 0
        database['api'].commit_transaction(**finish, **options)
    until(lambda: count(database) == 1)
    # Primary key and count prove the timed-out request was executed once.
    assert count(database) == 1


def test_disconnected_client_keeps_transaction_busy(database):
    execute(database, 'CREATE TABLE continued(id INTEGER PRIMARY KEY)')
    transaction = begin(database)
    endpoint = urlsplit(database['api'].meta.endpoint_url)
    body = json.dumps(dict(database['request'], sql=sleeping_insert(database, 2), transactionId=transaction, continueAfterTimeout=True)).encode()
    connection = socket.create_connection((endpoint.hostname, endpoint.port), timeout=5)
    connection.sendall(f'POST /Execute HTTP/1.1\r\nHost: {endpoint.netloc}\r\nContent-Type: application/json\r\nContent-Length: {len(body)}\r\n\r\n'.encode() + body)
    time.sleep(.2)
    connection.close()
    failure('DatabaseErrorException', database['api'].execute_statement, **database['request'], transactionId=transaction, sql='SELECT 1')
    def finished():
        try: return count(database, transactionId=transaction) == 1
        except ClientError as error:
            assert error.response['Error']['Code'] == 'DatabaseErrorException'
            return False
    until(finished, 5)
    assert count(database) == 0


def test_restart_cancels_continued_transaction(database, services):
    execute(database, 'CREATE TABLE continued(id INTEGER PRIMARY KEY)')
    transaction = begin(database)
    response = failure('StatementTimeoutException', database['api'].execute_statement, **database['request'],
        sql=sleeping_insert(database, 52), transactionId=transaction, continueAfterTimeout=True)
    assert response['dbConnectionId'] > 0
    database['process'].terminate()
    database['process'].wait(timeout=10)
    _, endpoint, _ = services('rds-data')
    database['api'] = client(endpoint, 'rds-data')
    failure('TransactionNotFoundException', database['api'].execute_statement, **database['request'], transactionId=transaction, sql='SELECT 1')
    time.sleep(8)
    assert count(database) == 0


def test_ddl_continues_after_response_timeout(database):
    statement = 'CREATE TABLE completed AS SELECT 1 AS id FROM pg_sleep(50)' if database['engine'] == 'postgres' else 'CREATE TABLE completed AS SELECT 1 AS id WHERE SLEEP(50)=0'
    response = failure('StatementTimeoutException', database['api'].execute_statement, **database['request'],
        sql=statement, continueAfterTimeout=True)
    assert response['dbConnectionId'] > 0
    def finished():
        try: return execute(database, 'SELECT id FROM completed')['records'] == [[{'longValue': 1}]]
        except ClientError as error:
            assert error.response['Error']['Code'] == 'DatabaseErrorException'
            return False
    until(finished)
