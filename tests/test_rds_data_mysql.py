"""Aurora MySQL Data API through independent owners and native verified TLS."""
import json
import os

import pytest

from test_discovered_logs import services
from test_rds_mysql import mysql, PASSWORD, sql
from test_rds_data import execute, failure, begin
from test_sns import client

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_MYSQL') != '1', reason='Requires native MySQL 8 and client tools')


@pytest.fixture
def database(services, mysql):
    process, endpoint, state = services('rds', '--mysql-server', mysql[0], '--mysql-client', mysql[1])
    rds = client(endpoint, 'rds')
    cluster = rds.create_db_cluster(DBClusterIdentifier='data-api', Engine='aurora-mysql',
        MasterUsername='developer', MasterUserPassword=PASSWORD, DatabaseName='app',
        EnableHttpEndpoint=True, BackupRetentionPeriod=1)['DBCluster']
    services('kms')
    _, endpoint, _ = services('secretsmanager')
    secrets = client(endpoint, 'secretsmanager')
    secret = secrets.create_secret(Name='database', SecretString=json.dumps({'username': 'developer', 'password': PASSWORD}))['ARN']
    api_process, endpoint, api_state = services('rds-data')
    yield dict(api=client(endpoint, 'rds-data'), request=dict(resourceArn=cluster['DBClusterArn'], secretArn=secret, database='app'),
        rds=rds, cluster=cluster, rds_state=state, rds_process=process, process=api_process, state=api_state, secrets=secrets)


def test_native_tls_and_generated_ids(database, mysql):
    assert execute(database, 'SELECT CURRENT_USER(), DATABASE()')['records'] == [[{'stringValue': 'developer@%'}, {'stringValue': 'app'}]]
    tls = execute(database, "SHOW SESSION STATUS LIKE 'Ssl_cipher'")['records']
    assert tls[0][1]['stringValue']
    execute(database, 'CREATE TABLE items(id BIGINT AUTO_INCREMENT PRIMARY KEY, amount DECIMAL(20,4), label TEXT)')
    payload = "quoted'; DROP TABLE items; -- :other"
    result = execute(database, 'INSERT INTO items(amount,label) VALUES (:amount,:label)', parameters=[
        {'name': 'amount', 'value': {'stringValue': '1234567890123456.1200'}, 'typeHint': 'DECIMAL'},
        {'name': 'label', 'value': {'stringValue': payload}}])
    assert result['numberOfRecordsUpdated'] == 1
    assert result['generatedFields'] == [{'longValue': 1}]
    result = execute(database, 'SELECT id, amount, label FROM items', includeResultMetadata=True)
    assert result['records'] == [[{'longValue': 1}, {'stringValue': '1234567890123456.1200'}, {'stringValue': payload}]]
    columns = result['columnMetadata']
    assert columns[0]['isAutoIncrement'] is True and columns[0]['tableName'] == 'items'
    assert columns[0]['precision'] == 19 and columns[2]['isSigned'] is False
    assert columns[1]['precision'] == 20 and columns[1]['scale'] == 4
    assert sql(mysql, database['rds_state'], dict(Address=database['cluster']['Endpoint'], Port=3306), 'SELECT id FROM items') == '1'


def test_parameters_types_and_mysql_lexing(database):
    result = execute(database, 'SELECT :blob, :nothing, :day, :stamp, :time, :json, :n + :n', parameters=[
        {'name': 'blob', 'value': {'blobValue': b'\x00\xff'}},
        {'name': 'nothing', 'value': {'isNull': True}},
        {'name': 'day', 'value': {'stringValue': '2026-12-03'}, 'typeHint': 'DATE'},
        {'name': 'stamp', 'value': {'stringValue': '2026-12-03 01:02:03.123456'}, 'typeHint': 'TIMESTAMP'},
        {'name': 'time', 'value': {'stringValue': '-27:02:03.120000'}, 'typeHint': 'TIME'},
        {'name': 'json', 'value': {'stringValue': '{"local":true}'}, 'typeHint': 'JSON'},
        {'name': 'n', 'value': {'longValue': 7}}])['records'][0]
    assert result[:5] == [{'blobValue': b'\x00\xff'}, {'isNull': True}, {'stringValue': '2026-12-03'},
        {'stringValue': '2026-12-03 01:02:03.123456'}, {'stringValue': '-27:02:03.12'}]
    assert json.loads(result[5]['stringValue']) == {'local': True}
    assert result[6] == {'doubleValue': 14.0}
    execute(database, 'CREATE TABLE flags(flag BOOLEAN, bits BIT(1), bytes VARBINARY(8), body VARCHAR(100))')
    execute(database, 'INSERT INTO flags VALUES (:flag,b\'1\',:blob,:body)', parameters=[
        {'name': 'flag', 'value': {'booleanValue': False}}, {'name': 'blob', 'value': {'blobValue': b'\x00\xff'}},
        {'name': 'body', 'value': {'stringValue': 'héllo 🦊'}}])
    assert execute(database, 'SELECT * FROM flags')['records'] == [[{'booleanValue': False}, {'booleanValue': True},
        {'blobValue': b'\x00\xff'}, {'stringValue': 'héllo 🦊'}]]
    assert execute(database, "SELECT 'escaped\\\':ignored;still', :n AS `colon:name`, 1--2 # :ignored\n/* :also */",
        parameters=[{'name': 'n', 'value': {'longValue': 9}}])['records'] == [[{'stringValue': "escaped':ignored;still"}, {'longValue': 9}, {'longValue': 3}]]
    transaction = begin(database)
    execute(database, "SET sql_mode='NO_BACKSLASH_ESCAPES'", transactionId=transaction)
    assert execute(database, "SELECT 'slash\\', :n", transactionId=transaction,
        parameters=[{'name': 'n', 'value': {'longValue': 2}}])['records'] == [[{'stringValue': 'slash\\'}, {'longValue': 2}]]
    execute(database, "SET sql_mode='ANSI_QUOTES'", transactionId=transaction)
    assert execute(database, 'SELECT "column\\" FROM (SELECT :n AS "column\\") AS source', transactionId=transaction,
        parameters=[{'name': 'n', 'value': {'longValue': 3}}])['records'] == [[{'longValue': 3}]]
    for statement in ['SELECT :missing', 'COMMIT', '/*comment*/ START TRANSACTION', '/*! COMMIT */']:
        failure('BadRequestException', database['api'].execute_statement, **database['request'], sql=statement)
    failure('ValidationException', database['api'].execute_statement, **database['request'], sql='SELECT 1; SELECT 2')


def test_transactions_and_atomic_batches(database):
    api, request = database['api'], database['request']
    execute(database, 'CREATE TABLE items(id BIGINT AUTO_INCREMENT PRIMARY KEY, label VARCHAR(80) UNIQUE)')
    transaction = begin(database)
    execute(database, "INSERT INTO items(label) VALUES ('first')", transactionId=transaction)
    assert execute(database, 'SELECT count(*) FROM items')['records'] == [[{'longValue': 0}]]
    assert execute(database, 'SELECT count(*) FROM items', transactionId=transaction)['records'] == [[{'longValue': 1}]]
    finish = {k: v for k, v in request.items() if k != 'database'}
    assert api.commit_transaction(**finish, transactionId=transaction)['transactionStatus'] == 'Transaction Committed'
    transaction = begin(database)
    execute(database, "INSERT INTO items(label) VALUES ('rolled back')", transactionId=transaction)
    assert api.rollback_transaction(**finish, transactionId=transaction)['transactionStatus'] == 'Rollback Complete'
    failure('TransactionNotFoundException', api.execute_statement, **request, sql='SELECT 1', transactionId=transaction)
    statement = 'INSERT INTO items(label) VALUES (:label)'
    parameter = lambda label: [{'name': 'label', 'value': {'stringValue': label}}]
    result = api.batch_execute_statement(**request, sql=statement, parameterSets=[parameter('second'), parameter('third')])
    assert result['updateResults'] == [{'generatedFields': [{'longValue': 3}]}, {'generatedFields': [{'longValue': 4}]}]
    failure('DatabaseErrorException', api.batch_execute_statement, **request, sql=statement,
        parameterSets=[parameter('atomic'), parameter('first')])
    failure('BadRequestException', api.batch_execute_statement, **request, sql=statement,
        parameterSets=[parameter('validated'), []])
    assert execute(database, 'SELECT label FROM items ORDER BY id')['records'] == [[{'stringValue': 'first'}], [{'stringValue': 'second'}], [{'stringValue': 'third'}]]
    assert api.batch_execute_statement(**request, sql="INSERT INTO items(label) VALUES ('empty')")['updateResults'] == []
    failure('BadRequestException', api.batch_execute_statement, **request, sql='SELECT * FROM items', parameterSets=[[]])
    # MySQL statement errors do not abort the entire transaction as PostgreSQL errors do.
    transaction = begin(database)
    execute(database, "INSERT INTO items(label) VALUES ('after error')", transactionId=transaction)
    failure('DatabaseErrorException', api.execute_statement, **request, sql="INSERT INTO items(label) VALUES ('first')", transactionId=transaction)
    api.commit_transaction(**finish, transactionId=transaction)
    assert execute(database, 'SELECT count(*) FROM items')['records'] == [[{'longValue': 4}]]


def test_endpoint_enable_disable_and_modify(database):
    rds, arn = database['rds'], database['request']['resourceArn']
    transaction = begin(database)
    assert rds.disable_http_endpoint(ResourceArn=arn)['HttpEndpointEnabled'] is False
    failure('HttpEndpointNotEnabledException', database['api'].execute_statement, **database['request'], sql='SELECT 1')
    failure('HttpEndpointNotEnabledException', database['api'].execute_statement, **database['request'], transactionId=transaction, sql='SELECT 1')
    assert rds.enable_http_endpoint(ResourceArn=arn)['HttpEndpointEnabled'] is True
    assert execute(database, 'SELECT 1')['records'] == [[{'longValue': 1}]]
    assert rds.modify_db_cluster(DBClusterIdentifier='data-api', EnableHttpEndpoint=False, ApplyImmediately=True)['DBCluster']['HttpEndpointEnabled'] is False
    failure('HttpEndpointNotEnabledException', database['api'].begin_transaction, **database['request'])
    rds.modify_db_cluster(DBClusterIdentifier='data-api', EnableHttpEndpoint=True, ApplyImmediately=True)
    assert execute(database, 'SELECT 2')['records'] == [[{'longValue': 2}]]


def test_native_limits_and_unsigned_integers(database):
    for statement in ["SELECT REPEAT('x',65537)", "WITH RECURSIVE numbers AS (SELECT 1 AS n UNION ALL SELECT n+1 FROM numbers WHERE n<1000) SELECT REPEAT('x',1100) FROM numbers",
                      'SELECT CAST(18446744073709551615 AS UNSIGNED)']:
        failure('UnsupportedResultException', database['api'].execute_statement, **database['request'], sql=statement)
    boundary = "WITH RECURSIVE numbers AS (SELECT 1 AS n UNION ALL SELECT n+1 FROM numbers WHERE n<16) SELECT REPEAT('x',65510) AS text FROM numbers"
    assert len(execute(database, boundary)['records']) == 16
    failure('UnsupportedResultException', database['api'].execute_statement, **database['request'], sql=boundary, includeResultMetadata=True)
    assert execute(database, 'SELECT 42')['records'] == [[{'longValue': 42}]]
    assert execute(database, 'SELECT CAST(9223372036854775807 AS UNSIGNED)')['records'] == [[{'longValue': 9223372036854775807}]]


def test_restart_and_independent_ownership(database, services):
    import test_rds_data
    test_rds_data.test_independent_restart_rolls_back_uncommitted_work(database, services)


def test_secret_required_each_time(database):
    import test_rds_data
    test_rds_data.test_secret_is_read_for_each_transaction_operation(database)


def test_rejects_untrusted_certificate(database):
    import test_rds_data
    test_rds_data.test_native_database_rejects_untrusted_certificate(database)


def test_concurrent_session_and_account_isolation(database, mysql):
    import concurrent.futures
    from test_discovered_logs import until
    transaction = begin(database)
    address = dict(Address=database['cluster']['Endpoint'], Port=3306)
    with concurrent.futures.ThreadPoolExecutor() as pool:
        query = pool.submit(execute, database, 'SELECT SLEEP(2)', transactionId=transaction)
        until(lambda: sql(mysql, database['rds_state'], address, "SELECT count(*) FROM information_schema.processlist WHERE INFO='SELECT SLEEP(2)'") == '1')
        failure('DatabaseErrorException', database['api'].execute_statement, **database['request'], transactionId=transaction, sql='SELECT 1')
        for other in [client(database['api'].meta.endpoint_url, 'rds-data', account='111122223333'),
                      client(database['api'].meta.endpoint_url, 'rds-data', region='eu-west-1')]:
            failure('TransactionNotFoundException', other.execute_statement, **database['request'], transactionId=transaction, sql='SELECT 1')
        assert query.result(timeout=5)['records'] == [[{'longValue': 0}]]


def test_real_timeout_cancels_write_and_rolls_back(database, mysql):
    import boto3
    import time
    from botocore.config import Config
    api = boto3.client('rds-data', endpoint_url=database['api'].meta.endpoint_url, aws_access_key_id='test',
        aws_secret_access_key='test', region_name='us-east-1', config=Config(read_timeout=65, retries={'max_attempts': 0}))
    execute(database, 'CREATE TABLE items(id INT PRIMARY KEY)')
    transaction = begin(database)
    execute(database, 'INSERT INTO items VALUES(1)', transactionId=transaction)
    database['rds'].modify_db_cluster(DBClusterIdentifier='data-api', MasterUserPassword='rotated-password', ApplyImmediately=True)
    database['secrets'].put_secret_value(SecretId=database['request']['secretArn'],
        SecretString=json.dumps({'username': 'developer', 'password': 'rotated-password'}))
    started = time.monotonic()
    response = failure('StatementTimeoutException', api.execute_statement, **database['request'], transactionId=transaction,
        sql='INSERT INTO items SELECT 2 WHERE SLEEP(60)=0')
    assert response['dbConnectionId'] > 0
    assert 44 < time.monotonic() - started < 55
    failure('TransactionNotFoundException', api.execute_statement, **database['request'], transactionId=transaction, sql='SELECT 1')
    assert execute(database, 'SELECT count(*) FROM items')['records'] == [[{'longValue': 0}]]
    assert sql(mysql, database['rds_state'], dict(Address=database['cluster']['Endpoint'], Port=3306),
        "SELECT count(*) FROM information_schema.processlist WHERE INFO='INSERT INTO items SELECT 2 WHERE SLEEP(60)=0'", password='rotated-password') == '0'


def test_batch_thousands_and_failover(database):
    api, request = database['api'], database['request']
    execute(database, 'CREATE TABLE items(id INT AUTO_INCREMENT PRIMARY KEY, value INT)')
    result = api.batch_execute_statement(**request, sql='INSERT INTO items(value) VALUES(:n)',
        parameterSets=[[{'name': 'n', 'value': {'longValue': n}}] for n in range(2000)])
    assert result['updateResults'] == [{'generatedFields': [{'longValue': n}]} for n in range(1, 2001)]
    rds = database['rds']
    for name in ['writer', 'reader']:
        rds.create_db_instance(DBInstanceIdentifier=name, DBClusterIdentifier='data-api', Engine='aurora-mysql', DBInstanceClass='db.r6g.large')
    rds.failover_db_cluster(DBClusterIdentifier='data-api', TargetDBInstanceIdentifier='reader')
    assert execute(database, 'SELECT COUNT(*), SUM(value) FROM items')['records'] == [[{'longValue': 2000}, {'stringValue': '1999000'}]]
    assert execute(database, 'INSERT INTO items(value) VALUES(42)')['generatedFields'] == [{'longValue': 2001}]


def test_discovered_workflow_waits_for_slow_mysql_and_reports_generated_id(database, services):
    from test_stepfunctions import finished, machine, start
    from test_stepfunctions_rds_data import task

    _, endpoint, _ = services('states')
    api = client(endpoint, 'stepfunctions')
    request = database['request']
    execute(database, 'CREATE TABLE jobs(id BIGINT AUTO_INCREMENT PRIMARY KEY, expired INT)')
    # Discovery's ordinary five-second timeout would lose the response after dispatch.
    arn = machine(api, {'Write': task('executeStatement', {
        'ResourceArn': request['resourceArn'], 'SecretArn': request['secretArn'], 'Database': 'app',
        'Sql': 'INSERT INTO jobs(expired) SELECT SLEEP(6)'}, End=True)})['stateMachineArn']
    output = json.loads(finished(api, start(api, arn), timeout=20)['output'])
    assert output['NumberOfRecordsUpdated'] == 1
    assert output['GeneratedFields'] == [{'LongValue': 1}]
    assert execute(database, 'SELECT id, expired FROM jobs')['records'] == [
        [{'longValue': 1}, {'longValue': 0}]]
