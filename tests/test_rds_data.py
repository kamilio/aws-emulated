"""RDS Data API exercises actual PostgreSQL through independent catalog owners."""
import concurrent.futures
import json
import os
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError

from test_discovered_logs import services
from test_rds_instances import postgres, create, sql
from test_sns import client

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


@pytest.fixture
def database(services, postgres):
    rds_process, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    rds = client(endpoint, 'rds')
    instance = create(rds)
    key_process, _, _ = services('kms')
    secret_process, endpoint, secret_state = services('secretsmanager')
    secrets = client(endpoint, 'secretsmanager')
    secret = secrets.create_secret(Name='database', SecretString=json.dumps({'username': 'developer', 'password': "local'pass\\word1"}))['ARN']
    process, endpoint, api_state = services('rds-data')
    api = client(endpoint, 'rds-data')
    request = dict(resourceArn=instance['DBInstanceArn'], secretArn=secret, database='app')
    yield dict(api=api, request=request, process=process, state=api_state, rds=rds, instance=instance,
               rds_process=rds_process, rds_state=state, secrets=secrets, secret_process=secret_process, key_process=key_process)
    # Fixture teardown closes any live sessions before the database is removed.


def execute(database, statement, **kwargs):
    return database['api'].execute_statement(**dict(database['request'], sql=statement, **kwargs))


def failure(code, call, **kwargs):
    with pytest.raises(ClientError) as caught: call(**kwargs)
    assert caught.value.response['Error']['Code'] == code, caught.value.response
    return caught.value.response


def begin(database):
    return database['api'].begin_transaction(**database['request'])['transactionId']


def test_native_tls_types_metadata_and_parameter_binding(database):
    result = execute(database, 'SELECT current_user, current_database(), (SELECT ssl FROM pg_stat_ssl WHERE pid=pg_backend_pid())')
    assert result['records'] == [[{'stringValue': 'developer'}, {'stringValue': 'app'}, {'booleanValue': True}]]
    assert execute(database, 'CREATE TABLE items(id serial PRIMARY KEY, amount numeric(20,4), label text)')['numberOfRecordsUpdated'] == 0
    payload = "quoted'; DROP TABLE items; -- :other"
    result = execute(database, 'INSERT INTO items(amount,label) VALUES (:amount,:label)', parameters=[
        {'name': 'amount', 'value': {'stringValue': '1234567890123456.1200'}, 'typeHint': 'DECIMAL'},
        {'name': 'label', 'value': {'stringValue': payload}}])
    assert result['numberOfRecordsUpdated'] == 1 and result['generatedFields'] == []
    result = execute(database, 'SELECT id, amount, label FROM items', includeResultMetadata=True)
    assert result['records'] == [[{'longValue': 1}, {'stringValue': '1234567890123456.1200'}, {'stringValue': payload}]]
    assert result['numberOfRecordsUpdated'] == 0
    columns = result['columnMetadata']
    assert columns[0]['isAutoIncrement'] is True and columns[0]['tableName'] == 'items'
    assert columns[1]['precision'] == 20 and columns[1]['scale'] == 4
    assert execute(database, "SELECT :n::bigint + :n, $$:ignored;$$, 'literal:ignored' /* :comment */ -- :ignored\n", parameters=[
        {'name': 'n', 'value': {'longValue': 7}}])['records'] == [[{'longValue': 14}, {'stringValue': ':ignored;'}, {'stringValue': 'literal:ignored'}]]
    result = execute(database, 'SELECT :blob, :flag, :nothing::text, :day, :stamp, :uuid, :json::jsonb', parameters=[
        {'name': 'blob', 'value': {'blobValue': b'\x00\xff'}},
        {'name': 'flag', 'value': {'booleanValue': False}},
        {'name': 'nothing', 'value': {'isNull': True}},
        {'name': 'day', 'value': {'stringValue': '2026-12-03'}, 'typeHint': 'DATE'},
        {'name': 'stamp', 'value': {'stringValue': '2026-12-03 01:02:03.123456'}, 'typeHint': 'TIMESTAMP'},
        {'name': 'uuid', 'value': {'stringValue': '01234567-89ab-cdef-0123-456789abcdef'}, 'typeHint': 'UUID'},
        {'name': 'json', 'value': {'stringValue': '{"local":true}'}, 'typeHint': 'JSON'},
    ])['records'][0]
    assert result[:5] == [{'blobValue': b'\x00\xff'}, {'booleanValue': False}, {'isNull': True}, {'stringValue': '2026-12-03'}, {'stringValue': '2026-12-03 01:02:03.123456'}]
    assert result[5] == {'stringValue': '01234567-89ab-cdef-0123-456789abcdef'}
    assert json.loads(result[6]['stringValue']) == {'local': True}


def test_real_transaction_isolation_commit_and_rollback(database, postgres):
    api, request = database['api'], database['request']
    execute(database, 'CREATE TABLE items(id integer PRIMARY KEY)')
    transaction = begin(database)
    execute(database, 'INSERT INTO items VALUES (1)', transactionId=transaction)
    assert execute(database, 'SELECT count(*) FROM items')['records'] == [[{'longValue': 0}]]
    assert execute(database, 'SELECT count(*) FROM items', transactionId=transaction)['records'] == [[{'longValue': 1}]]
    assert api.commit_transaction(**{k: v for k, v in request.items() if k != "database"}, transactionId=transaction)['transactionStatus'] == 'Transaction Committed'
    assert sql(postgres, database['instance'], database['rds_state'], 'SELECT id FROM items') == '1'
    failure('TransactionNotFoundException', api.execute_statement, **request, sql='SELECT 1', transactionId=transaction)
    transaction = begin(database)
    execute(database, 'INSERT INTO items VALUES (2)', transactionId=transaction)
    assert api.rollback_transaction(**{k: v for k, v in request.items() if k != "database"}, transactionId=transaction)['transactionStatus'] == 'Rollback Complete'
    assert execute(database, 'SELECT count(*) FROM items')['records'] == [[{'longValue': 1}]]


def test_batch_atomicity_returning_and_empty_sets(database):
    api, request = database['api'], database['request']
    execute(database, 'CREATE TABLE items(id integer PRIMARY KEY)')
    assert api.batch_execute_statement(**request, sql='INSERT INTO items VALUES (1)')['updateResults'] == []
    assert api.batch_execute_statement(**request, sql='INSERT INTO items VALUES (1)', parameterSets=[[]])['updateResults'] == [{'generatedFields': []}]
    failure('DatabaseErrorException', api.batch_execute_statement, **request, sql='INSERT INTO items VALUES (:id)', parameterSets=[
        [{'name': 'id', 'value': {'longValue': 2}}], [{'name': 'id', 'value': {'longValue': 1}}]])
    assert execute(database, 'SELECT id FROM items')['records'] == [[{'longValue': 1}]]
    assert api.batch_execute_statement(**request, sql='/* DML */ INSERT INTO items VALUES (3) RETURNING id', parameterSets=[[]])['updateResults'] == [{'generatedFields': []}]
    for statement in ['SELECT id FROM items', 'WITH changed AS (INSERT INTO items VALUES (99) RETURNING id) SELECT id FROM changed']:
        failure('BadRequestException', api.batch_execute_statement, **request, sql=statement, parameterSets=[[]])
    assert execute(database, 'SELECT id FROM items ORDER BY id')['records'] == [[{'longValue': 1}], [{'longValue': 3}]]
    assert execute(database, 'INSERT INTO items VALUES (4) RETURNING id')['records'] == [[{'longValue': 4}]]
    import requests
    # ExecuteStatement-only options are unknown fields on the batch operation.
    response = requests.post(api.meta.endpoint_url + '/BatchExecute', json=dict(request, sql='INSERT INTO items VALUES (5)',
        parameterSets=[[]], formatRecordsAs='JSON', resultSetOptions={'decimalReturnType': 'DOUBLE_OR_LONG'}), timeout=5)
    assert response.status_code == 200, response.text
    assert response.json()['updateResults'] == [{'generatedFields': []}]


def test_native_result_arrays_and_limits(database):
    assert execute(database, "SELECT ARRAY[1,2]::bigint[], ARRAY[true,false], ARRAY['a','b'], ARRAY[1.25,2.50]::numeric[]")['records'] == [[
        {'arrayValue': {'longValues': [1, 2]}}, {'arrayValue': {'booleanValues': [True, False]}},
        {'arrayValue': {'stringValues': ['a', 'b']}}, {'arrayValue': {'stringValues': ['1.25', '2.50']}}]]
    for statement in ["SELECT ARRAY[1,NULL]", "SELECT ARRAY[[1,2],[3,4]]", "SELECT ARRAY['a'::bytea]", "SELECT point(1,2)", "SELECT repeat('x',65537)", "SELECT repeat('x',1000) FROM generate_series(1,1100)"]:
        failure('UnsupportedResultException', database['api'].execute_statement, **database['request'], sql=statement)
    assert execute(database, 'SELECT 42')['records'] == [[{'longValue': 42}]]


def test_secret_is_read_for_each_transaction_operation(database):
    api, request = database['api'], database['request']
    transaction = begin(database)
    database['secrets'].delete_secret(SecretId=request['secretArn'], ForceDeleteWithoutRecovery=True)
    failure('SecretsErrorException', api.execute_statement, **request, transactionId=transaction, sql='SELECT 1')
    failure('SecretsErrorException', api.commit_transaction, **{k: v for k, v in request.items() if k != "database"}, transactionId=transaction)


def test_independent_restart_rolls_back_uncommitted_work(database, services):
    execute(database, 'CREATE TABLE items(id integer PRIMARY KEY)')
    execute(database, 'INSERT INTO items VALUES (1)')
    transaction = begin(database)
    execute(database, 'INSERT INTO items VALUES (2)', transactionId=transaction)
    database['process'].kill()
    database['process'].wait(timeout=10)
    services('rds-data')
    assert execute(database, 'SELECT id FROM items')['records'] == [[{'longValue': 1}]]
    failure('TransactionNotFoundException', database['api'].execute_statement, **database['request'], transactionId=transaction, sql='SELECT 1')
    with sqlite3.connect(database['state']) as state:
        tables = {row[0] for row in state.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert not tables & {'secrets', 'rds_resources', 'items'}
        assert state.execute('SELECT service,local FROM rdsdata_owners ORDER BY service').fetchall() == [('rds', 0), ('secretsmanager', 0)]
    assert b"local'pass" not in database['state'].read_bytes()


def test_busy_transaction_does_not_expose_foreign_session(database, postgres):
    api, request = database['api'], database['request']
    transaction = begin(database)
    with concurrent.futures.ThreadPoolExecutor() as pool:
        query = pool.submit(execute, database, "SELECT pg_sleep(2)::text", transactionId=transaction)
        deadline = time.monotonic() + 5
        while sql(postgres, database['instance'], database['rds_state'], "SELECT count(*) FROM pg_stat_activity WHERE application_name='aws-emulated-rds-data' AND wait_event='PgSleep'") != '1':
            assert time.monotonic() < deadline
            time.sleep(.02)
        failure('DatabaseErrorException', api.execute_statement, **request, transactionId=transaction, sql='SELECT 1')
        for other in [client(api.meta.endpoint_url, 'rds-data', account='111122223333'), client(api.meta.endpoint_url, 'rds-data', region='eu-west-1')]:
            failure('TransactionNotFoundException', other.execute_statement, **request, transactionId=transaction, sql='SELECT 1')
        assert query.result(timeout=5)['records'] == [[{'stringValue': ''}]]
    assert execute(database, 'SELECT 1', transactionId=transaction)['records'] == [[{'longValue': 1}]]


def test_sql_transaction_escape_and_failed_commit(database):
    api, request = database['api'], database['request']
    execute(database, 'CREATE TABLE items(id integer PRIMARY KEY)')
    transaction = begin(database)
    execute(database, 'INSERT INTO items VALUES (1)', transactionId=transaction)
    for statement in ['COMMIT', '-- comment\nEND', '/* outer /* inner */ end */ rollback', 'BEGIN', 'START TRANSACTION', "PREPARE TRANSACTION 'escaped'"]:
        failure('BadRequestException', api.execute_statement, **request, sql=statement, transactionId=transaction)
    assert execute(database, 'SELECT count(*) FROM items')['records'] == [[{'longValue': 0}]]
    # An actual SQL failure aborts the native transaction. COMMIT must not say its writes persisted.
    failure('DatabaseErrorException', api.execute_statement, **request, sql='INSERT INTO items VALUES (1)', transactionId=transaction)
    failure('DatabaseErrorException', api.commit_transaction, resourceArn=request['resourceArn'], secretArn=request['secretArn'], transactionId=transaction)
    assert execute(database, 'SELECT count(*) FROM items')['records'] == [[{'longValue': 0}]]
    failure('TransactionNotFoundException', api.execute_statement, **request, sql='SELECT 1', transactionId=transaction)


def test_parameters_comments_empty_results_and_database_names(database):
    api, request = database['api'], database['request']
    for statement, name in [("SELECT point(1,2) WHERE false", "POINT"), ("SELECT NULL::interval", "INTERVAL"), ("SELECT money(2)", "MONEY")]:
        response = failure('UnsupportedResultException', api.execute_statement, **request, sql=statement)
        assert response['Error']['Message'] == f'The result contains the unsupported data type {name}.'
    failure('UnsupportedResultException', api.execute_statement, **request, sql='SELECT ARRAY[]::bytea[]')
    failure('ValidationException', api.execute_statement, **request, sql='SELECT 1; /*separator*/ SELECT 2')
    failure('BadRequestException', api.execute_statement, **request, sql='SELECT :missing')
    failure('BadRequestException', api.execute_statement, **request, sql='SELECT :name', parameters=[{'name': 'name', 'value': {'longValue': 1}}, {'name': 'name', 'value': {'longValue': 2}}])
    assert execute(database, "SELECT $quote$:name;'a'$quote$, E'escaped\\\':not_a_parameter', :value::text /* nested /* ; */ :none */", parameters=[{'name': 'value', 'value': {'stringValue': 'safe'}}])['records'] == [[
        {'stringValue': ":name;'a'"}, {'stringValue': "escaped':not_a_parameter"}, {'stringValue': 'safe'}]]
    for name in ["app?sslmode=disable", "app options='-c statement_timeout=0'", ' app ']:
        failure('DatabaseErrorException', api.execute_statement, **dict(request, database=name), sql='SELECT 1')
    assert api.execute_statement(**{k: v for k, v in request.items() if k != 'database'}, sql='SELECT current_database()')['records'] == [[{'stringValue': 'app'}]]


def test_secret_rotation_and_owner_outage(database, services):
    api, request = database['api'], database['request']
    transaction = begin(database)
    database['rds'].modify_db_instance(DBInstanceIdentifier='application', MasterUserPassword='rotated-password', ApplyImmediately=True)
    failure('DatabaseErrorException', api.execute_statement, **request, sql='SELECT 1')
    database['secrets'].put_secret_value(SecretId=request['secretArn'], SecretString=json.dumps({'user': 'developer', 'password': 'rotated-password'}))
    assert execute(database, 'SELECT 1')['records'] == [[{'longValue': 1}]]
    assert execute(database, 'SELECT 2', transactionId=transaction)['records'] == [[{'longValue': 2}]]
    database['secret_process'].terminate(); database['secret_process'].wait(timeout=10)
    failure('SecretsErrorException', api.execute_statement, **request, sql='SELECT 1', transactionId=transaction)
    services('secretsmanager')
    assert execute(database, 'SELECT 3', transactionId=transaction)['records'] == [[{'longValue': 3}]]
    database['rds'].stop_db_instance(DBInstanceIdentifier='application')
    failure('DatabaseUnavailableException', api.execute_statement, **request, sql='SELECT 1')
    database['rds'].start_db_instance(DBInstanceIdentifier='application')
    failure('TransactionNotFoundException', api.execute_statement, **request, sql='SELECT 1', transactionId=transaction)
    assert execute(database, 'SELECT 4')['records'] == [[{'longValue': 4}]]


def test_real_aws_cli(database):
    from test_logs_cli import cli
    request = database['request']
    result = json.loads(cli(database['api'].meta.endpoint_url, 'rds-data', 'execute-statement',
        '--resource-arn', request['resourceArn'], '--secret-arn', request['secretArn'], '--database', 'app',
        '--sql', 'SELECT :value::bigint', '--parameters', json.dumps([{'name': 'value', 'value': {'longValue': 42}}])))
    assert result['records'] == [[{'longValue': 42}]]


def test_statement_timeout_cancels_native_query(database, postgres):
    import boto3
    from botocore.config import Config
    api = boto3.client('rds-data', endpoint_url=database['api'].meta.endpoint_url, aws_access_key_id='test',
                       aws_secret_access_key='test', region_name='us-east-1', config=Config(read_timeout=65, retries={'max_attempts': 0}))
    started = time.monotonic()
    response = failure('StatementTimeoutException', api.execute_statement, **database['request'], sql='SELECT pg_sleep(60)::text')
    assert response['dbConnectionId'] > 0
    assert 44 < time.monotonic() - started < 55
    assert sql(postgres, database['instance'], database['rds_state'], "SELECT count(*) FROM pg_stat_activity WHERE application_name='aws-emulated-rds-data' AND wait_event='PgSleep'") == '0'
    assert execute(database, 'SELECT 42')['records'] == [[{'longValue': 42}]]


def test_native_idle_transaction_expiry(database, postgres):
    execute(database, 'CREATE TABLE items(id integer PRIMARY KEY)')
    transaction = begin(database)
    execute(database, 'INSERT INTO items VALUES (1)', transactionId=transaction)
    deadline = time.monotonic() + 190
    while sql(postgres, database['instance'], database['rds_state'], "SELECT count(*) FROM pg_stat_activity WHERE application_name='aws-emulated-rds-data'") != '0':
        assert time.monotonic() < deadline, 'Idle transaction did not release its PostgreSQL session'
        time.sleep(1)
    failure('TransactionNotFoundException', database['api'].execute_statement, **database['request'], transactionId=transaction, sql='SELECT 1')
    assert execute(database, 'SELECT count(*) FROM items')['records'] == [[{'longValue': 0}]]


def test_data_api_sql_default_cloudwatch_logs(database, services):
    from test_discovered_logs import events, until
    from test_logs_cli import cli
    _, endpoint, _ = services('logs')
    logs = client(endpoint, 'logs')
    execute(database, "DO $$ BEGIN RAISE WARNING 'native-data-api-workload'; END $$")
    group = '/aws/rds/instance/application/postgresql'
    until(lambda: any('native-data-api-workload' in event['message'] for event in events(logs, group)))
    assert 'native-data-api-workload' in cli(endpoint, 'logs', 'tail', group, '--since', '1h')


def test_remote_ownership_survives_adding_local_modules(database, emulator, postgres, tmp_path, monkeypatch):
    monkeypatch.setenv("AWS_MOCK_POSTGRES_BIN", str(postgres))
    standalone = os.environ['AWS_MOCK_RDS_DATA_BINARY']
    combined = os.environ.get('AWS_MOCK_RDS_DATA_FULL_BINARY')
    if not combined: pytest.skip('Set AWS_MOCK_RDS_DATA_FULL_BINARY')
    arguments = ['--service-endpoints', str(tmp_path / 'endpoints.json')]
    process, endpoint, state = emulator(*arguments, executable=standalone)
    api = client(endpoint, 'rds-data')
    request = database['request']
    api.execute_statement(**request, sql='CREATE TABLE saved(value integer)')
    api.execute_statement(**request, sql='INSERT INTO saved VALUES (42)')
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator(*arguments, executable=combined)
    assert api.execute_statement(**request, sql='SELECT value FROM saved')['records'] == [[{'longValue': 42}]]
    with sqlite3.connect(state) as connection:
        assert connection.execute('SELECT service,local FROM rdsdata_owners ORDER BY service').fetchall() == [('rds', 0), ('secretsmanager', 0)]
        assert connection.execute('SELECT count(*) FROM rds_resources').fetchone()[0] == 0
        assert connection.execute('SELECT count(*) FROM secrets').fetchone()[0] == 0
    process.kill(); process.wait(timeout=10)
    emulator(*arguments, executable=standalone)
    assert api.execute_statement(**request, sql='SELECT value FROM saved')['records'] == [[{'longValue': 42}]]


def test_colocated_native_owner_and_removing_modules(emulator, postgres, monkeypatch):
    monkeypatch.setenv("AWS_MOCK_POSTGRES_BIN", str(postgres))
    combined = os.environ.get('AWS_MOCK_RDS_DATA_FULL_BINARY')
    if not combined: pytest.skip('Set AWS_MOCK_RDS_DATA_FULL_BINARY')
    arguments = []
    process, endpoint, state = emulator(executable=combined)
    instance = create(client(endpoint, 'rds'))
    secret = client(endpoint, 'secretsmanager').create_secret(Name='database', SecretString=json.dumps({'username': 'developer', 'password': "local'pass\\word1"}))['ARN']
    request = dict(resourceArn=instance['DBInstanceArn'], secretArn=secret, database='app')
    api = client(endpoint, 'rds-data')
    api.execute_statement(**request, sql='CREATE TABLE saved(value integer)')
    api.execute_statement(**request, sql='INSERT INTO saved VALUES (42)')
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator(executable=os.environ['AWS_MOCK_RDS_DATA_BINARY'])
    failure('ServiceUnavailableError', api.execute_statement, **request, sql='SELECT value FROM saved')
    process.kill(); process.wait(timeout=10)
    emulator(*arguments, executable=combined)
    assert api.execute_statement(**request, sql='SELECT value FROM saved')['records'] == [[{'longValue': 42}]]
    with sqlite3.connect(state) as connection:
        assert connection.execute('SELECT service,local FROM rdsdata_owners ORDER BY service').fetchall() == [('rds', 1), ('secretsmanager', 1)]


def test_client_disconnect_does_not_release_running_transaction(database, postgres):
    import socket
    from urllib.parse import urlsplit
    execute(database, 'CREATE TABLE items(id integer PRIMARY KEY)')
    transaction = begin(database)
    endpoint = urlsplit(database['api'].meta.endpoint_url)
    body = json.dumps(dict(database['request'], sql='INSERT INTO items SELECT 1 FROM pg_sleep(2)', transactionId=transaction)).encode()
    connection = socket.create_connection((endpoint.hostname, endpoint.port), timeout=5)
    connection.sendall(f'POST /Execute HTTP/1.1\r\nHost: {endpoint.netloc}\r\nContent-Type: application/json\r\nContent-Length: {len(body)}\r\n\r\n'.encode() + body)
    deadline = time.monotonic() + 5
    while sql(postgres, database['instance'], database['rds_state'], "SELECT count(*) FROM pg_stat_activity WHERE application_name='aws-emulated-rds-data' AND wait_event='PgSleep'") != '1':
        assert time.monotonic() < deadline
        time.sleep(.02)
    connection.close()
    failure('DatabaseErrorException', database['api'].execute_statement, **database['request'], transactionId=transaction, sql='SELECT 1')
    deadline = time.monotonic() + 5
    while True:
        try:
            result = execute(database, 'SELECT count(*) FROM items', transactionId=transaction)
            break
        except ClientError as error:
            assert error.response['Error']['Code'] == 'DatabaseErrorException'
            assert time.monotonic() < deadline
            time.sleep(.05)
    assert result['records'] == [[{'longValue': 1}]]
    assert execute(database, 'SELECT count(*) FROM items')['records'] == [[{'longValue': 0}]]


def test_independent_encrypted_secret_and_kms_outage(database, services):
    key_process = database['key_process']
    kms = client(services.endpoints['kms'], 'kms')
    key = kms.create_key()['KeyMetadata']['Arn']
    secret = database['secrets'].create_secret(Name='encrypted-database', KmsKeyId=key,
        SecretString=json.dumps({'username': 'developer', 'password': "local'pass\\word1"}))['ARN']
    request = dict(database['request'], secretArn=secret)
    api = database['api']
    transaction = api.begin_transaction(**request)['transactionId']
    assert api.execute_statement(**request, transactionId=transaction, sql='SELECT 42')['records'] == [[{'longValue': 42}]]
    key_process.terminate(); key_process.wait(timeout=10)
    failure('SecretsErrorException', api.execute_statement, **request, transactionId=transaction, sql='SELECT 1')
    services('kms')
    assert api.execute_statement(**request, transactionId=transaction, sql='SELECT 7')['records'] == [[{'longValue': 7}]]
    assert api.rollback_transaction(resourceArn=request['resourceArn'], secretArn=secret, transactionId=transaction)['transactionStatus'] == 'Rollback Complete'


def test_array_bound_is_logical_values_and_timestamp_precision(database):
    result = execute(database, 'SELECT array_agg(n::bigint) FROM generate_series(1,10000) AS n')
    assert result['records'] == [[{'arrayValue': {'longValues': list(range(1,10001))}}]]
    failure('UnsupportedResultException', database['api'].execute_statement, **database['request'], sql='SELECT array_agg(n::bigint) FROM generate_series(1,20000) AS n')
    assert execute(database, "SELECT '2026-12-03 01:02:03.120000'::timestamp, '2026-12-03 03:02:03.120000+02'::timestamptz")['records'] == [[
        {'stringValue': '2026-12-03 01:02:03.12'}, {'stringValue': '2026-12-03 01:02:03.12'}]]
    failure('ValidationException', database['api'].execute_statement, **database['request'], sql='   ')


def test_failed_owner_binding_never_executes_sql(database, postgres):
    with sqlite3.connect(database['state']) as state:
        state.execute("CREATE TRIGGER fail_binding BEFORE INSERT ON rdsdata_owners WHEN NEW.service='secretsmanager' BEGIN SELECT RAISE(FAIL,'binding failed'); END")
    response = failure('InternalServerErrorException', database['api'].execute_statement, **database['request'], sql='CREATE TABLE guarded(value integer)')
    assert response['ResponseMetadata']['HTTPStatusCode'] == 500
    assert sql(postgres, database['instance'], database['rds_state'], "SELECT count(*) FROM pg_tables WHERE tablename='guarded'") == '0'
    with sqlite3.connect(database['state']) as state:
        state.execute('DROP TRIGGER fail_binding')
    execute(database, 'CREATE TABLE guarded(value integer)')
    execute(database, 'INSERT INTO guarded VALUES (42)')
    assert execute(database, 'SELECT value FROM guarded')['records'] == [[{'longValue': 42}]]


def test_native_database_rejects_untrusted_certificate(database):
    import datetime
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import NameOID
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, 'Unrelated Data API test CA')])
    now = datetime.datetime.now(datetime.timezone.utc)
    certificate = (x509.CertificateBuilder().subject_name(name).issuer_name(name).public_key(key.public_key())
        .serial_number(x509.random_serial_number()).not_valid_before(now - datetime.timedelta(minutes=1))
        .not_valid_after(now + datetime.timedelta(days=1)).add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(key, hashes.SHA256()))
    ca = database['rds_state'].with_suffix('.rds') / 'ca.crt'
    original = ca.read_bytes()
    try:
        ca.write_bytes(certificate.public_bytes(serialization.Encoding.PEM))
        response = failure('DatabaseUnavailableException', database['api'].execute_statement, **database['request'], sql='SELECT 1')
        assert response['ResponseMetadata']['HTTPStatusCode'] == 504
    finally:
        ca.write_bytes(original)
    assert execute(database, 'SELECT 42')['records'] == [[{'longValue': 42}]]


def test_array_metadata_requires_nonnull_result(database):
    for statement, expected in [('SELECT ARRAY[1,2]', 4), ('SELECT ARRAY[]::bigint[]', -5),
                                ('SELECT NULL::bigint[]', 0), ('SELECT ARRAY[1,2] WHERE false', 0)]:
        result = execute(database, statement, includeResultMetadata=True)
        assert result['columnMetadata'][0]['arrayBaseColumnType'] == expected
