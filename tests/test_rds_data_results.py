"""Data API result formats against native PostgreSQL and Aurora MySQL.

Contracts: AWS ResultSetOptions API reference and Aurora data-api-json guide.
"""
import json
import os

import pytest

from test_discovered_logs import services
from test_rds_instances import postgres
from test_rds_mysql import mysql
from test_rds_data import database as postgres_database, execute, failure, begin
from test_rds_data_mysql import database as mysql_database


@pytest.fixture(params=['postgres', 'mysql'])
def database(request):
    flag = 'AWS_MOCK_TEST_RDS' if request.param == 'postgres' else 'AWS_MOCK_TEST_MYSQL'
    if os.environ.get(flag) != '1': pytest.skip('Set ' + flag + '=1 for native database scenarios')
    result = request.getfixturevalue(request.param + '_database')
    return dict(result, engine=request.param)


def test_json_records_labels_escaping_and_metadata(database):
    payload = 'quotes " \\ \n \t 🦊'
    statement = 'SELECT CAST(7 AS INTEGER) AS id, :label AS name, NULL AS missing'
    if database['engine'] == 'mysql': statement = statement.replace('AS INTEGER', 'AS SIGNED')
    result = execute(database, statement,
        parameters=[{'name': 'label', 'value': {'stringValue': payload}}],
        formatRecordsAs='JSON', includeResultMetadata=True)
    assert json.loads(result['formattedRecords']) == [{'id': 7, 'name': payload, 'missing': None}]
    assert not result.get('records') and not result.get('columnMetadata')
    assert result['numberOfRecordsUpdated'] == 0


def test_numeric_return_options(database):
    statement = 'SELECT CAST(42 AS DECIMAL(10,0)) AS whole, CAST(42 AS DECIMAL(10,2)) AS scaled, CAST(9223372036854775807 AS BIGINT) AS large'
    if database['engine'] == 'mysql': statement = statement.replace('AS BIGINT', 'AS SIGNED')
    result = execute(database, statement, resultSetOptions={'decimalReturnType': 'DOUBLE_OR_LONG', 'longReturnType': 'STRING'})
    assert result['records'] == [[{'longValue': 42}, {'doubleValue': 42.0}, {'stringValue': '9223372036854775807'}]]
    result = execute(database, statement, formatRecordsAs='JSON', resultSetOptions={'decimalReturnType': 'DOUBLE_OR_LONG', 'longReturnType': 'STRING'})
    row = json.loads(result['formattedRecords'])[0]
    assert row == {'whole': 42, 'scaled': 42.0, 'large': '9223372036854775807'}
    assert isinstance(row['whole'], int) and isinstance(row['scaled'], float)


def test_default_options_preserve_precision_and_metadata(database):
    statement = 'SELECT CAST(-9223372036854775808 AS BIGINT) AS small, CAST(1234567890123456.1200 AS DECIMAL(20,4)) AS amount'
    if database['engine'] == 'mysql': statement = statement.replace('AS BIGINT', 'AS SIGNED')
    expected = [[{'longValue': -9223372036854775808}, {'stringValue': '1234567890123456.1200'}]]
    for options in [{}, {'longReturnType': 'LONG', 'decimalReturnType': 'STRING'}]:
        result = execute(database, statement, resultSetOptions=options, includeResultMetadata=True)
        assert result['records'] == expected
        assert [m['label'] for m in result['columnMetadata']] == ['small', 'amount']
        assert result.get('formattedRecords') is None
    result = execute(database, statement, formatRecordsAs='JSON')
    assert json.loads(result['formattedRecords']) == [{'small': -9223372036854775808, 'amount': '1234567890123456.1200'}]


def test_decimal_scale_and_rounding(database):
    result = execute(database, 'SELECT CAST(-17 AS DECIMAL(10,0)) AS integral, CAST(0.000012 AS DECIMAL(12,6)) AS fraction, CAST(9007199254740993.00 AS DECIMAL(20,2)) AS rounded',
        resultSetOptions={'decimalReturnType': 'DOUBLE_OR_LONG'})
    assert result['records'] == [[{'longValue': -17}, {'doubleValue': 0.000012}, {'doubleValue': 9007199254740992.0}]]
    result = execute(database, 'SELECT CAST(123456789012345678901234567890 AS DECIMAL(30,0)) AS exact',
        resultSetOptions={'decimalReturnType': 'STRING'})
    assert result['records'] == [[{'stringValue': '123456789012345678901234567890'}]]
    failure('UnsupportedResultException', database['api'].execute_statement, **database['request'],
        sql='SELECT CAST(123456789012345678901234567890 AS DECIMAL(30,0)) AS overflow', resultSetOptions={'decimalReturnType': 'DOUBLE_OR_LONG'})


def test_duplicate_labels_empty_results_and_empty_labels(database):
    for statement in ['SELECT 1 AS same, 2 AS same', 'SELECT 1 AS same, 2 AS same WHERE 1=0']:
        failure('BadRequestException', database['api'].execute_statement, **database['request'], sql=statement, formatRecordsAs='JSON')
        assert execute(database, statement)['records'] in ([[{'longValue': 1}, {'longValue': 2}]], [])
    assert json.loads(execute(database, 'SELECT 1 AS lower, 2 AS "LOWER"', formatRecordsAs='JSON')['formattedRecords']) == [{'lower': 1, 'LOWER': 2}]
    result = execute(database, 'SELECT 1 AS unused WHERE 1=0', formatRecordsAs='JSON', includeResultMetadata=True)
    assert result['formattedRecords'] == '[]' and not result.get('columnMetadata') and not result.get('records')
    if database['engine'] == 'mysql':
        assert json.loads(execute(database, "SELECT 1 AS ''", formatRecordsAs='JSON')['formattedRecords']) == [{'': 1}]


def test_json_blobs_booleans_dates_and_sql_json(database):
    day = '2026-12-03'
    statement = 'SELECT :blob AS bytes, CAST(:day AS DATE) AS day, :document AS document'
    result = execute(database, statement, formatRecordsAs='JSON', parameters=[
        {'name': 'blob', 'value': {'blobValue': b'\x00\xff'}},
        {'name': 'day', 'value': {'stringValue': day}},
        {'name': 'document', 'value': {'stringValue': '{"answer":42}'}, 'typeHint': 'JSON'}])
    row = json.loads(result['formattedRecords'])[0]
    assert row['bytes'] == 'AP8=' and row['day'] == day
    # SQL JSON is a string value in the result, not recursively inserted as an object.
    assert json.loads(row['document']) == {'answer': 42}
    execute(database, 'CREATE TABLE flags(flag BOOLEAN)')
    execute(database, 'INSERT INTO flags VALUES (TRUE), (FALSE), (NULL)')
    assert json.loads(execute(database, 'SELECT flag FROM flags ORDER BY flag', formatRecordsAs='JSON')['formattedRecords']) in (
        [{'flag': False}, {'flag': True}, {'flag': None}], [{'flag': None}, {'flag': False}, {'flag': True}])


def test_json_writes_transactions_and_returning(database):
    execute(database, 'CREATE TABLE items(id INTEGER PRIMARY KEY, amount DECIMAL(10,2))')
    tx = begin(database)
    result = execute(database, 'INSERT INTO items VALUES (1, 12.50)', formatRecordsAs='JSON', transactionId=tx)
    assert result['numberOfRecordsUpdated'] == 1
    assert json.loads(execute(database, 'SELECT * FROM items', formatRecordsAs='JSON')['formattedRecords']) == []
    assert json.loads(execute(database, 'SELECT * FROM items', formatRecordsAs='JSON', transactionId=tx,
        resultSetOptions={'decimalReturnType': 'DOUBLE_OR_LONG', 'longReturnType': 'STRING'})['formattedRecords']) == [{'id': '1', 'amount': 12.5}]
    database['api'].commit_transaction(resourceArn=database['request']['resourceArn'], secretArn=database['request']['secretArn'], transactionId=tx)
    if database['engine'] == 'postgres':
        result = execute(database, 'INSERT INTO items VALUES (2, 42.00) RETURNING id, amount', formatRecordsAs='JSON')
        assert json.loads(result['formattedRecords']) == [{'id': 2, 'amount': '42.00'}]
        assert result['numberOfRecordsUpdated'] == 0


def test_invalid_options_are_rejected_before_writes(database):
    execute(database, 'CREATE TABLE guarded(id INTEGER)')
    for kwargs in [dict(formatRecordsAs='XML'), dict(resultSetOptions={'longReturnType': 'NUMBER'}),
                   dict(resultSetOptions={'decimalReturnType': 'DOUBLE'})]:
        failure('BadRequestException', database['api'].execute_statement, **database['request'], sql='INSERT INTO guarded VALUES(1)', **kwargs)
    # These fields belong only to ExecuteStatement and are ignored for batches.
    import requests
    response = requests.post(database['api'].meta.endpoint_url + '/BatchExecute',
        json=dict(database['request'], sql='INSERT INTO guarded VALUES(2)', parameterSets=[[]], formatRecordsAs='XML', resultSetOptions='unused'), timeout=10)
    assert response.status_code == 200, response.text
    assert execute(database, 'SELECT id FROM guarded')['records'] == [[{'longValue': 2}]]
    for value in [[], 'bad', 42, {'longReturnType': []}]:
        response = requests.post(database['api'].meta.endpoint_url + '/Execute',
            json=dict(database['request'], sql='INSERT INTO guarded VALUES(3)', resultSetOptions=value), timeout=10)
        assert response.status_code == 400
    assert execute(database, 'SELECT id FROM guarded')['records'] == [[{'longValue': 2}]]


def test_json_large_results_and_limits(database):
    prefix = 'WITH RECURSIVE numbers AS (SELECT 1 AS n UNION ALL SELECT n+1 FROM numbers WHERE n<1000)'
    statement = prefix + " SELECT REPEAT('x', 2000) AS value FROM numbers"
    failure('UnsupportedResultException', database['api'].execute_statement, **database['request'], sql=statement)
    result = execute(database, statement, formatRecordsAs='JSON')
    assert len(result['formattedRecords']) > 1024 * 1024
    assert len(json.loads(result['formattedRecords'])) == 1000
    # The 10 MiB limit applies to the JSON string, including aliases and escaping.
    result = execute(database, prefix + " SELECT REPEAT('x', 10400) AS value FROM numbers", formatRecordsAs='JSON')
    assert 9 * 1024 * 1024 < len(result['formattedRecords']) < 10 * 1024 * 1024
    escaped = execute(database, prefix + " SELECT REPEAT(:quote, 5200) AS value FROM numbers", formatRecordsAs='JSON',
        parameters=[{'name': 'quote', 'value': {'stringValue': '"'}}])
    assert len(escaped['formattedRecords']) < 10 * 1024 * 1024
    assert len(json.dumps(escaped, ensure_ascii=False)) > 10 * 1024 * 1024
    assert len(json.loads(escaped['formattedRecords'])) == 1000
    for expression in ["REPEAT('x',10500)", "REPEAT('🦊',2700)"]:
        failure('BadRequestException', database['api'].execute_statement, **database['request'], sql=prefix + ' SELECT ' + expression + ' AS value FROM numbers', formatRecordsAs='JSON')
    failure('UnsupportedResultException', database['api'].execute_statement, **database['request'], sql="SELECT REPEAT('x',65537) AS value", formatRecordsAs='JSON')
    assert json.loads(execute(database, 'SELECT 42 AS value', formatRecordsAs='JSON')['formattedRecords']) == [{'value': 42}]


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')
def test_postgres_arrays_and_domains(postgres_database):
    database = postgres_database
    execute(database, 'CREATE DOMAIN money_value AS NUMERIC(12,2)')
    result = execute(database, "SELECT ARRAY[1,2]::bigint[] AS ids, ARRAY[1.25,2.50]::numeric[] AS amounts, 3.50::money_value AS amount, ARRAY[true,false] AS flags",
        resultSetOptions={'longReturnType': 'STRING', 'decimalReturnType': 'DOUBLE_OR_LONG'})
    assert result['records'] == [[{'arrayValue': {'stringValues': ['1','2']}}, {'arrayValue': {'doubleValues': [1.25,2.50]}},
        {'doubleValue': 3.5}, {'arrayValue': {'booleanValues': [True,False]}}]]
    result = execute(database, "SELECT ARRAY[1,2]::bigint[] AS ids, ARRAY[1.25,2.50]::numeric[] AS amounts, ARRAY['a','b']::text[] AS labels",
        formatRecordsAs='JSON', resultSetOptions={'longReturnType': 'STRING', 'decimalReturnType': 'DOUBLE_OR_LONG'})
    assert json.loads(result['formattedRecords']) == [{'ids':['1','2'],'amounts':[1.25,2.50],'labels':['a','b']}]
    assert json.loads(execute(database, 'SELECT ARRAY[]::int[] AS empty, NULL::int[] AS missing', formatRecordsAs='JSON')['formattedRecords']) == [{'empty': [], 'missing': None}]


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_MYSQL') != '1', reason='Requires native MySQL')
def test_mysql_unsigned_integer_strings(mysql_database):
    database = mysql_database
    sql = 'SELECT CAST(18446744073709551615 AS UNSIGNED) AS value'
    assert execute(database, sql, resultSetOptions={'longReturnType': 'STRING'})['records'] == [[{'stringValue': '18446744073709551615'}]]
    assert json.loads(execute(database, sql, formatRecordsAs='JSON', resultSetOptions={'longReturnType': 'STRING'})['formattedRecords']) == [{'value': '18446744073709551615'}]


@pytest.mark.parametrize('engine', ['postgres', 'mysql'])
def test_json_result_errors_release_native_reads(request, engine):
    flag = 'AWS_MOCK_TEST_RDS' if engine == 'postgres' else 'AWS_MOCK_TEST_MYSQL'
    if os.environ.get(flag) != '1': pytest.skip('Requires native database')
    database = request.getfixturevalue(engine + '_database')
    tx = begin(database)
    execute(database, 'CREATE TABLE error_cleanup(id INTEGER)')
    execute(database, 'INSERT INTO error_cleanup VALUES (1)', transactionId=tx)
    statement = "WITH RECURSIVE numbers AS (SELECT 1 AS n UNION ALL SELECT n+1 FROM numbers WHERE n<1000) SELECT REPEAT('x',11000) AS value FROM numbers"
    failure('BadRequestException', database['api'].execute_statement, **database['request'], transactionId=tx, sql=statement, formatRecordsAs='JSON')
    if engine == 'mysql':
        failure('TransactionNotFoundException', database['api'].execute_statement, **database['request'], transactionId=tx, sql='SELECT 1')
        assert execute(database, 'SELECT COUNT(*) FROM error_cleanup')['records'] == [[{'longValue': 0}]]
    else:
        database['api'].rollback_transaction(resourceArn=database['request']['resourceArn'], secretArn=database['request']['secretArn'], transactionId=tx)
    assert json.loads(execute(database, 'SELECT 7 AS value', formatRecordsAs='JSON')['formattedRecords']) == [{'value':7}]
