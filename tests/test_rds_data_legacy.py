"""Deprecated ExecuteSql uses native SQL sessions and the SDK's legacy result shape."""
import json
import os

import pytest
from test_sns import client
from test_rds_instances import postgres
from test_rds_mysql import mysql, PASSWORD
from test_rds_data import failure


@pytest.fixture(params=['postgres','mysql'])
def backend(request,emulator,postgres,mysql):
    if request.param=='postgres':
        if os.environ.get('AWS_MOCK_TEST_RDS')!='1':pytest.skip('Requires native PostgreSQL')
        arguments=['--postgres-bin',str(postgres)];engine='aurora-postgresql'
    else:
        if os.environ.get('AWS_MOCK_TEST_MYSQL')!='1':pytest.skip('Requires native MySQL')
        arguments=['--mysql-server',mysql[0],'--mysql-client',mysql[1]];engine='aurora-mysql'
    process,endpoint,state=emulator(*arguments);rds=client(endpoint,'rds');secrets=client(endpoint,'secretsmanager');api=client(endpoint,'rds-data')
    cluster=rds.create_db_cluster(DBClusterIdentifier='legacy',Engine=engine,MasterUsername='developer',MasterUserPassword=PASSWORD,DatabaseName='app',EnableHttpEndpoint=True,BackupRetentionPeriod=0)['DBCluster']
    secret=secrets.create_secret(Name='legacy-login',SecretString=json.dumps({'username':'developer','password':PASSWORD}))['ARN']
    legacy=dict(dbClusterOrInstanceArn=cluster['DBClusterArn'],awsSecretStoreArn=secret,database='app')
    modern=dict(resourceArn=cluster['DBClusterArn'],secretArn=secret,database='app')
    return api,legacy,modern,request.param


def run(backend,sql,**kwargs):
    api,request,_,_=backend
    return api.execute_sql(**request,sqlStatements=sql,**kwargs)['sqlStatementResults']


def values(result):
    return [row['values'] for row in result['resultFrame']['records']]


def test_native_multiple_statement_results_types_and_metadata(backend):
    _,_,_,engine=backend
    binary="decode('00ff','hex')" if engine=='postgres' else "X'00FF'"
    byte_type='bytea' if engine=='postgres' else 'varbinary(8)'
    real_type='real' if engine=='postgres' else 'float'
    results=run(backend,f"CREATE TABLE samples(id integer PRIMARY KEY, n bigint, flag boolean, fraction {real_type}, amount numeric(10,2), raw {byte_type}, label varchar(30)); INSERT INTO samples VALUES (1, 9223372036854775806, TRUE, 1.5, 2.25, {binary}, 'semi;colon'); SELECT * FROM samples; UPDATE samples SET label='updated' WHERE id=1; SELECT id FROM samples WHERE id=99")
    assert len(results)==5
    assert [result['numberOfRecordsUpdated'] for result in results]==[0,1,0,1,0]
    assert values(results[2])==[[{'intValue':1},{'bigIntValue':9223372036854775806},{'bitValue':True},{'realValue':1.5},{'stringValue':'2.25'},{'blobValue':b'\0\xff'},{'stringValue':'semi;colon'}]]
    metadata=results[2]['resultFrame']['resultSetMetadata']
    assert metadata['columnCount']==7
    assert metadata['columnMetadata'][0]['tableName']=='samples'
    assert metadata['columnMetadata'][4]['precision']==10 and metadata['columnMetadata'][4]['scale']==2
    assert values(results[4])==[] and results[4]['resultFrame']['resultSetMetadata']['columnCount']==1
    assert values(run(backend,'SELECT NULL AS absent')[0])==[[{'isNull':True}]]


def test_explicit_transactions_rollback_errors_and_autocommit(backend):
    api,request,modern,_=backend
    run(backend,'CREATE TABLE saved(id integer PRIMARY KEY)')
    results=run(backend,'BEGIN; INSERT INTO saved VALUES (1); ROLLBACK; SELECT count(*) AS count FROM saved')
    assert values(results[-1])==[[{'bigIntValue':0}]]
    run(backend,'BEGIN; INSERT INTO saved VALUES (2); COMMIT')
    failure('DatabaseErrorException',api.execute_sql,**request,sqlStatements='BEGIN; INSERT INTO saved VALUES (3); INSERT INTO saved VALUES (2); COMMIT')
    assert api.execute_statement(**modern,sql='SELECT sum(id) FROM saved')['records'] in [[[{'longValue':2}]],[[{'stringValue':'2'}]]]
    failure('DatabaseErrorException',api.execute_sql,**request,sqlStatements='INSERT INTO saved VALUES (4); INSERT INTO missing_table VALUES (5)')
    assert api.execute_statement(**modern,sql='SELECT count(*) FROM saved')['records']==[[{'longValue':2}]]
    run(backend,'BEGIN; INSERT INTO saved VALUES (6)')
    assert api.execute_statement(**modern,sql='SELECT count(*) FROM saved')['records']==[[{'longValue':2}]]


def test_native_parser_quotes_comments_and_procedure_bodies(backend):
    api,request,_,engine=backend
    if engine=='postgres':
        results=run(backend,"/* outer /* nested ; */ done */ SELECT $$dollar;quoted$$ AS body; -- comment ;\n SELECT E'escaped\\\';value' AS body; CREATE FUNCTION legacy_value() RETURNS text LANGUAGE sql AS $body$ SELECT 'function;body'::text; $body$; SELECT legacy_value();")
        assert values(results[0])==[[{'stringValue':'dollar;quoted'}]]
        assert values(results[1])==[[{'stringValue':"escaped';value"}]]
        assert values(results[-1])==[[{'stringValue':'function;body'}]]
        assert values(run(backend,'SELECT ARRAY[1,2] AS ints')[0])==[[{'arrayValues':[{'intValue':1},{'intValue':2}]}]]
        failure('BadRequestException',api.execute_sql,**request,sqlStatements='CREATE FUNCTION unsupported() RETURNS int LANGUAGE SQL BEGIN /* comment */ ATOMIC SELECT 1; END')
    else:
        results=run(backend,"SELECT 'semi;colon' AS body; # comment ;\n CREATE PROCEDURE legacy_values() BEGIN SELECT 7 AS value; SELECT 8 AS value; END; CALL legacy_values(); SELECT 9 AS value;")
        assert values(results[0])==[[{'stringValue':'semi;colon'}]]
        assert [next(iter(row[0].values())) for result in results if 'resultFrame' in result for row in values(result)][1:]==[7,8,9]


def test_legacy_response_limit_and_schema(backend):
    api,request,_,engine=backend
    schema='public' if engine=='postgres' else 'app'
    assert len(values(run(backend,'SELECT 1 AS value',schema=schema)[0]))==1
    failure('UnsupportedResultException',api.execute_sql,**request,sqlStatements="SELECT repeat('x',65537)")
    failure('UnsupportedResultException',api.execute_sql,**request,sqlStatements=';'.join(["SELECT repeat('x',60000)"]*18))
    failure('BadRequestException',api.execute_sql,**request,sqlStatements=' ')


def test_modern_transaction_recovers_with_savepoint(backend):
    api,_,request,_=backend
    api.execute_statement(**request,sql='CREATE TABLE savepoints(id integer PRIMARY KEY)')
    tx=api.begin_transaction(**request)['transactionId']
    args=dict(request,transactionId=tx)
    api.execute_statement(**args,sql='INSERT INTO savepoints VALUES (1)')
    api.execute_statement(**args,sql='SAVEPOINT checkpoint')
    failure('DatabaseErrorException',api.execute_statement,**args,sql='INSERT INTO savepoints VALUES (1)')
    api.execute_statement(**args,sql='/* recovery */ ROLLBACK /* saved */ TO SAVEPOINT checkpoint')
    api.execute_statement(**args,sql='INSERT INTO savepoints VALUES (2)')
    api.commit_transaction(resourceArn=request["resourceArn"],secretArn=request["secretArn"],transactionId=tx)
    assert api.execute_statement(**request,sql='SELECT count(*) FROM savepoints')['records']==[[{'longValue':2}]]
    failure('TransactionNotFoundException',api.execute_statement,**args,sql='SELECT 1')
