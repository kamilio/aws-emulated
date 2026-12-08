"""RDS Proxy runs native initialization SQL before exposing a new session."""
import os
from pathlib import Path

import pytest

from test_discovered_logs import services, until
from test_rds import client, error
from test_rds_instances import postgres, sql, create as instance
from test_rds_custom_endpoints import cluster, session
from test_rds_members import create as member
from test_rds_proxy_endpoints import proxy, endpoint, address

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS')!='1',reason='Requires native PostgreSQL')


def configure(api,query,**settings):
    return api.modify_db_proxy_target_group(DBProxyName='application-proxy',TargetGroupName='default',
        ConnectionPoolConfig=dict(InitQuery=query,**settings))['DBProxyTargetGroup']['ConnectionPoolConfig']


def remove(api):
    api.delete_db_proxy(DBProxyName='application-proxy')
    for row in api.describe_db_instances()['DBInstances']:api.delete_db_instance(DBInstanceIdentifier=row['DBInstanceIdentifier'],SkipFinalSnapshot=True)
    for row in api.describe_db_clusters()['DBClusters']:api.delete_db_cluster(DBClusterIdentifier=row['DBClusterIdentifier'],SkipFinalSnapshot=True)


@pytest.mark.parametrize('mode',['postgres16','postgres17','direct17','plaintext16'])
def test_initialization_settings_rows_and_restart(services,postgres,mode,monkeypatch):
    major='17' if mode.endswith('17') else '16'
    if major=='17':
        if not os.environ.get('AWS_MOCK_POSTGRES17_BIN'):pytest.skip('Set AWS_MOCK_POSTGRES17_BIN')
        postgres=Path(os.environ['AWS_MOCK_POSTGRES17_BIN']).resolve()
    process,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    group=cluster(api,major=major);member(api);member(api,'reader-a');member(api,'reader-b')
    if mode=='plaintext16':
        api.create_db_cluster_parameter_group(DBClusterParameterGroupName='plain',DBParameterGroupFamily='aurora-postgresql16',Description='Native plaintext')
        api.modify_db_cluster_parameter_group(DBClusterParameterGroupName='plain',Parameters=[dict(ParameterName='rds.force_ssl',ParameterValue='0',ApplyMethod='immediate')])
        api.modify_db_cluster(DBClusterIdentifier='application',DBClusterParameterGroupName='plain',ApplyImmediately=True)
        api.reboot_db_cluster(DBClusterIdentifier='application')
    doc=proxy(api);api.register_db_proxy_targets(DBProxyName='application-proxy',DBClusterIdentifiers=['application'])
    reader=endpoint(api,'reads','READ_ONLY')
    if mode=='plaintext16':api.modify_db_proxy(DBProxyName='application-proxy',RequireTLS=False)
    else:monkeypatch.setenv('PGCHANNELBINDING','require')
    if mode=='direct17':monkeypatch.setenv('PGSSLNEGOTIATION','direct')
    query="SET search_path TO 'app schema',public; SET statement_timeout='1800ms'; SET timezone='Pacific/Chatham'; SELECT repeat('discard',16384)"
    assert configure(api,query)['InitQuery']==query
    for target,recovery in [(doc,'f'),(reader,'t')]:
        assert sql(postgres,address(target),state,"SHOW search_path; SHOW statement_timeout; SELECT current_setting('TimeZone'),pg_is_in_recovery()",ssl='disable' if mode=='plaintext16' else 'verify-full')==f'"app schema", public\n1800ms\nPacific/Chatham|{recovery}'
    process.kill();process.wait(timeout=15);services('rds','--postgres-bin',str(postgres))
    assert api.describe_db_proxy_target_groups(DBProxyName='application-proxy')['TargetGroups'][0]['ConnectionPoolConfig']['InitQuery']==query
    assert sql(postgres,address(doc),state,'SHOW statement_timeout',ssl='disable' if mode=='plaintext16' else 'verify-full')=='1800ms'
    remove(api)
    if mode=='plaintext16':api.delete_db_cluster_parameter_group(DBClusterParameterGroupName='plain')


@pytest.mark.parametrize('kind',['cluster','instance'])
def test_initialization_changes_preserve_open_transactions_and_clear_for_new_sessions(services,postgres,kind):
    _,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    if kind=='cluster':cluster(api);member(api)
    else:instance(api)
    doc=proxy(api)
    query='CREATE TEMP TABLE initialized(value int); INSERT INTO initialized VALUES(41)'
    configure(api,query)
    api.register_db_proxy_targets(DBProxyName='application-proxy',**{'DBClusterIdentifiers' if kind=='cluster' else 'DBInstanceIdentifiers':['application']})
    active=session(postgres,doc,{'Port':5432},state)
    try:
        active.stdin.write('BEGIN; UPDATE initialized SET value=value+1; SELECT value,pg_backend_pid() FROM initialized;\n');active.stdin.flush()
        value,pid=active.stdout.readline().strip().split('|');assert value=='42'
        configure(api,query.replace('41','99'))
        assert sql(postgres,address(doc),state,'SELECT value FROM initialized')=='99'
        extra=endpoint(api,'extra')
        assert sql(postgres,address(extra),state,'SELECT value FROM initialized')=='99'
        api.modify_db_proxy_target_group(DBProxyName='application-proxy',TargetGroupName='default',ConnectionPoolConfig=dict(MaxConnectionsPercent=80))
        assert sql(postgres,address(doc),state,'SELECT value FROM initialized')=='99'
        error('InvalidParameterValue',api.modify_db_proxy_target_group,DBProxyName='application-proxy',TargetGroupName='default',ConnectionPoolConfig=dict(InitQuery='SELECT broken',MaxConnectionsPercent=10,MaxIdleConnectionsPercent=90))
        assert sql(postgres,address(doc),state,'SELECT value FROM initialized')=='99'
        configure(api,'')
        assert sql(postgres,address(doc),state,"SELECT to_regclass('pg_temp.initialized') IS NULL")=='t'
        active.stdin.write('SELECT value,pg_backend_pid() FROM initialized; COMMIT;\n');active.stdin.flush()
        assert active.stdout.readline().strip()==f'42|{pid}'
        active.stdin.write('\\q\n');active.stdin.flush();assert active.wait(timeout=10)==0,active.stderr.read()
    finally:
        if active.poll() is None:active.kill();active.wait(timeout=10)
    remove(api)


def test_initialization_errors_authentication_and_timeout_cancel_native_work(services,postgres):
    _,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    cluster(api);native=member(api);doc=proxy(api);api.register_db_proxy_targets(DBProxyName='application-proxy',DBClusterIdentifiers=['application'])
    sql(postgres,native,state,'CREATE TABLE connection_count(value int); INSERT INTO connection_count VALUES(0)')
    configure(api,'UPDATE connection_count SET value=value+1',ConnectionBorrowTimeout=0)
    assert 'password authentication failed' in sql(postgres,address(doc),state,'SELECT 1',password='wrong',success=False)
    assert sql(postgres,native,state,'SELECT value FROM connection_count')=='0'
    assert sql(postgres,address(doc),state,'SELECT value FROM connection_count')=='1'
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=8) as pool:
        results=list(pool.map(lambda _:sql(postgres,address(doc),state,'SELECT 1'),range(16)))
    assert results==['1']*16
    assert sql(postgres,native,state,'SELECT value FROM connection_count')=='17'
    member(api,'reader');reader=endpoint(api,'reads','READ_ONLY')
    assert 'read-only' in sql(postgres,address(reader),state,'SELECT 1',success=False)
    assert sql(postgres,native,state,'SELECT value FROM connection_count')=='17'
    configure(api,'CREATE TABLE rolled_back(value int); SELECT 1/0')
    assert 'division by zero' in sql(postgres,address(doc),state,'SELECT 1',success=False)
    assert sql(postgres,native,state,"SELECT to_regclass('rolled_back') IS NULL")=='t'
    configure(api,'SET ROLE rdsadmin')
    assert 'permission denied' in sql(postgres,address(doc),state,'SELECT 1',success=False)
    configure(api,'SELECT pg_sleep(30)',ConnectionBorrowTimeout=1)
    assert 'initialization timed out' in sql(postgres,address(doc),state,'SELECT 1',success=False)
    until(lambda:sql(postgres,native,state,"SELECT count(*) FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND query='SELECT pg_sleep(30)' AND state='active'")=='0')
    configure(api,'SET statement_timeout=2000')
    assert sql(postgres,address(doc),state,'SHOW statement_timeout')=='2s'
    remove(api)


def test_application_libpq_environment_does_not_control_native_helpers(services,postgres,monkeypatch):
    settings=dict(PGHOSTADDR='192.0.2.1',PGUSER='application-user',PGPASSWORD='application-password',
        PGDATABASE='application-db',PGCHANNELBINDING='require',PGREQUIREAUTH='scram-sha-256',
        PGSSLNEGOTIATION='direct',PGSSLMODE='verify-full',PGSSLROOTCERT='/missing/application-ca',
        PGTARGETSESSIONATTRS='read-only',PGOPTIONS='-c statement_timeout=1')
    with monkeypatch.context() as environment:
        for key,value in settings.items():environment.setenv(key,value)
        process,url,state=services('rds','--postgres-bin',str(postgres))
    api=client(url);cluster(api);native=member(api);member(api,'reader')
    sql(postgres,native,state,'CREATE TABLE retained(value int); INSERT INTO retained VALUES(42)')
    api.reboot_db_cluster(DBClusterIdentifier='application')
    assert sql(postgres,native,state,'SELECT value FROM retained')=='42'
    process.kill();process.wait(timeout=15)
    with monkeypatch.context() as environment:
        for key,value in settings.items():environment.setenv(key,value)
        services('rds','--postgres-bin',str(postgres))
    assert sql(postgres,native,state,'SELECT value FROM retained')=='42'
    for name in ['reader','writer']:api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)
