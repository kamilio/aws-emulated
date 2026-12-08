"""Aurora custom endpoints select members without interpreting PostgreSQL sessions."""
import os
import signal
import socket
import sqlite3
import subprocess
from pathlib import Path

import pytest

from test_discovered_logs import services, until
from test_rds import client, error
from test_rds_instances import postgres, sql
from test_rds_members import create as member

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS')!='1',reason='Requires native PostgreSQL')


def cluster(api,name='application',major='16'):
    return api.create_db_cluster(DBClusterIdentifier=name,Engine='aurora-postgresql',EngineVersion=major,
        MasterUsername='developer',MasterUserPassword="local'pass\\word1",DatabaseName='app',BackupRetentionPeriod=0)['DBCluster']


def create(api,name,**kwargs):
    return api.create_db_cluster_endpoint(DBClusterIdentifier=kwargs.pop('DBClusterIdentifier','application'),
        DBClusterEndpointIdentifier=name,EndpointType=kwargs.pop('EndpointType','ANY'),**kwargs)


def endpoint(doc,cluster):
    return {'Endpoint':{'Address':doc['Endpoint'],'Port':cluster['Port']}}


def describe(api,name):
    return api.describe_db_cluster_endpoints(DBClusterEndpointIdentifier=name)['DBClusterEndpoints'][0]


@pytest.mark.parametrize('major',['16','17'])
def test_custom_membership_promotion_tls_restart_and_name_reuse(services,postgres,major):
    if major=='17':
        if not os.environ.get('AWS_MOCK_POSTGRES17_BIN'):pytest.skip('Set AWS_MOCK_POSTGRES17_BIN')
        postgres=Path(os.environ['AWS_MOCK_POSTGRES17_BIN']).resolve()
    process,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    group=cluster(api,major=major);writer=member(api);member(api,'reader-a');member(api,'reader-b')
    sql(postgres,writer,state,'CREATE TABLE saved(value int); INSERT INTO saved VALUES(42)')
    single=create(api,'single',EndpointType='READER',StaticMembers=['reader-a'],Tags=[dict(Key='purpose',Value='reader')])
    balanced=create(api,'balanced')
    excluded=create(api,'excluded',ExcludedMembers=['reader-a','reader-b'])
    assert single['EndpointType']=='CUSTOM' and single['CustomEndpointType']=='READER'
    assert single['Status']=='available' and 'Local' not in single
    assert sql(postgres,endpoint(single,group),state,'SELECT value,pg_is_in_recovery() FROM saved')=='42|t'
    assert 'read-only' in sql(postgres,endpoint(single,group),state,'INSERT INTO saved VALUES(0)',success=False)
    assert 'password authentication failed' in sql(postgres,endpoint(single,group),state,'SELECT 1',password='wrong',success=False)
    assert [sql(postgres,endpoint(balanced,group),state,'SELECT pg_is_in_recovery()') for _ in range(3)]==['t','t','f']
    assert sql(postgres,endpoint(excluded,group),state,'SELECT pg_is_in_recovery()')=='f'
    member(api,'reader-c')
    assert {sql(postgres,endpoint(excluded,group),state,'SELECT pg_is_in_recovery()') for _ in range(2)}=={'t','f'}
    assert describe(api,'single')['StaticMembers']==['reader-a']
    assert api.list_tags_for_resource(ResourceName=single['DBClusterEndpointArn'])['TagList']==[dict(Key='purpose',Value='reader')]
    api.add_tags_to_resource(ResourceName=single['DBClusterEndpointArn'],Tags=[dict(Key='extra',Value='tag')])
    for foreign in [client(url,region='eu-west-1'),client(url,account='111122223333')]:
        assert foreign.describe_db_cluster_endpoints(DBClusterEndpointIdentifier='single')['DBClusterEndpoints']==[]
        error('DBClusterEndpointNotFoundFault',foreign.modify_db_cluster_endpoint,DBClusterEndpointIdentifier='single',EndpointType='ANY')
    assert api.describe_db_cluster_endpoints(Filters=[dict(Name='db-cluster-endpoint-custom-type',Values=['reader'])])['DBClusterEndpoints']==[describe(api,'single')]
    api.failover_db_cluster(DBClusterIdentifier='application',TargetDBInstanceIdentifier='reader-a')
    assert describe(api,'single')['Status']=='inactive'
    assert sql(postgres,endpoint(single,group),state,'INSERT INTO saved VALUES(0)',success=False)
    api.modify_db_cluster_endpoint(DBClusterEndpointIdentifier='single',StaticMembers=['writer'])
    assert sql(postgres,endpoint(single,group),state,'SELECT pg_is_in_recovery()')=='t'
    api.delete_db_instance(DBInstanceIdentifier='writer')
    assert describe(api,'single')['StaticMembers']==[] and describe(api,'single')['Status']=='inactive'
    member(api,'writer')
    assert describe(api,'single')['Status']=='inactive'  # Reusing the name does not rejoin a static list.
    api.modify_db_cluster_endpoint(DBClusterEndpointIdentifier='single',StaticMembers=['writer'])
    process.kill();process.wait(timeout=15);services('rds','--postgres-bin',str(postgres))
    assert sql(postgres,endpoint(single,group),state,'SELECT value,pg_is_in_recovery() FROM saved')=='42|t'
    api.stop_db_cluster(DBClusterIdentifier='application')
    with pytest.raises(OSError):socket.create_connection((single['Endpoint'],group['Port']),timeout=1)
    api.start_db_cluster(DBClusterIdentifier='application')
    assert sql(postgres,endpoint(single,group),state,'SELECT value FROM saved')=='42'
    api.delete_db_cluster_endpoint(DBClusterEndpointIdentifier='excluded')
    with pytest.raises(OSError):socket.create_connection((excluded['Endpoint'],group['Port']),timeout=1)
    assert set(api.describe_db_clusters()['DBClusters'][0]['CustomEndpoints'])=={single['Endpoint'],balanced['Endpoint']}
    for name in ['writer','reader-b','reader-c','reader-a']:api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)
    assert api.describe_db_cluster_endpoints()['DBClusterEndpoints']==[]
    error('DBClusterEndpointNotFoundFault',api.list_tags_for_resource,ResourceName=single['DBClusterEndpointArn'])
    for doc in [single,balanced]:
        with pytest.raises(OSError):socket.create_connection((doc['Endpoint'],group['Port']),timeout=1)


def session(postgres,doc,group,state):
    env=dict(os.environ,PGPASSWORD="local'pass\\word1",PGSSLMODE='verify-full',
        PGSSLROOTCERT=str(state.with_suffix('.rds')/'ca.crt'),PGCONNECT_TIMEOUT='2')
    return subprocess.Popen([str(postgres/'psql'),'--no-psqlrc','--quiet','--no-align','--tuples-only','--set=ON_ERROR_STOP=1',
        '--host='+doc['Endpoint'],'--port='+str(group['Port']),'--username=developer','--dbname=app'],
        stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,env=env)


def test_membership_changes_preserve_existing_transaction(services,postgres):
    _,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    group=cluster(api);member(api);member(api,'reader');doc=create(api,'sessions',StaticMembers=['writer'])
    active=session(postgres,doc,group,state)
    try:
        active.stdin.write('BEGIN; CREATE TEMP TABLE retained(value int); INSERT INTO retained VALUES(42); SELECT pg_backend_pid();\n');active.stdin.flush()
        pid=int(active.stdout.readline())
        api.modify_db_cluster_endpoint(DBClusterEndpointIdentifier='sessions',StaticMembers=['reader'])
        assert sql(postgres,endpoint(doc,group),state,'SELECT pg_is_in_recovery()')=='t'
        active.stdin.write('SELECT value,pg_backend_pid(),pg_is_in_recovery() FROM retained; COMMIT;\n');active.stdin.flush()
        assert active.stdout.readline().strip()==f'42|{pid}|f'
        active.stdin.write('\\q\n');active.stdin.flush();assert active.wait(timeout=10)==0,active.stderr.read()
    finally:
        if active.poll() is None:active.kill();active.wait(timeout=10)
    api.delete_db_cluster_endpoint(DBClusterEndpointIdentifier='sessions')
    for name in ['reader','writer']:api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)


@pytest.mark.parametrize('change',[None,'removed','inactive'])
def test_balanced_endpoint_cancels_query_on_original_member(services,postgres,change):
    _,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    group=cluster(api);member(api);reader=member(api,'reader');doc=create(api,'balanced')
    active=session(postgres,doc,group,state)
    try:
        active.stdin.write('SELECT pg_backend_pid(); SELECT pg_sleep(30);\n');active.stdin.flush()
        pid=int(active.stdout.readline())
        until(lambda:sql(postgres,reader,state,f"SELECT wait_event='PgSleep' FROM pg_stat_activity WHERE pid={pid}")=='t')
        if change=='removed':
            api.modify_db_cluster_endpoint(DBClusterEndpointIdentifier='balanced',StaticMembers=['writer'])
        elif change=='inactive':
            api.modify_db_cluster_endpoint(DBClusterEndpointIdentifier='balanced',ExcludedMembers=['writer','reader'])
            assert describe(api,'balanced')['Status']=='inactive'
        active.send_signal(signal.SIGINT)
        assert active.wait(timeout=3)!=0
        assert 'canceling statement due to user request' in active.stderr.read()
    finally:
        if active.poll() is None:active.kill();active.wait(timeout=10)
    api.delete_db_cluster_endpoint(DBClusterEndpointIdentifier='balanced')
    for name in ['reader','writer']:api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)


def test_validation_admission_and_membership_update_are_atomic(services,postgres):
    _,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    group=cluster(api);member(api);member(api,'reader');cluster(api,'foreign');member(api,'foreign-writer',cluster='foreign')
    for fields,code in [(dict(EndpointType='WRITER'),'InvalidParameterValue'),
                        (dict(StaticMembers=['missing']),'DBInstanceNotFoundFault'),
                        (dict(StaticMembers=['reader','reader']),'InvalidParameterValue'),
                        (dict(StaticMembers=['reader'],ExcludedMembers=['writer']),'InvalidParameterCombination'),
                        (dict(StaticMembers=['foreign-writer']),'InvalidDBInstanceStateFault'),
                        (dict(EndpointType='READER',StaticMembers=['writer']),'InvalidDBInstanceStateFault')]:
        error(code,api.create_db_cluster_endpoint,DBClusterIdentifier='application',DBClusterEndpointIdentifier='invalid',
              **dict(dict(EndpointType='ANY'),**fields))
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER reject_custom BEFORE UPDATE ON rds_resources WHEN NEW.kind='cluster' AND json_type(NEW.document,'$.CustomEndpoints') IS NOT NULL BEGIN SELECT RAISE(FAIL,'custom admission'); END")
    error('InternalError',api.create_db_cluster_endpoint,DBClusterIdentifier='application',DBClusterEndpointIdentifier='failed',EndpointType='ANY')
    assert api.describe_db_cluster_endpoints(Filters=[dict(Name='db-cluster-endpoint-type',Values=['custom'])])['DBClusterEndpoints']==[]
    with sqlite3.connect(state) as db:db.execute('DROP TRIGGER reject_custom')
    doc=create(api,'atomic',StaticMembers=['writer'])
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER reject_custom BEFORE UPDATE ON rds_resources WHEN NEW.kind='cluster' BEGIN SELECT RAISE(FAIL,'custom update'); END")
    error('InternalError',api.modify_db_cluster_endpoint,DBClusterEndpointIdentifier='atomic',StaticMembers=['reader'])
    error('InternalError',api.delete_db_cluster_endpoint,DBClusterEndpointIdentifier='atomic')
    assert describe(api,'atomic')['StaticMembers']==['writer']
    assert sql(postgres,endpoint(doc,group),state,'SELECT pg_is_in_recovery()')=='f'
    with sqlite3.connect(state) as db:db.execute('DROP TRIGGER reject_custom')
    api.modify_db_cluster_endpoint(DBClusterEndpointIdentifier='atomic',StaticMembers=[],ExcludedMembers=['writer'])
    assert describe(api,'atomic')['StaticMembers']==[] and describe(api,'atomic')['ExcludedMembers']==['writer']
    assert sql(postgres,endpoint(doc,group),state,'SELECT pg_is_in_recovery()')=='t'
    api.modify_db_cluster_endpoint(DBClusterEndpointIdentifier='atomic',ExcludedMembers=[])
    assert {sql(postgres,endpoint(doc,group),state,'SELECT pg_is_in_recovery()') for _ in range(2)}=={'t','f'}
    error('DBClusterEndpointAlreadyExistsFault',api.create_db_cluster_endpoint,DBClusterIdentifier='foreign',DBClusterEndpointIdentifier='atomic',EndpointType='ANY')
    for name in ['reader','writer','foreign-writer']:api.delete_db_instance(DBInstanceIdentifier=name)
    for name in ['application','foreign']:api.delete_db_cluster(DBClusterIdentifier=name,SkipFinalSnapshot=True)


def test_quota_pagination_no_members_and_catalog_recovery(services,postgres):
    process,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    endpoints=[]
    for index in range(3):
        name=f'cluster-{index}';cluster(api,name)
        for item in range(5):
            doc=create(api,f'endpoint-{index}-{item}',DBClusterIdentifier=name,EndpointType='READER')
            assert doc['Status']=='inactive';endpoints.append(doc)
        error('DBClusterEndpointQuotaExceededFault',api.create_db_cluster_endpoint,DBClusterIdentifier=name,DBClusterEndpointIdentifier='extra',EndpointType='ANY')
    pages=list(api.get_paginator('describe_db_cluster_endpoints').paginate(PaginationConfig=dict(PageSize=20)))
    assert [len(page['DBClusterEndpoints']) for page in pages]==[20,1]
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER reject_checkpoint BEFORE UPDATE ON rds_resources WHEN NEW.kind='cluster-endpoint' AND json_extract(NEW.document,'$.Local.CertificateReady')=1 BEGIN SELECT RAISE(FAIL,'endpoint certificate checkpoint'); END")
    api.delete_db_cluster_endpoint(DBClusterEndpointIdentifier='endpoint-0-0')
    error('InternalError',api.create_db_cluster_endpoint,DBClusterIdentifier='cluster-0',DBClusterEndpointIdentifier='pending',EndpointType='ANY')
    assert describe(api,'pending')['Status']=='creating'
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(state) as db:db.execute('DROP TRIGGER reject_checkpoint')
    services('rds','--postgres-bin',str(postgres))
    assert describe(api,'pending')['Status']=='inactive'
    writer=member(api,'writer',cluster='cluster-0')
    current=api.describe_db_clusters(DBClusterIdentifier='cluster-0')['DBClusters'][0]
    assert sql(postgres,endpoint(describe(api,'pending'),current),state,'SELECT pg_is_in_recovery()')=='f'
    api.delete_db_instance(DBInstanceIdentifier='writer')
    for index in range(3):api.delete_db_cluster(DBClusterIdentifier=f'cluster-{index}',SkipFinalSnapshot=True)
    assert api.describe_db_cluster_endpoints()['DBClusterEndpoints']==[]


def test_custom_and_proxy_certificates_survive_parameter_reload(services,postgres):
    from test_rds_proxy_endpoints import proxy, endpoint as proxy_endpoint, address
    _,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    api.create_db_cluster_parameter_group(DBClusterParameterGroupName='endpoints',DBParameterGroupFamily='aurora-postgresql16',Description='Endpoint certificates')
    group=api.create_db_cluster(DBClusterIdentifier='application',Engine='aurora-postgresql',EngineVersion='16',
        MasterUsername='developer',MasterUserPassword="local'pass\\word1",DatabaseName='app',BackupRetentionPeriod=0,
        DBClusterParameterGroupName='endpoints')['DBCluster']
    member(api);member(api,'reader')
    first=create(api,'before-proxy',EndpointType='READER')
    proxy(api);api.register_db_proxy_targets(DBProxyName='application-proxy',DBClusterIdentifiers=['application'])
    proxied=proxy_endpoint(api,'proxy-reader','READ_ONLY')
    second=create(api,'after-proxy',EndpointType='READER')
    api.modify_db_cluster_parameter_group(DBClusterParameterGroupName='endpoints',Parameters=[dict(ParameterName='work_mem',ParameterValue='8192',ApplyMethod='immediate')])
    for target in [endpoint(first,group),endpoint(second,group),address(proxied)]:
        assert sql(postgres,target,state,'SHOW work_mem')=='8MB'
        assert sql(postgres,target,state,'SELECT pg_is_in_recovery()')=='t'
    api.delete_db_cluster_endpoint(DBClusterEndpointIdentifier='before-proxy')
    api.delete_db_proxy(DBProxyName='application-proxy')
    for name in ['reader','writer']:api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)
    api.delete_db_cluster_parameter_group(DBClusterParameterGroupName='endpoints')


def test_snapshot_restore_and_cluster_replacement_do_not_inherit_routes(emulator,postgres):
    from test_rds_cluster_snapshots import snapshot,restore
    _,url,state=emulator('--postgres-bin',str(postgres));api=client(url)
    group=cluster(api);writer=member(api);member(api,'reader')
    sql(postgres,writer,state,'CREATE TABLE saved(value int); INSERT INTO saved VALUES(42)')
    original=create(api,'original',EndpointType='READER')
    snapshot(api);copy=restore(api)
    member(api,'restored-writer',cluster='restored');member(api,'restored-reader',cluster='restored')
    assert not copy.get('CustomEndpoints')
    assert all(doc['EndpointType']!='CUSTOM' for doc in api.describe_db_cluster_endpoints(DBClusterIdentifier='restored')['DBClusterEndpoints'])
    replacement=create(api,'restored-route',DBClusterIdentifier='restored',EndpointType='READER')
    sql(postgres,writer,state,'INSERT INTO saved VALUES(43)')
    assert sql(postgres,endpoint(replacement,copy),state,'SELECT count(*) FROM saved')=='1'
    for name in ['reader','writer']:api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)
    cluster(api);member(api)
    assert api.describe_db_cluster_endpoints(DBClusterEndpointIdentifier='original')['DBClusterEndpoints']==[]
    with pytest.raises(OSError):socket.create_connection((original['Endpoint'],group['Port']),timeout=1)
    assert sql(postgres,endpoint(replacement,copy),state,'SELECT value FROM saved')=='42'
    for name in ['writer','restored-reader','restored-writer']:api.delete_db_instance(DBInstanceIdentifier=name)
    for name in ['application','restored']:api.delete_db_cluster(DBClusterIdentifier=name,SkipFinalSnapshot=True)
    api.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier='backup')
