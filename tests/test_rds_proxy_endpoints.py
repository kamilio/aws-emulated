"""Proxy reader endpoints use PostgreSQL recovery, TLS, and stable AWS identities."""
import json
import os
import signal
import socket
import sqlite3
from pathlib import Path

import pytest

from test_discovered_logs import services, until
from test_rds import client, error
from test_rds_clusters import create as cluster
from test_rds_instances import postgres, create as instance, sql
from test_rds_members import create as member
from test_rds_discovered_network import network

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


def proxy(api, **kwargs):
    return api.create_db_proxy(DBProxyName='application-proxy', EngineFamily='POSTGRESQL',
        RoleArn='arn:aws:iam::000000000000:role/local-proxy', RequireTLS=True,
        Auth=[dict(SecretArn='arn:aws:secretsmanager:us-east-1:000000000000:secret:local')],
        **dict(dict(VpcSubnetIds=['subnet-one','subnet-two']), **kwargs))['DBProxy']


def endpoint(api, name, role='READ_WRITE', **kwargs):
    return api.create_db_proxy_endpoint(DBProxyName='application-proxy', DBProxyEndpointName=name,
        TargetRole=role, **dict(dict(VpcSubnetIds=['subnet-one','subnet-two']), **kwargs))['DBProxyEndpoint']


def address(doc):
    return {'Endpoint': {'Address': doc['Endpoint'], 'Port': 5432}}


def reconcile(api):
    api.describe_db_proxy_targets(DBProxyName='application-proxy')


@pytest.mark.parametrize('major',['16','17'])
def test_reader_writer_endpoints_tls_failover_restart_and_cleanup(services, postgres, major):
    if major=='17':
        if not os.environ.get('AWS_MOCK_POSTGRES17_BIN'): pytest.skip('Set AWS_MOCK_POSTGRES17_BIN for PostgreSQL 17')
        postgres=Path(os.environ['AWS_MOCK_POSTGRES17_BIN']).resolve()
    process, url, state=services('rds','--postgres-bin',str(postgres)); api=client(url)
    api.create_db_cluster(DBClusterIdentifier='application',Engine='aurora-postgresql',EngineVersion=major,
        MasterUsername='developer',MasterUserPassword="local'pass\\word1",DatabaseName='app',BackupRetentionPeriod=0)
    member(api); original=proxy(api)
    registered = api.register_db_proxy_targets(DBProxyName='application-proxy',DBClusterIdentifiers=['application'])
    assert [(t['Type'], t['RdsResourceId']) for t in registered['DBProxyTargets']] == [
        ('TRACKED_CLUSTER', 'application'), ('RDS_INSTANCE', 'writer')]
    reader=endpoint(api,'reads','READ_ONLY',Tags=[dict(Key='role',Value='reader')])
    writer=endpoint(api,'writes')
    assert sql(postgres,address(reader),state,'SELECT 1',success=False)
    sql(postgres,address(writer),state,'CREATE TABLE endpoint_data(value int); INSERT INTO endpoint_data VALUES(42)')
    member(api,'reader'); reconcile(api)
    assert sql(postgres,address(reader),state,'SELECT value, pg_is_in_recovery() FROM endpoint_data')=='42|t'
    assert 'read-only' in sql(postgres,address(reader),state,'INSERT INTO endpoint_data VALUES(0)',success=False)
    assert sql(postgres,address(writer),state,'SELECT pg_is_in_recovery()')=='f'
    assert 'password authentication failed' in sql(postgres,address(reader),state,'SELECT 1',password='wrong-password',success=False)
    assert sql(postgres,address(reader),state,'SELECT 1',ssl='disable',success=False)
    assert api.list_tags_for_resource(ResourceName=reader['DBProxyEndpointArn'])['TagList']==[dict(Key='role',Value='reader')]
    api.add_tags_to_resource(ResourceName=writer['DBProxyEndpointArn'],Tags=[dict(Key='role',Value='writer')])
    default=next(doc for doc in api.describe_db_proxy_endpoints()['DBProxyEndpoints'] if doc['IsDefault'])
    api.add_tags_to_resource(ResourceName=default['DBProxyEndpointArn'],Tags=[dict(Key='default',Value='yes')])
    renamed=api.modify_db_proxy_endpoint(DBProxyEndpointName='reads',NewDBProxyEndpointName='reader-renamed')['DBProxyEndpoint']
    assert renamed['Endpoint']==reader['Endpoint'] and renamed['DBProxyEndpointArn']==reader['DBProxyEndpointArn']
    error('DBProxyEndpointNotFoundFault',api.describe_db_proxy_endpoints,DBProxyEndpointName='reads')
    for foreign in [client(url,region='eu-west-1'),client(url,account='111122223333')]:
        assert foreign.describe_db_proxy_endpoints()['DBProxyEndpoints']==[]
        error('DBProxyEndpointNotFoundFault',foreign.describe_db_proxy_endpoints,DBProxyEndpointName='reader-renamed')
    api.failover_db_cluster(DBClusterIdentifier='application',TargetDBInstanceIdentifier='reader');reconcile(api)
    assert sql(postgres,address(reader),state,'SELECT value, pg_is_in_recovery() FROM endpoint_data')=='42|t'
    sql(postgres,address(writer),state,'INSERT INTO endpoint_data VALUES(43)')
    api.modify_db_proxy(DBProxyName='application-proxy',NewDBProxyName='renamed-proxy')
    docs=api.describe_db_proxy_endpoints(DBProxyName='renamed-proxy')['DBProxyEndpoints']
    assert len(docs)==3 and all(doc['DBProxyName']=='renamed-proxy' for doc in docs)
    process.kill();process.wait(timeout=15);services('rds','--postgres-bin',str(postgres))
    assert sql(postgres,address(reader),state,'SELECT sum(value) FROM endpoint_data')=='85'
    assert api.list_tags_for_resource(ResourceName=default['DBProxyEndpointArn'])['TagList']==[dict(Key='default',Value='yes')]
    targets = api.describe_db_proxy_targets(DBProxyName='renamed-proxy')['Targets']
    assert {t['RdsResourceId']: t['Role'] for t in targets if t['Type'] == 'RDS_INSTANCE'} == {
        'writer': 'READ_ONLY', 'reader': 'READ_WRITE'}
    api.stop_db_cluster(DBClusterIdentifier='application')
    stopped = api.describe_db_proxy_targets(DBProxyName='renamed-proxy')['Targets']
    assert len(stopped) == 3 and all(t['TargetHealth']['State'] == 'UNAVAILABLE' for t in stopped)
    assert sql(postgres,address(reader),state,'SELECT 1',success=False)
    api.start_db_cluster(DBClusterIdentifier='application')
    api.describe_db_proxy_targets(DBProxyName='renamed-proxy')
    assert sql(postgres,address(reader),state,'SELECT sum(value) FROM endpoint_data')=='85'
    api.delete_db_instance(DBInstanceIdentifier='writer')  # The only remaining reader.
    active = api.describe_db_proxy_targets(DBProxyName='renamed-proxy')['Targets']
    assert {t['RdsResourceId'] for t in active} == {'application', 'reader'}
    assert all(t['TargetHealth']['State'] == 'AVAILABLE' for t in active)
    assert sql(postgres,address(reader),state,'INSERT INTO endpoint_data VALUES(0)',success=False)
    assert sql(postgres,address(writer),state,'SELECT sum(value) FROM endpoint_data')=='85'
    api.delete_db_proxy_endpoint(DBProxyEndpointName='reader-renamed')
    with pytest.raises(OSError): socket.create_connection((reader['Endpoint'],5432),timeout=1)
    error('DBProxyEndpointNotFoundFault',api.list_tags_for_resource,ResourceName=reader['DBProxyEndpointArn'])
    api.delete_db_proxy(DBProxyName='renamed-proxy')
    assert api.describe_db_proxy_endpoints()['DBProxyEndpoints']==[]
    for doc in [original,writer]:
        with pytest.raises(OSError): socket.create_connection((doc['Endpoint'],5432),timeout=1)
    api.delete_db_instance(DBInstanceIdentifier='reader');api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)


def test_endpoint_validation_atomic_admission_and_reader_crash(services,postgres):
    _,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    cluster(api);member(api);member(api,'reader');proxy(api)
    api.register_db_proxy_targets(DBProxyName='application-proxy',DBClusterIdentifiers=['application'])
    reader=endpoint(api,'reads','READ_ONLY')
    for fields,code in [(dict(TargetRole='INVALID'),'InvalidParameterValue'),
                        (dict(VpcSubnetIds=['one']),'InvalidParameterValue'),
                        (dict(EndpointNetworkType='IPV6'),'NotImplemented')]:
        error(code,api.create_db_proxy_endpoint,DBProxyName='application-proxy',DBProxyEndpointName='invalid',
              **dict(dict(VpcSubnetIds=['subnet-one','subnet-two']),**fields))
    error('DBProxyEndpointAlreadyExistsFault',api.modify_db_proxy_endpoint,DBProxyEndpointName='reads',NewDBProxyEndpointName='application-proxy')
    for method in [api.modify_db_proxy_endpoint,api.delete_db_proxy_endpoint]:
        error('InvalidDBProxyEndpointStateFault',method,DBProxyEndpointName='application-proxy')
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER reject_endpoint BEFORE INSERT ON rds_resources WHEN NEW.kind='db-proxy-endpoint' BEGIN SELECT RAISE(FAIL,'endpoint admission'); END")
    error('InternalError',api.create_db_proxy_endpoint,DBProxyName='application-proxy',DBProxyEndpointName='failed',VpcSubnetIds=['subnet-one','subnet-two'])
    with sqlite3.connect(state) as db:
        db.execute('DROP TRIGGER reject_endpoint')
        document=json.loads(db.execute("SELECT document FROM rds_resources WHERE kind='cluster'").fetchone()[0])
    assert len(api.describe_db_proxy_endpoints()['DBProxyEndpoints'])==2
    directory=next((state.with_suffix('.rds')/document['Local']['Id']).glob('reader-*/pgdata'))
    pidfile=directory/'postmaster.pid';pid=int(pidfile.read_text().splitlines()[0]);os.kill(pid,signal.SIGKILL)
    until(lambda: pidfile.exists() and int(pidfile.read_text().splitlines()[0])!=pid)
    reconcile(api)
    assert sql(postgres,address(reader),state,'SELECT pg_is_in_recovery()')=='t'
    api.deregister_db_proxy_targets(DBProxyName='application-proxy',DBClusterIdentifiers=['application'])
    assert sql(postgres,address(reader),state,'SELECT 1',success=False)
    instance(api,name='standalone')
    error('InvalidDBProxyStateFault',api.register_db_proxy_targets,DBProxyName='application-proxy',DBInstanceIdentifiers=['standalone'])
    assert api.describe_db_proxy_targets(DBProxyName='application-proxy')['Targets']==[]
    api.delete_db_proxy_endpoint(DBProxyEndpointName='reads')
    api.register_db_proxy_targets(DBProxyName='application-proxy',DBInstanceIdentifiers=['standalone'])
    error('InvalidDBProxyStateFault',api.create_db_proxy_endpoint,DBProxyName='application-proxy',DBProxyEndpointName='reads',TargetRole='READ_ONLY',VpcSubnetIds=['subnet-one','subnet-two'])
    api.delete_db_proxy(DBProxyName='application-proxy')
    api.delete_db_instance(DBInstanceIdentifier='standalone',SkipFinalSnapshot=True)
    for name in ['reader','writer']:api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)


@pytest.mark.parametrize('separate',[False,True])
def test_endpoint_cross_vpc_placement_and_discovery_outage(emulator,services,postgres,separate,tmp_path):
    from test_rds_discovered_network import subnet_group
    from test_service_discovery import publish
    if separate:
        services('iam');ec2_process,ec2_url,_=services('ec2')
        _,url,state=services('rds','--postgres-bin',str(postgres))
    else:
        _,url,state=emulator('--postgres-bin',str(postgres));ec2_url=url
    api=client(url);ec2=client(ec2_url,'ec2')
    vpc,subnets,security=network(ec2);other,other_subnets,other_security=network(ec2,'10.94')
    subnet_group(api,subnets[:2]);cluster(api,DBSubnetGroupName='database')
    member(api);member(api,'reader')
    proxy(api,VpcSubnetIds=subnets[:2],VpcSecurityGroupIds=[security])
    api.register_db_proxy_targets(DBProxyName='application-proxy',DBClusterIdentifiers=['application'])
    # Additional endpoints can live in another VPC without moving the database.
    doc=endpoint(api,'cross-vpc','READ_ONLY',VpcSubnetIds=other_subnets[:2],VpcSecurityGroupIds=[other_security])
    assert doc['VpcId']==other and doc['VpcId']!=vpc
    assert sql(postgres,address(doc),state,'SELECT pg_is_in_recovery()')=='t'
    for fields in [dict(VpcSubnetIds=[subnets[0],other_subnets[1]]),
                   dict(VpcSubnetIds=[other_subnets[0],other_subnets[2]]),
                   dict(VpcSubnetIds=other_subnets[:2],VpcSecurityGroupIds=[security])]:
        error('InvalidParameterValue',api.create_db_proxy_endpoint,DBProxyName='application-proxy',DBProxyEndpointName='invalid',**fields)
    error('InvalidParameterValue',api.modify_db_proxy_endpoint,DBProxyEndpointName='cross-vpc',VpcSecurityGroupIds=[security])
    assert api.describe_db_proxy_endpoints(DBProxyEndpointName='cross-vpc')['DBProxyEndpoints']==[doc]
    if separate:
        publish(tmp_path,{key:value for key,value in services.endpoints.items() if key!='ec2'})
        error('ServiceDisabled',api.modify_db_proxy_endpoint,DBProxyEndpointName='cross-vpc',VpcSecurityGroupIds=[other_security])
        publish(tmp_path,services.endpoints);ec2_process.kill();ec2_process.wait(timeout=15)
        error('InternalError',api.modify_db_proxy_endpoint,DBProxyEndpointName='cross-vpc',VpcSecurityGroupIds=[other_security])
        error('InternalError',api.create_db_proxy_endpoint,DBProxyName='application-proxy',DBProxyEndpointName='outage',VpcSubnetIds=other_subnets[:2])
        assert sql(postgres,address(doc),state,'SELECT pg_is_in_recovery()')=='t'
        services('ec2')
    changed=api.modify_db_proxy_endpoint(DBProxyEndpointName='cross-vpc',NewDBProxyEndpointName='renamed',VpcSecurityGroupIds=[other_security])['DBProxyEndpoint']
    assert changed['Endpoint']==doc['Endpoint']
    api.delete_db_proxy(DBProxyName='application-proxy')
    for name in ['reader','writer']:api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)


def test_endpoint_quota_pagination_and_legacy_default_recovery(services,postgres):
    process,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    doc=proxy(api)
    default=api.describe_db_proxy_endpoints()['DBProxyEndpoints'][0]
    # Upgrade a persisted proxy from before endpoints were separate resources.
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(state) as db:db.execute("DELETE FROM rds_resources WHERE kind='db-proxy-endpoint'")
    services('rds','--postgres-bin',str(postgres))
    assert api.describe_db_proxy_endpoints()['DBProxyEndpoints']==[default]
    for index in range(20):endpoint(api,f'endpoint-{index}')
    error('DBProxyAlreadyExistsFault',api.create_db_proxy,DBProxyName='endpoint-0',EngineFamily='POSTGRESQL',
          RoleArn='arn:aws:iam::000000000000:role/local-proxy',VpcSubnetIds=['subnet-one','subnet-two'],
          Auth=[dict(SecretArn='arn:aws:secretsmanager:us-east-1:000000000000:secret:local')])
    error('DBProxyEndpointQuotaExceededFault',api.create_db_proxy_endpoint,DBProxyName='application-proxy',DBProxyEndpointName='extra',VpcSubnetIds=['subnet-one','subnet-two'])
    pages=list(api.get_paginator('describe_db_proxy_endpoints').paginate(DBProxyName='application-proxy',PaginationConfig=dict(PageSize=20)))
    assert [len(page['DBProxyEndpoints']) for page in pages]==[20,1]
    assert len({item['DBProxyEndpointArn'] for page in pages for item in page['DBProxyEndpoints']})==21
    api.delete_db_proxy_endpoint(DBProxyEndpointName='endpoint-0')
    endpoint(api,'replacement')
    api.delete_db_proxy(DBProxyName='application-proxy')
    assert api.describe_db_proxy_endpoints()['DBProxyEndpoints']==[]
    with pytest.raises(OSError):socket.create_connection((doc['Endpoint'],5432),timeout=1)


def test_endpoint_changes_preserve_other_open_transactions(services,postgres):
    import subprocess
    _,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    instance(api);doc=proxy(api);api.register_db_proxy_targets(DBProxyName='application-proxy',DBInstanceIdentifiers=['application'])
    env=dict(os.environ,PGPASSWORD="local'pass\\word1",PGSSLMODE='verify-full',
             PGSSLROOTCERT=str(state.with_suffix('.rds')/'ca.crt'),PGCONNECT_TIMEOUT='2')
    session=subprocess.Popen([str(postgres/'psql'),'--no-psqlrc','--quiet','--no-align','--tuples-only','--set=ON_ERROR_STOP=1',
        '--host='+doc['Endpoint'],'--port=5432','--username=developer','--dbname=app'],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,env=env)
    try:
        session.stdin.write('BEGIN; CREATE TEMP TABLE retained(value int); INSERT INTO retained VALUES(42); SELECT pg_backend_pid();\n');session.stdin.flush()
        pid=int(session.stdout.readline())
        extra=endpoint(api,'another-writer')
        assert sql(postgres,address(extra),state,'SELECT pg_is_in_recovery()')=='f'
        api.delete_db_proxy_endpoint(DBProxyEndpointName='another-writer')
        session.stdin.write('SELECT value, pg_backend_pid() FROM retained; COMMIT;\n');session.stdin.flush()
        assert session.stdout.readline().strip()==f'42|{pid}'
        session.stdin.write('\\q\n');session.stdin.flush();assert session.wait(timeout=10)==0,session.stderr.read()
    finally:
        if session.poll() is None:session.kill();session.wait(timeout=10)
    api.delete_db_proxy(DBProxyName='application-proxy');api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)


def test_postgres17_direct_tls_through_writer_and_reader_proxies(services,postgres,monkeypatch):
    if not os.environ.get('AWS_MOCK_POSTGRES17_BIN'):pytest.skip('Set AWS_MOCK_POSTGRES17_BIN for PostgreSQL 17')
    postgres=Path(os.environ['AWS_MOCK_POSTGRES17_BIN']).resolve()
    _,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    api.create_db_cluster_parameter_group(DBClusterParameterGroupName='direct-tls',
        DBParameterGroupFamily='aurora-postgresql17',Description='Proxy enforces TLS')
    api.modify_db_cluster_parameter_group(DBClusterParameterGroupName='direct-tls',Parameters=[
        dict(ParameterName='rds.force_ssl',ParameterValue='0',ApplyMethod='immediate')])
    api.create_db_cluster(DBClusterIdentifier='application',Engine='aurora-postgresql',EngineVersion='17',
        MasterUsername='developer',MasterUserPassword="local'pass\\word1",DatabaseName='app',BackupRetentionPeriod=0,DBClusterParameterGroupName='direct-tls')
    writer=member(api);member(api,'reader')
    doc=proxy(api)
    api.register_db_proxy_targets(DBProxyName='application-proxy',DBClusterIdentifiers=['application'])
    reader=endpoint(api,'direct-reads','READ_ONLY')
    assert sql(postgres,writer,state,'SELECT 1',ssl='disable')=='1'
    monkeypatch.setenv('PGSSLNEGOTIATION','direct')
    assert sql(postgres,writer,state,'SELECT pg_is_in_recovery()')=='f'
    for target,recovery in [(doc,'f'),(reader,'t')]:
        assert sql(postgres,address(target),state,
            'SELECT pg_is_in_recovery(),(SELECT ssl FROM pg_stat_ssl WHERE pid=pg_backend_pid())')==f'{recovery}|t'
        assert 'password authentication failed' in sql(postgres,address(target),state,'SELECT 1',password='wrong-password',success=False)
    # Direct negotiation must not weaken RequireTLS when PostgreSQL allows plaintext.
    monkeypatch.setenv('PGSSLNEGOTIATION','postgres')
    for target in [doc,reader]:assert sql(postgres,address(target),state,'SELECT 1',ssl='disable',success=False)
    api.delete_db_proxy(DBProxyName='application-proxy')
    for name in ['reader','writer']:api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)
    api.delete_db_cluster_parameter_group(DBClusterParameterGroupName='direct-tls')
