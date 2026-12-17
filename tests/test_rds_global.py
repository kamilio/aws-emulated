"""Native Aurora global lifecycle, replication and recoverable writer transitions."""
import json
import os
import sqlite3

import boto3
import pytest
from botocore.config import Config

from test_discovered_logs import until
from test_rds import error
from test_rds_instances import postgres
from test_rds_clusters import create, sql
from test_rds_members import create as member
from test_rds_mysql import mysql

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS')!='1',reason='Requires native PostgreSQL')


def api(endpoint, region='us-east-1', account='test'):
    return boto3.client('rds',endpoint_url=endpoint,region_name=region,aws_access_key_id=account,aws_secret_access_key='test',config=Config(retries={'max_attempts':0},read_timeout=90))


def secondary(client, global_id='world', name='secondary', engine='aurora-postgresql'):
    return client.create_db_cluster(DBClusterIdentifier=name,Engine=engine,GlobalClusterIdentifier=global_id,BackupRetentionPeriod=0)['DBCluster']


def test_postgres_cross_region_replica_requires_global_database(emulator, postgres):
    _, endpoint, state = emulator('--postgres-bin', str(postgres))
    east, west = api(endpoint), api(endpoint, 'eu-west-1')
    primary = create(east)
    sql(postgres, primary, state, 'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(17)')
    error('NotImplemented', west.create_db_cluster, DBClusterIdentifier='secondary',
          Engine='aurora-postgresql', ReplicationSourceIdentifier=primary['DBClusterArn'],
          BackupRetentionPeriod=0)
    assert west.describe_db_clusters()['DBClusters'] == []
    assert east.describe_db_clusters()['DBClusters'] == [primary]

    east.create_global_cluster(GlobalClusterIdentifier='world', SourceDBClusterIdentifier=primary['DBClusterArn'])
    replica = secondary(west)
    until(lambda: sql(postgres, replica, state, 'SELECT sum(value) FROM saved') == '17')
    error('InvalidDBClusterStateFault', west.promote_read_replica_db_cluster, DBClusterIdentifier='secondary')
    assert 'read-only' in sql(postgres, replica, state, 'INSERT INTO saved VALUES(100)', success=False)
    west.remove_from_global_cluster(GlobalClusterIdentifier='world', DbClusterIdentifier=replica['DBClusterArn'])
    sql(postgres, replica, state, 'INSERT INTO saved VALUES(5)')
    assert sql(postgres, replica, state, 'SELECT sum(value) FROM saved') == '22'
    assert sql(postgres, primary, state, 'SELECT sum(value) FROM saved') == '17'


def test_global_catalog_arn_regions_rename_protection_and_errors(emulator,postgres):
    process,endpoint,_=emulator('--postgres-bin',str(postgres));east=api(endpoint);west=api(endpoint,'eu-west-1')
    global_doc=east.create_global_cluster(GlobalClusterIdentifier='World',Engine='aurora-postgresql',EngineVersion='16',DeletionProtection=True,Tags=[{'Key':'team','Value':'local'}])['GlobalCluster']
    assert global_doc['GlobalClusterArn']=='arn:aws:rds::000000000000:global-cluster:world'
    assert global_doc['GlobalClusterMembers']==[]
    east.add_tags_to_resource(ResourceName=global_doc['GlobalClusterArn'],Tags=[{'Key':'extra','Value':'yes'}])
    assert {'Key':'extra','Value':'yes'} in west.list_tags_for_resource(ResourceName=global_doc['GlobalClusterArn'])['TagList']
    east.remove_tags_from_resource(ResourceName=global_doc['GlobalClusterArn'],TagKeys=['extra'])
    assert west.describe_global_clusters(GlobalClusterIdentifier=global_doc['GlobalClusterArn'])['GlobalClusters']==[global_doc]
    error('GlobalClusterAlreadyExistsFault',west.create_global_cluster,GlobalClusterIdentifier='world',Engine='aurora-postgresql')
    error('InvalidGlobalClusterStateFault',east.delete_global_cluster,GlobalClusterIdentifier='world')
    changed=west.modify_global_cluster(GlobalClusterIdentifier=global_doc['GlobalClusterArn'],NewGlobalClusterIdentifier='renamed',DeletionProtection=False)['GlobalCluster']
    assert changed['GlobalClusterArn'].endswith(':global-cluster:renamed')
    error('GlobalClusterNotFoundFault',east.describe_global_clusters,GlobalClusterIdentifier='world')
    error('NotImplemented',east.modify_global_cluster,GlobalClusterIdentifier='renamed',EngineVersion='17.1',AllowMajorVersionUpgrade=True)
    assert api(endpoint,account='111122223333').describe_global_clusters()['GlobalClusters']==[]
    process.kill();process.wait(timeout=10);process,_,_=emulator()
    assert west.describe_global_clusters(GlobalClusterIdentifier='renamed')['GlobalClusters']==[changed]
    east.delete_global_cluster(GlobalClusterIdentifier='renamed')
    assert west.describe_global_clusters()['GlobalClusters']==[]


def test_native_global_replication_switch_detach_and_restart(emulator,postgres):
    process,endpoint,state=emulator('--postgres-bin',str(postgres));east=api(endpoint);west=api(endpoint,'eu-west-1')
    primary=create(east)
    sql(postgres,primary,state,"CREATE TABLE saved(value integer); INSERT INTO saved VALUES(17)")
    global_doc=east.create_global_cluster(GlobalClusterIdentifier='world',SourceDBClusterIdentifier=primary['DBClusterArn'])['GlobalCluster']
    assert global_doc['GlobalClusterMembers'][0]['IsWriter']
    writer=dict(primary,Endpoint=global_doc['Endpoint'])
    assert sql(postgres,writer,state,'SELECT sum(value) FROM saved')=='17'
    replica=secondary(west)
    assert replica['GlobalClusterIdentifier']=='world'
    until(lambda:sql(postgres,replica,state,'SELECT sum(value) FROM saved')=='17')
    assert 'read-only' in sql(postgres,replica,state,'INSERT INTO saved VALUES(1)',success=False)
    sql(postgres,primary,state,'INSERT INTO saved VALUES(5)')
    until(lambda:sql(postgres,replica,state,'SELECT sum(value) FROM saved')=='22')
    instance=member(west,'secondary-reader',cluster='secondary')
    assert west.describe_db_clusters()['DBClusters'][0]['DBClusterMembers'][0]['IsClusterWriter'] is False
    error('InvalidGlobalClusterStateFault',east.delete_global_cluster,GlobalClusterIdentifier='world')
    error('InvalidGlobalClusterStateFault',east.delete_db_cluster,DBClusterIdentifier='application',SkipFinalSnapshot=True)
    error('InvalidGlobalClusterStateFault',secondary,client=east,name='same-region')
    process.kill();process.wait(timeout=10);process,_,_=emulator()
    until(lambda:sql(postgres,replica,state,'SELECT sum(value) FROM saved')=='22')
    switched=west.switchover_global_cluster(GlobalClusterIdentifier='world',TargetDbClusterIdentifier=replica['DBClusterArn'])['GlobalCluster']
    assert [v['DBClusterArn'] for v in switched['GlobalClusterMembers'] if v['IsWriter']]==[replica['DBClusterArn']]
    assert switched['Endpoint']==global_doc['Endpoint']
    sql(postgres,writer,state,'INSERT INTO saved VALUES(3)')
    until(lambda:sql(postgres,primary,state,'SELECT sum(value) FROM saved')=='25')
    assert 'read-only' in sql(postgres,primary,state,'INSERT INTO saved VALUES(100)',success=False)
    renamed=east.modify_global_cluster(GlobalClusterIdentifier='world',NewGlobalClusterIdentifier='renamed')['GlobalCluster']
    assert west.describe_db_clusters(DBClusterIdentifier='secondary')['DBClusters'][0]['GlobalClusterIdentifier']=='renamed'
    removed=east.remove_from_global_cluster(GlobalClusterIdentifier=renamed['GlobalClusterArn'],DbClusterIdentifier=primary['DBClusterArn'])['GlobalCluster']
    assert len(removed['GlobalClusterMembers'])==1
    sql(postgres,primary,state,'INSERT INTO saved VALUES(100)')
    assert sql(postgres,replica,state,'SELECT sum(value) FROM saved')=='25'
    west.remove_from_global_cluster(GlobalClusterIdentifier='renamed',DbClusterIdentifier=replica['DBClusterArn'])
    west.delete_global_cluster(GlobalClusterIdentifier='renamed')
    process.kill();process.wait(timeout=10);process,_,_=emulator()
    assert sql(postgres,primary,state,'SELECT sum(value) FROM saved')=='125'
    assert sql(postgres,replica,state,'SELECT sum(value) FROM saved')=='25'


def test_empty_global_membership_and_interrupted_switchover_recovers(emulator,postgres):
    process,endpoint,state=emulator('--postgres-bin',str(postgres));east=api(endpoint);west=api(endpoint,'eu-west-1')
    east.create_global_cluster(GlobalClusterIdentifier='world',Engine='aurora-postgresql')
    primary=create(east,GlobalClusterIdentifier='world')
    sql(postgres,primary,state,'CREATE TABLE durable(value int); INSERT INTO durable VALUES(41)')
    replica=secondary(west)
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_global_checkpoint BEFORE UPDATE OF document ON rds_resources WHEN NEW.kind='global-cluster' AND json_extract(NEW.document,'$.Local.Transition.Stage')='promote' BEGIN SELECT RAISE(ABORT,'checkpoint unavailable'); END")
    error('InternalError',west.switchover_global_cluster,GlobalClusterIdentifier='world',TargetDbClusterIdentifier=replica['DBClusterArn'])
    assert east.describe_global_clusters()['GlobalClusters'][0]['Status']=='failing-over'
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(state) as db:db.execute('DROP TRIGGER fail_global_checkpoint')
    emulator()
    until(lambda:east.describe_global_clusters()['GlobalClusters'][0]['Status']=='available')
    sql(postgres,replica,state,'INSERT INTO durable VALUES(1)')
    until(lambda:sql(postgres,primary,state,'SELECT sum(value) FROM durable')=='42')
    assert 'read-only' in sql(postgres,primary,state,'INSERT INTO durable VALUES(999)',success=False)


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_MYSQL')!='1',reason='Requires native MySQL')
def test_mysql_global_replication_failover_and_detach(emulator,mysql):
    from test_rds_mysql import sql as mysql_sql, PASSWORD
    process,endpoint,state=emulator('--mysql-server',mysql[0],'--mysql-client',mysql[1])
    east=api(endpoint);west=api(endpoint,'eu-west-1')
    primary=east.create_db_cluster(DBClusterIdentifier='application',Engine='aurora-mysql',MasterUsername='developer',MasterUserPassword=PASSWORD,DatabaseName='app',BackupRetentionPeriod=0)['DBCluster']
    def query(doc,statement,**kwargs):
        return mysql_sql(mysql,state,dict(Address=doc['Endpoint'],Port=doc['Port']),statement,**kwargs)
    query(primary,'CREATE TABLE saved(value int); INSERT INTO saved VALUES(17)')
    global_doc=east.create_global_cluster(GlobalClusterIdentifier='world',SourceDBClusterIdentifier=primary['DBClusterArn'])['GlobalCluster']
    writer=dict(primary,Endpoint=global_doc['Endpoint'])
    assert query(writer,'SELECT sum(value) FROM saved')=='17'
    replica=secondary(west,engine='aurora-mysql')
    until(lambda:query(replica,'SELECT sum(value) FROM saved')=='17')
    assert 'read-only' in query(replica,'INSERT INTO saved VALUES(100)',success=False)
    error('InvalidParameterValue',west.failover_global_cluster,GlobalClusterIdentifier='world',TargetDbClusterIdentifier=replica['DBClusterArn'],AllowDataLoss=False,Switchover=False)
    switched=west.failover_global_cluster(GlobalClusterIdentifier='world',TargetDbClusterIdentifier=replica['DBClusterArn'])['GlobalCluster']
    assert switched['Endpoint']==global_doc['Endpoint']
    query(writer,'INSERT INTO saved VALUES(3)')
    until(lambda:query(primary,'SELECT sum(value) FROM saved')=='20')
    assert 'read-only' in query(primary,'INSERT INTO saved VALUES(100)',success=False)
    process.kill();process.wait(timeout=10);process,_,_=emulator()
    assert query(writer,'SELECT sum(value) FROM saved')=='20'
    east.remove_from_global_cluster(GlobalClusterIdentifier='world',DbClusterIdentifier=primary['DBClusterArn'])
    query(primary,'INSERT INTO saved VALUES(100)')
    assert query(replica,'SELECT sum(value) FROM saved')=='20'


def test_global_loss_allowed_failover_after_primary_process_crash(emulator,postgres):
    import signal
    process,endpoint,state=emulator('--postgres-bin',str(postgres));east=api(endpoint);west=api(endpoint,'eu-west-1')
    primary=create(east)
    sql(postgres,primary,state,'CREATE TABLE saved(value int); INSERT INTO saved VALUES(19)')
    global_doc=east.create_global_cluster(GlobalClusterIdentifier='world',SourceDBClusterIdentifier=primary['DBClusterArn'])['GlobalCluster']
    replica=secondary(west)
    until(lambda:sql(postgres,replica,state,'SELECT sum(value) FROM saved')=='19')
    with sqlite3.connect(state) as db:
        doc=json.loads(db.execute("SELECT document FROM rds_resources WHERE kind='cluster' AND name='application'").fetchone()[0])
    pidfile=state.with_suffix('.rds')/doc['Local']['Id']/'pgdata'/'postmaster.pid'
    os.kill(int(pidfile.read_text().splitlines()[0]),signal.SIGKILL)
    switched=west.failover_global_cluster(GlobalClusterIdentifier='world',TargetDbClusterIdentifier=replica['DBClusterArn'],AllowDataLoss=True)['GlobalCluster']
    assert switched['Status']=='available'
    sql(postgres,dict(primary,Endpoint=global_doc['Endpoint']),state,'INSERT INTO saved VALUES(1)')
    until(lambda:sql(postgres,primary,state,'SELECT sum(value) FROM saved')=='20')
    assert 'read-only' in sql(postgres,primary,state,'INSERT INTO saved VALUES(100)',success=False)


def test_global_promotion_keeps_proxy_regional_and_readonly(emulator,postgres):
    from test_rds_mysql import proxy_subnets, PASSWORD
    process,endpoint,state=emulator('--postgres-bin',str(postgres));east=api(endpoint);west=api(endpoint,'eu-west-1')
    import requests
    if 'secretsmanager' not in requests.get(endpoint+'/health',timeout=5).json()['services']:
        pytest.skip('Requires SecretsManager feature')
    secrets=boto3.client('secretsmanager',endpoint_url=endpoint,region_name='us-east-1',aws_access_key_id='test',aws_secret_access_key='test')
    secret=secrets.create_secret(Name='global-proxy-login',SecretString=json.dumps(dict(username='developer',password=PASSWORD)))['ARN']
    primary=create(east)
    sql(postgres,primary,state,'CREATE TABLE saved(value int); INSERT INTO saved VALUES(29)')
    east.create_global_cluster(GlobalClusterIdentifier='world',SourceDBClusterIdentifier=primary['DBClusterArn'])
    replica=secondary(west)
    proxy=east.create_db_proxy(DBProxyName='global-proxy',EngineFamily='POSTGRESQL',RoleArn='arn:aws:iam::000000000000:role/local-proxy',VpcSubnetIds=proxy_subnets(endpoint),RequireTLS=True,Auth=[dict(AuthScheme='SECRETS',SecretArn=secret,IAMAuth='DISABLED')])['DBProxy']
    east.register_db_proxy_targets(DBProxyName='global-proxy',DBClusterIdentifiers=['application'])
    address=dict(primary,Endpoint=proxy['Endpoint'])
    assert sql(postgres,address,state,'SELECT sum(value) FROM saved')=='29'
    west.switchover_global_cluster(GlobalClusterIdentifier='world',TargetDbClusterIdentifier=replica['DBClusterArn'])
    assert east.describe_db_proxy_targets(DBProxyName='global-proxy')['Targets'][0]['Role']=='READ_ONLY'
    assert 'read-only' in sql(postgres,address,state,'INSERT INTO saved VALUES(99)',success=False)
    sql(postgres,replica,state,'INSERT INTO saved VALUES(1)')
    until(lambda:sql(postgres,address,state,'SELECT sum(value) FROM saved')=='30')
    process.kill();process.wait(timeout=10);emulator()
    assert 'read-only' in sql(postgres,address,state,'INSERT INTO saved VALUES(99)',success=False)
    assert sql(postgres,address,state,'SELECT sum(value) FROM saved')=='30'
