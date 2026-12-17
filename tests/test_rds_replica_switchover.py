"""Aurora MySQL global promotions recover after native RESET but before catalog commit."""
import json
import os
import sqlite3
import subprocess

import pytest
from test_discovered_logs import until
from test_rds import error
from test_rds_global import api, secondary
from test_rds_mysql import mysql, sql, PASSWORD

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_MYSQL')!='1',reason='Requires native MySQL')


@pytest.mark.parametrize('operation',['switchover','detach'])
@pytest.mark.parametrize('restart',[False,True])
def test_global_mysql_promotion_replays_after_native_reset(emulator,mysql,operation,restart):
    args=('--mysql-server',mysql[0],'--mysql-client',mysql[1])
    process,endpoint,state=emulator(*args);east=api(endpoint);west=api(endpoint,'eu-west-1')
    primary=east.create_db_cluster(DBClusterIdentifier='application',Engine='aurora-mysql',
        MasterUsername='developer',MasterUserPassword=PASSWORD,DatabaseName='app',BackupRetentionPeriod=0)['DBCluster']
    def query(doc,statement,**kwargs):
        return sql(mysql,state,dict(Address=doc['Endpoint'],Port=doc['Port']),statement,**kwargs)
    query(primary,'CREATE TABLE saved(id INT PRIMARY KEY); INSERT INTO saved VALUES(1)')
    world=east.create_global_cluster(GlobalClusterIdentifier='world',SourceDBClusterIdentifier=primary['DBClusterArn'])['GlobalCluster']
    replica=secondary(west,engine='aurora-mysql')
    until(lambda:query(replica,'SELECT COUNT(*) FROM saved')=='1')
    with sqlite3.connect(state) as db:
        target=json.loads(db.execute("SELECT document FROM rds_resources WHERE kind='cluster' AND region='eu-west-1' AND name='secondary'").fetchone()[0])
        db.execute("""CREATE TRIGGER interrupt_native_promotion BEFORE UPDATE OF document ON rds_resources
          WHEN NEW.kind='cluster' AND NEW.region='eu-west-1' AND NEW.name='secondary'
          AND json_extract(NEW.document,'$.Local.GlobalSource') IS NULL
          AND json_extract(OLD.document,'$.Local.GlobalSource') IS NOT NULL
          BEGIN SELECT RAISE(ABORT,'native promotion completed before catalog failure'); END""")
    if operation=='switchover':
        error('InternalError',west.switchover_global_cluster,GlobalClusterIdentifier='world',TargetDbClusterIdentifier=replica['DBClusterArn'])
    else:
        error('InternalError',west.remove_from_global_cluster,GlobalClusterIdentifier='world',DbClusterIdentifier=replica['DBClusterArn'])
    with sqlite3.connect(state) as db:
        assert json.loads(db.execute("SELECT document FROM rds_resources WHERE kind='global-cluster' AND name='world'").fetchone()[0])['Local']['Transition']['Stage']=='promote'
    # The promotion is already durable in MySQL. A retry must keep this data,
    # not reconnect replication or restore a fresh copy of the old source.
    defaults=state.with_suffix('.rds')/target['Local']['Id']/'mysql-client.cnf'
    def native(statement):
        result=subprocess.run([mysql[1],'--defaults-file='+str(defaults),'--batch','--skip-column-names',
            '--protocol=SOCKET','--socket=/proc/self/cwd/mysql.sock','app'],cwd=defaults.parent/'mysql-data',
            input=statement,text=True,capture_output=True,timeout=15)
        assert result.returncode==0,result.stderr
        return result.stdout.strip()
    assert native('SELECT count(*) FROM performance_schema.replication_connection_configuration')=='0'
    native('INSERT INTO saved VALUES(2)')
    if operation=='detach':query(primary,'INSERT INTO saved VALUES(3)')
    if restart:
        process.kill();process.wait(timeout=15)
    with sqlite3.connect(state) as db:db.execute('DROP TRIGGER interrupt_native_promotion')
    if restart:process,_,_=emulator(*args)
    until(lambda:east.describe_global_clusters(GlobalClusterIdentifier='world')['GlobalClusters'][0]['Status']=='available')
    current=west.describe_db_clusters(DBClusterIdentifier='secondary')['DBClusters'][0]
    assert current['Endpoint']==replica['Endpoint'] and current['DbClusterResourceId']==replica['DbClusterResourceId']
    assert query(replica,'SELECT GROUP_CONCAT(id ORDER BY id) FROM saved')=='1,2'
    query(replica,'INSERT INTO saved VALUES(4)')
    if operation=='switchover':
        until(lambda:query(primary,'SELECT GROUP_CONCAT(id ORDER BY id) FROM saved')=='1,2,4')
        assert 'read-only' in query(primary,'INSERT INTO saved VALUES(99)',success=False).lower()
        current_world=east.describe_global_clusters(GlobalClusterIdentifier='world')['GlobalClusters'][0]
        assert current_world['Endpoint']==world['Endpoint']
        assert next(m for m in current_world['GlobalClusterMembers'] if m['IsWriter'])['DBClusterArn']==replica['DBClusterArn']
        assert query(dict(replica,Endpoint=world['Endpoint']),'SELECT COUNT(*) FROM saved')=='3'
    else:
        assert 'GlobalClusterIdentifier' not in current
        assert query(primary,'SELECT GROUP_CONCAT(id ORDER BY id) FROM saved')=='1,3'
    process.kill();process.wait(timeout=15);process,_,_=emulator(*args)
    assert query(replica,'SELECT GROUP_CONCAT(id ORDER BY id) FROM saved')=='1,2,4'
    if operation=='switchover':
        until(lambda:query(primary,'SELECT GROUP_CONCAT(id ORDER BY id) FROM saved')=='1,2,4')
        east.remove_from_global_cluster(GlobalClusterIdentifier='world',DbClusterIdentifier=primary['DBClusterArn'])
        west.remove_from_global_cluster(GlobalClusterIdentifier='world',DbClusterIdentifier=replica['DBClusterArn'])
    else:
        east.remove_from_global_cluster(GlobalClusterIdentifier='world',DbClusterIdentifier=primary['DBClusterArn'])
    east.delete_global_cluster(GlobalClusterIdentifier='world')
    east.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)
    west.delete_db_cluster(DBClusterIdentifier='secondary',SkipFinalSnapshot=True)
