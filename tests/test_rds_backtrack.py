"""Aurora MySQL native backtrack traverses retained branches in place."""
import json
import os
import sqlite3
import time
from datetime import datetime, timedelta, timezone

import pytest
from test_rds_mysql import client, error, mysql, sql, PASSWORD

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_MYSQL') != '1', reason='Requires native MySQL')


def create(api, **kwargs):
    return api.create_db_cluster(**(dict(DBClusterIdentifier='application', Engine='aurora-mysql',
        MasterUsername='developer', MasterUserPassword=PASSWORD, DatabaseName='app',
        BackupRetentionPeriod=0, BacktrackWindow=3600) | kwargs))['DBCluster']


def document(state):
    with sqlite3.connect(state) as db:
        return json.loads(db.execute("SELECT document FROM rds_resources WHERE kind='cluster' AND name='application'").fetchone()[0])


@pytest.mark.parametrize('readers', [False, True])
def test_backward_forward_restart_and_identity(emulator, mysql, readers):
    process, endpoint, state = emulator('--mysql-server',mysql[0],'--mysql-client',mysql[1])
    api = client(endpoint)
    cluster = create(api)
    address = dict(Address=cluster['Endpoint'],Port=cluster['Port'])
    if readers:
        for name in ['writer','reader']:
            api.create_db_instance(DBInstanceIdentifier=name,DBClusterIdentifier='application',Engine='aurora-mysql',DBInstanceClass='db.r6g.large')
    sql(mysql,state,address,'CREATE TABLE jobs(id INT PRIMARY KEY); INSERT INTO jobs VALUES(1)')
    first = datetime.now(timezone.utc)
    time.sleep(1.1)  # MySQL binlog event timestamps have one-second precision.
    sql(mysql,state,address,'INSERT INTO jobs VALUES(2)')
    second = datetime.now(timezone.utc)
    time.sleep(1.1)
    sql(mysql,state,address,'INSERT INTO jobs VALUES(3)')
    first_op = api.backtrack_db_cluster(DBClusterIdentifier='application',BacktrackTo=first)
    assert first_op['Status'] == 'completed'
    assert sql(mysql,state,address,'SELECT GROUP_CONCAT(id ORDER BY id) FROM jobs') == '1'
    current = api.describe_db_clusters(DBClusterIdentifier='application')['DBClusters'][0]
    for key in ['DBClusterIdentifier','DBClusterArn','DbClusterResourceId','Endpoint','ReaderEndpoint','Port']:
        assert current[key] == cluster[key]
    if readers:
        reader = dict(Address=cluster['ReaderEndpoint'],Port=cluster['Port'])
        assert sql(mysql,state,reader,'SELECT GROUP_CONCAT(id ORDER BY id) FROM jobs') == '1'
    process.kill(); process.wait(timeout=15); emulator()
    second_op = api.backtrack_db_cluster(DBClusterIdentifier='application',BacktrackTo=second)
    assert second_op['Status'] == 'completed'
    assert sql(mysql,state,address,'SELECT GROUP_CONCAT(id ORDER BY id) FROM jobs') == '1,2'
    all_ops = api.describe_db_cluster_backtracks(DBClusterIdentifier='application')['DBClusterBacktracks']
    assert len(all_ops) == 2 and all(item['Status'] == 'completed' for item in all_ops)
    assert 'Local' not in json.dumps(all_ops,default=str)
    assert api.describe_db_cluster_backtracks(DBClusterIdentifier='application',Filters=[dict(Name='db-cluster-backtrack-id',Values=[first_op['BacktrackIdentifier']])])['DBClusterBacktracks'][0]['BacktrackIdentifier'] == first_op['BacktrackIdentifier']
    assert not api.describe_db_cluster_backtracks(DBClusterIdentifier='application',Filters=[dict(Name='db-cluster-backtrack-status',Values=['failed'])])['DBClusterBacktracks']
    for name in (['reader','writer'] if readers else []): api.delete_db_instance(DBInstanceIdentifier=name,SkipFinalSnapshot=True)
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)
    with sqlite3.connect(state) as db:
        assert db.execute("SELECT count(*) FROM rds_resources WHERE kind='cluster-backtrack'").fetchone()[0] == 0
    assert not list(state.with_suffix('.rds').glob('*/history'))


def test_backtrack_admission_and_window(emulator, mysql):
    _, endpoint, state = emulator('--mysql-server',mysql[0],'--mysql-client',mysql[1]); api=client(endpoint)
    error('InvalidParameterValue',create,api=api,BacktrackWindow=259201)
    cluster=create(api)
    address=dict(Address=cluster['Endpoint'],Port=cluster['Port'])
    sql(mysql,state,address,'CREATE TABLE jobs(id INT); INSERT INTO jobs VALUES(42)')
    error('InvalidParameterValue',api.backtrack_db_cluster,DBClusterIdentifier='application',BacktrackTo=datetime.now(timezone.utc)+timedelta(hours=1))
    error('InvalidParameterValue',api.backtrack_db_cluster,DBClusterIdentifier='application',BacktrackTo=datetime.now(timezone.utc)-timedelta(hours=2))
    assert sql(mysql,state,address,'SELECT id FROM jobs') == '42'
    assert not api.describe_db_cluster_backtracks(DBClusterIdentifier='application')['DBClusterBacktracks']
    error('DBClusterBacktrackNotFoundFault',api.describe_db_cluster_backtracks,DBClusterIdentifier='application',BacktrackIdentifier='00000000-0000-0000-0000-000000000000')
    api.stop_db_cluster(DBClusterIdentifier='application')
    api.modify_db_cluster(DBClusterIdentifier='application',BacktrackWindow=1800,ApplyImmediately=True)
    assert api.describe_db_clusters(DBClusterIdentifier='application')['DBClusters'][0]['Status']=='stopped'
    api.start_db_cluster(DBClusterIdentifier='application')
    roots=set(state.with_suffix('.rds').iterdir())
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER reject_backtrack BEFORE INSERT ON rds_resources WHEN NEW.kind='cluster-backtrack' BEGIN SELECT RAISE(ABORT,'admission failure'); END")
    error('InternalError',api.backtrack_db_cluster,DBClusterIdentifier='application',BacktrackTo=datetime.now(timezone.utc))
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER reject_backtrack')
    assert set(state.with_suffix('.rds').iterdir())==roots
    assert sql(mysql,state,address,'SELECT id FROM jobs')=='42'
    earliest=api.backtrack_db_cluster(DBClusterIdentifier='application',BacktrackTo=datetime.now(timezone.utc)-timedelta(hours=2),UseEarliestTimeOnPointInTimeUnavailable=True)
    assert earliest['Status']=='completed' and earliest['BacktrackTo']>=cluster['EarliestBacktrackTime']
    api.modify_db_cluster(DBClusterIdentifier='application',BacktrackWindow=0,ApplyImmediately=True)
    error('InvalidParameterValue',api.modify_db_cluster,DBClusterIdentifier='application',BacktrackWindow=100,ApplyImmediately=True)
    error('InvalidDBClusterStateFault',api.backtrack_db_cluster,DBClusterIdentifier='application',BacktrackTo=datetime.now(timezone.utc))
    assert sql(mysql,state,address,'SELECT 42') == '42'
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)


@pytest.mark.parametrize('stage',['restoring','restored'])
def test_interrupted_transition_resumes_without_losing_timeline(emulator,mysql,stage):
    process,endpoint,state=emulator('--mysql-server',mysql[0],'--mysql-client',mysql[1]);api=client(endpoint)
    cluster=create(api)
    address=dict(Address=cluster['Endpoint'],Port=cluster['Port'])
    sql(mysql,state,address,'CREATE TABLE jobs(id INT); INSERT INTO jobs VALUES(1)')
    first=datetime.now(timezone.utc);time.sleep(1.1)
    sql(mysql,state,address,'INSERT INTO jobs VALUES(2)')
    second=datetime.now(timezone.utc);time.sleep(1.1)
    with sqlite3.connect(state) as db:
        db.execute(f"CREATE TRIGGER interrupt_backtrack BEFORE UPDATE ON rds_resources WHEN NEW.kind='cluster-backtrack' AND json_extract(NEW.document,'$.Local.Stage')='{stage}' BEGIN SELECT RAISE(ABORT,'interrupted backtrack'); END")
    error('InternalError',api.backtrack_db_cluster,DBClusterIdentifier='application',BacktrackTo=first)
    interrupted=document(state)
    assert interrupted['Local']['Backtrack']
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER interrupt_backtrack')
    process.kill();process.wait(timeout=15);emulator()
    assert sql(mysql,state,address,'SELECT GROUP_CONCAT(id) FROM jobs')=='1'
    op=api.describe_db_cluster_backtracks(DBClusterIdentifier='application')['DBClusterBacktracks'][0]
    assert op['Status']=='completed'
    api.backtrack_db_cluster(DBClusterIdentifier='application',BacktrackTo=second)
    assert sql(mysql,state,address,'SELECT GROUP_CONCAT(id) FROM jobs')=='1,2'
    api.modify_db_cluster(DBClusterIdentifier='application',BacktrackWindow=0,ApplyImmediately=True)
    with sqlite3.connect(state) as db:
        operations=[json.loads(row[0]) for row in db.execute("SELECT document FROM rds_resources WHERE kind='cluster-backtrack'")]
    assert all('Timeline' not in op['Local'] and 'Archive' not in op['Local'] for op in operations)
    assert not list(state.with_suffix('.rds').glob('*/history'))
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)


def test_snapshot_restore_enables_new_backtrack_history(emulator,mysql):
    from test_discovered_logs import until
    _,endpoint,state=emulator('--mysql-server',mysql[0],'--mysql-client',mysql[1]);api=client(endpoint)
    original=create(api,BacktrackWindow=0)
    address=dict(Address=original['Endpoint'],Port=original['Port'])
    sql(mysql,state,address,'CREATE TABLE jobs(id INT); INSERT INTO jobs VALUES(42)')
    api.create_db_cluster_snapshot(DBClusterIdentifier='application',DBClusterSnapshotIdentifier='saved')
    until(lambda: api.describe_db_cluster_snapshots(DBClusterSnapshotIdentifier='saved')['DBClusterSnapshots'][0]['Status']=='available',timeout=60)
    restored=api.restore_db_cluster_from_snapshot(DBClusterIdentifier='restored',SnapshotIdentifier='saved',Engine='aurora-mysql',BacktrackWindow=600,BackupRetentionPeriod=0)['DBCluster']
    def ready():
        current=api.describe_db_clusters(DBClusterIdentifier='restored')['DBClusters'][0]
        assert current['Status']!='failed',current
        return current if current['Status']=='available' and 'EarliestBacktrackTime' in current else None
    restored=until(ready,timeout=60)
    assert restored['BacktrackWindow']==600 and restored['EarliestBacktrackTime'] <= datetime.now(timezone.utc)
    address=dict(Address=restored['Endpoint'],Port=restored['Port'])
    before=datetime.now(timezone.utc);time.sleep(1.1)
    sql(mysql,state,address,'INSERT INTO jobs VALUES(43)')
    api.backtrack_db_cluster(DBClusterIdentifier='restored',BacktrackTo=before)
    assert sql(mysql,state,address,'SELECT id FROM jobs')=='42'
    api.modify_db_cluster(DBClusterIdentifier='restored',BacktrackWindow=0,ApplyImmediately=True)
    for name in ['application','restored']:api.delete_db_cluster(DBClusterIdentifier=name,SkipFinalSnapshot=True)
    api.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier='saved')
