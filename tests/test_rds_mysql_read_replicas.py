"""Native MySQL instance replicas share GTIDs and survive promotion and restart."""
import sqlite3
import time
from pathlib import Path

import pytest

from test_rds_mysql import mysql, create, sql, client, pytestmark
from test_rds_read_replicas import catalog


def wait_rows(mysql,state,doc,expected):
    deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        actual=sql(mysql,state,doc['Endpoint'],'SELECT GROUP_CONCAT(value ORDER BY value) FROM saved')
        if actual==expected:return
        time.sleep(.05)
    assert actual==expected


@pytest.mark.parametrize('interrupted',[False,True])
def test_native_replication_restart_and_independent_promotion(emulator,mysql,interrupted):
    args=('--mysql-server',mysql[0],'--mysql-client',mysql[1])
    process,endpoint,state=emulator(*args);api=client(endpoint)
    source=create(api,DBInstanceIdentifier='source',BackupRetentionPeriod=1)
    sql(mysql,state,source['Endpoint'],'CREATE TABLE saved(value INT PRIMARY KEY); INSERT INTO saved VALUES(1)')
    replica=api.create_db_instance_read_replica(DBInstanceIdentifier='replica',SourceDBInstanceIdentifier='source')['DBInstance']
    assert replica['Engine']=='mysql'
    assert api.describe_db_engine_versions(Engine='mysql')['DBEngineVersions'][0]['SupportsReadReplica']
    wait_rows(mysql,state,replica,'1')
    assert 'read-only' in sql(mysql,state,replica['Endpoint'],'INSERT INTO saved VALUES(99)',success=False)
    sql(mysql,state,source['Endpoint'],'INSERT INTO saved VALUES(2)')
    wait_rows(mysql,state,replica,'1,2')
    process.kill();process.wait(timeout=30);process,_,_=emulator(*args)
    assert api.describe_db_instances(DBInstanceIdentifier='replica')['DBInstances'][0]['Endpoint']==replica['Endpoint']
    wait_rows(mysql,state,replica,'1,2')
    api.reboot_db_instance(DBInstanceIdentifier='replica')
    api.reboot_db_instance(DBInstanceIdentifier='source')
    sql(mysql,state,source['Endpoint'],'INSERT INTO saved VALUES(3)')
    wait_rows(mysql,state,replica,'1,2,3')
    if interrupted:
        with sqlite3.connect(state) as db:
            db.execute("""CREATE TRIGGER interrupt_promotion BEFORE UPDATE OF document ON rds_resources
              WHEN NEW.kind='db' AND NEW.name='replica'
              AND json_extract(NEW.document,'$.ReadReplicaSourceDBInstanceIdentifier') IS NULL
              AND json_extract(OLD.document,'$.ReadReplicaSourceDBInstanceIdentifier') IS NOT NULL
              BEGIN SELECT RAISE(ABORT,'injected promotion commit failure'); END""")
        from test_rds import error
        error('InternalError',api.promote_read_replica,DBInstanceIdentifier='replica',BackupRetentionPeriod=0)
    else:
        api.promote_read_replica(DBInstanceIdentifier='replica',BackupRetentionPeriod=0)
    sql(mysql,state,replica['Endpoint'],'INSERT INTO saved VALUES(10)')
    sql(mysql,state,source['Endpoint'],'INSERT INTO saved VALUES(20)')
    wait_rows(mysql,state,replica,'1,2,3,10')
    wait_rows(mysql,state,source,'1,2,3,20')
    process.kill();process.wait(timeout=30)
    if interrupted:
        with sqlite3.connect(state) as db:db.execute('DROP TRIGGER interrupt_promotion')
    emulator(*args)
    wait_rows(mysql,state,replica,'1,2,3,10')
    sql(mysql,state,replica['Endpoint'],'INSERT INTO saved VALUES(11)')
    assert 'ReadReplicaSourceDBInstanceIdentifier' not in api.describe_db_instances(DBInstanceIdentifier='replica')['DBInstances'][0]
    assert api.describe_db_instances(DBInstanceIdentifier='source')['DBInstances'][0]['ReadReplicaDBInstanceIdentifiers']==[]
    for name in ['source','replica']:api.delete_db_instance(DBInstanceIdentifier=name,SkipFinalSnapshot=True)


def test_source_delete_promotes_and_replica_delete_keeps_source(emulator,mysql):
    _,endpoint,state=emulator('--mysql-server',mysql[0],'--mysql-client',mysql[1]);api=client(endpoint)
    source=create(api,DBInstanceIdentifier='source',BackupRetentionPeriod=1)
    sql(mysql,state,source['Endpoint'],'CREATE TABLE saved(value INT PRIMARY KEY); INSERT INTO saved VALUES(1)')
    replica=api.create_db_instance_read_replica(DBInstanceIdentifier='replica',SourceDBInstanceIdentifier='source')['DBInstance']
    api.create_db_instance_read_replica(DBInstanceIdentifier='disposable',SourceDBInstanceIdentifier='source')
    api.delete_db_instance(DBInstanceIdentifier='disposable',SkipFinalSnapshot=True)
    assert api.describe_db_instances(DBInstanceIdentifier='source')['DBInstances'][0]['ReadReplicaDBInstanceIdentifiers']==['replica']
    assert not catalog(state,'source')['Local'].get('ReplicaSlotsToDrop')
    sql(mysql,state,source['Endpoint'],'INSERT INTO saved VALUES(999)')
    api.delete_db_instance(DBInstanceIdentifier='source',SkipFinalSnapshot=True,DeleteAutomatedBackups=True)
    wait_rows(mysql,state,replica,'1,999')
    sql(mysql,state,replica['Endpoint'],'INSERT INTO saved VALUES(1000)')
    api.delete_db_instance(DBInstanceIdentifier='replica',SkipFinalSnapshot=True)


def test_failed_native_clone_removes_replica_and_source_link(emulator,mysql,tmp_path):
    from test_rds import error
    marker=tmp_path/'fail-clone'
    wrapper=tmp_path/'mysql-client'
    wrapper.write_text('#!/usr/bin/env python3\nimport os,sys,subprocess\nfrom pathlib import Path\n'
        +f'binary={mysql[1]!r}\nmarker=Path({str(marker)!r})\n'
        +'if "--version" in sys.argv: os.execv(binary,[binary,*sys.argv[1:]])\n'
        +'statement=sys.stdin.buffer.read()\n'
        +'if marker.exists() and b"CLONE LOCAL DATA DIRECTORY" in statement:\n marker.unlink()\n sys.exit(1)\n'
        +'sys.exit(subprocess.run([binary,*sys.argv[1:]],input=statement).returncode)\n')
    wrapper.chmod(0o755)
    binlog=tmp_path/'mysqlbinlog'
    original=str(Path(mysql[1]).parent/'mysqlbinlog')
    binlog.write_text('#!/usr/bin/env python3\nimport os,sys\n'+f'os.execv({original!r},[{original!r},*sys.argv[1:]])\n')
    binlog.chmod(0o755)
    _,endpoint,state=emulator('--mysql-server',mysql[0],'--mysql-client',str(wrapper));api=client(endpoint)
    source=create(api,DBInstanceIdentifier='source',BackupRetentionPeriod=1)
    marker.touch()
    error('InternalError',api.create_db_instance_read_replica,DBInstanceIdentifier='failed',SourceDBInstanceIdentifier='source')
    error('DBInstanceNotFound',api.describe_db_instances,DBInstanceIdentifier='failed')
    assert api.describe_db_instances(DBInstanceIdentifier='source')['DBInstances'][0]['ReadReplicaDBInstanceIdentifiers']==[]
    assert len(list(state.with_suffix('.rds').glob('*/mysql-data')))==1
    assert sql(mysql,state,source['Endpoint'],'SELECT 1')=='1'
    replica=api.create_db_instance_read_replica(DBInstanceIdentifier='replica',SourceDBInstanceIdentifier='source')['DBInstance']
    assert sql(mysql,state,replica['Endpoint'],'SELECT @@super_read_only')=='1'
    for name in ['replica','source']:api.delete_db_instance(DBInstanceIdentifier=name,SkipFinalSnapshot=True)


def test_promotion_validates_backup_window_before_detaching(emulator,mysql):
    from test_rds import error
    _,endpoint,state=emulator('--mysql-server',mysql[0],'--mysql-client',mysql[1]);api=client(endpoint)
    source=create(api,DBInstanceIdentifier='source',BackupRetentionPeriod=1)
    sql(mysql,state,source['Endpoint'],'CREATE TABLE saved(value INT PRIMARY KEY); INSERT INTO saved VALUES(1)')
    replica=api.create_db_instance_read_replica(DBInstanceIdentifier='replica',SourceDBInstanceIdentifier='source')['DBInstance']
    # The default maintenance window is sun:01:00-sun:01:30.
    for window in ['bad','1:00-02:00','24:00-24:30','00:60-01:30',
                   '02:00-02:29','02:00-02:00','23:50-00:10','00:45-01:15',
                   '01:15-01:45','00:00-02:00','01:15-00:15']:
        error('InvalidParameterValue',api.promote_read_replica,
            DBInstanceIdentifier='replica',BackupRetentionPeriod=0,PreferredBackupWindow=window)
        current=api.describe_db_instances(DBInstanceIdentifier='replica')['DBInstances'][0]
        assert current['DBInstanceStatus']=='available'
        assert current['ReadReplicaSourceDBInstanceIdentifier']=='source'
        assert current['PreferredBackupWindow']==replica['PreferredBackupWindow']
        assert 'Promotion' not in catalog(state,'replica')['Local']
    assert api.describe_db_instances(DBInstanceIdentifier='source')['DBInstances'][0]['ReadReplicaDBInstanceIdentifiers']==['replica']
    sql(mysql,state,source['Endpoint'],'INSERT INTO saved VALUES(2)')
    wait_rows(mysql,state,replica,'1,2')
    assert 'read-only' in sql(mysql,state,replica['Endpoint'],'INSERT INTO saved VALUES(99)',success=False)
    promoted=api.promote_read_replica(DBInstanceIdentifier='replica',BackupRetentionPeriod=0,
        PreferredBackupWindow='23:45-00:15')['DBInstance']
    assert promoted['PreferredBackupWindow']=='23:45-00:15'
    assert 'ReadReplicaSourceDBInstanceIdentifier' not in promoted
    sql(mysql,state,replica['Endpoint'],'INSERT INTO saved VALUES(3)')
    for name in ['replica','source']:api.delete_db_instance(DBInstanceIdentifier=name,SkipFinalSnapshot=True)
