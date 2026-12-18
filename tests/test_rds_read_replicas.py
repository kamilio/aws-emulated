"""Real PostgreSQL read replicas retain data and detach safely on promotion."""
import json
import os
import signal
import sqlite3
import subprocess
import time

import pytest

from test_rds import client, error
from test_rds_instances import postgres, sql

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


def create(api, name='source', retention=1):
    return api.create_db_instance(DBInstanceIdentifier=name, DBInstanceClass='db.t3.micro', Engine='postgres',
        MasterUsername='developer', MasterUserPassword="local'pass\\word1", DBName='app', AllocatedStorage=20,
        BackupRetentionPeriod=retention)['DBInstance']


def info(api, name):
    return api.describe_db_instances(DBInstanceIdentifier=name)['DBInstances'][0]


def until_sql(postgres, doc, state, statement, expected):
    deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        if sql(postgres,doc,state,statement)==expected: return
        time.sleep(.05)
    raise AssertionError(sql(postgres,doc,state,statement))


def catalog(state,name):
    with sqlite3.connect(state) as db:
        return json.loads(db.execute("SELECT document FROM rds_resources WHERE kind='db' AND name=?",(name,)).fetchone()[0])


def admin(postgres,state,doc,statement):
    saved=catalog(state,doc['DBInstanceIdentifier'])
    data=state.with_suffix('.rds')/saved['Local']['Id']/'pgdata'
    return subprocess.check_output([str(postgres/'psql'),'--no-psqlrc','-qAt','-v','ON_ERROR_STOP=1',
        '-h','/proc/self/cwd','-p',str(saved['Local'].get('NativePort',doc['Endpoint']['Port'])),'-U','rdsadmin','-d','postgres','-c',statement],cwd=data,text=True).strip()


def test_replication_restart_read_only_and_independent_promotion(emulator, postgres):
    process,endpoint,state=emulator('--postgres-bin',str(postgres));api=client(endpoint)
    source=create(api)
    sql(postgres,source,state,'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(1)')
    replica=api.create_db_instance_read_replica(DBInstanceIdentifier='replica', SourceDBInstanceIdentifier=source['DBInstanceArn'])['DBInstance']
    assert replica['ReadReplicaSourceDBInstanceIdentifier']=='source'
    responses=[]
    api.meta.events.register('after-call.rds.DescribeDBInstances',lambda http_response,**kwargs:responses.append(http_response.text))
    assert info(api,'source')['ReadReplicaDBInstanceIdentifiers']==['replica']
    assert '<ReadReplicaDBInstanceIdentifier>replica</ReadReplicaDBInstanceIdentifier>' in responses[-1]
    assert replica['Endpoint']!=source['Endpoint']
    admin(postgres,state,replica,'ALTER SYSTEM SET log_min_duration_statement=12345')
    admin(postgres,state,replica,'SELECT pg_reload_conf()')
    assert sql(postgres,replica,state,'SELECT pg_is_in_recovery(),value FROM saved')=='t|1'
    assert 'read-only' in sql(postgres,replica,state,'INSERT INTO saved VALUES(9)',success=False)
    sql(postgres,source,state,'INSERT INTO saved VALUES(2)')
    until_sql(postgres,replica,state,'SELECT count(*) FROM saved','2')
    error('InvalidDBInstanceState',api.stop_db_instance,DBInstanceIdentifier='source')
    error('InvalidDBInstanceState',api.stop_db_instance,DBInstanceIdentifier='replica')
    error('InvalidDBInstanceState',api.modify_db_instance,DBInstanceIdentifier='source',BackupRetentionPeriod=0,ApplyImmediately=True)
    process.kill();process.wait(timeout=30)
    process,_,_=emulator('--postgres-bin',str(postgres))
    assert info(api,'replica')['Endpoint']==replica['Endpoint']
    assert sql(postgres,replica,state,'SHOW log_min_duration_statement')=='12345ms'
    assert sql(postgres,replica,state,'SELECT pg_is_in_recovery(),count(*) FROM saved')=='t|2'
    sql(postgres,source,state,'INSERT INTO saved VALUES(3)')
    until_sql(postgres,replica,state,'SELECT count(*) FROM saved','3')
    promoted=api.promote_read_replica(DBInstanceIdentifier='replica',BackupRetentionPeriod=0)['DBInstance']
    assert 'ReadReplicaSourceDBInstanceIdentifier' not in promoted
    assert sql(postgres,promoted,state,'SHOW log_min_duration_statement')=='12345ms'
    assert info(api,'source')['ReadReplicaDBInstanceIdentifiers']==[]
    assert admin(postgres,state,source,'SELECT count(*) FROM pg_replication_slots')=='0'
    sql(postgres,promoted,state,'INSERT INTO saved VALUES(10)')
    sql(postgres,source,state,'INSERT INTO saved VALUES(20)')
    assert sql(postgres,promoted,state,'SELECT array_agg(value ORDER BY value) FROM saved')=='{1,2,3,10}'
    assert sql(postgres,source,state,'SELECT array_agg(value ORDER BY value) FROM saved')=='{1,2,3,20}'
    process.terminate();process.wait(timeout=30);emulator('--postgres-bin',str(postgres))
    assert sql(postgres,promoted,state,'SELECT pg_is_in_recovery(),count(*) FROM saved')=='f|4'
    assert sql(postgres,promoted,state,'SHOW log_min_duration_statement')=='12345ms'
    api.delete_db_instance(DBInstanceIdentifier='source',SkipFinalSnapshot=True)
    assert sql(postgres,promoted,state,'SELECT count(*) FROM saved')=='4'
    api.delete_db_instance(DBInstanceIdentifier='replica',SkipFinalSnapshot=True)



def test_backup_prerequisite_deletion_validation_and_source_auto_promotion(emulator, postgres):
    _,endpoint,state=emulator('--postgres-bin',str(postgres));api=client(endpoint)
    source=create(api,retention=0)
    error('InvalidDBInstanceState',api.create_db_instance_read_replica,DBInstanceIdentifier='replica',SourceDBInstanceIdentifier='source')
    api.modify_db_instance(DBInstanceIdentifier='source',BackupRetentionPeriod=1,ApplyImmediately=True)
    sql(postgres,source,state,'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(1)')
    replica=api.create_db_instance_read_replica(DBInstanceIdentifier='replica',SourceDBInstanceIdentifier='source')['DBInstance']
    source_dir=state.with_suffix('.rds')/catalog(state,'source')['Local']['Id']
    replica_dir=state.with_suffix('.rds')/catalog(state,'replica')['Local']['Id']
    api.create_db_snapshot(DBInstanceIdentifier='source',DBSnapshotIdentifier='existing')
    error('DBSnapshotAlreadyExists',api.delete_db_instance,DBInstanceIdentifier='source',FinalDBSnapshotIdentifier='existing')
    assert info(api,'replica')['ReadReplicaSourceDBInstanceIdentifier']=='source'
    assert sql(postgres,replica,state,'SELECT pg_is_in_recovery()')=='t'
    # Deliberately don't wait for replication before deleting the source.
    sql(postgres,source,state,'INSERT INTO saved VALUES(999)')
    api.delete_db_instance(DBInstanceIdentifier='source',SkipFinalSnapshot=True,DeleteAutomatedBackups=True)
    error('DBInstanceNotFound',api.describe_db_instances,DBInstanceIdentifier='source')
    assert not source_dir.exists() and replica_dir.is_dir()
    assert 'ReadReplicaSourceDBInstanceIdentifier' not in info(api,'replica')
    assert sql(postgres,replica,state,'SELECT pg_is_in_recovery(),array_agg(value ORDER BY value) FROM saved')=='f|{1,999}'
    sql(postgres,replica,state,'INSERT INTO saved VALUES(1000)')
    api.delete_db_instance(DBInstanceIdentifier='replica',SkipFinalSnapshot=True)
    api.delete_db_snapshot(DBSnapshotIdentifier='existing')


def test_failed_seed_and_replica_deletion_release_replication_slots(emulator, postgres, tmp_path):
    tools=tmp_path/'postgres';tools.mkdir()
    for binary in postgres.iterdir():
        if binary.name!='pg_basebackup':
            wrapper=tools/binary.name
            wrapper.write_text('#!/usr/bin/env python3\nimport os,sys\n'+f'os.execv({str(binary)!r},[{str(binary)!r},*sys.argv[1:]])\n')
            wrapper.chmod(0o755)
    marker=tmp_path/'fail-basebackup'
    wrapper=tools/'pg_basebackup'
    wrapper.write_text('#!/usr/bin/env python3\nimport os,sys\nfrom pathlib import Path\n'
        +f'p=Path({str(marker)!r})\nif p.exists():\n p.unlink()\n sys.exit(1)\n'
        +f'os.execv({str(postgres/"pg_basebackup")!r},[{str(postgres/"pg_basebackup")!r},*sys.argv[1:]])\n')
    wrapper.chmod(0o755)
    process,endpoint,state=emulator('--postgres-bin',str(tools));api=client(endpoint)
    source=create(api)
    marker.touch()
    error('InternalError',api.create_db_instance_read_replica,DBInstanceIdentifier='failed',SourceDBInstanceIdentifier='source')
    assert info(api,'source')['ReadReplicaDBInstanceIdentifiers']==[]
    assert admin(postgres,state,source,'SELECT count(*) FROM pg_replication_slots')=='0'
    error('DBInstanceNotFound',api.describe_db_instances,DBInstanceIdentifier='failed')
    assert len(list(state.with_suffix('.rds').glob('*/pgdata')))==1
    replica=api.create_db_instance_read_replica(DBInstanceIdentifier='replica',SourceDBInstanceIdentifier='source')['DBInstance']
    assert admin(postgres,state,source,'SELECT count(*) FROM pg_replication_slots')=='1'
    api.delete_db_instance(DBInstanceIdentifier='replica',SkipFinalSnapshot=True)
    assert info(api,'source')['ReadReplicaDBInstanceIdentifiers']==[]
    assert admin(postgres,state,source,'SELECT count(*) FROM pg_replication_slots')=='0'
    assert sql(postgres,source,state,'SELECT 1')=='1'
    api.create_db_instance_read_replica(DBInstanceIdentifier='offline-cleanup',SourceDBInstanceIdentifier='source')
    source_data=state.with_suffix('.rds')/catalog(state,'source')['Local']['Id']/'pgdata'
    pidfile=source_data/'postmaster.pid'
    os.kill(int(pidfile.read_text().splitlines()[0]),signal.SIGINT)
    deadline=time.monotonic()+10
    while pidfile.exists() and time.monotonic()<deadline:
        time.sleep(.02)
    assert not pidfile.exists()
    api.delete_db_instance(DBInstanceIdentifier='offline-cleanup',SkipFinalSnapshot=True)
    assert catalog(state,'source')['Local']['ReplicaSlotsToDrop']
    process.terminate();process.wait(timeout=30)
    emulator('--postgres-bin',str(tools))
    assert admin(postgres,state,source,'SELECT count(*) FROM pg_replication_slots')=='0'
    assert sql(postgres,source,state,'SELECT 1')=='1'
    api.delete_db_instance(DBInstanceIdentifier='source',SkipFinalSnapshot=True)


def test_restart_finishes_interrupted_promotion_without_reseeding_promoted_writes(emulator, postgres):
    process,endpoint,state=emulator('--postgres-bin',str(postgres));api=client(endpoint)
    source=create(api)
    sql(postgres,source,state,'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(1)')
    replica=api.create_db_instance_read_replica(DBInstanceIdentifier='replica',SourceDBInstanceIdentifier='source')['DBInstance']
    with sqlite3.connect(state) as db:
        db.execute("""CREATE TRIGGER interrupt_promotion BEFORE UPDATE OF document ON rds_resources
            WHEN NEW.kind='db' AND NEW.name='replica'
                AND json_extract(NEW.document,'$.ReadReplicaSourceDBInstanceIdentifier') IS NULL
                AND json_extract(OLD.document,'$.ReadReplicaSourceDBInstanceIdentifier') IS NOT NULL
            BEGIN SELECT RAISE(ABORT,'injected promotion commit failure'); END""")
    error('InternalError',api.promote_read_replica,DBInstanceIdentifier='replica',BackupRetentionPeriod=0)
    assert sql(postgres,replica,state,'SELECT pg_is_in_recovery()')=='f'
    sql(postgres,replica,state,'INSERT INTO saved VALUES(42)')
    other=create(api,'unrelated',0)
    assert sql(postgres,other,state,'SELECT 1')=='1'
    process.kill();process.wait(timeout=30)
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER interrupt_promotion')
    emulator('--postgres-bin',str(postgres))
    assert 'ReadReplicaSourceDBInstanceIdentifier' not in info(api,'replica')
    assert sql(postgres,replica,state,'SELECT array_agg(value ORDER BY value) FROM saved')=='{1,42}'
    assert sql(postgres,source,state,'SELECT array_agg(value ORDER BY value) FROM saved')=='{1}'
    assert admin(postgres,state,source,'SELECT count(*) FROM pg_replication_slots')=='0'
    assert sql(postgres,other,state,'SELECT 1')=='1'
    for name in ['source','replica','unrelated']:api.delete_db_instance(DBInstanceIdentifier=name,SkipFinalSnapshot=True)


def test_replica_connection_limit_reboot_order(emulator, postgres):
    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    source = create(api)
    replica = api.create_db_instance_read_replica(DBInstanceIdentifier='replica',
        SourceDBInstanceIdentifier='source')['DBInstance']
    api.create_db_parameter_group(DBParameterGroupName='larger', DBParameterGroupFamily='postgres16',
        Description='Higher connection limit')
    api.modify_db_parameter_group(DBParameterGroupName='larger', Parameters=[
        dict(ParameterName='max_connections', ParameterValue='125', ApplyMethod='pending-reboot')])
    api.modify_db_instance(DBInstanceIdentifier='source', DBParameterGroupName='larger', ApplyImmediately=False)
    error('InvalidDBInstanceState', api.reboot_db_instance, DBInstanceIdentifier='source')
    assert sql(postgres, source, state, 'SHOW max_connections') == '100'
    api.modify_db_instance(DBInstanceIdentifier='replica', DBParameterGroupName='larger')
    api.reboot_db_instance(DBInstanceIdentifier='replica')
    assert sql(postgres, replica, state, 'SHOW max_connections') == '125'
    process.terminate()
    process.wait(timeout=20)
    emulator()
    assert sql(postgres, replica, state, 'SHOW max_connections') == '125'
    assert sql(postgres, source, state, 'SHOW max_connections') == '100'
    api.reboot_db_instance(DBInstanceIdentifier='source')
    api.modify_db_instance(DBInstanceIdentifier='replica', DBParameterGroupName='default.postgres16')
    error('InvalidDBInstanceState', api.reboot_db_instance, DBInstanceIdentifier='replica')
    sql(postgres, source, state, 'CREATE TABLE intact AS SELECT 42 AS n')
    until_sql(postgres, replica, state, "SELECT count(*) FROM pg_tables WHERE tablename='intact'", '1')
    assert sql(postgres, replica, state, 'SELECT n FROM intact') == '42'
    for name in ['replica', 'source']:
        api.delete_db_instance(DBInstanceIdentifier=name, SkipFinalSnapshot=True)
    api.delete_db_parameter_group(DBParameterGroupName='larger')
