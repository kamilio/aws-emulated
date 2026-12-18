"""Native cross-region PostgreSQL replicas retain their regional identity."""
import json
import os
import sqlite3
import subprocess

import pytest

from test_rds import client, error
from test_rds_instances import postgres, sql
from test_rds_read_replicas import create, info, until_sql

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


def slots(postgres, state, source):
    with sqlite3.connect(state) as db:
        saved=json.loads(db.execute("SELECT document FROM rds_resources WHERE kind='db' AND json_extract(document,'$.DBInstanceArn')=?",
            (source['DBInstanceArn'],)).fetchone()[0])
    data=state.with_suffix('.rds')/saved['Local']['Id']/'pgdata'
    return subprocess.check_output([str(postgres/'psql'),'--no-psqlrc','-qAt','-v','ON_ERROR_STOP=1',
        '-h','/proc/self/cwd','-p',str(saved['Local'].get('NativePort',source['Endpoint']['Port'])),
        '-U','rdsadmin','-d','postgres','-c','SELECT count(*) FROM pg_replication_slots'],cwd=data,text=True).strip()


def test_cross_region_same_name_replication_restart_and_promotion(emulator, postgres):
    process,endpoint,state=emulator('--postgres-bin',str(postgres))
    east=client(endpoint);west=client(endpoint,region='us-west-2')
    source=create(east,'application')
    sql(postgres,source,state,'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(1)')
    replica=west.create_db_instance_read_replica(DBInstanceIdentifier='application',
        SourceDBInstanceIdentifier=source['DBInstanceArn'])['DBInstance']
    assert replica['ReadReplicaSourceDBInstanceIdentifier']==source['DBInstanceArn']
    assert replica['DBInstanceArn']!=source['DBInstanceArn']
    assert replica['Endpoint']!=source['Endpoint']
    assert info(east,'application')['ReadReplicaDBInstanceIdentifiers']==[replica['DBInstanceArn']]
    assert slots(postgres,state,source)=='1'
    assert sql(postgres,replica,state,'SELECT pg_is_in_recovery(),value FROM saved')=='t|1'
    assert 'read-only' in sql(postgres,replica,state,'INSERT INTO saved VALUES(9)',success=False)
    sql(postgres,source,state,'INSERT INTO saved VALUES(2)')
    until_sql(postgres,replica,state,'SELECT count(*) FROM saved','2')
    process.kill();process.wait(timeout=30)
    process,_,_=emulator('--postgres-bin',str(postgres))
    assert info(east,'application')['Endpoint']==source['Endpoint']
    assert info(west,'application')['Endpoint']==replica['Endpoint']
    assert info(west,'application')['ReadReplicaSourceDBInstanceIdentifier']==source['DBInstanceArn']
    assert sql(postgres,replica,state,'SELECT pg_is_in_recovery(),count(*) FROM saved')=='t|2'
    sql(postgres,source,state,'INSERT INTO saved VALUES(3)')
    until_sql(postgres,replica,state,'SELECT count(*) FROM saved','3')
    promoted=west.promote_read_replica(DBInstanceIdentifier='application',BackupRetentionPeriod=0)['DBInstance']
    assert 'ReadReplicaSourceDBInstanceIdentifier' not in promoted
    assert info(east,'application')['ReadReplicaDBInstanceIdentifiers']==[]
    assert slots(postgres,state,source)=='0'
    sql(postgres,promoted,state,'INSERT INTO saved VALUES(10)')
    sql(postgres,source,state,'INSERT INTO saved VALUES(20)')
    assert sql(postgres,promoted,state,'SELECT array_agg(value ORDER BY value) FROM saved')=='{1,2,3,10}'
    assert sql(postgres,source,state,'SELECT array_agg(value ORDER BY value) FROM saved')=='{1,2,3,20}'
    process.terminate();process.wait(timeout=30)
    emulator('--postgres-bin',str(postgres))
    assert sql(postgres,promoted,state,'SELECT pg_is_in_recovery(),count(*) FROM saved')=='f|4'
    assert slots(postgres,state,source)=='0'
    east.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)
    assert sql(postgres,promoted,state,'SELECT count(*) FROM saved')=='4'
    west.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)


def test_cross_region_source_deletion_terminates_replication_until_manual_promotion(emulator, postgres):
    process,endpoint,state=emulator('--postgres-bin',str(postgres))
    east=client(endpoint);west=client(endpoint,region='us-west-2')
    source=create(east,'application')
    sql(postgres,source,state,'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(1)')
    replica=west.create_db_instance_read_replica(DBInstanceIdentifier='application',
        SourceDBInstanceIdentifier=source['DBInstanceArn'])['DBInstance']
    sql(postgres,source,state,'INSERT INTO saved VALUES(2)')
    until_sql(postgres,replica,state,'SELECT count(*) FROM saved','2')
    east.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True,DeleteAutomatedBackups=True)
    error('DBInstanceNotFound',east.describe_db_instances,DBInstanceIdentifier='application')
    stopped=info(west,'application')
    assert stopped['ReadReplicaSourceDBInstanceIdentifier']==source['DBInstanceArn']
    assert any(status['StatusType']=='read replication' and status['Status']=='terminated' and not status['Normal']
        for status in stopped['StatusInfos'])
    assert sql(postgres,replica,state,'SELECT pg_is_in_recovery(),count(*) FROM saved')=='t|2'
    assert 'read-only' in sql(postgres,replica,state,'INSERT INTO saved VALUES(9)',success=False)
    process.kill();process.wait(timeout=30)
    emulator('--postgres-bin',str(postgres))
    restarted=info(west,'application')
    assert restarted['Endpoint']==replica['Endpoint']
    assert restarted['ReadReplicaSourceDBInstanceIdentifier']==source['DBInstanceArn']
    assert restarted['StatusInfos']==stopped['StatusInfos']
    assert sql(postgres,replica,state,'SELECT pg_is_in_recovery(),count(*) FROM saved')=='t|2'
    assert 'read-only' in sql(postgres,replica,state,'INSERT INTO saved VALUES(9)',success=False)
    promoted=west.promote_read_replica(DBInstanceIdentifier='application',BackupRetentionPeriod=0)['DBInstance']
    assert 'ReadReplicaSourceDBInstanceIdentifier' not in promoted
    assert not promoted.get('StatusInfos')
    sql(postgres,promoted,state,'INSERT INTO saved VALUES(3)')
    assert sql(postgres,promoted,state,'SELECT pg_is_in_recovery(),array_agg(value ORDER BY value) FROM saved')=='f|{1,2,3}'
    west.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)


def test_regional_cascade_recovery_and_source_replacement(emulator, postgres):
    from datetime import datetime, timezone
    from test_rds_history import restore

    args = ('--postgres-bin', str(postgres))
    process, endpoint, state = emulator(*args)
    east = client(endpoint)
    west = client(endpoint, region='us-west-2')
    europe = client(endpoint, region='eu-west-1')
    root = create(east, 'root')
    sql(postgres, root, state, 'CREATE TABLE saved(value integer)')
    parent = root
    for api, name in [(west, 'middle'), (europe, 'leaf')]:
        parent = api.create_db_instance_read_replica(
            DBInstanceIdentifier=name, SourceDBInstanceIdentifier=parent['DBInstanceArn'])['DBInstance']
        api.modify_db_instance(DBInstanceIdentifier=name, BackupRetentionPeriod=1, ApplyImmediately=True)
    leaf = parent
    middle = info(west, 'middle')
    assert middle['ReadReplicaDBInstanceIdentifiers'] == [leaf['DBInstanceArn']]
    assert middle['StatusInfos'][0]['Status'] == 'replicating'
    sql(postgres, root, state, 'INSERT INTO saved VALUES(1)')
    until_sql(postgres, leaf, state, 'SELECT value FROM saved', '1')
    when = datetime.now(timezone.utc)
    sql(postgres, root, state, 'INSERT INTO saved VALUES(2)')
    until_sql(postgres, leaf, state, 'SELECT count(*) FROM saved', '2')
    restored = restore(europe, 'historical', 'instance', when, SourceDBInstanceIdentifier='leaf')
    assert sql(postgres, restored, state, 'SELECT value FROM saved') == '1'
    east.delete_db_instance(DBInstanceIdentifier='root', SkipFinalSnapshot=True)
    assert info(west, 'middle')['StatusInfos'][0]['Status'] == 'terminated'
    replacement = create(east, 'root')
    process.kill()
    process.wait(timeout=30)
    emulator(*args)
    assert info(east, 'root')['ReadReplicaDBInstanceIdentifiers'] == []
    assert sql(postgres, middle, state, 'SELECT pg_is_in_recovery()') == 't'
    west.promote_read_replica(DBInstanceIdentifier='middle', BackupRetentionPeriod=1)
    sql(postgres, middle, state, 'INSERT INTO saved VALUES(3)')
    until_sql(postgres, leaf, state, 'SELECT sum(value) FROM saved', '6')
    assert slots(postgres, state, replacement) == '0'
    europe.delete_db_instance(DBInstanceIdentifier='leaf', SkipFinalSnapshot=True)
    assert slots(postgres, state, middle) == '0'
    for api, name in [(west, 'middle'), (east, 'root'), (europe, 'historical')]:
        api.delete_db_instance(DBInstanceIdentifier=name, SkipFinalSnapshot=True)
