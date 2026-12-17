"""Native backup copies: no remote AWS calls, containers, or virtual machines."""
import datetime as dt
import os
import sqlite3
import time

import boto3
import pytest
from botocore.config import Config

from test_rds import error
from test_rds_instances import postgres, sql as pg_sql
from test_rds_instance_backups import create as create_pg
from test_rds_mysql import mysql, create as create_mysql, sql as mysql_sql


def client(endpoint, region='us-east-1', account='test'):
    return boto3.client('rds', endpoint_url=endpoint, region_name=region,
                        aws_access_key_id=account, aws_secret_access_key='test',
                        config=Config(retries={'max_attempts': 0}, read_timeout=90))


def until(check):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(.1)
    raise AssertionError('Native backup operation did not complete')


def restore(api, backup, name):
    api.restore_db_instance_to_point_in_time(TargetDBInstanceIdentifier=name,
        SourceDBInstanceAutomatedBackupsArn=backup['DBInstanceAutomatedBackupsArn'], UseLatestRestorableTime=True)
    def ready():
        doc = api.describe_db_instances(DBInstanceIdentifier=name)['DBInstances'][0]
        assert doc['DBInstanceStatus'] != 'failed', doc
        return doc if doc['DBInstanceStatus'] == 'available' else None
    return until(ready)


@pytest.mark.parametrize('engine', ['postgres', 'mysql'])
def test_native_replicated_backup_is_independent_across_stop_source_delete_and_restart(emulator, request, engine):
    flag = 'AWS_MOCK_TEST_RDS' if engine == 'postgres' else 'AWS_MOCK_TEST_MYSQL'
    if os.environ.get(flag) != '1':
        pytest.skip(f'Requires {flag}=1 and native engine tools')
    tools = request.getfixturevalue('postgres' if engine == 'postgres' else 'mysql')
    args = ['--postgres-bin', str(tools)] if engine == 'postgres' else ['--mysql-server', tools[0], '--mysql-client', tools[1]]
    process, endpoint, state = emulator(*args)
    source, destination = client(endpoint), client(endpoint, 'us-west-2')
    doc = create_pg(source, BackupRetentionPeriod=7) if engine == 'postgres' else create_mysql(source, BackupRetentionPeriod=7)
    def sql(instance, statement):
        return pg_sql(tools, instance, state, statement) if engine == 'postgres' else mysql_sql(tools, state, instance['Endpoint'], statement)
    sql(doc, 'create table replicated_data (id integer primary key); insert into replicated_data values (1);')
    arn = doc['DBInstanceArn']
    backup = destination.start_db_instance_automated_backups_replication(SourceDBInstanceArn=arn, BackupRetentionPeriod=1)['DBInstanceAutomatedBackup']
    assert backup['Status'] == 'active' and backup['BackupRetentionPeriod'] == 1
    assert ':us-west-2:' in backup['DBInstanceAutomatedBackupsArn'] and backup['DBInstanceArn'] == arn
    assert backup['RestoreWindow']['LatestTime'] >= backup['RestoreWindow']['EarliestTime']
    source_backup = source.describe_db_instance_automated_backups(DbiResourceId=doc['DbiResourceId'])['DBInstanceAutomatedBackups'][0]
    assert source_backup['DBInstanceAutomatedBackupsReplications'] == [{'DBInstanceAutomatedBackupsArn': backup['DBInstanceAutomatedBackupsArn']}]
    error('InvalidDBInstanceAutomatedBackupState', destination.start_db_instance_automated_backups_replication, SourceDBInstanceArn=arn, BackupRetentionPeriod=1)
    error('InvalidDBInstanceAutomatedBackupState', destination.delete_db_instance_automated_backup, DbiResourceId=doc['DbiResourceId'])
    error('NotImplemented', source.modify_db_instance, DBInstanceIdentifier=doc['DBInstanceIdentifier'], BackupRetentionPeriod=0, ApplyImmediately=True)
    sql(doc, 'insert into replicated_data values (2);')
    backup = destination.describe_db_instance_automated_backups(DbiResourceId=doc['DbiResourceId'])['DBInstanceAutomatedBackups'][0]
    live_restore = restore(destination, backup, 'replicated-live')
    assert sql(live_restore, 'select count(*) from replicated_data;') == '2'
    destination.delete_db_instance(DBInstanceIdentifier='replicated-live', SkipFinalSnapshot=True)
    until(lambda: destination.describe_db_instances()['DBInstances'] == [])
    stopped = destination.stop_db_instance_automated_backups_replication(SourceDBInstanceArn=arn)['DBInstanceAutomatedBackup']
    assert stopped['Status'] == 'retained'
    frozen = stopped['RestoreWindow']
    sql(doc, 'insert into replicated_data values (3);')
    assert destination.describe_db_instance_automated_backups()['DBInstanceAutomatedBackups'][0]['RestoreWindow'] == frozen
    assert source.describe_db_instance_automated_backups()['DBInstanceAutomatedBackups'][0]['DBInstanceAutomatedBackupsReplications'] == []
    source.delete_db_instance(DBInstanceIdentifier=doc['DBInstanceIdentifier'], SkipFinalSnapshot=True, DeleteAutomatedBackups=True)
    until(lambda: source.describe_db_instances()['DBInstances'] == [])
    process.terminate(); process.wait(timeout=20); emulator(*args)
    retained = destination.describe_db_instance_automated_backups()['DBInstanceAutomatedBackups'][0]
    assert retained['RestoreWindow'] == frozen and retained['Status'] == 'retained'
    restored = restore(destination, retained, 'replicated-retained')
    assert sql(restored, 'select count(*) from replicated_data;') == '2'
    assert client(endpoint, 'us-west-2', account='222222222222').describe_db_instance_automated_backups()['DBInstanceAutomatedBackups'] == []
    destination.delete_db_instance(DBInstanceIdentifier='replicated-retained', SkipFinalSnapshot=True)
    until(lambda: destination.describe_db_instances()['DBInstances'] == [])
    destination.delete_db_instance_automated_backup(DBInstanceAutomatedBackupsArn=backup['DBInstanceAutomatedBackupsArn'])
    assert destination.describe_db_instance_automated_backups()['DBInstanceAutomatedBackups'] == []


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')
def test_source_deletion_keeps_last_replication_and_expired_copy_disappears(emulator, postgres):
    _, endpoint, state = emulator('--postgres-bin', str(postgres))
    source, destination = client(endpoint), client(endpoint, 'us-west-2')
    doc = create_pg(source, BackupRetentionPeriod=7)
    pg_sql(postgres, doc, state, 'create table deleted_source (id integer); insert into deleted_source values (1);')
    destination.start_db_instance_automated_backups_replication(SourceDBInstanceArn=doc['DBInstanceArn'], BackupRetentionPeriod=1)
    pg_sql(postgres, doc, state, 'insert into deleted_source values (2);')
    source.delete_db_instance(DBInstanceIdentifier=doc['DBInstanceIdentifier'], SkipFinalSnapshot=True, DeleteAutomatedBackups=True)
    until(lambda: source.describe_db_instances()['DBInstances'] == [])
    backup = destination.describe_db_instance_automated_backups()['DBInstanceAutomatedBackups'][0]
    assert backup['Status'] == 'retained'
    restored = restore(destination, backup, 'source-gone')
    assert pg_sql(postgres, restored, state, 'select count(*) from deleted_source') == '2'
    destination.delete_db_instance(DBInstanceIdentifier='source-gone', SkipFinalSnapshot=True)
    until(lambda: destination.describe_db_instances()['DBInstances'] == [])
    old = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=2)).isoformat()
    with sqlite3.connect(state) as db:
        db.execute("UPDATE rds_resources SET document=json_set(document,'$.RestoreWindow.LatestTime',?) WHERE region='us-west-2' AND kind='auto-backup'", (old,))
    assert destination.describe_db_instance_automated_backups()['DBInstanceAutomatedBackups'] == []
    error('DBInstanceAutomatedBackupNotFound', destination.restore_db_instance_to_point_in_time,
          TargetDBInstanceIdentifier='expired', SourceDBInstanceAutomatedBackupsArn=backup['DBInstanceAutomatedBackupsArn'], UseLatestRestorableTime=True)


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')
def test_replication_rejects_unsupported_sources_and_retention_before_copy(emulator, postgres):
    _, endpoint, state = emulator('--postgres-bin', str(postgres))
    source, destination = client(endpoint), client(endpoint, 'us-west-2')
    doc = create_pg(source, BackupRetentionPeriod=1)
    arn = doc['DBInstanceArn']
    error('InvalidParameterValue', source.start_db_instance_automated_backups_replication, SourceDBInstanceArn=arn)
    error('InvalidParameterValue', client(endpoint, 'us-west-2', '222222222222').start_db_instance_automated_backups_replication, SourceDBInstanceArn=arn)
    error('InvalidParameterValue', destination.start_db_instance_automated_backups_replication, SourceDBInstanceArn=arn, BackupRetentionPeriod=0)
    error('NotImplemented', destination.start_db_instance_automated_backups_replication, SourceDBInstanceArn=arn, BackupRetentionPeriod=2)
    error('NotImplemented', destination.start_db_instance_automated_backups_replication, SourceDBInstanceArn=arn, KmsKeyId='unsupported')
    assert destination.describe_db_instance_automated_backups()['DBInstanceAutomatedBackups'] == []
    with sqlite3.connect(state) as db:
        assert db.execute("SELECT count(*) FROM rds_resources WHERE kind='backup-replication'").fetchone()[0] == 0
    source.delete_db_instance(DBInstanceIdentifier=doc['DBInstanceIdentifier'], SkipFinalSnapshot=True)
