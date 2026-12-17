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


def schedule_history_checkpoint(state, instance):
    # Advance the existing five-minute maintenance schedule without waiting five minutes.
    due = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=6)).isoformat()
    with sqlite3.connect(state) as db:
        db.execute("UPDATE rds_resources SET document=json_set(document,'$.Local.HistoryLatestTime',?) WHERE kind='db' AND name=?", (due, instance['DBInstanceIdentifier']))


def replicated(api, resource, after=None, status=None):
    def ready():
        rows = api.describe_db_instance_automated_backups(DbiResourceId=resource)['DBInstanceAutomatedBackups']
        if not rows:
            return None
        backup = rows[0]
        return backup if (after is None or backup['RestoreWindow']['LatestTime'] > after) and (status is None or backup['Status'] == status) else None
    return until(ready)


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
    schedule_history_checkpoint(state, doc)
    backup = replicated(destination, doc['DbiResourceId'], after=backup['RestoreWindow']['LatestTime'])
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
    backup = replicated(destination, doc['DbiResourceId'], status='retained')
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


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')
def test_describe_reads_durable_generation_and_stop_survives_failed_refresh(emulator, postgres):
    _, endpoint, state = emulator('--postgres-bin', str(postgres))
    source, destination = client(endpoint), client(endpoint, 'us-west-2')
    doc = create_pg(source, BackupRetentionPeriod=1)
    pg_sql(postgres, doc, state, 'create table last_good (id integer); insert into last_good values (1);')
    backup = destination.start_db_instance_automated_backups_replication(SourceDBInstanceArn=doc['DBInstanceArn'], BackupRetentionPeriod=1)['DBInstanceAutomatedBackup']
    with sqlite3.connect(state) as db:
        generation = db.execute("SELECT json_extract(document,'$.Local.Id') FROM rds_resources WHERE region='us-west-2' AND kind='auto-backup'").fetchone()[0]
        db.execute("CREATE TRIGGER reject_replication_copy BEFORE INSERT ON rds_resources WHEN NEW.region='us-west-2' AND NEW.kind='db-restore' BEGIN SELECT RAISE(ABORT,'replication copy failed'); END")
    # Describe must neither advance the source checkpoint nor allocate another generation.
    for _ in range(3):
        current = destination.describe_db_instance_automated_backups()['DBInstanceAutomatedBackups'][0]
        assert current['RestoreWindow'] == backup['RestoreWindow']
    pg_sql(postgres, doc, state, 'insert into last_good values (2);')
    schedule_history_checkpoint(state, doc)
    def checkpointed():
        with sqlite3.connect(state) as db:
            latest = db.execute("SELECT json_extract(document,'$.Local.HistoryLatestTime') FROM rds_resources WHERE region='us-east-1' AND kind='db' AND name=?", (doc['DBInstanceIdentifier'],)).fetchone()[0]
        return dt.datetime.fromisoformat(latest) > backup['RestoreWindow']['LatestTime']
    until(checkpointed)
    assert destination.describe_db_instance_automated_backups()['DBInstanceAutomatedBackups'][0]['RestoreWindow'] == backup['RestoreWindow']
    stopped = destination.stop_db_instance_automated_backups_replication(SourceDBInstanceArn=doc['DBInstanceArn'])['DBInstanceAutomatedBackup']
    assert stopped['Status'] == 'retained' and stopped['RestoreWindow'] == backup['RestoreWindow']
    with sqlite3.connect(state) as db:
        assert db.execute("SELECT json_extract(document,'$.Local.Id') FROM rds_resources WHERE region='us-west-2' AND kind='auto-backup'").fetchone()[0] == generation
        assert db.execute("SELECT json_extract(document,'$.Enabled') FROM rds_resources WHERE region='us-west-2' AND kind='backup-replication'").fetchone()[0] == 0
        db.execute('DROP TRIGGER reject_replication_copy')
    restored = restore(destination, stopped, 'last-good-copy')
    assert pg_sql(postgres, restored, state, 'select count(*) from last_good') == '1'
    destination.delete_db_instance(DBInstanceIdentifier='last-good-copy', SkipFinalSnapshot=True)
    source.delete_db_instance(DBInstanceIdentifier=doc['DBInstanceIdentifier'], SkipFinalSnapshot=True)


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_MYSQL') != '1', reason='Requires native MySQL')
def test_blue_green_and_backup_replication_reject_conflicting_creation_orders(emulator, mysql):
    _, endpoint, state = emulator('--mysql-server', mysql[0], '--mysql-client', mysql[1])
    source, destination = client(endpoint), client(endpoint, 'us-west-2')
    doc = create_mysql(source, BackupRetentionPeriod=1)
    mysql_sql(mysql, state, doc['Endpoint'], 'create table preserved (id integer); insert into preserved values (42);')
    destination.start_db_instance_automated_backups_replication(SourceDBInstanceArn=doc['DBInstanceArn'], BackupRetentionPeriod=1)
    error('NotImplemented', source.create_blue_green_deployment, BlueGreenDeploymentName='blocked', Source=doc['DBInstanceArn'])
    assert source.describe_blue_green_deployments()['BlueGreenDeployments'] == []
    destination.stop_db_instance_automated_backups_replication(SourceDBInstanceArn=doc['DBInstanceArn'])
    bg = source.create_blue_green_deployment(BlueGreenDeploymentName='release', Source=doc['DBInstanceArn'])['BlueGreenDeployment']
    for arn in [bg['Source'], bg['Target']]:
        error('InvalidBlueGreenDeploymentStateFault', destination.start_db_instance_automated_backups_replication, SourceDBInstanceArn=arn, BackupRetentionPeriod=1)
    # A catalog persisted by an older server can contain both features; switchover rechecks.
    with sqlite3.connect(state) as db:
        db.execute("UPDATE rds_resources SET document=json_set(document,'$.Enabled',json('true')) WHERE kind='backup-replication'")
    error('NotImplemented', source.switchover_blue_green_deployment, BlueGreenDeploymentIdentifier=bg['BlueGreenDeploymentIdentifier'])
    assert source.describe_blue_green_deployments(BlueGreenDeploymentIdentifier=bg['BlueGreenDeploymentIdentifier'])['BlueGreenDeployments'][0]['Status'] == 'AVAILABLE'
    destination.stop_db_instance_automated_backups_replication(SourceDBInstanceArn=doc['DBInstanceArn'])
    assert mysql_sql(mysql, state, doc['Endpoint'], 'select id from preserved') == '42'
    source.delete_blue_green_deployment(BlueGreenDeploymentIdentifier=bg['BlueGreenDeploymentIdentifier'], DeleteTarget=True)
    source.delete_db_instance(DBInstanceIdentifier=doc['DBInstanceIdentifier'], SkipFinalSnapshot=True)
