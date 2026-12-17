"""RDS Query log discovery and incremental native log downloads."""
import json
import os
import sqlite3

import pytest

from test_rds import client, error
from test_rds_instances import postgres

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


def test_native_log_filters_paging_tail_utf8_and_restart(emulator, postgres):
    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    api.create_db_instance(DBInstanceIdentifier='application', DBInstanceClass='db.t3.micro', Engine='postgres',
        MasterUsername='developer', MasterUserPassword='local-password', DBName='app', AllocatedStorage=20,
        BackupRetentionPeriod=0)
    listed = api.describe_db_log_files(DBInstanceIdentifier='application')['DescribeDBLogFiles']
    assert len(listed) == 1
    name = listed[0]['LogFileName']
    assert name == 'error/postgresql.log'
    initial = api.download_db_log_file_portion(DBInstanceIdentifier='application', LogFileName=name, Marker='0')
    assert 'ready to accept connections' in initial['LogFileData']
    api.stop_db_instance(DBInstanceIdentifier='application')
    with sqlite3.connect(state) as db:
        document = json.loads(db.execute("SELECT document FROM rds_resources WHERE kind='db' AND name='application'").fetchone()[0])
    log = state.with_suffix('.rds') / document['Local']['Id'] / 'postgres.log'
    payload = 'first <line> & value\nsecond café\nthird 😀\nfourth\n'
    log.write_text(payload)
    listed = api.describe_db_log_files(DBInstanceIdentifier='APPLICATION', MaxRecords=1)['DescribeDBLogFiles']
    assert listed[0]['Size'] == len(payload.encode())
    assert listed[0]['LastWritten'] > 0
    for fields in [dict(FilenameContains='absent'), dict(FileLastWritten=listed[0]['LastWritten']+1000), dict(FileSize=listed[0]['Size'])]:
        assert api.describe_db_log_files(DBInstanceIdentifier='application', **fields)['DescribeDBLogFiles'] == []
    assert api.describe_db_log_files(DBInstanceIdentifier='application', FilenameContains='postgres', FileSize=0)['DescribeDBLogFiles'] == listed
    arguments = dict(DBInstanceIdentifier='application', LogFileName=name)
    assert api.download_db_log_file_portion(**arguments)['LogFileData'] == payload
    assert api.download_db_log_file_portion(**arguments, NumberOfLines=2)['LogFileData'] == 'third 😀\nfourth\n'
    first = api.download_db_log_file_portion(**arguments, Marker='0', NumberOfLines=2)
    assert first['LogFileData'] == 'first <line> & value\nsecond café\n'
    assert first['AdditionalDataPending']
    second = api.download_db_log_file_portion(**arguments, Marker=first['Marker'], NumberOfLines=2)
    assert second['LogFileData'] == 'third 😀\nfourth\n'
    assert not second['AdditionalDataPending']
    assert api.download_db_log_file_portion(**arguments, Marker=second['Marker'])['LogFileData'] == ''
    with log.open('a') as output:
        output.write('appended\n')
    assert api.download_db_log_file_portion(**arguments, Marker=second['Marker'])['LogFileData'] == 'appended\n'
    for other in [client(endpoint, region='eu-west-1'), client(endpoint, account='123456789012')]:
        error('DBInstanceNotFound', other.describe_db_log_files, DBInstanceIdentifier='application')
    error('DBLogFileNotFoundFault', api.download_db_log_file_portion, **dict(arguments, LogFileName='unknown'))
    for fields in [dict(Marker='invalid'), dict(NumberOfLines=0), dict(NumberOfLines=-1)]:
        error('InvalidParameterValue', api.download_db_log_file_portion, **arguments, **fields)
    for fields in [dict(FileSize=-1), dict(FileLastWritten=-1), dict(MaxRecords=0)]:
        error('InvalidParameterValue', api.describe_db_log_files, DBInstanceIdentifier='application', **fields)
    # The one-megabyte boundary falls inside a multibyte character. A cursor must
    # neither duplicate nor drop that character on the next download.
    payload = 'x' * (1024 * 1024 - 1) + '😀\n' + 'y' * (1024 * 1024) + '\nlast\n'
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER hold_log_export BEFORE UPDATE OF offset ON rds_log_sources BEGIN SELECT RAISE(FAIL,'test download cursor'); END")
    log.write_text(payload)
    first = api.download_db_log_file_portion(**arguments, Marker='0')
    second = api.download_db_log_file_portion(**arguments, Marker=first['Marker'])
    assert first['AdditionalDataPending'] and second['AdditionalDataPending']
    third = api.download_db_log_file_portion(**arguments, Marker=second['Marker'])
    assert not third['AdditionalDataPending']
    assert len(first['LogFileData'].encode()) <= 1024 * 1024
    assert first['LogFileData'] + second['LogFileData'] + third['LogFileData'] == payload
    process.terminate()
    process.wait(timeout=30)
    emulator()
    assert api.download_db_log_file_portion(**arguments, Marker=first['Marker'])['LogFileData'] == second['LogFileData']
    with sqlite3.connect(state) as db:
        db.execute('DROP TRIGGER hold_log_export')
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    error('DBInstanceNotFound', api.describe_db_log_files, DBInstanceIdentifier='application')


def test_aurora_log_download_tracks_member_and_promoted_writer(emulator, postgres):
    from test_rds_instances import sql
    from test_rds_members import create as member
    _, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    api.create_db_cluster(DBClusterIdentifier='application', Engine='aurora-postgresql',
        MasterUsername='developer', MasterUserPassword="local'pass\\word1", DatabaseName='app', BackupRetentionPeriod=0)
    writer = member(api)
    reader = member(api, 'reader')
    for instance in [writer, reader]:
        identity = instance['DBInstanceIdentifier']
        sql(postgres, instance, state, f"DO $$ BEGIN RAISE WARNING 'log-member-{identity}'; END $$")
        name = api.describe_db_log_files(DBInstanceIdentifier=identity)['DescribeDBLogFiles'][0]['LogFileName']
        data = api.download_db_log_file_portion(DBInstanceIdentifier=identity, LogFileName=name, Marker='0')['LogFileData']
        assert f'log-member-{identity}' in data
        other = reader if instance is writer else writer
        assert f"log-member-{other['DBInstanceIdentifier']}" not in data
    api.failover_db_cluster(DBClusterIdentifier='application', TargetDBInstanceIdentifier='reader')
    sql(postgres, reader, state, "DO $$ BEGIN RAISE WARNING 'promoted-log-member'; END $$")
    data = api.download_db_log_file_portion(DBInstanceIdentifier='reader', LogFileName=name)['LogFileData']
    assert 'promoted-log-member' in data
    api.delete_db_instance(DBInstanceIdentifier=writer['DBInstanceIdentifier'])
    api.delete_db_instance(DBInstanceIdentifier='reader')
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


def test_mysql_native_error_log_download(emulator):
    import shutil
    if not shutil.which('mysqld') or not shutil.which('mysql'):
        pytest.skip('Install MySQL server and client tools')
    _, endpoint, state = emulator()
    api = client(endpoint)
    api.create_db_instance(DBInstanceIdentifier='mysql-logs', DBInstanceClass='db.t3.micro', Engine='mysql',
        MasterUsername='developer', MasterUserPassword='local-password', DBName='app', AllocatedStorage=20,
        BackupRetentionPeriod=0)
    listed = api.describe_db_log_files(DBInstanceIdentifier='mysql-logs')['DescribeDBLogFiles']
    assert len(listed) == 1 and listed[0]['LogFileName'] == 'error/mysql-error.log'
    response = api.download_db_log_file_portion(DBInstanceIdentifier='mysql-logs', LogFileName=listed[0]['LogFileName'], Marker='0')
    assert 'ready for connections' in response['LogFileData']
    assert not response['AdditionalDataPending']
    api.delete_db_instance(DBInstanceIdentifier='mysql-logs', SkipFinalSnapshot=True)
