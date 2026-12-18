"""Import ordinary XtraBackup files through the native RDS S3 restore APIs."""
import os
from pathlib import Path
import shutil
import subprocess
import uuid

import pytest

from test_discovered_logs import until
from test_rds import client as aws_client, error
from test_rds_mysql import client, create, mysql, pytestmark, sql


@pytest.fixture
def source_backup(emulator, mysql, tmp_path):
    tool = shutil.which('xtrabackup')
    if not tool:
        pytest.skip('Install Percona XtraBackup matching the local MySQL 8 server')
    _, endpoint, state = emulator('--mysql-server', mysql[0], '--mysql-client', mysql[1])
    api = client(endpoint)
    source = create(api, DBInstanceIdentifier='source')
    version = source['EngineVersion']
    assert sql(mysql, state, source['Endpoint'], 'SELECT VERSION()').split('-')[0] == version
    sql(mysql, state, source['Endpoint'],
        "CREATE TABLE saved(id INT PRIMARY KEY, body VARCHAR(100)); "
        "INSERT INTO saved VALUES(1,'from plain xtrabackup'),(2,'second row')")
    configs = list(state.with_suffix('.rds').glob('*/mysql-client.cnf'))
    assert len(configs) == 1
    directory = configs[0].parent.resolve()
    backup = (tmp_path / 'full-backup').resolve()
    scratch = (tmp_path / 'xtrabackup-tmp').resolve()
    scratch.mkdir()
    # A short socket alias avoids sockaddr_un's limit under pytest's long paths.
    alias = Path('.work', 'xb-' + uuid.uuid4().hex[:12]).resolve()
    sockets = [path for path in (directory / 'mysql.sock', directory / 'mysql-data/mysql.sock')
               if path.is_socket()]
    assert len(sockets) == 1
    alias.symlink_to(sockets[0].parent, target_is_directory=True)
    environment = {key: value for key, value in os.environ.items() if not key.startswith('MYSQL')}
    environment['MYSQL_TEST_LOGIN_FILE'] = '/dev/null'
    try:
        result = subprocess.run([
            tool, '--defaults-file=' + str(configs[0].resolve()),
            '--backup', '--datadir=' + str(directory / 'mysql-data'),
            '--target-dir=' + str(backup), '--tmpdir=' + str(scratch),
            '--socket=' + str(alias / 'mysql.sock'),
        ], cwd=directory / 'mysql-data', env=environment, text=True,
            capture_output=True, timeout=180)
        assert result.returncode == 0, result.stderr
    finally:
        alias.unlink()
    assert (backup / 'xtrabackup_checkpoints').is_file()
    assert not list(backup.glob('.aws-emulated-*'))
    s3 = aws_client(endpoint, 's3')
    s3.create_bucket(Bucket='mysql-import')
    for path in backup.rglob('*'):
        if path.is_file():
            s3.put_object(Bucket='mysql-import', Key='full/' + path.relative_to(backup).as_posix(),
                          Body=path.read_bytes())
    # The restored database must represent the backup, not the live source.
    sql(mysql, state, source['Endpoint'], "INSERT INTO saved VALUES(3,'after backup')")
    return api, state, version


def restore(api, kind, prefix='full/', version='8.0'):
    arguments = dict(
        MasterUsername='imported', MasterUserPassword='Imported-local-password1',
        SourceEngine='mysql', SourceEngineVersion=version,
        S3BucketName='mysql-import', S3Prefix=prefix,
        S3IngestionRoleArn='arn:aws:iam::000000000000:role/local-s3-import',
        BackupRetentionPeriod=0,
    )
    if kind == 'instance':
        return api.restore_db_instance_from_s3(
            DBInstanceIdentifier='imported', DBInstanceClass='db.t3.micro',
            Engine='mysql', EngineVersion=version, **arguments)['DBInstance']
    return api.restore_db_cluster_from_s3(
        DBClusterIdentifier='imported', Engine='aurora-mysql',
        EngineVersion='8.0.mysql_aurora.3.08.2' if version.startswith('8.0') else version, **arguments)['DBCluster']


def imported_sql(mysql, state, address, statement, password='Imported-local-password1', success=True):
    result = subprocess.run([
        mysql[1], '--no-defaults', '--batch', '--raw', '--skip-column-names',
        '--protocol=TCP', '--host=' + address['Address'], '--port=' + str(address['Port']),
        '--user=imported', '--connect-timeout=3', '--ssl-mode=VERIFY_IDENTITY',
        '--ssl-ca=' + str(state.with_suffix('.rds') / 'ca.crt'), 'app',
    ], input=statement, text=True, capture_output=True, timeout=15,
        env={**os.environ, 'MYSQL_PWD': password, 'MYSQL_TEST_LOGIN_FILE': '/dev/null'})
    assert (result.returncode == 0) == success, result.stderr
    return result.stdout.strip() if success else result.stderr


@pytest.mark.parametrize('kind', ['instance', 'cluster'])
def test_plain_xtrabackup_s3_restore_credentials_data_and_restart(emulator, mysql, source_backup, kind):
    api, state, version = source_backup
    restored = restore(api, kind, prefix='full' if kind == 'cluster' else 'full/', version=version)
    duplicate = 'DBInstanceAlreadyExists' if kind == 'instance' else 'DBClusterAlreadyExistsFault'
    error(duplicate, restore, api=api, kind=kind, version=version)
    assert not list(state.with_suffix('.rds').glob('s3-import-*'))
    if kind == 'instance':
        until(lambda: api.describe_db_instances(DBInstanceIdentifier='imported')['DBInstances'][0]
              ['DBInstanceStatus'] == 'available', timeout=180)
        address = restored['Endpoint']
    else:
        until(lambda: api.describe_db_clusters(DBClusterIdentifier='imported')['DBClusters'][0]
              ['Status'] == 'available', timeout=180)
        assert not restored.get('DBClusterMembers')
        api.create_db_instance(DBInstanceIdentifier='imported-writer', DBClusterIdentifier='imported',
                               Engine='aurora-mysql', DBInstanceClass='db.r6g.large')
        address = dict(Address=restored['Endpoint'], Port=restored['Port'])
    assert restored['MasterUsername'] == 'imported'
    assert imported_sql(mysql, state, address, 'SELECT current_user()') == 'imported@%'
    assert imported_sql(mysql, state, address, 'SELECT id,body FROM saved ORDER BY id') == (
        '1\tfrom plain xtrabackup\n2\tsecond row')
    assert 'Access denied' in imported_sql(mysql, state, address, 'SELECT 1',
                                          password='wrong-local-password', success=False)
    imported_sql(mysql, state, address, "INSERT INTO saved VALUES(4,'written after restore')")
    emulator.stop()
    emulator()
    assert imported_sql(mysql, state, address, 'SELECT GROUP_CONCAT(id ORDER BY id) FROM saved') == '1,2,4'
    if kind == 'cluster':
        api.delete_db_instance(DBInstanceIdentifier='imported-writer', SkipFinalSnapshot=True)
        api.delete_db_cluster(DBClusterIdentifier='imported', SkipFinalSnapshot=True)
    else:
        api.delete_db_instance(DBInstanceIdentifier='imported', SkipFinalSnapshot=True)
    api.delete_db_instance(DBInstanceIdentifier='source', SkipFinalSnapshot=True)


@pytest.mark.parametrize('kind', ['instance', 'cluster'])
@pytest.mark.parametrize('backup', ['missing', 'invalid', 'archive', 'external'])
def test_s3_restore_rejects_missing_or_invalid_backup(emulator, mysql, kind, backup):
    _, endpoint, state = emulator('--mysql-server', mysql[0], '--mysql-client', mysql[1])
    api = client(endpoint)
    s3 = aws_client(endpoint, 's3')
    s3.create_bucket(Bucket='mysql-import')
    if backup == 'invalid':
        s3.put_object(Bucket='mysql-import', Key='invalid/xtrabackup_checkpoints', Body=b'not a backup')
        s3.put_object(Bucket='mysql-import', Key='invalid/ibdata1', Body=b'not an InnoDB tablespace')
    elif backup == 'archive':
        s3.put_object(Bucket='mysql-import', Key='archive/full.xbstream', Body=b'archive')
    elif backup == 'external':
        s3.put_object(Bucket='mysql-import', Key='external/xtrabackup_tablespaces',
                      Body=b'{"version":3,"external_tablespaces":[{}]}')
    error('InvalidParameterValue', restore, api=api, kind=kind, prefix=backup + '/')
    assert not list(state.with_suffix('.rds').glob('s3-import-*'))
    assert not api.describe_db_instances()['DBInstances']
    assert not api.describe_db_clusters()['DBClusters']


@pytest.mark.parametrize('kind', ['instance', 'cluster'])
def test_s3_restore_bucket_scope_and_version(emulator, mysql, kind):
    _, endpoint, state = emulator('--mysql-server', mysql[0], '--mysql-client', mysql[1])
    api = client(endpoint)
    error('InvalidS3BucketFault', restore, api=api, kind=kind)
    aws_client(endpoint, 's3', region='us-west-2').create_bucket(
        Bucket='mysql-import', CreateBucketConfiguration={'LocationConstraint': 'us-west-2'})
    error('InvalidS3BucketFault', restore, api=api, kind=kind)
    error('InvalidParameterValue', restore, api=api, kind=kind, version='8.0.999')
    assert not list(state.with_suffix('.rds').glob('s3-import-*'))
