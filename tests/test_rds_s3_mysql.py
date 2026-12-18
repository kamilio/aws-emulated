"""Import ordinary XtraBackup files through the native RDS S3 restore APIs."""
import os
import re
from pathlib import Path
import shutil
import subprocess
import uuid

import pytest

from test_discovered_logs import until
from test_rds import client as aws_client, error
from test_rds_mysql import client, create, mysql, pytestmark, sql


@pytest.fixture
def source_backup(emulator, mysql, tmp_path, request):
    prefix = getattr(request, "param", "full")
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
    streaming = prefix in ('stream', 'lz4')
    stream = (tmp_path / 'backup.xbstream').resolve()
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

    def take_backup(target, base=None):
        arguments = [
            tool, '--defaults-file=' + str(configs[0].resolve()),
            '--backup', '--datadir=' + str(directory / 'mysql-data'),
            '--target-dir=' + str(target), '--tmpdir=' + str(scratch),
            '--socket=' + str(alias / 'mysql.sock'),
        ]
        if base is not None:
            arguments.append('--incremental-basedir=' + str(base))
        if streaming:
            arguments.append('--stream=xbstream')
            if prefix == 'lz4':
                arguments.append('--compress=lz4')
        with open(stream if streaming else os.devnull, 'wb') as output:
            result = subprocess.run(arguments, cwd=directory / 'mysql-data', env=environment,
                                    text=True, stdout=output, stderr=subprocess.PIPE, timeout=180)
        assert result.returncode == 0, result.stderr
        if not streaming:
            assert (target / 'xtrabackup_checkpoints').is_file()
        assert not list(target.glob('.aws-emulated-*'))

    layers = [('full/', backup)]
    try:
        take_backup(backup)
        if prefix in ('chain', 'nested'):
            first = (tmp_path / 'first-incremental').resolve()
            second = (tmp_path / 'second-incremental').resolve()
            sql(mysql, state, source['Endpoint'],
                "UPDATE saved SET body='first incremental update' WHERE id=1; "
                "DELETE FROM saved WHERE id=2; "
                "INSERT INTO saved VALUES(3,'first incremental insert'),(4,'temporary row')")
            take_backup(first, backup)
            sql(mysql, state, source['Endpoint'],
                "UPDATE saved SET body='second incremental update' WHERE id=3; "
                "DELETE FROM saved WHERE id=4; "
                "INSERT INTO saved VALUES(5,'second incremental insert')")
            take_backup(second, first)
            # Lexical order is the reverse of checkpoint order.
            layers = [('chain/z-full/', backup), ('chain/m-first/', first),
                      ('chain/a-second/', second)]
            if prefix == 'nested':
                layers = [('nested/', backup), ('nested/changes/z/', first),
                          ('nested/changes/a/', second)]
    finally:
        alias.unlink()
    s3 = aws_client(endpoint, 's3')
    s3.create_bucket(Bucket='mysql-import')
    if streaming:
        # Thirteen pieces distinguish numeric suffix order from lexical order.
        size = (stream.stat().st_size + 12) // 13
        with stream.open('rb') as backup_stream:
            for number in range(13):
                part = backup_stream.read(size)
                assert part
                s3.put_object(Bucket='mysql-import', Key=f'{prefix}/backup.xbstream.{number}',
                              Body=part)
            assert not backup_stream.read(1)
        layers = []
    for folder, target in layers:
        for path in target.rglob('*'):
            if path.is_file():
                s3.put_object(Bucket='mysql-import', Key=folder + path.relative_to(target).as_posix(),
                              Body=path.read_bytes())
    # The restored database must represent the backup, not the live source.
    sql(mysql, state, source['Endpoint'],
        "UPDATE saved SET body='after backup' WHERE id=1; "
        "DELETE FROM saved WHERE id=5; INSERT INTO saved VALUES(6,'after backup')")
    return api, state, version, prefix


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
@pytest.mark.parametrize('source_backup', ['full', 'chain', 'stream', 'lz4'], indirect=True)
def test_plain_xtrabackup_s3_restore_credentials_data_and_restart(
        emulator, mysql, source_backup, kind):
    api, state, version, prefix = source_backup
    if prefix in ('chain', 'stream'):
        s3 = aws_client(api.meta.endpoint_url, 's3')
        key = ('chain/m-first/xtrabackup_checkpoints' if prefix == 'chain' else
               'stream/backup.xbstream.7')
        missing = s3.get_object(Bucket='mysql-import', Key=key)['Body'].read()
        s3.delete_object(Bucket='mysql-import', Key=key)
        directories = set(state.with_suffix('.rds').iterdir())
        error('InvalidParameterValue', restore, api=api, kind=kind, prefix=prefix + '/', version=version)
        assert not list(state.with_suffix('.rds').glob('s3-import-*'))
        assert set(state.with_suffix('.rds').iterdir()) == directories
        assert [instance['DBInstanceIdentifier'] for instance in
                api.describe_db_instances()['DBInstances']] == ['source']
        assert not api.describe_db_clusters()['DBClusters']
        s3.put_object(Bucket='mysql-import', Key=key, Body=missing)
    restored = restore(api, kind, prefix=prefix if kind == 'cluster' else prefix + '/', version=version)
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
    expected = ('1\tfrom plain xtrabackup\n2\tsecond row' if prefix != 'chain' else
                '1\tfirst incremental update\n3\tsecond incremental update\n5\tsecond incremental insert')
    assert imported_sql(mysql, state, address, 'SELECT id,body FROM saved ORDER BY id') == expected
    assert 'Access denied' in imported_sql(mysql, state, address, 'SELECT 1',
                                          password='wrong-local-password', success=False)
    imported_sql(mysql, state, address, "INSERT INTO saved VALUES(7,'written after restore')")
    emulator.stop()
    emulator()
    assert imported_sql(mysql, state, address, 'SELECT id,body FROM saved ORDER BY id') == (
        expected + '\n7\twritten after restore')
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


@pytest.mark.parametrize('source_backup', ['chain'], indirect=True)
def test_inconsistent_incremental_metadata_is_rejected_before_admission(source_backup):
    api, state, version, prefix = source_backup
    s3 = aws_client(api.meta.endpoint_url, 's3')
    bucket = 'mysql-import'

    def reject(key, edit, reason):
        original = s3.get_object(Bucket=bucket, Key=key)['Body'].read()
        if edit is None:
            s3.delete_object(Bucket=bucket, Key=key)
        else:
            changed = edit(original)
            assert changed != original
            s3.put_object(Bucket=bucket, Key=key, Body=changed)
        response = error('InvalidParameterValue', restore, api=api, kind='instance',
                         prefix=prefix + '/', version=version)
        assert reason in response['Error']['Message']
        assert not list(state.with_suffix('.rds').glob('s3-import-*'))
        s3.put_object(Bucket=bucket, Key=key, Body=original)

    reject('chain/z-full/xtrabackup_checkpoints',
           lambda b: b.replace(b'full-backuped', b'full-prepared'), 'prepared full backup')
    reject('chain/m-first/xtrabackup_info',
           lambda b: b.replace(b'tool_version = ', b'tool_version = 9.'), 'same XtraBackup release')
    reject('chain/a-second/xtrabackup_checkpoints',
           lambda b: re.sub(rb'to_lsn = [0-9]+', b'to_lsn = 0', b),
           'Invalid backup LSN range')
    reject('chain/a-second/xtrabackup_checkpoints',
           lambda b: re.sub(rb'from_lsn = [0-9]+', b'from_lsn = 1', b), 'contiguous')
    reject('chain/m-first/app/saved.ibd.delta', None, 'Missing XtraBackup delta')
    assert [row['DBInstanceIdentifier'] for row in api.describe_db_instances()['DBInstances']] == ['source']
