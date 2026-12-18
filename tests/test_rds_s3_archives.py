"""Restore tar archives of ordinary XtraBackup files through native RDS APIs."""
import shutil
import subprocess
import tarfile

import pytest

from test_discovered_logs import until
from test_rds import client as aws_client, error
from test_rds_mysql import mysql, pytestmark
from test_rds_s3_mysql import imported_sql, restore, source_backup


@pytest.mark.parametrize('archive_format', ['tar', 'tar.gz'])
def test_s3_tar_restore_saved_rows(mysql, source_backup, tmp_path, archive_format):
    api, state, version, prefix = source_backup
    assert prefix == 'full'
    backup = tmp_path / 'full-backup'
    archive = tmp_path / ('full.' + archive_format)
    with tarfile.open(archive, 'w:gz' if archive_format == 'tar.gz' else 'w') as output:
        for path in sorted(backup.rglob('*')):
            if path.is_file():
                output.add(path, arcname=path.relative_to(backup).as_posix())

    s3 = aws_client(api.meta.endpoint_url, 's3')
    data = archive.read_bytes()
    if archive_format == 'tar.gz':
        midpoint = len(data) // 2
        first_key = 'archives/full.tar.gz.000'
        last_key = 'archives/full.tar.gz.001'
        s3.put_object(Bucket='mysql-import', Key=first_key, Body=data[:midpoint])
        # Missing gzip footer must fail without admitting an instance or leaving staging files.
        s3.put_object(Bucket='mysql-import', Key=last_key, Body=data[midpoint:-8])
        directories = set(state.with_suffix('.rds').iterdir())
        error('InvalidParameterValue', restore, api=api, kind='instance',
              prefix='archives/', version=version)
        assert set(state.with_suffix('.rds').iterdir()) == directories
        assert [row['DBInstanceIdentifier'] for row in
                api.describe_db_instances()['DBInstances']] == ['source']
        s3.put_object(Bucket='mysql-import', Key=last_key, Body=data[midpoint:])
    else:
        s3.put_object(Bucket='mysql-import', Key='archives/full.tar', Body=data)

    restored = restore(api, 'instance', prefix='archives/full.tar', version=version)
    until(lambda: api.describe_db_instances(DBInstanceIdentifier='imported')['DBInstances'][0]
          ['DBInstanceStatus'] == 'available', timeout=180)
    assert not list(state.with_suffix('.rds').glob('s3-import-*'))
    assert imported_sql(mysql, state, restored['Endpoint'],
                        'SELECT id,body FROM saved ORDER BY id') == (
        '1\tfrom plain xtrabackup\n2\tsecond row')
    api.delete_db_instance(DBInstanceIdentifier='imported', SkipFinalSnapshot=True)
    api.delete_db_instance(DBInstanceIdentifier='source', SkipFinalSnapshot=True)


def test_zstd_xbstream_checksum_and_restore(mysql, source_backup, tmp_path):
    api, state, version, _ = source_backup
    if not shutil.which('xbstream') or not shutil.which('zstd'):
        pytest.skip('Install xbstream and zstd for compressed archive tests')
    # Older XtraBackup 8 releases cannot emit Zstandard directly. Package the
    # same native backup files with the standalone Percona stream writer.
    backup = tmp_path / 'full-backup'
    files = [p.relative_to(backup).as_posix() for p in backup.rglob('*') if p.is_file()]
    targets = [name for name in files if name != 'xtrabackup_checkpoints']
    subprocess.run(['zstd', '-q', '-T1', *targets], cwd=backup, check=True, timeout=90)
    archive = subprocess.check_output(
        ['xbstream', '-c', 'xtrabackup_checkpoints', *(name + '.zst' for name in targets)],
        cwd=backup, timeout=90)
    s3 = aws_client(api.meta.endpoint_url, 's3')
    key = 'archive/backup.xbstream'
    damaged = bytearray(archive)
    assert damaged[:8] == b'XBSTCK01' and damaged[9:10] == b'P'
    damaged[34 + int.from_bytes(damaged[10:14], 'little')] ^= 1
    s3.put_object(Bucket='mysql-import', Key=key, Body=bytes(damaged))
    response = error('InvalidParameterValue', restore, api=api, kind='instance',
                     prefix=key, version=version)
    assert 'checksum' in response['Error']['Message']
    assert not list(state.with_suffix('.rds').glob('s3-import-*'))
    s3.put_object(Bucket='mysql-import', Key=key, Body=archive)
    restored = restore(api, 'instance', prefix=key, version=version)
    assert imported_sql(mysql, state, restored['Endpoint'], 'SELECT COUNT(*) FROM saved') == '2'
