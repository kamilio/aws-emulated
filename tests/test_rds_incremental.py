"""Consecutive native snapshots share unchanged data without sharing file ownership."""
import os
import re
import shutil
import subprocess

import pytest

from test_rds import client
from test_rds_instances import postgres, create, sql
from test_rds_restore import restore
from test_rds_mysql import mysql, create as create_mysql, sql as mysql_sql
from test_rds_snapshots import start, archive


POSTGRES_ROWS = """
    CREATE TABLE saved(id integer PRIMARY KEY, value text) WITH (autovacuum_enabled=false);
    ALTER TABLE saved ALTER COLUMN value SET STORAGE PLAIN;
    INSERT INTO saved SELECT id, repeat('x', 7900) FROM generate_series(1, 1024) AS id;
    VACUUM FREEZE saved;
    """


MYSQL_ROWS = """
    CREATE TABLE saved(id INT PRIMARY KEY, value VARBINARY(7000)) ENGINE=InnoDB;
    INSERT INTO saved WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<900)
        SELECT i,REPEAT('x',7000) FROM n;
    """


def shared_extents(path):
    result = subprocess.run(['xfs_io', '-r', '-c', 'fiemap -v', str(path)], text=True, capture_output=True, timeout=10)
    if 'Operation not supported' in result.stderr or 'Inappropriate ioctl' in result.stderr:
        return []
    assert result.returncode == 0, result.stderr
    return [(int(start), int(end), int(block)) for start, end, block, flags in re.findall(
        r'\d+:\s+\[(\d+)\.\.(\d+)\]:\s+(\d+)\.\.\d+\s+\d+\s+(0x[0-9a-fA-F]+)', result.stdout)
        if int(flags, 16) & 0x2000]


def check_sharing(first, second, minimum, state):
    # Probe this filesystem: SQL and file independence still run without reflink/FIEMAP support.
    if shutil.which('xfs_io'):
        probe = state.parent / 'reflink-probe'
        try:
            cloned = subprocess.run(['cp', '--reflink=always', str(first), str(probe)], capture_output=True, timeout=10)
            supported = cloned.returncode == 0 and bool(shared_extents(probe))
        finally:
            probe.unlink(missing_ok=True)
        if supported:
            first_extents, second_extents = shared_extents(first), shared_extents(second)
            shared = sum(max(0, min(end, other_end) - max(start, other_start) + 1)
                for start, end, block in first_extents
                for other_start, other_end, other_block in second_extents
                if block - start == other_block - other_start)
            # FIEMAP reports 512-byte units.
            print(f'{shared * 512} shared bytes of {first.stat().st_size} in {first.name}')
            assert shared * 512 >= minimum, (first_extents, second_extents)


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')
def test_consecutive_snapshots_share_unchanged_pages_and_restore_after_original_deletion(emulator, postgres):
    _, endpoint, state = start(emulator, postgres)
    api = client(endpoint)
    source = create(api)
    sql(postgres, source, state, POSTGRES_ROWS)
    relation = sql(postgres, source, state, "SELECT pg_relation_filepath('saved')")
    api.create_db_snapshot(DBInstanceIdentifier='application', DBSnapshotIdentifier='original')
    original = archive(state, 'original')
    first = original / relation
    before = first.read_bytes()
    assert 8 * 1024 * 1024 <= len(before) <= 9 * 1024 * 1024

    sql(postgres, source, state, "UPDATE saved SET value=repeat('y', 7900) WHERE id=1")
    api.create_db_snapshot(DBInstanceIdentifier='application', DBSnapshotIdentifier='second')
    second = archive(state, 'second') / relation
    assert first.stat().st_ino != second.stat().st_ino
    assert first.read_bytes() == before
    assert second.read_bytes() != before

    check_sharing(first, second, 4 * 1024 * 1024, state)

    # Deliberately corrupt a previously unchanged range in the old generation.
    # The new snapshot must still pass the native restore checks below.
    with first.open('r+b') as old:
        old.seek(1024 * 1024)
        old.write(b'changed original')
    api.delete_db_snapshot(DBSnapshotIdentifier='original')
    assert not original.exists()
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    recovered = restore(api, snapshot='second')
    assert sql(postgres, recovered, state, """
        SELECT count(*), sum(octet_length(value)),
            count(*) FILTER (WHERE id=1 AND value=repeat('y', 7900)),
            count(*) FILTER (WHERE id<>1 AND value=repeat('x', 7900)) FROM saved
    """) == '1024|8089600|1|1023'
    api.delete_db_instance(DBInstanceIdentifier='restored', SkipFinalSnapshot=True)
    api.delete_db_snapshot(DBSnapshotIdentifier='second')


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_MYSQL') != '1', reason='Requires native MySQL')
def test_mysql_clone_shares_unchanged_ranges(emulator, mysql):
    _, endpoint, state = emulator('--mysql-server', mysql[0], '--mysql-client', mysql[1])
    api = client(endpoint)
    source = create_mysql(api)
    mysql_sql(mysql, state, source['Endpoint'], MYSQL_ROWS)
    api.create_db_snapshot(DBInstanceIdentifier='application', DBSnapshotIdentifier='original')
    first = archive(state, 'original') / 'app/saved.ibd'
    before = first.read_bytes()
    mysql_sql(mysql, state, source['Endpoint'], "UPDATE saved SET value=REPEAT('y',7000) WHERE id=1")
    api.create_db_snapshot(DBInstanceIdentifier='application', DBSnapshotIdentifier='second')
    second = archive(state, 'second') / 'app/saved.ibd'
    assert first.stat().st_ino != second.stat().st_ino
    assert first.read_bytes() == before
    check_sharing(first, second, 2 * 1024 * 1024, state)
    # Deliberately corrupt a previously unchanged range in the old generation.
    # The new snapshot must still pass the native restore checks below.
    with first.open('r+b') as old:
        old.seek(1024 * 1024)
        old.write(b'changed original')
    api.delete_db_snapshot(DBSnapshotIdentifier='original')
    recovered = restore(api, snapshot='second')
    assert mysql_sql(mysql, state, recovered['Endpoint'],
        "SELECT COUNT(*),SUM(value=REPEAT('y',7000)) FROM saved") == '900\t1'
    for name in ['application', 'restored']:
        api.delete_db_instance(DBInstanceIdentifier=name, SkipFinalSnapshot=True)
    api.delete_db_snapshot(DBSnapshotIdentifier='second')


@pytest.mark.parametrize('engine', ['postgres', 'mysql'])
def test_automated_backup_reuses_prior_history(emulator, request, engine):
    from test_discovered_logs import until
    from test_rds_cluster_snapshots import document
    from test_rds_scheduled_snapshots import maintenance, window

    if os.environ.get('AWS_MOCK_TEST_MYSQL' if engine == 'mysql' else 'AWS_MOCK_TEST_RDS') != '1':
        pytest.skip('Requires native database')
    if engine == 'mysql':
        tools = request.getfixturevalue('mysql')
        _, endpoint, state = emulator('--mysql-server', tools[0], '--mysql-client', tools[1])
        api = client(endpoint)
        source = create_mysql(api, PreferredMaintenanceWindow=maintenance())
        mysql_sql(tools, state, source['Endpoint'], MYSQL_ROWS)
        relation = 'app/saved.ibd'
    else:
        tools = request.getfixturevalue('postgres')
        _, endpoint, state = start(emulator, tools)
        api = client(endpoint)
        source = create(api, PreferredMaintenanceWindow=maintenance())
        sql(tools, source, state, POSTGRES_ROWS)
        relation = sql(tools, source, state, "SELECT pg_relation_filepath('saved')")
    api.modify_db_instance(DBInstanceIdentifier='application', BackupRetentionPeriod=2,
                           PreferredBackupWindow=window(2), ApplyImmediately=True)
    api.modify_db_instance(DBInstanceIdentifier='application', PreferredBackupWindow=window(-.5), ApplyImmediately=True)

    def available():
        return next((s for s in api.describe_db_snapshots(SnapshotType='automated')['DBSnapshots']
                     if s['Status'] == 'available'), None)

    snapshot = until(available, timeout=60)
    local = document(state, 'db', 'application')['Local']
    first = state.with_suffix('.rds') / local['Id'] / 'history' / local['History'][0]['Id'] / 'backup' / relation
    second = archive(state, snapshot['DBSnapshotIdentifier']) / relation
    assert not first.samefile(second)
    check_sharing(first, second, 2 * 1024 * 1024, state)
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    until(lambda: not first.exists() and not second.exists(), timeout=45)
