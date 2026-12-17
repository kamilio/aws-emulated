"""Automatic native PostgreSQL output through the CloudWatch Logs API."""
import json
import os
import sqlite3
import sys
import time

import pytest
from botocore.exceptions import ClientError

from test_rds import client
from test_rds_instances import postgres, create, sql
from test_logs import client as logs_client
from test_logs_cli import cli

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL 16')
GROUP = '/aws/rds/instance/application/postgresql'


def start(emulator, postgres, binary=None):
    return emulator('--postgres-bin', str(postgres), executable=binary or os.environ.get('AWS_MOCK_RDS_BINARY'))


def events(logs):
    try:
        return [event for page in logs.get_paginator('filter_log_events').paginate(logGroupName=GROUP) for event in page['events']]
    except ClientError as error:
        if error.response['Error']['Code'] == 'ResourceNotFoundException': return []
        raise


def until(check, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result: return result
        time.sleep(.1)
    raise AssertionError('PostgreSQL log delivery did not complete')


def marker(logs, text):
    return until(lambda: [event for event in events(logs) if text in event['message']])


def warning(postgres, instance, database, text):
    sql(postgres, instance, database, "DO $$ BEGIN RAISE WARNING '" + text + "'; END $$;")


def source(database):
    with sqlite3.connect(database) as db:
        document = json.loads(db.execute("SELECT document FROM rds_resources WHERE kind='db' AND name='application'").fetchone()[0])
    return document['Local']['Id']


def test_postgres_default_logs_cli_restart_and_failed_delivery_at_deletion(emulator, postgres):
    process, endpoint, database = start(emulator, postgres)
    api = client(endpoint); logs = logs_client(endpoint)
    instance = create(api)
    warning(postgres, instance, database, 'native-postgres-warning')
    original = marker(logs, 'native-postgres-warning')
    assert len(original) == 1
    identity = source(database)
    assert original[0]['logStreamName'] == identity
    assert 'native-postgres-warning' in cli(endpoint, 'logs', 'tail', GROUP, '--since', '1h')
    assert logs_client(endpoint, account='111122223333').describe_log_groups()['logGroups'] == []
    assert logs_client(endpoint, region='eu-west-1').describe_log_groups()['logGroups'] == []
    process.kill(); process.wait(timeout=10); start(emulator, postgres)
    warning(postgres, instance, database, 'after-postgres-restart')
    assert len(marker(logs, 'after-postgres-restart')) == 1
    assert marker(logs, 'native-postgres-warning') == original
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_delivery BEFORE UPDATE OF offset ON rds_log_sources BEGIN SELECT RAISE(FAIL,'injected rds checkpoint failure'); END")
    warning(postgres, instance, database, 'pending-at-rds-deletion')
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    assert api.describe_db_instances()['DBInstances'] == []
    assert not (database.with_suffix('.rds') / identity).exists()
    archived = database.with_suffix('.rds-logs') / (identity + '.log')
    assert archived.exists()
    time.sleep(1.2)
    assert not [event for event in events(logs) if 'pending-at-rds-deletion' in event['message']]
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_delivery')
    assert len(marker(logs, 'pending-at-rds-deletion')) == 1
    until(lambda: not archived.exists())
    assert marker(logs, 'native-postgres-warning') == original
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM rds_log_sources').fetchone()[0] == 0
    assert not any("local'pass" in event['message'] for event in events(logs))
    # Reusing a DB name shares its group, but uses a fresh stream and checkpoint.
    replacement = create(api)
    warning(postgres, replacement, database, 'replacement-database-warning')
    assert marker(logs, 'replacement-database-warning')[0]['logStreamName'] != identity
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)


def test_stopped_postgres_unicode_long_lines_rotation_and_deleted_group(emulator, postgres):
    _, endpoint, database = start(emulator, postgres)
    api = client(endpoint); logs = logs_client(endpoint)
    create(api)
    api.stop_db_instance(DBInstanceIdentifier='application')
    identity = source(database)
    path = database.with_suffix('.rds') / identity / 'postgres.log'
    # Stopped output has no concurrent server writer and releases unfinished lines.
    with path.open('ab') as output: output.write(b'final-without-newline')
    marker(logs, 'final-without-newline')
    payload = ('界' * 100000 + '\n').encode()
    with path.open('ab') as output: output.write(b'\n' + payload)
    until(lambda: sum(event['message'].count('界') for event in events(logs)) == 100000)
    assert not any('\ufffd' in event['message'] for event in events(logs))
    logs.delete_log_group(logGroupName=GROUP)
    with path.open('ab') as output: output.write(b'after-group-deletion\n')
    assert len(marker(logs, 'after-group-deletion')) == 1
    assert not any('final-without-newline' in event['message'] for event in events(logs))
    path.with_suffix('.replacement').write_bytes(b'replaced-file\n')
    path.with_suffix('.replacement').replace(path)
    assert len(marker(logs, 'replaced-file')) == 1
    path.write_bytes(b'short\n')
    until(lambda: any(event['message'] == 'short' for event in events(logs)))
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)


@pytest.mark.parametrize('initially_enabled', [False, True])
def test_postgres_deletion_while_logs_module_absent_preserves_pending_output(emulator, postgres, initially_enabled):
    binary = os.environ.get('AWS_MOCK_RDS_NO_LOGS_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_RDS_NO_LOGS_BINARY to check module recovery')
    process, endpoint, database = start(emulator, postgres, None if initially_enabled else binary)
    api = client(endpoint); logs = logs_client(endpoint)
    instance = create(api)
    if initially_enabled:
        warning(postgres, instance, database, 'already-delivered')
        original = marker(logs, 'already-delivered')
        process.kill(); process.wait(timeout=10)
        process, _, _ = start(emulator, postgres, binary)
    warning(postgres, instance, database, 'written-without-logs')
    identity = source(database)
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    archive = database.with_suffix('.rds-logs') / (identity + '.log')
    assert archive.exists()
    process.kill(); process.wait(timeout=10); start(emulator, postgres)
    assert len(marker(logs, 'written-without-logs')) == 1
    if initially_enabled: assert marker(logs, 'already-delivered') == original
    until(lambda: not archive.exists())


@pytest.mark.skipif(sys.platform != 'linux', reason='Linux sparse-file reclamation')
def test_committed_postgres_output_reclaims_disk_without_losing_pending_logs(emulator, postgres):
    process, endpoint, database = start(emulator, postgres)
    api = client(endpoint); logs = logs_client(endpoint)
    instance = create(api)
    warning(postgres, instance, database, 'before-reclamation')
    marker(logs, 'before-reclamation')
    api.stop_db_instance(DBInstanceIdentifier='application')
    path = database.with_suffix('.rds') / source(database) / 'postgres.log'
    payload = b'\n' + b'~' * (2 * 1024 * 1024 + 123) + b'\nretained-native-tail\n'
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_storage_checkpoint BEFORE UPDATE OF offset ON rds_log_sources BEGIN SELECT RAISE(FAIL,'injected reclaim checkpoint failure'); END")
    with path.open('ab') as output: output.write(payload)
    time.sleep(1.2)
    assert path.stat().st_blocks * 512 >= 2 * 1024 * 1024
    assert not any('~~~' in event['message'] for event in events(logs))
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_storage_checkpoint')
    marker(logs, 'retained-native-tail')
    stored = events(logs)
    assert sum(event['message'].count('~') for event in stored if '~~~' in event['message']) == 2 * 1024 * 1024 + 123
    until(lambda: path.stat().st_blocks * 512 <= 1024 * 1024 + 65536 + 8192, timeout=10)
    status = path.stat()
    assert status.st_size >= len(payload)
    assert status.st_blocks * 512 <= 1024 * 1024 + 65536 + 8192, status
    retained = path.read_bytes().lstrip(b'\0')
    listed = api.describe_db_log_files(DBInstanceIdentifier='application')['DescribeDBLogFiles']
    assert listed[0]['Size'] == len(retained)
    downloaded = api.download_db_log_file_portion(DBInstanceIdentifier='application',
        LogFileName=listed[0]['LogFileName'], Marker='0')
    assert downloaded['LogFileData'].encode() == retained
    assert not downloaded['AdditionalDataPending']

    with path.open('rb') as output:
        output.seek(-65536, 2)
        assert output.read() == payload[-65536:]
    # Failed new delivery must survive a crash after older output was reclaimed.
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_storage_checkpoint BEFORE UPDATE OF offset ON rds_log_sources BEGIN SELECT RAISE(FAIL,'injected reclaim checkpoint failure'); END")
    with path.open('ab') as output: output.write(b'pending-after-reclaim\n')
    time.sleep(1.2)
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_storage_checkpoint')
    start(emulator, postgres)
    assert len(marker(logs, 'pending-after-reclaim')) == 1
    restored = events(logs)
    assert {event['eventId'] for event in stored} <= {event['eventId'] for event in restored}
    assert sum(event['message'].count('~') for event in restored if '~~~' in event['message']) == 2 * 1024 * 1024 + 123
    assert not any('\x00' in event['message'] for event in restored)
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
