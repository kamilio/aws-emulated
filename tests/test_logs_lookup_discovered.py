"""Lookup encryption crosses independently persisted Logs and KMS processes."""
import sqlite3

import pytest
from botocore.exceptions import ClientError

from test_discovered_logs import services
from test_logs import client, setup
from test_logs_insights import execute, put, rows, start, wait
from test_sns import client as service


def test_discovered_lookup_customer_key_lifecycle_and_restart(services):
    kms_process, endpoint, _ = services('kms')
    kms = service(endpoint, 'kms', account='111122223333', region='eu-west-1')
    process, endpoint, database = services('logs')
    api = client(endpoint, account='111122223333', region='eu-west-1')
    first, second = [kms.create_key()['KeyMetadata']['Arn'] for _ in range(2)]
    body = 'id,label\n' + ''.join(f'{i},private lookup café {i}\n' for i in range(400))
    assert len(body.encode()) > 4096
    arn = api.create_lookup_table(lookupTableName='encrypted', tableBody=body,
        description='Original', kmsKeyId=first, tags={'owner': 'local'})['lookupTableArn']
    table = api.get_lookup_table(lookupTableArn=arn)
    assert table['tableBody'] == body and table['kmsKeyId'] == first
    assert table['sizeBytes'] == len(body.encode()) and api.describe_lookup_tables()['lookupTables'][0]['recordsCount'] == 400
    with sqlite3.connect(database) as db:
        before = db.execute('SELECT document,body FROM logs_lookup_tables').fetchone()
        assert isinstance(before[1], bytes) and b'private lookup' not in before[1]
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='kms_keys'").fetchone()
    for path in [database, database.with_name(database.name + '-wal')]:
        if path.exists(): assert b'private lookup' not in path.read_bytes()
    process.kill(); process.wait(timeout=15)
    kms_process.kill(); kms_process.wait(timeout=15)
    _, endpoint, _ = services('kms')
    kms = service(endpoint, 'kms', account='111122223333', region='eu-west-1')
    _, endpoint, _ = services('logs')
    api = client(endpoint, account='111122223333', region='eu-west-1')
    assert api.get_lookup_table(lookupTableArn=arn)['tableBody'] == body
    assert api.list_tags_for_resource(resourceArn=arn)['tags'] == {'owner': 'local'}
    kms.disable_key(KeyId=first)
    with pytest.raises(ClientError, match='InvalidParameterException'):
        api.get_lookup_table(lookupTableArn=arn)
    with pytest.raises(ClientError, match='InvalidParameterException'):
        api.update_lookup_table(lookupTableArn=arn, tableBody='id,label\n1,rejected\n', description='Rejected')
    with pytest.raises(ClientError, match='InvalidParameterException'):
        api.create_lookup_table(lookupTableName='rejected', tableBody=body, kmsKeyId=first)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT document,body FROM logs_lookup_tables').fetchone() == before
    kms.enable_key(KeyId=first)
    assert api.get_lookup_table(lookupTableArn=arn)['tableBody'] == body
    api.update_lookup_table(lookupTableArn=arn, tableBody=body, kmsKeyId=second)
    kms.disable_key(KeyId=first)
    assert api.get_lookup_table(lookupTableArn=arn)['tableBody'] == body
    assert api.describe_lookup_tables()['lookupTables'][0]['kmsKeyId'] == second
    api.update_lookup_table(lookupTableArn=arn, tableBody=body, kmsKeyId='')
    kms.disable_key(KeyId=second)
    assert api.get_lookup_table(lookupTableArn=arn)['tableBody'] == body
    assert 'kmsKeyId' not in api.describe_lookup_tables()['lookupTables'][0]
    with sqlite3.connect(database) as db:
        stored = db.execute('SELECT body FROM logs_lookup_tables').fetchone()[0]
        assert isinstance(stored, bytes) and b'private lookup' not in stored
    api.delete_lookup_table(lookupTableArn=arn)
    assert api.describe_lookup_tables()['lookupTables'] == []
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        api.get_lookup_table(lookupTableArn=arn)


def test_discovered_lookup_snapshot_replacement_and_kms_outage(services):
    kms_process, endpoint, _ = services('kms')
    kms = service(endpoint, 'kms', account='111122223333', region='eu-west-1')
    process, endpoint, database = services('logs')
    api = client(endpoint, account='111122223333', region='eu-west-1')
    first, second = [kms.create_key()['KeyMetadata']['Arn'] for _ in range(2)]
    arn = api.create_lookup_table(lookupTableName='users', tableBody='id,label\n1,private original\n',
                                  kmsKeyId=first)['lookupTableArn']
    setup(api, 'source'); put(api, 'source', [{'id': '1'}])
    expression = 'fields id | lookup users id OUTPUT label | fields id, label'
    assert execute(api, 'source', expression)[0]['label'] == 'private original'
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER pause_lookup BEFORE UPDATE OF status ON logs_queries WHEN NEW.status='Running' BEGIN SELECT RAISE(ABORT,'pause'); END")
    identifier = start(api, 'source', expression)
    with sqlite3.connect(database) as db:
        stored = db.execute('SELECT body FROM logs_query_lookups WHERE query_id=?', [identifier]).fetchone()[0]
        assert isinstance(stored, bytes) and b'private original' not in stored
    replacement = 'id,label\n1,private replacement\n'
    api.update_lookup_table(lookupTableArn=arn, tableBody=replacement, kmsKeyId=second)
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER pause_lookup')
    _, endpoint, _ = services('logs')
    api = client(endpoint, account='111122223333', region='eu-west-1')
    assert rows(wait(api, identifier))[0]['label'] == 'private original'
    assert execute(api, 'source', expression)[0]['label'] == 'private replacement'
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM logs_query_lookups').fetchone()[0] == 0
        before = db.execute('SELECT document,body FROM logs_lookup_tables').fetchone()
    kms_process.terminate(); assert kms_process.wait(timeout=20) == 0
    assert api.describe_lookup_tables()['lookupTables'][0]['kmsKeyId'] == second
    with pytest.raises(ClientError):
        api.get_lookup_table(lookupTableArn=arn)
    with pytest.raises(ClientError):
        api.update_lookup_table(lookupTableArn=arn, tableBody='id,label\n1,rejected\n')
    assert wait(api, start(api, 'source', expression), status='Failed')['results'] == []
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT document,body FROM logs_lookup_tables').fetchone() == before
    services('kms')
    assert api.get_lookup_table(lookupTableArn=arn)['tableBody'] == replacement
    assert execute(api, 'source', expression)[0]['label'] == 'private replacement'
    api.update_lookup_table(lookupTableArn=arn, tableBody='id,label\n1,recovered\n')
    assert execute(api, 'source', expression)[0]['label'] == 'recovered'


def test_lookup_rechecks_concurrent_replacement_during_kms(services, tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from test_secretsmanager_discovered_writes import delayed_kms

    _, endpoint, _ = services('kms')
    kms = service(endpoint, 'kms')
    _, logs, _ = services('logs')
    api = client(logs)
    key = kms.create_key()['KeyMetadata']['Arn']
    arn = api.create_lookup_table(lookupTableName='users', tableBody='id,label\n1,initial\n',
                                  kmsKeyId=key)['lookupTableArn']
    with ThreadPoolExecutor(max_workers=2) as pool, delayed_kms(services, tmp_path, endpoint) as (accepted, release):
        pending = pool.submit(api.update_lookup_table, lookupTableArn=arn, tableBody='id,label\n1,stale\n')
        assert accepted.wait(5)
        replacement = 'id,label\n1,committed\n'
        pool.submit(api.update_lookup_table, lookupTableArn=arn, tableBody=replacement,
                    kmsKeyId='').result(timeout=4)
        release.set()
        with pytest.raises(ClientError, match='OperationAbortedException'):
            pending.result(timeout=5)
    table = api.get_lookup_table(lookupTableArn=arn)
    assert table['tableBody'] == replacement and 'kmsKeyId' not in table


def test_lookup_remote_key_survives_adding_local_kms(services, emulator, tmp_path):
    import os

    standalone = os.environ['AWS_MOCK_LOGS_BINARY']
    combined = os.environ.get('AWS_MOCK_LOGS_FULL_BINARY')
    if not combined:
        pytest.skip('Set AWS_MOCK_LOGS_FULL_BINARY to a combined Logs/KMS build')
    _, endpoint, _ = services('kms')
    kms = service(endpoint, 'kms')
    first, second = [kms.create_key()['KeyMetadata']['Arn'] for _ in range(2)]
    _, endpoint, _ = emulator('--service-endpoints', str(tmp_path/'endpoints.json'), executable=standalone)
    api = client(endpoint)
    arn = api.create_lookup_table(lookupTableName='users', tableBody='id,label\n1,initial\n',
                                  kmsKeyId=first)['lookupTableArn']
    emulator.stop()
    emulator(executable=combined)
    assert api.get_lookup_table(lookupTableArn=arn)['tableBody'] == 'id,label\n1,initial\n'
    api.update_lookup_table(lookupTableArn=arn, tableBody='id,label\n1,updated\n', kmsKeyId=second)
    kms.disable_key(KeyId=second)
    with pytest.raises(ClientError, match='InvalidParameterException'):
        api.get_lookup_table(lookupTableArn=arn)
    emulator.stop()
    kms.enable_key(KeyId=second)
    emulator(executable=standalone)
    assert api.get_lookup_table(lookupTableArn=arn)['tableBody'] == 'id,label\n1,updated\n'


def test_lookup_remote_key_at_csv_byte_limit(services):
    _, endpoint, _ = services('kms')
    key = service(endpoint, 'kms').create_key()['KeyMetadata']['Arn']
    _, endpoint, _ = services('logs')
    api = client(endpoint)
    limit = 10 * 1024 * 1024
    body = 'id,label\n1,' + 'x' * (limit - 12) + '\n'
    assert len(body.encode()) == limit
    arn = api.create_lookup_table(lookupTableName='large', tableBody=body, kmsKeyId=key)['lookupTableArn']
    with pytest.raises(ClientError, match='InvalidParameterException'):
        api.update_lookup_table(lookupTableArn=arn, tableBody=body + '\n')
    result = api.get_lookup_table(lookupTableArn=arn)
    assert result['sizeBytes'] == limit and result['tableBody'] == body
