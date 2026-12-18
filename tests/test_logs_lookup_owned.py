"""AWS-owned encryption protects lookup bodies and pending query snapshots."""
import json
import os
import sqlite3

import pytest

from test_logs import client, setup
from test_logs_insights import put, rows, start, wait


@pytest.fixture(params=['combined', 'standalone'])
def lookup_binary(request):
    if request.param == 'standalone':
        binary = os.environ.get('AWS_MOCK_LOGS_BINARY')
        if not binary:
            pytest.skip('Set AWS_MOCK_LOGS_BINARY to a Logs-only executable')
        return binary
    return os.environ.get('AWS_MOCK_LOGS_FULL_BINARY')


@pytest.mark.parametrize('legacy', [False, True], ids=['restart', 'upgrade'])
def test_owned_lookup_body_and_snapshot_survive_restart(emulator, name, lookup_binary, legacy):
    process, endpoint, database = emulator(executable=lookup_binary)
    api = client(endpoint)
    setup(api, name)
    original = 'id,label\n1,private original café\n'
    replacement = 'id,label\n1,private replacement café\n'
    created = api.create_lookup_table(lookupTableName='users', tableBody=original)
    arn = created['lookupTableArn']
    assert 'kmsKeyId' not in created
    result = api.get_lookup_table(lookupTableArn=arn)
    assert result['tableBody'] == original
    assert 'kmsKeyId' not in result
    assert 'kmsKeyId' not in api.describe_lookup_tables()['lookupTables'][0]
    put(api, name, [{'id': '1'}])
    with sqlite3.connect(database) as db:
        document, kind, stored = db.execute(
            'SELECT document,typeof(body),body FROM logs_lookup_tables').fetchone()
        assert 'kmsKeyId' not in json.loads(document)
        assert original not in document
        assert kind == 'blob' and isinstance(stored, bytes)
        assert b'private original' not in stored
        db.execute("CREATE TRIGGER pause_lookup BEFORE UPDATE OF status ON logs_queries WHEN NEW.status='Running' BEGIN SELECT RAISE(ABORT,'pause'); END")
    query = start(api, name, 'lookup users id OUTPUT label')
    api.update_lookup_table(lookupTableArn=arn, tableBody=replacement)
    with sqlite3.connect(database) as db:
        kind, snapshot = db.execute(
            'SELECT typeof(body),body FROM logs_query_lookups WHERE query_id=?', (query,)).fetchone()
        assert kind == 'blob' and isinstance(snapshot, bytes)
        assert b'private original' not in snapshot
        kind, stored = db.execute('SELECT typeof(body),body FROM logs_lookup_tables').fetchone()
        assert kind == 'blob' and b'private replacement' not in stored
    for path in [database, database.with_name(database.name + '-wal')]:
        if path.exists():
            assert b'private original' not in path.read_bytes()
            assert b'private replacement' not in path.read_bytes()
    process.kill()
    process.wait(timeout=15)
    if legacy:
        # Recreate a pre-encryption database with a pending query on an older table version.
        with sqlite3.connect(database) as db:
            db.execute('UPDATE logs_lookup_tables SET body=?', (replacement,))
            db.execute('UPDATE logs_query_lookups SET body=? WHERE query_id=?', (original, query))
            db.execute('DROP TABLE logs_lookup_keys')
    emulator(executable=lookup_binary)
    with sqlite3.connect(database) as db:
        stored, snapshot = db.execute(
            'SELECT t.body,l.body FROM logs_lookup_tables t JOIN logs_query_lookups l ON t.name=l.name').fetchone()
        assert isinstance(stored, bytes) and b'private replacement' not in stored
        assert isinstance(snapshot, bytes) and b'private original' not in snapshot
        db.execute('DROP TRIGGER pause_lookup')
    result = api.get_lookup_table(lookupTableArn=arn)
    assert result['tableBody'] == replacement
    assert 'kmsKeyId' not in result
    assert rows(wait(api, query))[0]['label'] == 'private original café'
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM logs_query_lookups').fetchone()[0] == 0
