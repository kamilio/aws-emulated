"""Customer KMS keys protect lookup uploads, query snapshots and scheduled refreshes."""
import base64
import json
import os
import sqlite3

import pytest
from botocore.exceptions import ClientError

from test_logs import client, setup
from test_logs_insights import execute, put, rows as result_rows, start as query, wait
from test_logs_lookup import seed_query, start
from test_logs_scheduled_delivery import create, history, trigger
from test_logs_scheduled_lookup import config, next_history, rows, update
from test_sns import client as service


def test_encrypted_lookup_crud_metadata_tags_and_restart(emulator):
    process, endpoint, database = start(emulator)
    api, kms = client(endpoint), service(endpoint, 'kms')
    key = kms.create_key()['KeyMetadata']['Arn']
    body = 'id,label\n1,"private café, lookup value"\n'
    created = api.create_lookup_table(lookupTableName='encrypted', tableBody=body,
        description='Protected reference', kmsKeyId=key, tags={'owner': 'initial'})
    arn = created['lookupTableArn']
    table = api.get_lookup_table(lookupTableArn=arn)
    assert table['tableBody'] == body
    assert table['kmsKeyId'] == key
    assert table['sizeBytes'] == len(body.encode())
    assert table['description'] == 'Protected reference'
    summary = api.describe_lookup_tables()['lookupTables'][0]
    assert summary['kmsKeyId'] == key
    assert summary['tableFields'] == ['id', 'label'] and summary['recordsCount'] == 1
    assert 'tableBody' not in summary and 'tags' not in summary
    with sqlite3.connect(database) as db:
        document, stored = db.execute('SELECT document,body FROM logs_lookup_tables').fetchone()
        assert json.loads(document)['kmsKeyId'] == key
        assert isinstance(stored, bytes) and stored
        assert body.encode() not in stored
    for path in [database, database.with_name(database.name+'-wal')]:
        if path.exists():
            assert b'private caf' not in path.read_bytes()
            assert base64.b64encode(body.encode()) not in path.read_bytes()
    api.tag_resource(resourceArn=arn, tags={'team': 'local'})
    api.untag_resource(resourceArn=arn, tagKeys=['owner'])
    replacement = 'id,label\n2,replacement secret\n'
    api.update_lookup_table(lookupTableArn=arn, tableBody=replacement)
    assert api.describe_lookup_tables()['lookupTables'][0]['kmsKeyId'] == key
    process.kill(); process.wait(timeout=15); start(emulator)
    assert api.get_lookup_table(lookupTableArn=arn)['tableBody'] == replacement
    assert api.list_tags_for_resource(resourceArn=arn)['tags'] == {'team': 'local'}
    api.delete_lookup_table(lookupTableArn=arn)
    assert api.describe_lookup_tables()['lookupTables'] == []
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        api.get_lookup_table(lookupTableArn=arn)


def test_lookup_key_replacement_and_explicit_removal(emulator):
    _, endpoint, database = start(emulator)
    api, kms = client(endpoint), service(endpoint, 'kms')
    first, second = [kms.create_key()['KeyMetadata']['Arn'] for _ in range(2)]
    body = 'id,label\n1,retained\n'
    arn = api.create_lookup_table(lookupTableName='rekey', tableBody=body, kmsKeyId=first)['lookupTableArn']
    with pytest.raises(ClientError, match='InvalidParameterException'):
        api.update_lookup_table(lookupTableArn=arn, kmsKeyId=second)
    api.update_lookup_table(lookupTableArn=arn, tableBody=body, kmsKeyId=second)
    kms.disable_key(KeyId=first)
    assert api.get_lookup_table(lookupTableArn=arn)['tableBody'] == body
    assert api.describe_lookup_tables()['lookupTables'][0]['kmsKeyId'] == second
    api.update_lookup_table(lookupTableArn=arn, description='Replacement', tableBody=body)
    assert api.describe_lookup_tables()['lookupTables'][0]['kmsKeyId'] == second
    api.update_lookup_table(lookupTableArn=arn, tableBody=body, kmsKeyId='')
    with sqlite3.connect(database) as db:
        stored = db.execute('SELECT body FROM logs_lookup_tables').fetchone()[0]
        assert isinstance(stored, bytes) and b'retained' not in stored
    assert {item['KeyArn'] for item in kms.list_keys()['Keys']} == {first, second}
    kms.disable_key(KeyId=second)
    assert api.get_lookup_table(lookupTableArn=arn)['tableBody'] == body
    assert 'kmsKeyId' not in api.describe_lookup_tables()['lookupTables'][0]


def test_disabled_lookup_key_rejects_reads_and_updates_atomically(emulator):
    _, endpoint, database = start(emulator)
    api, kms = client(endpoint), service(endpoint, 'kms')
    key = kms.create_key()['KeyMetadata']['Arn']
    body = 'id,label\n1,original secret\n'
    arn = api.create_lookup_table(lookupTableName='disabled', tableBody=body,
        description='Original', kmsKeyId=key)['lookupTableArn']
    with sqlite3.connect(database) as db:
        before = db.execute('SELECT document,body FROM logs_lookup_tables').fetchone()
    kms.disable_key(KeyId=key)
    with pytest.raises(ClientError, match='InvalidParameterException'):
        api.get_lookup_table(lookupTableArn=arn)
    with pytest.raises(ClientError, match='InvalidParameterException'):
        api.update_lookup_table(lookupTableArn=arn, tableBody='id,label\n2,rejected\n', description='Rejected')
    with pytest.raises(ClientError, match='InvalidParameterException'):
        api.create_lookup_table(lookupTableName='rejected', tableBody=body, kmsKeyId=key)
    assert len(api.describe_lookup_tables()['lookupTables']) == 1
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT document,body FROM logs_lookup_tables').fetchone() == before
    kms.enable_key(KeyId=key)
    assert api.get_lookup_table(lookupTableArn=arn)['tableBody'] == body
    assert api.get_lookup_table(lookupTableArn=arn)['description'] == 'Original'


def test_lookup_invalid_keys_leave_original_table_intact(emulator):
    _, endpoint, _ = start(emulator)
    api, kms = client(endpoint), service(endpoint, 'kms')
    key = kms.create_key()['KeyMetadata']['Arn']
    signing = kms.create_key(KeySpec='ECC_NIST_P256', KeyUsage='SIGN_VERIFY')['KeyMetadata']['Arn']
    foreign = service(endpoint, 'kms', account='111111111111').create_key()['KeyMetadata']['Arn']
    regional = service(endpoint, 'kms', region='eu-west-1').create_key()['KeyMetadata']['Arn']
    body = 'id,label\n1,original\n'
    arn = api.create_lookup_table(lookupTableName='valid', tableBody=body, kmsKeyId=key)['lookupTableArn']
    for invalid in [key+'missing', signing, foreign, regional]:
        with pytest.raises(ClientError, match='InvalidParameterException'):
            api.create_lookup_table(lookupTableName='invalid', tableBody=body, kmsKeyId=invalid)
        with pytest.raises(ClientError, match='InvalidParameterException'):
            api.update_lookup_table(lookupTableArn=arn, tableBody='id\nrejected\n', kmsKeyId=invalid)
        assert api.get_lookup_table(lookupTableArn=arn)['tableBody'] == body
        assert api.describe_lookup_tables()['lookupTables'][0]['kmsKeyId'] == key
    assert len(api.describe_lookup_tables()['lookupTables']) == 1


def test_encrypted_query_source_and_insights_lookup_snapshots(emulator):
    _, endpoint, database = start(emulator)
    api, kms = client(endpoint), service(endpoint, 'kms')
    key = kms.create_key()['KeyMetadata']['Arn']
    arn = api.create_lookup_table(lookupTableName='reference', tableBody='id,label\nu1,private lookup label\n', kmsKeyId=key)['lookupTableArn']
    setup(api, 'source'); put(api, 'source', [{'id': 'u1'}])
    expression = 'fields id | lookup reference id OUTPUT label | fields id, label'
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER pause_lookup BEFORE UPDATE OF status ON logs_queries WHEN NEW.status='Running' BEGIN SELECT RAISE(ABORT,'pause'); END")
    identifier = query(api, 'source', expression)
    with sqlite3.connect(database) as db:
        stored = db.execute('SELECT body FROM logs_query_lookups WHERE query_id=?', [identifier]).fetchone()[0]
        assert isinstance(stored, bytes) and b'private lookup label' not in stored
    seed_query(database, 'replacement', 'Complete', [[{'field': 'id', 'value': 'u1'},
        {'field': 'label', 'value': 'query replacement'}]], arn.split(':')[4])
    copied = api.create_lookup_table(lookupTableName='query_copy', queryId='replacement', kmsKeyId=key)['lookupTableArn']
    assert rows(api, copied) == [{'id': 'u1', 'label': 'query replacement'}]
    assert api.get_lookup_table(lookupTableArn=copied)['kmsKeyId'] == key
    api.delete_lookup_table(lookupTableArn=copied)
    key = kms.create_key()['KeyMetadata']['Arn']
    api.update_lookup_table(lookupTableArn=arn, queryId='replacement', kmsKeyId=key)
    assert rows(api, arn) == [{'id': 'u1', 'label': 'query replacement'}]
    assert api.describe_lookup_tables()['lookupTables'][0]['kmsKeyId'] == key
    emulator.stop()
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER pause_lookup')
    emulator()
    assert result_rows(wait(api, identifier))[0]['label'] == 'private lookup label'
    kms.disable_key(KeyId=key)
    assert wait(api, query(api, 'source', expression), status='Failed')['results'] == []
    kms.enable_key(KeyId=key)
    assert execute(api, 'source', expression)[0]['label'] == 'query replacement'


def test_scheduled_encrypted_lookup_failure_preserves_data_and_recovers(emulator, name):
    _, endpoint, database = start(emulator)
    api, kms = client(endpoint), service(endpoint, 'kms')
    key = kms.create_key()['KeyMetadata']['Arn']
    setup(api, name); put(api, name, [{'text': 'alpha'}, {'text': 'beta'}])
    table = name.replace('-', '_')
    destinations = config(table, kmsKeyId=key, tags={'owner': 'scheduled'})
    scheduled = create(api, name, destinations)
    trigger(database); first = history(api, scheduled)
    assert first['destinations'][0]['status'] == 'COMPLETE', first
    arn = first['destinations'][0]['processedIdentifier']
    assert rows(api, arn) == [{'text': 'alpha'}, {'text': 'beta'}]
    with sqlite3.connect(database) as db:
        before = db.execute('SELECT document,body FROM logs_lookup_tables').fetchone()
    update(api, scheduled, name, destinations, "fields text | filter text = 'beta'")
    kms.disable_key(KeyId=key)
    trigger(database); failed = next_history(api, scheduled, first['queryId'])
    assert failed['executionStatus'] == 'Complete'
    assert failed['destinations'][0]['status'] == 'FAILED', failed
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT document,body FROM logs_lookup_tables').fetchone() == before
    kms.enable_key(KeyId=key)
    assert rows(api, arn) == [{'text': 'alpha'}, {'text': 'beta'}]
    trigger(database); recovered = next_history(api, scheduled, failed['queryId'])
    assert recovered['destinations'][0]['status'] == 'COMPLETE', recovered
    assert rows(api, arn) == [{'text': 'beta'}]
    assert api.describe_lookup_tables()['lookupTables'][0]['kmsKeyId'] == key
    assert api.list_tags_for_resource(resourceArn=arn)['tags'] == {'owner': 'scheduled'}


@pytest.mark.skipif(not os.environ.get('AWS_MOCK_LOGS_BINARY'), reason='Requires standalone Logs')
def test_lookup_preserves_ciphertext_without_kms_module(emulator):
    _, endpoint, database = start(emulator)
    api, kms = client(endpoint), service(endpoint, 'kms')
    key = kms.create_key()['KeyMetadata']['Arn']
    original = 'id,value\n1,original\n'
    arn = api.create_lookup_table(lookupTableName='reference', tableBody=original,
                                  kmsKeyId=key)['lookupTableArn']
    with sqlite3.connect(database) as db:
        before = db.execute('SELECT document,body FROM logs_lookup_tables').fetchone()
    emulator.stop()
    emulator(executable=os.environ['AWS_MOCK_LOGS_BINARY'])
    assert api.describe_lookup_tables()['lookupTables'][0]['kmsKeyId'] == key
    with pytest.raises(ClientError, match='kms feature'):
        api.get_lookup_table(lookupTableArn=arn)
    with pytest.raises(ClientError, match='kms feature'):
        api.update_lookup_table(lookupTableArn=arn, tableBody='id,value\n2,replaced\n')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT document,body FROM logs_lookup_tables').fetchone() == before
    emulator.stop()
    start(emulator)
    assert api.get_lookup_table(lookupTableArn=arn)['tableBody'] == original
