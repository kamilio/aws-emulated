import os
import sqlite3

import pytest
import requests
from botocore.exceptions import ClientError, EventStreamError
from test_kinesis import create, iterator
from test_kinesis_cbor import call
from test_kinesis_consumers import register, subscription, data
from test_sns import client


def start(emulator):
    return emulator(executable=os.environ.get('AWS_MOCK_KINESIS_KMS_BINARY'))


def configure(api, key, name='events', enabled=True):
    operation = api.start_stream_encryption if enabled else api.stop_stream_encryption
    operation(StreamName=name, EncryptionType='KMS', KeyId=key)


def put(api, value=b'sensitive\x00\xff', name='events'):
    return api.put_record(StreamName=name, PartitionKey='p', Data=value)


def records(api, shard, name='events'):
    return api.get_records(ShardIterator=iterator(api, shard, name=name))['Records']


def test_key_changes_stop_restart_and_ciphertext_at_rest(emulator):
    process, endpoint, database = start(emulator)
    api, kms = client(endpoint, 'kinesis'), client(endpoint, 'kms')
    create(api, count=1)
    first, second = [kms.create_key()['KeyMetadata'] for _ in range(2)]
    kms.create_alias(AliasName='alias/events', TargetKeyId=first['KeyId'])
    values = [b'plain-before', b'first-secret', b'second-secret', b'plain-after']
    assert put(api, values[0])['EncryptionType'] == 'NONE'
    configure(api, 'alias/events')
    assert api.describe_stream_summary(StreamName='events')['StreamDescriptionSummary']['KeyId'] == 'alias/events'
    assert put(api, values[1])['EncryptionType'] == 'KMS'
    kms.update_alias(AliasName='alias/events', TargetKeyId=second['KeyId'])
    result = put(api, values[2])
    assert result['EncryptionType'] == 'KMS'
    configure(api, 'alias/events', enabled=False)
    assert put(api, values[3])['EncryptionType'] == 'NONE'
    with sqlite3.connect(database) as db:
        stored = db.execute('SELECT data,kms_key FROM kinesis_records ORDER BY seq').fetchall()
        assert stored[0] == (values[0], None) and stored[3] == (values[3], None)
        assert [row[1] for row in stored[1:3]] == [first['Arn'], second['Arn']]
        for row, value in zip(stored[1:3], values[1:3]):
            assert row[0] != value and value not in row[0] and row[0].startswith(b'AMK2')
    process.terminate(); process.wait(timeout=10); start(emulator)
    kms.delete_alias(AliasName='alias/events')
    page = records(api, result['ShardId'])
    assert [r['Data'] for r in page] == values
    assert [r['EncryptionType'] for r in page] == ['NONE', 'KMS', 'KMS', 'NONE']
    description = api.describe_stream_summary(StreamName='events')['StreamDescriptionSummary']
    assert description['EncryptionType'] == 'NONE' and 'KeyId' not in description


@pytest.mark.parametrize('state,code', [('disabled', 'KMSDisabledException'), ('deleting', 'KMSInvalidStateException')])
def test_unavailable_key_blocks_reads_and_writes_but_can_stop_and_recover(emulator, state, code):
    _, endpoint, database = start(emulator)
    api, kms = client(endpoint, 'kinesis'), client(endpoint, 'kms')
    create(api, count=1)
    key = kms.create_key()['KeyMetadata']['Arn']
    configure(api, key)
    written = put(api)
    saved = iterator(api, written['ShardId'])
    if state == 'disabled':
        kms.disable_key(KeyId=key)
    else:
        kms.schedule_key_deletion(KeyId=key, PendingWindowInDays=7)
    for operation in [lambda: put(api), lambda: api.get_records(ShardIterator=saved), lambda: configure(api, key)]:
        with pytest.raises(ClientError, match=code):
            operation()
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM kinesis_records').fetchone()[0] == 1
    configure(api, key, enabled=False)
    put(api, b'now-plain')
    if state == 'deleting':
        kms.cancel_key_deletion(KeyId=key)
    kms.enable_key(KeyId=key)
    assert [r['Data'] for r in api.get_records(ShardIterator=saved)['Records']] == [b'sensitive\x00\xff', b'now-plain']


def test_configuration_validation_is_atomic_and_scoped(emulator):
    _, endpoint, _ = start(emulator)
    api, kms = client(endpoint, 'kinesis'), client(endpoint, 'kms')
    create(api, count=1)
    key = kms.create_key()['KeyMetadata']['Arn']
    asymmetric = kms.create_key(KeySpec='ECC_NIST_P256', KeyUsage='SIGN_VERIFY')['KeyMetadata']['Arn']
    for invalid_key, code in [('missing', 'KMSNotFoundException'), (asymmetric, 'KMSInvalidStateException')]:
        with pytest.raises(ClientError, match=code):
            configure(api, invalid_key)
    for other in [client(endpoint, 'kms', region='eu-west-1'), client(endpoint, 'kms', account='111111111111')]:
        foreign = other.create_key()['KeyMetadata']['Arn']
        with pytest.raises(ClientError, match='KMSNotFoundException'):
            configure(api, foreign)
    with pytest.raises(ClientError, match='InvalidArgumentException'):
        configure(api, key, enabled=False)
    configure(api, key)
    for action in ['StartStreamEncryption', 'StopStreamEncryption']:
        for options in [{'EncryptionType':'NONE', 'KeyId':key}, {'EncryptionType':'KMS', 'KeyId':''}, {'EncryptionType':'KMS'}, {'KeyId':key}]:
            response = requests.post(endpoint, headers={'x-amz-target':'Kinesis_20131202.'+action}, json={'StreamName':'events', **options}, timeout=5)
            assert response.status_code == 400, response.text
    with pytest.raises(ClientError, match='InvalidArgumentException'):
        configure(api, 'missing', enabled=False)
    description = api.describe_stream_summary(StreamName='events')['StreamDescriptionSummary']
    assert description['EncryptionType'] == 'KMS' and description['KeyId'] == key


@pytest.mark.parametrize('alias_arn', [False, True])
def test_managed_key_and_cbor_encrypted_batch(emulator, alias_arn):
    _, endpoint, database = start(emulator)
    api, kms = client(endpoint, 'kinesis'), client(endpoint, 'kms')
    create(api, count=1)
    key = ('arn:aws:kms:us-east-1:000000000000:' if alias_arn else '') + 'alias/aws/kinesis'
    assert call(endpoint, 'StartStreamEncryption', StreamName='events', EncryptionType='KMS', KeyId=key)[0] == 200
    metadata = kms.describe_key(KeyId=key)['KeyMetadata']
    assert metadata['KeyManager'] == 'AWS'
    values = [b'\x00\xffCBOR', b'second']
    status, written = call(endpoint, 'PutRecords', StreamName='events', Records=[{'Data':v, 'PartitionKey':'p'} for v in values])
    assert status == 200 and written['EncryptionType'] == 'KMS' and written['FailedRecordCount'] == 0
    saved = iterator(api, written['Records'][0]['ShardId'])
    status, page = call(endpoint, 'GetRecords', ShardIterator=saved)
    assert status == 200 and [r['Data'] for r in page['Records']] == values
    assert all(r['EncryptionType'] == 'KMS' for r in page['Records'])
    with sqlite3.connect(database) as db:
        assert [r[0] for r in db.execute('SELECT kms_key FROM kinesis_records')] == [metadata['Arn']] * 2


@pytest.mark.parametrize('tamper', ['data', 'partition_key', 'kms_key'])
def test_record_authentication_and_failed_read_does_not_advance(emulator, tamper):
    _, endpoint, database = start(emulator)
    api, kms = client(endpoint, 'kinesis'), client(endpoint, 'kms')
    create(api, count=1)
    key, other = [kms.create_key()['KeyMetadata']['Arn'] for _ in range(2)]
    configure(api, key)
    written = put(api, b'first')
    put(api, b'second')
    saved = iterator(api, written['ShardId'])
    with sqlite3.connect(database) as db:
        rows = db.execute('SELECT seq,data,partition_key,kms_key FROM kinesis_records ORDER BY seq').fetchall()
        original = rows[0][{'data':1, 'partition_key':2, 'kms_key':3}[tamper]]
        value = {'data':rows[1][1], 'partition_key':'changed', 'kms_key':other}[tamper]
        db.execute(f'UPDATE kinesis_records SET {tamper}=? WHERE seq=?', (value, rows[0][0]))
    with pytest.raises(ClientError, match='KMSInvalidStateException'):
        api.get_records(ShardIterator=saved)
    with sqlite3.connect(database) as db:
        db.execute(f'UPDATE kinesis_records SET {tamper}=? WHERE seq=?', (original, rows[0][0]))
    assert [r['Data'] for r in api.get_records(ShardIterator=saved)['Records']] == [b'first', b'second']


def test_encrypted_batch_rolls_back_on_storage_failure(emulator):
    _, endpoint, database = start(emulator)
    api, kms = client(endpoint, 'kinesis'), client(endpoint, 'kms')
    create(api, count=1)
    configure(api, kms.create_key()['KeyMetadata']['Arn'])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_encryption BEFORE UPDATE OF data ON kinesis_records WHEN (SELECT count(*) FROM kinesis_records)>1 BEGIN SELECT RAISE(ABORT,'injected storage error'); END")
    batch = [{'Data':v, 'PartitionKey':'p'} for v in [b'first', b'second']]
    with pytest.raises(ClientError):
        api.put_records(StreamName='events', Records=batch)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM kinesis_records').fetchone()[0] == 0
        db.execute('DROP TRIGGER fail_encryption')
    written = api.put_records(StreamName='events', Records=batch)
    assert [r['Data'] for r in records(api, written['Records'][0]['ShardId'])] == [b'first', b'second']


def test_enhanced_fanout_decrypts_and_reports_unavailable_key(emulator):
    _, endpoint, _ = start(emulator)
    api, kms = client(endpoint, 'kinesis'), client(endpoint, 'kms')
    arn = create(api, count=1)['StreamARN']
    key = kms.create_key()['KeyMetadata']['Arn']
    configure(api, key)
    written = put(api)
    stream, reader = subscription(api, register(api, arn), written['ShardId'])
    page = data(reader)
    assert page['Records'][0]['Data'] == b'sensitive\x00\xff' and page['Records'][0]['EncryptionType'] == 'KMS'
    put(api, b'blocked')
    kms.disable_key(KeyId=key)
    with pytest.raises(EventStreamError, match='KMSDisabledException'):
        data(reader)
    stream.close()


def test_plaintext_schema_migration(emulator):
    process, endpoint, database = start(emulator)
    api = client(endpoint, 'kinesis')
    create(api, count=1)
    written = put(api, b'legacy')
    saved = iterator(api, written['ShardId'])
    process.terminate(); process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('ALTER TABLE kinesis_records DROP COLUMN kms_key')
    start(emulator)
    assert api.get_records(ShardIterator=saved)['Records'][0]['Data'] == b'legacy'
    configure(api, 'alias/aws/kinesis')
    put(api, b'new-encrypted')
    assert [r['Data'] for r in api.get_records(ShardIterator=saved)['Records']] == [b'legacy', b'new-encrypted']


def test_removing_and_restoring_kms_module_preserves_encrypted_records(emulator):
    binary = os.environ.get('AWS_MOCK_KINESIS_WITHOUT_KMS_BINARY')
    if not binary:
        pytest.skip('Set AWS_MOCK_KINESIS_WITHOUT_KMS_BINARY to a build without KMS')
    process, endpoint, database = start(emulator)
    api = client(endpoint, 'kinesis')
    create(api, count=1)
    configure(api, 'alias/aws/kinesis')
    written = put(api)
    saved = iterator(api, written['ShardId'])
    process.terminate(); process.wait(timeout=10)
    process, _, _ = emulator(executable=binary)
    for operation in [lambda: put(api), lambda: api.get_records(ShardIterator=saved), lambda: configure(api, 'alias/aws/kinesis', enabled=False)]:
        with pytest.raises(ClientError, match='NotImplemented'):
            operation()
    create(api, 'plain', count=1)
    plain = put(api, b'without-kms', name='plain')
    assert records(api, plain['ShardId'], name='plain')[0]['Data'] == b'without-kms'
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM kinesis_records WHERE kms_key IS NOT NULL').fetchone()[0] == 1
    process.terminate(); process.wait(timeout=10); start(emulator)
    assert api.get_records(ShardIterator=saved)['Records'][0]['Data'] == b'sensitive\x00\xff'


def test_encryption_overhead_does_not_change_record_or_page_byte_limits(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'kinesis')
    create(api, count=1)
    configure(api, 'alias/aws/kinesis')
    # The default limit includes the one-byte partition key, not KMS envelope bytes.
    payload = b'x' * (1024 * 1024 - 1)
    written = api.put_records(StreamName='events', Records=[{'PartitionKey':'p', 'Data':payload}] * 10)
    tail = put(api, b'tail')
    with pytest.raises(ClientError, match='InvalidArgumentException'):
        put(api, payload + b'x')
    page = api.get_records(ShardIterator=iterator(api, tail['ShardId']))
    assert len(page['Records']) == 10 and written['FailedRecordCount'] == 0
    assert all(r['Data'] == payload and r['EncryptionType'] == 'KMS' for r in page['Records'])
    page = api.get_records(ShardIterator=page['NextShardIterator'])
    assert [r['Data'] for r in page['Records']] == [b'tail']
