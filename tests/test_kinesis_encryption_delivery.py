import base64
import json
import sqlite3

import pytest
from test_kinesis_encryption import start, configure, put
from test_kinesis import create
from test_kinesis_consumers import register
from test_lambda_kinesis import setup, settled
from test_lambda_sqs import runtime, receive
from test_firehose_kinesis import sourced, wait_sql, kpl, contents
from test_firehose import update
from test_sns import client
from test_sns_http import wait


def test_firehose_decrypts_before_kpl_and_preserves_cursor_on_key_failure(emulator):
    process, endpoint, database = start(emulator)
    kinesis, kms, firehose, s3 = [client(endpoint, s) for s in ['kinesis', 'kms', 'firehose', 's3']]
    arn = create(kinesis, count=1)['StreamARN']
    key = kms.create_key()['KeyMetadata']['Arn']
    configure(kinesis, key)
    bucket = 'encrypted-kinesis-firehose'
    s3.create_bucket(Bucket=bucket)
    sourced(firehose, bucket, arn)
    # Hold the consumer until the key is disabled, avoiding a producer/worker race.
    with sqlite3.connect(database) as db:
        db.execute('UPDATE firehose_kinesis_sources SET next_poll=9999999999')
    put(kinesis, b'plain-record')
    last = put(kinesis, kpl([b'aggregate-one', b'\x00two\xff']))
    kms.disable_key(KeyId=key)
    with sqlite3.connect(database) as db:
        db.execute('UPDATE firehose_kinesis_sources SET next_poll=0')
    wait_sql(database, "SELECT count(*) FROM firehose_kinesis_sources WHERE last_error LIKE '%disabled%'", 1)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT after_seq FROM firehose_kinesis_sources').fetchone()[0] == 0
        assert db.execute('SELECT count(*) FROM firehose_records').fetchone()[0] == 0
    process.terminate(); process.wait(timeout=10); start(emulator)
    kms.enable_key(KeyId=key)
    wait_sql(database, 'SELECT after_seq FROM firehose_kinesis_sources', int(last['SequenceNumber']))
    with sqlite3.connect(database) as db:
        assert [r[0] for r in db.execute('SELECT data FROM firehose_records ORDER BY id')] == [b'plain-record', b'aggregate-one', b'\x00two\xff']
    update(firehose, BufferingHints={'IntervalInSeconds':0})
    assert contents(s3, bucket) == [b'plain-recordaggregate-one\x00two\xff']


@pytest.mark.parametrize('consumer', [False, True])
def test_lambda_decrypts_before_filter_and_recovers_without_checkpoint_loss(emulator, name, runtime, consumer):
    process, endpoint, database = start(emulator)
    api, kinesis, sqs, arn, audit = setup(endpoint, name)
    kms = client(endpoint, 'kms')
    key = kms.create_key()['KeyMetadata']['Arn']
    configure(kinesis, key, name=name)
    source = register(kinesis, arn)['ConsumerARN'] if consumer else arn
    mapping = api.create_event_source_mapping(
        FunctionName=name, EventSourceArn=source, StartingPosition='TRIM_HORIZON',
        Enabled=False, BatchSize=10,
        FilterCriteria={'Filters':[{'Pattern':json.dumps({'data':{'route':['keep']}})}]},
    )['UUID']
    put(kinesis, b'{"route":"ignore"}', name=name)
    payload = b'{"route":"keep","secret":"only after decryption"}'
    last = put(kinesis, payload, name=name)
    kms.disable_key(KeyId=key)
    api.update_event_source_mapping(UUID=mapping, Enabled=True)
    wait(lambda: 'disabled' in api.get_event_source_mapping(UUID=mapping)['LastProcessingResult'].lower())
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT checkpoint,filter_checkpoint FROM lambda_stream_shards WHERE mapping=?', [mapping]).fetchall() == [(0, 0)]
        assert db.execute('SELECT count(*) FROM lambda_stream_filtered WHERE mapping=?', [mapping]).fetchone()[0] == 0
    assert sqs.receive_message(QueueUrl=audit).get('Messages', []) == []
    process.terminate(); process.wait(timeout=10); start(emulator)
    kms.enable_key(KeyId=key)
    delivered = receive(sqs, audit)['records']
    assert len(delivered) == 1
    assert base64.b64decode(delivered[0]['kinesis']['data']) == payload
    assert delivered[0]['eventSourceARN'] == arn
    assert delivered[0]['kinesis']['sequenceNumber'] == last['SequenceNumber']
    settled(database, mapping, last['SequenceNumber'])
    api.delete_event_source_mapping(UUID=mapping)
    api.delete_function(FunctionName=name)


def test_eventbridge_service_writes_are_encrypted(emulator):
    from test_eventbridge import rule, event
    from test_eventbridge_kinesis import wait_records
    _, endpoint, database = start(emulator)
    kinesis, events = client(endpoint, 'kinesis'), client(endpoint, 'events')
    arn = create(kinesis, count=1)['StreamARN']
    configure(kinesis, 'alias/aws/kinesis')
    rule(events)
    events.put_targets(Rule='orders', Targets=[{'Id':'encrypted', 'Arn':arn, 'Input':'"secret-from-eventbridge"'}])
    event(events)
    received = wait_records(kinesis, 1)
    assert received[0]['Data'] == b'"secret-from-eventbridge"'
    assert received[0]['EncryptionType'] == 'KMS'
    with sqlite3.connect(database) as db:
        encrypted, key = db.execute('SELECT data,kms_key FROM kinesis_records').fetchone()
        assert b'secret-from-eventbridge' not in encrypted and key


def test_expired_encrypted_lambda_records_keep_failure_payloads(emulator, name):
    import time
    from test_lambda_kinesis_s3 import bucket, objects, read
    _, endpoint, database = start(emulator)
    api, kinesis, sqs, arn, audit = setup(endpoint, name)
    kms = client(endpoint, 'kms')
    key = kms.create_key()['KeyMetadata']['Arn']
    configure(kinesis, key, name=name)
    s3, destination = bucket(endpoint, name)
    payload = b'\x00expired-secret\xff'
    written = put(kinesis, payload, name=name)
    with sqlite3.connect(database) as db:
        db.execute('UPDATE kinesis_records SET arrival=?', [time.time() - 61])
    kms.disable_key(KeyId=key)
    mapping = api.create_event_source_mapping(
        FunctionName=name, EventSourceArn=arn, StartingPosition='TRIM_HORIZON',
        MaximumRecordAgeInSeconds=60, DestinationConfig={'OnFailure':{'Destination':destination}},
    )['UUID']
    wait(lambda: 'disabled' in api.get_event_source_mapping(UUID=mapping)['LastProcessingResult'].lower())
    assert s3.list_objects_v2(Bucket=name).get('Contents', []) == []
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT checkpoint FROM lambda_stream_shards WHERE mapping=?', [mapping]).fetchone()[0] == 0
    kms.enable_key(KeyId=key)
    saved, _ = read(s3, name, objects(s3, name)[0])
    assert saved['requestContext']['condition'] == 'MaximumRecordAgeExceeded'
    assert saved['requestContext']['approximateInvokeCount'] == 0
    record = json.loads(saved['payload'])['Records'][0]
    assert base64.b64decode(record['kinesis']['data']) == payload
    assert record['kinesis']['sequenceNumber'] == written['SequenceNumber']
    assert sqs.receive_message(QueueUrl=audit).get('Messages', []) == []
    settled(database, mapping, written['SequenceNumber'])
    api.delete_event_source_mapping(UUID=mapping)
    api.delete_function(FunctionName=name)
