"""KMS associations must protect log payloads without losing older key history."""
import gzip
import json
import os
import sqlite3
import time

import pytest
import requests
from botocore.exceptions import ClientError
from test_logs import client, setup, messages
from test_sns import client as service
from test_logs_insights import execute, start as query, wait, put
from test_logs_cli import cli
from test_logs_subscriptions import subscribe, records
from test_logs_metrics import definition, points
from test_kinesis import create as create_stream
from test_lambda_native import native, native_create
from test_lambda_runtime import invoke


def start(emulator):
    return emulator(executable=os.environ.get('AWS_MOCK_LOGS_KMS_BINARY'))


def encrypted(api, kms, group='application'):
    key = kms.create_key()['KeyMetadata']['Arn']
    api.create_log_group(logGroupName=group, kmsKeyId=key)
    api.create_log_stream(logGroupName=group, logStreamName='app')
    return key


def read(api, group='application', **options):
    return api.get_log_events(logGroupName=group, logStreamName='app', startFromHead=True, **options)


def test_key_history_cli_insights_size_and_restart(emulator):
    process, endpoint, database = start(emulator)
    api, kms = client(endpoint), service(endpoint, 'kms')
    setup(api, 'application')
    keys = [kms.create_key()['KeyMetadata']['Arn'] for _ in range(2)]
    expected = ['plain-before', 'encrypted-界', '{"level":"ERROR","text":"secret"}', 'plain-after']
    stamp = int(time.time()*1000)-10000
    put(api, 'application', expected[:1], stamp)
    for index, key in enumerate(keys):
        api.associate_kms_key(logGroupName='application', kmsKeyId=key)
        put(api, 'application', expected[index+1:index+2], stamp+index+1)
    group = api.describe_log_groups()['logGroups'][0]
    assert group['kmsKeyId'] == keys[1]
    api.disassociate_kms_key(resourceIdentifier=group['logGroupArn'])
    put(api, 'application', expected[-1:], stamp+3)
    group = api.describe_log_groups()['logGroups'][0]
    assert 'kmsKeyId' not in group and group['storedBytes'] == sum(len(v.encode()) for v in expected)
    with sqlite3.connect(database) as db:
        stored = db.execute('SELECT message,kms_key,ciphertext,encryption_id,message_bytes FROM logs_events ORDER BY id').fetchall()
    assert stored[0] == (expected[0], None, None, None, None)
    assert stored[3] == (expected[3], None, None, None, None)
    for row, message, key in zip(stored[1:3], expected[1:3], keys):
        assert row[0] == '' and row[1] == key and row[2].startswith(b'AMK2')
        assert message.encode() not in row[2] and row[3] and row[4] == len(message.encode())
    assert stored[1][3] != stored[2][3]
    process.kill(); process.wait(timeout=10); start(emulator)
    assert messages(read(api)) == expected
    assert messages(api.filter_log_events(logGroupName='application', filterPattern='{ $.level = "ERROR" }')) == expected[2:3]
    result = execute(api, 'application', 'fields @message | sort @timestamp asc')
    assert [row['@message'] for row in result] == expected
    for row, message in zip(result, expected):
        assert api.get_log_record(logRecordPointer=row['@ptr'])['logRecord']['@message'] == message
    assert json.loads(cli(endpoint, 'logs', 'get-log-events', '--log-group-name', 'application', '--log-stream-name', 'app', '--start-from-head'))['events'] == read(api)['events']


@pytest.mark.parametrize('state', ['disabled', 'deleting'])
def test_key_failure_read_page_boundaries_write_rollback_and_recovery(emulator, state):
    _, endpoint, database = start(emulator)
    api, kms = client(endpoint), service(endpoint, 'kms')
    setup(api, 'application')
    stamp = int(time.time()*1000)-10000
    put(api, 'application', ['unaffected'], stamp)
    key = kms.create_key()['KeyMetadata']['Arn']
    api.associate_kms_key(logGroupName='application', kmsKeyId=key)
    put(api, 'application', ['protected'], stamp+1)
    pointer = execute(api, 'application', 'fields @message | filter @message = "protected"')[0]['@ptr']
    if state == 'disabled': kms.disable_key(KeyId=key)
    else: kms.schedule_key_deletion(KeyId=key, PendingWindowInDays=7)
    assert messages(read(api, limit=1)) == ['unaffected']
    assert messages(api.filter_log_events(logGroupName='application', limit=1)) == ['unaffected']
    assert execute(api, 'application', 'fields @message', endTime=stamp//1000-1) == []
    for operation in [lambda: read(api), lambda: api.filter_log_events(logGroupName='application'),
                      lambda: api.get_log_record(logRecordPointer=pointer),
                      lambda: put(api, 'application', ['rejected']),
                      lambda: api.associate_kms_key(logGroupName='application', kmsKeyId=key)]:
        with pytest.raises(ClientError, match='InvalidParameterException'): operation()
    assert wait(api, query(api, 'application'), status='Failed')['results'] == []
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM logs_events').fetchone()[0] == 2
    api.disassociate_kms_key(logGroupName='application')
    put(api, 'application', ['after'], stamp+2)
    assert messages(read(api, startTime=stamp+2)) == ['after']
    if state == 'deleting': kms.cancel_key_deletion(KeyId=key)
    kms.enable_key(KeyId=key)
    assert messages(read(api)) == ['unaffected', 'protected', 'after']
    assert api.get_log_record(logRecordPointer=pointer)['logRecord']['@message'] == 'protected'


def test_key_validation_and_selectors_are_atomic_and_scoped(emulator):
    _, endpoint, _ = start(emulator)
    api, kms = client(endpoint), service(endpoint, 'kms')
    key = encrypted(api, kms)
    other_key = kms.create_key(KeySpec='ECC_NIST_P256', KeyUsage='SIGN_VERIFY')['KeyMetadata']['Arn']
    foreign = service(endpoint, 'kms', account='111111111111').create_key()['KeyMetadata']['Arn']
    regional = service(endpoint, 'kms', region='eu-west-1').create_key()['KeyMetadata']['Arn']
    for invalid in ['', 'alias/logs', key.rsplit('/', 1)[1], key+'missing', other_key, foreign, regional]:
        for operation in [lambda: api.associate_kms_key(logGroupName='application', kmsKeyId=invalid),
                          lambda: api.create_log_group(logGroupName='rejected', kmsKeyId=invalid)]:
            with pytest.raises(ClientError, match='InvalidParameterException'): operation()
        assert api.describe_log_groups()['logGroups'][0]['kmsKeyId'] == key
    arn = api.describe_log_groups()['logGroups'][0]['logGroupArn']
    for selector in [{}, {'logGroupName':''}, {'logGroupName':' '}, {'logGroupName':'application', 'resourceIdentifier':arn}, {'resourceIdentifier':'application'}]:
        with pytest.raises(ClientError, match='InvalidParameterException'):
            api.disassociate_kms_key(**selector)
    with pytest.raises(ClientError, match='InvalidParameterException'):
        api.associate_kms_key(resourceIdentifier='arn:aws:logs:us-east-1:000000000000:query-result:*', kmsKeyId=key)
    for selector in [{'resourceIdentifier':arn+':*'}, {'logGroupName':arn}]:
        api.disassociate_kms_key(**selector)
        api.associate_kms_key(kmsKeyId=key, **selector)
    response = requests.post(endpoint, headers={'x-amz-target':'Logs_20140328.DisassociateKmsKey'}, json={'logGroupName':'application', 'resourceIdentifier':None}, timeout=5)
    assert response.status_code == 200, response.text
    response = requests.post(endpoint, headers={'x-amz-target':'Logs_20140328.CreateLogGroup'}, json={'logGroupName':'null-key', 'kmsKeyId':None}, timeout=5)
    assert response.status_code == 200, response.text
    assert 'kmsKeyId' not in api.describe_log_groups(logGroupNamePrefix='null-key')['logGroups'][0]
    for other in [client(endpoint, account='111111111111'), client(endpoint, region='eu-west-1')]:
        with pytest.raises(ClientError, match='ResourceNotFoundException'):
            other.disassociate_kms_key(resourceIdentifier=arn)


@pytest.mark.parametrize('column', ['ciphertext', 'timestamp', 'ingested', 'encryption_id', 'kms_key', 'message_bytes'])
def test_ciphertext_context_and_size_tampering_fails(emulator, column):
    _, endpoint, database = start(emulator)
    api, kms = client(endpoint), service(endpoint, 'kms')
    encrypted(api, kms)
    put(api, 'application', ['first secret', 'second secret'])
    with sqlite3.connect(database) as db:
        saved = db.execute(f'SELECT {column} FROM logs_events ORDER BY id').fetchall()
        if column == 'kms_key': altered = kms.create_key()['KeyMetadata']['Arn']
        elif column == 'message_bytes': altered = saved[0][0]+1
        elif column == 'ingested': altered = saved[0][0]+1
        else: altered = saved[1][0]
        db.execute(f'UPDATE logs_events SET {column}=? WHERE id=(SELECT min(id) FROM logs_events)', [altered])
    with pytest.raises(ClientError, match='InvalidParameterException'): read(api)
    with sqlite3.connect(database) as db:
        db.execute(f'UPDATE logs_events SET {column}=? WHERE id=(SELECT min(id) FROM logs_events)', saved[0])
    assert messages(read(api)) == ['first secret', 'second secret']


def test_encrypted_ingestion_atomic_metrics_subscriptions_and_large_messages(emulator):
    _, endpoint, database = start(emulator)
    api, kms, kinesis, metrics = client(endpoint), service(endpoint, 'kms'), service(endpoint, 'kinesis'), service(endpoint, 'cloudwatch')
    encrypted(api, kms)
    destination = create_stream(kinesis, 'destination', count=1)['StreamARN']
    subscribe(api, destination, pattern='ERROR')
    api.put_metric_filter(**definition())
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_logs BEFORE UPDATE ON logs_streams BEGIN SELECT RAISE(ABORT,'forced failure'); END")
    with pytest.raises(ClientError, match='InternalError'): put(api, 'application', ['ERROR discarded'])
    with sqlite3.connect(database) as db:
        for table in ['logs_events', 'logs_subscription_pending', 'logs_metric_pending']:
            assert db.execute(f'SELECT count(*) FROM {table}').fetchone()[0] == 0
        db.execute('DROP TRIGGER reject_logs')
    text = 'ERROR ' + '界'*10000
    put(api, 'application', [text])
    assert messages(read(api)) == [text]
    payload = json.loads(gzip.decompress(records(kinesis)[0]['Data']))
    assert [v['message'] for v in payload['logEvents']] == [text]
    assert sum(v['Sum'] for v in points(metrics)) == 1
    # A full 1 MiB page must not consult the following event's disabled key.
    api.create_log_stream(logGroupName='application', logStreamName='large')
    put(api, 'application', ['x'*(1048576-26)], stream='large')
    bad = kms.create_key()['KeyMetadata']['Arn']
    api.associate_kms_key(logGroupName='application', kmsKeyId=bad)
    put(api, 'application', ['later'], start=int(time.time()*1000), stream='large')
    kms.disable_key(KeyId=bad)
    assert messages(api.get_log_events(logGroupName='application', logStreamName='large', startFromHead=True)) == ['x'*(1048576-26)]


def test_native_capture_retries_encrypted_group_without_advancing_checkpoint(native, name):
    _, function, database = native
    endpoint = function.meta.endpoint_url
    api, kms = client(endpoint), service(endpoint, 'kms')
    group = '/aws/lambda/'+name
    key = kms.create_key()['KeyMetadata']['Arn']
    api.create_log_group(logGroupName=group, kmsKeyId=key)
    native_create(function, name, "def handler(event, context):\n print('encrypted-native-output', flush=True)\n return 'ok'\n")
    kms.disable_key(KeyId=key)
    assert invoke(function, name)[1] == 'ok'
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM logs_events').fetchone()[0] == 0
    kms.enable_key(KeyId=key)
    assert invoke(function, name)[1] == 'ok'
    deadline = time.monotonic()+15
    while True:
        values = messages(api.filter_log_events(logGroupName=group))
        if sum('encrypted-native-output' in value for value in values) == 2: break
        assert time.monotonic() < deadline, values
        time.sleep(.05)
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT count(*) FROM logs_events WHERE message!='' OR ciphertext IS NULL OR kms_key!=?", [key]).fetchone()[0] == 0


def test_legacy_database_upgrade_and_module_removal_preserve_history(emulator):
    plain_binary = os.environ.get('AWS_MOCK_LOGS_ONLY_BINARY')
    if not plain_binary: pytest.skip('Set AWS_MOCK_LOGS_ONLY_BINARY for module-removal coverage')
    process, endpoint, database = start(emulator)
    api, kms = client(endpoint), service(endpoint, 'kms')
    setup(api, 'legacy')
    put(api, 'legacy', ['old plaintext'])
    process.terminate(); process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        for column in ['kms_key', 'ciphertext', 'encryption_id', 'message_bytes']:
            db.execute('ALTER TABLE logs_events DROP COLUMN '+column)
    process, _, _ = start(emulator)
    key = encrypted(api, kms)
    put(api, 'application', ['retained secret'])
    process.terminate(); process.wait(timeout=10)
    process, _, _ = emulator(executable=plain_binary)
    assert messages(read(api, 'legacy')) == ['old plaintext']
    for operation in [lambda: read(api), lambda: put(api, 'application', ['must not be plaintext'])]:
        with pytest.raises(ClientError, match='NotImplemented'): operation()
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM logs_events').fetchone()[0] == 2
    api.disassociate_kms_key(logGroupName='application')
    put(api, 'application', ['new plaintext'], start=int(time.time()*1000))
    process.terminate(); process.wait(timeout=10); start(emulator)
    assert messages(read(api)) == ['retained secret', 'new plaintext']
    assert kms.describe_key(KeyId=key)['KeyMetadata']['Enabled']


def test_concurrent_encrypted_writers_and_rotated_key_material(emulator):
    import concurrent.futures
    _, endpoint, _ = start(emulator)
    api, kms = client(endpoint), service(endpoint, 'kms')
    key = encrypted(api, kms)
    stamp = int(time.time()*1000)-10000
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(lambda i: put(api, 'application', ['event-'+str(i)], stamp+i), range(40)))
    kms.rotate_key_on_demand(KeyId=key)
    put(api, 'application', ['new material'], stamp+40)
    assert messages(read(api)) == ['event-'+str(i) for i in range(40)]+['new material']
