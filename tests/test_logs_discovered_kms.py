"""Logs owns its ciphertext while KMS owns key material in another process."""
import base64
import json
import os
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest
import requests
from botocore.exceptions import ClientError
from test_discovered_logs import services, until, pending
from test_sns import client as service
from test_logs import client, messages, setup
from test_logs_encryption import encrypted as create_group, read
from test_logs_insights import put, start as query, wait, execute, rows
from test_logs_cli import cli
from test_autoscaling_discovered_tracking import cw_delay
from test_service_discovery import publish


@pytest.fixture
def encrypted(services, tmp_path):
    kp, ke, kd = services('kms')
    lp, le, ld = services('logs')
    kms, api = service(ke, 'kms'), client(le)
    key = create_group(api, kms)
    return SimpleNamespace(kp=kp, kms=kms, kd=kd, lp=lp, api=api, ld=ld, key=key, root=tmp_path)


def write(s, values=('secret-event',), stamp=None):
    return put(s.api, 'application', list(values), start=stamp)


def test_remote_history_rotation_queries_cli_and_independent_restarts(encrypted, services):
    s = encrypted
    stamp = int(time.time()*1000)-10000
    write(s, ['original-private-log'], stamp)
    second = s.kms.create_key()['KeyMetadata']['Arn']
    s.api.associate_kms_key(logGroupName='application', kmsKeyId=second)
    write(s, ['replacement-private-log'], stamp+1)
    s.kms.rotate_key_on_demand(KeyId=s.key)
    s.api.disassociate_kms_key(logGroupName='application')
    write(s, ['plain'], stamp+2)
    with sqlite3.connect(s.ld) as db:
        records = db.execute('SELECT message,kms_key,kms_remote,ciphertext FROM logs_events ORDER BY id').fetchall()
        assert [r[:3] for r in records] == [('', s.key, 1), ('', second, 1), ('plain', None, 0)]
        assert all(r[3].startswith(b'AMK2') for r in records[:2])
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='kms_keys'").fetchall()
    assert b'original-private-log' not in s.ld.read_bytes()
    assert base64.b64encode(b'original-private-log') not in s.ld.read_bytes()
    expected = ['original-private-log', 'replacement-private-log', 'plain']
    s.lp.kill(); s.lp.wait(timeout=10); services('logs')
    s.kp.kill(); s.kp.wait(timeout=10); services('kms')
    assert messages(read(s.api)) == expected
    result = execute(s.api, 'application', 'fields @message | sort @timestamp asc')
    assert [r['@message'] for r in result] == expected
    assert s.api.get_log_record(logRecordPointer=result[0]['@ptr'])['logRecord']['@message'] == expected[0]
    assert messages(s.api.filter_log_events(logGroupName='application', filterPattern='replacement')) == expected[1:2]
    assert expected[0] in cli(s.api.meta.endpoint_url, 'logs', 'tail', 'application', '--since', '1h')
    aggregate = wait(s.api, query(s.api, 'application', 'filter @message like /private/ | stats count(*) as total, latest(@message) as last'))
    assert rows(aggregate) == [{'total': '2', 'last': 'replacement-private-log'}]
    assert aggregate['statistics']['recordsMatched'] == 2


def test_missing_key_retries_queries_and_recovers_after_restart(encrypted, services):
    s = encrypted
    write(s)
    s.kp.kill(); s.kp.wait(timeout=10)
    for operation in [lambda: write(s, ['uncommitted']), lambda: read(s.api)]:
        with pytest.raises(ClientError): operation()
    identifier = query(s.api, 'application')
    time.sleep(.3)
    assert s.api.get_query_results(queryId=identifier)['status'] in ['Scheduled', 'Running']
    assert s.api.describe_log_groups()['logGroups'][0]['kmsKeyId'] == s.key
    with sqlite3.connect(s.ld) as db:
        assert db.execute('SELECT count(*) FROM logs_events').fetchone()[0] == 1
    s.lp.kill(); s.lp.wait(timeout=10); services('logs')
    services('kms')
    assert rows(wait(s.api, identifier))[0]['@message'] == 'secret-event'
    publish(s.root, {})
    with pytest.raises(ClientError, match='ServiceDisabled'): read(s.api)
    s.api.disassociate_kms_key(logGroupName='application')
    write(s, ['plain-without-kms'], int(time.time()*1000))
    publish(s.root, services.endpoints)
    assert messages(read(s.api)) == ['secret-event', 'plain-without-kms']


def test_filtered_page_and_byte_limits_ignore_keys_outside_consumed_page(encrypted):
    s = encrypted
    stamp = int(time.time()*1000)-10000
    write(s, ['matching'], stamp)
    second = s.kms.create_key()['KeyMetadata']['Arn']
    s.api.associate_kms_key(logGroupName='application', kmsKeyId=second)
    write(s, ['other'], stamp+1)
    s.kms.disable_key(KeyId=second)
    assert messages(read(s.api, limit=1)) == ['matching']
    assert messages(s.api.filter_log_events(logGroupName='application', filterPattern='matching', limit=1)) == ['matching']
    with pytest.raises(ClientError, match='InvalidParameterException'): read(s.api)
    assert wait(s.api, query(s.api, 'application'), status='Failed')['results'] == []
    s.api.associate_kms_key(logGroupName='application', kmsKeyId=s.key)
    s.api.create_log_stream(logGroupName='application', logStreamName='large')
    big = 'x'*(1048576-26)
    put(s.api, 'application', [big], start=stamp, stream='large')
    s.kms.enable_key(KeyId=second)
    s.api.associate_kms_key(logGroupName='application', kmsKeyId=second)
    put(s.api, 'application', ['unread'], start=stamp+1, stream='large')
    s.kms.disable_key(KeyId=second)
    page = s.api.get_log_events(logGroupName='application', logStreamName='large', startFromHead=True)
    assert messages(page) == [big]
    with pytest.raises(ClientError, match='InvalidParameterException'):
        s.api.get_log_events(logGroupName='application', logStreamName='large', startFromHead=True, nextToken=page['nextForwardToken'])


def test_concurrent_writers_and_ten_thousand_event_encrypted_batch(encrypted):
    s = encrypted
    stamp = int(time.time()*1000)-20000
    write(s, [str(i) for i in range(10000)], stamp)
    assert messages(read(s.api)) == [str(i) for i in range(10000)]
    result = wait(s.api, query(s.api, 'application', 'fields @message | filter @message = "9999"'))
    assert rows(result)[0]['@message'] == '9999'
    assert result['statistics']['recordsScanned'] == 10000
    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(lambda i: write(s, ['concurrent-'+str(i)], stamp+10000+i), range(24)))
    assert messages(read(s.api, startTime=stamp+10000)) == ['concurrent-'+str(i) for i in range(24)]
    with sqlite3.connect(s.ld) as db:
        assert db.execute('SELECT count(*),count(DISTINCT encryption_id) FROM logs_events').fetchone() == (10024,10024)


def test_delayed_key_change_preserves_tags_and_rejects_stale_association(encrypted, services):
    s = encrypted
    second = s.kms.create_key()['KeyMetadata']['Arn']
    with cw_delay(s, services, 'DescribeKey', service='kms', first_only=True) as (entered, release, _):
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(s.api.associate_kms_key, logGroupName='application', kmsKeyId=second)
            assert entered.wait(10)
            s.api.tag_log_group(logGroupName='application', tags={'team':'concurrent'})
            s.api.disassociate_kms_key(logGroupName='application')
            release.set()
            with pytest.raises(ClientError, match='OperationAbortedException'): future.result(timeout=10)
    assert s.api.list_tags_log_group(logGroupName='application')['tags'] == {'team':'concurrent'}
    assert 'kmsKeyId' not in s.api.describe_log_groups()['logGroups'][0]


@pytest.mark.parametrize('change', ['key', 'retention', 'stream', 'group'])
def test_encryption_revalidates_configuration_and_resource_identity(encrypted, services, change):
    s = encrypted
    second = s.kms.create_key()['KeyMetadata']['Arn']
    with cw_delay(s, services, 'EncryptLogEvents', service='kms', first_only=True) as (entered, release, _):
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(write, s)
            assert entered.wait(10)
            assert s.api.describe_log_streams(logGroupName='application')['logStreams']
            if change == 'key': s.api.associate_kms_key(logGroupName='application', kmsKeyId=second)
            elif change == 'retention': s.api.put_retention_policy(logGroupName='application', retentionInDays=7)
            elif change == 'stream':
                s.api.delete_log_stream(logGroupName='application', logStreamName='app')
                s.api.create_log_stream(logGroupName='application', logStreamName='app')
            else:
                s.api.delete_log_group(logGroupName='application')
                setup(s.api, 'application')
            release.set()
            if change in ['group', 'stream']:
                with pytest.raises(ClientError, match='OperationAbortedException'): future.result(timeout=10)
            else: future.result(timeout=10)
    assert messages(read(s.api)) == ([] if change in ['group','stream'] else ['secret-event'])
    if change == 'key':
        with sqlite3.connect(s.ld) as db: assert db.execute('SELECT kms_key FROM logs_events').fetchone()[0] == second


@pytest.mark.parametrize('change', ['ciphertext', 'context', 'delete'])
def test_delayed_decryption_rechecks_stored_event(encrypted, services, change):
    s = encrypted
    write(s, ['first', 'second'])
    with cw_delay(s, services, 'DecryptLogEvents', service='kms', first_only=True) as (entered, release, _):
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(read, s.api)
            assert entered.wait(10)
            if change == 'delete': s.api.delete_log_group(logGroupName='application')
            else:
                with sqlite3.connect(s.ld) as db:
                    if change == 'context': db.execute('UPDATE logs_events SET timestamp=timestamp+100')
                    else: db.execute('UPDATE logs_events SET ciphertext=(SELECT ciphertext FROM logs_events ORDER BY id DESC LIMIT 1) WHERE id=(SELECT min(id) FROM logs_events)')
            release.set()
            with pytest.raises(ClientError, match='ResourceNotFoundException' if change == 'delete' else 'InvalidParameterException'):
                future.result(timeout=10)


def test_failed_encryption_response_and_storage_write_leave_no_events(encrypted, services):
    s = encrypted
    with cw_delay(s, services, 'EncryptLogEvents', service='kms', lose=True) as (_, release, _):
        release.set()
        with pytest.raises(ClientError): write(s)
    with sqlite3.connect(s.ld) as db:
        assert db.execute('SELECT count(*) FROM logs_events').fetchone()[0] == 0
        db.execute("CREATE TRIGGER refuse_event BEFORE INSERT ON logs_events WHEN (SELECT count(*) FROM logs_events)=1 BEGIN SELECT RAISE(ABORT,'failed event'); END")
    with pytest.raises(ClientError): write(s, ['first','second'])
    with sqlite3.connect(s.ld) as db:
        assert db.execute('SELECT count(*) FROM logs_events').fetchone()[0] == 0
        assert db.execute("SELECT json_extract(document,'$.lastIngestionTime') FROM logs_streams").fetchone()[0] is None
        db.execute('DROP TRIGGER refuse_event')
    write(s, ['retry'])
    assert messages(read(s.api)) == ['retry']


def test_remote_validation_and_private_crypto_preserve_public_limits(encrypted):
    s = encrypted
    other = service(s.kms.meta.endpoint_url, 'kms', account='111111111111').create_key()['KeyMetadata']['Arn']
    wrong = s.kms.create_key(KeySpec='ECC_NIST_P256', KeyUsage='SIGN_VERIFY')['KeyMetadata']['Arn']
    for key in [other, wrong, s.key+'missing']:
        with pytest.raises(ClientError, match='InvalidParameterException'):
            s.api.associate_kms_key(logGroupName='application', kmsKeyId=key)
    assert s.api.describe_log_groups()['logGroups'][0]['kmsKeyId'] == s.key
    with pytest.raises(ClientError): s.kms.encrypt(KeyId=s.key, Plaintext=b'x'*4097)
    context = {'aws:logs:arn':'arn:aws:logs:us-east-1:111111111111:log-group:application', 'StreamId':'00000000-0000-0000-0000-000000000000', 'EventId':'00000000-0000-0000-0000-000000000000', 'Timestamp':'1', 'Ingested':'1'}
    response = requests.post(s.kms.meta.endpoint_url, headers={'x-amz-target':'AwsEmulatedKms.EncryptLogEvents'}, json={'Records':[{'KeyId':s.key,'Plaintext':base64.b64encode(b'private').decode(),'EncryptionContext':context}]}, timeout=10)
    assert response.status_code == 400, response.text
    assert 'ValidationException' in response.text


def test_separate_native_lambda_capture_subscriptions_and_metrics(encrypted, services):
    from test_lambda_native import native_create
    from test_lambda_runtime import invoke
    from test_logs_subscriptions import subscribe, records
    from test_logs_metrics import definition, points
    from test_kinesis import create
    import gzip
    s = encrypted
    _, ke, _ = services('kinesis'); kinesis = service(ke, 'kinesis')
    _, ce, _ = services('cloudwatch'); metrics = service(ce, 'cloudwatch')
    _, le, ld = services('lambda', '--docker', '/nonexistent/docker'); functions = service(le, 'lambda')
    destination = create(kinesis, 'destination', count=1)['StreamARN']
    subscribe(s.api, destination, pattern='ERROR')
    s.api.put_metric_filter(**definition())
    native_create(functions, 'encrypted-output', "def handler(event, context):\n print('ERROR encrypted-native-output', flush=True)\n return 'ok'\n", LoggingConfig={'LogGroup':'application'})
    s.kms.disable_key(KeyId=s.key)
    assert invoke(functions, 'encrypted-output')[1] == 'ok'
    until(lambda: pending(ld) > 0)
    with sqlite3.connect(s.ld) as db:
        for table in ['logs_events','logs_subscription_pending','logs_metric_pending']:
            assert db.execute('SELECT count(*) FROM '+table).fetchone()[0] == 0
    s.kms.enable_key(KeyId=s.key)
    until(lambda: any('encrypted-native-output' in message for message in messages(s.api.filter_log_events(logGroupName='application'))))
    payload = json.loads(gzip.decompress(records(kinesis)[0]['Data']))
    assert len(payload['logEvents']) == 1 and 'ERROR encrypted-native-output' in payload['logEvents'][0]['message']
    until(lambda: sum(v['Sum'] for v in points(metrics)) == 1)
    with sqlite3.connect(s.ld) as db:
        assert db.execute("SELECT count(*) FROM logs_events WHERE message!='' OR ciphertext IS NULL OR kms_remote!=1").fetchone()[0] == 0
    functions.delete_function(FunctionName='encrypted-output')


def test_remote_key_ownership_survives_adding_kms_and_removing_discovery(encrypted, services):
    s = encrypted
    combined = os.environ.get('AWS_MOCK_LOGS_FULL_BINARY')
    if not combined: pytest.skip('Set AWS_MOCK_LOGS_FULL_BINARY for module ownership coverage')
    write(s)
    s.lp.terminate(); s.lp.wait(timeout=10)
    # Use the same Logs database and port but a multi-service executable.
    import subprocess
    directory = s.ld.parent
    with (directory/'combined.log').open('w') as output:
        process = subprocess.Popen([combined, '--bind', s.api.meta.endpoint_url.removeprefix('http://'), '--data', str(s.ld), '--service-endpoints', str(s.root/'endpoints.json')], stdout=output, stderr=output)
    try:
        def ready():
            assert process.poll() is None, (directory/'combined.log').read_text()
            try: return requests.get(s.api.meta.endpoint_url+'/health', timeout=1).status_code == 200
            except requests.RequestException: return False
        until(ready)
        assert messages(read(s.api)) == ['secret-event']
        s.api.disassociate_kms_key(logGroupName='application')
        s.api.associate_kms_key(logGroupName='application', kmsKeyId=s.key)
        write(s, ['still-remote'], int(time.time()*1000))
        with sqlite3.connect(s.ld) as db:
            assert db.execute('SELECT min(kms_remote) FROM logs_events').fetchone()[0] == 1
        from test_lambda_native import native_create
        from test_lambda_runtime import invoke
        functions = service(s.api.meta.endpoint_url, 'lambda')
        native_create(functions, 'colocated-private-output', "def handler(event, context):\n print('colocated-encrypted-output', flush=True)\n return 'ok'\n", LoggingConfig={'LogGroup':'application'})
        assert invoke(functions, 'colocated-private-output')[1] == 'ok'
        until(lambda: any('colocated-encrypted-output' in message for message in messages(s.api.filter_log_events(logGroupName='application'))))
        functions.delete_function(FunctionName='colocated-private-output')
        s.kms.disable_key(KeyId=s.key)
        with pytest.raises(ClientError, match='InvalidParameterException'): read(s.api)
        s.kms.enable_key(KeyId=s.key)
    finally:
        process.terminate(); process.wait(timeout=20)
    process, _, _ = services('logs', discovery=False)
    with pytest.raises(ClientError, match='ServiceDisabled'): read(s.api)
    with pytest.raises(ClientError, match='ServiceDisabled'): write(s)
    process.terminate(); process.wait(timeout=20); services('logs')
    assert messages(read(s.api)) == ['secret-event','still-remote']


def test_local_key_ownership_survives_module_removal(emulator, services, tmp_path):
    combined = os.environ.get('AWS_MOCK_LOGS_FULL_BINARY')
    source = os.environ.get('AWS_MOCK_LOGS_BINARY')
    if not combined or not source: pytest.skip('Set combined and Logs-only executables')
    _, ke, _ = services('kms')
    process, endpoint, database = emulator('--service-endpoints', str(tmp_path/'endpoints.json'), executable=combined)
    api, kms = client(endpoint), service(endpoint, 'kms')
    key = create_group(api, kms)
    put(api, 'application', ['local-history'])
    process.terminate(); process.wait(timeout=20)
    process, _, _ = emulator(executable=source)
    with pytest.raises(ClientError, match='NotImplemented'): read(api)
    with pytest.raises(ClientError, match='NotImplemented'): api.associate_kms_key(logGroupName='application', kmsKeyId=key)
    with pytest.raises(ClientError, match='NotFoundException'): service(ke, 'kms').describe_key(KeyId=key)
    process.terminate(); process.wait(timeout=20); emulator(executable=combined)
    assert messages(read(api)) == ['local-history']


def test_cancelled_insights_cannot_publish_after_delayed_decryption(encrypted, services):
    s = encrypted
    write(s, ['cancelled-private-query'])
    with cw_delay(s, services, 'DecryptLogEvents', service='kms', first_only=True) as (entered, release, _):
        identifier = query(s.api, 'application')
        assert entered.wait(10)
        assert s.api.stop_query(queryId=identifier)['success']
        assert s.api.describe_log_groups()['logGroups'][0]['kmsKeyId'] == s.key
        release.set()
    assert wait(s.api, identifier, status='Cancelled')['results'] == []
    assert execute(s.api, 'application', 'fields @message')[0]['@message'] == 'cancelled-private-query'
    with sqlite3.connect(s.ld) as db:
        assert db.execute('SELECT count(*) FROM logs_query_results WHERE query_id=?', [identifier]).fetchone()[0] == 0


def test_issued_credentials_resolve_before_remote_kms_access(services):
    from test_discovered_credentials import issuer, api as authenticated, ACCOUNT
    _, iam, _, _, credentials = issuer(services)
    iam.put_user_policy(UserName='developer',PolicyName='logs',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':'logs:*','Resource':'*'}]}))
    _, ke, _ = services('kms'); kms = service(ke, 'kms', account=ACCOUNT)
    _, le, _ = services('logs'); api = authenticated('logs', le, credentials)
    create_group(api, kms)
    put(api, 'application', ['scoped-private-event'])
    assert messages(read(api)) == ['scoped-private-event']
    assert execute(api, 'application', 'fields @message')[0]['@message'] == 'scoped-private-event'
    iam.update_access_key(UserName='developer', AccessKeyId=credentials['AccessKeyId'], Status='Inactive')
    with pytest.raises(ClientError, match='InvalidClientTokenId'): read(api)
    iam.update_access_key(UserName='developer', AccessKeyId=credentials['AccessKeyId'], Status='Active')
    assert messages(read(api)) == ['scoped-private-event']


def test_legacy_encrypted_database_keeps_local_key_ownership(emulator, services, tmp_path):
    legacy = os.environ.get('AWS_MOCK_LOGS_LEGACY_KMS_BINARY')
    combined = os.environ.get('AWS_MOCK_LOGS_FULL_BINARY')
    if not legacy or not combined: pytest.skip('Set old and current combined executables for schema migration coverage')
    process, endpoint, database = emulator(executable=legacy)
    api, kms = client(endpoint), service(endpoint, 'kms')
    key = create_group(api, kms)
    put(api, 'application', ['legacy-encrypted-history'])
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT 1 FROM pragma_table_info('logs_groups') WHERE name='kms_remote'").fetchone()
        ciphertext = db.execute('SELECT ciphertext FROM logs_events').fetchone()[0]
    process.terminate(); process.wait(timeout=20)
    _, ke, _ = services('kms')
    emulator('--service-endpoints', str(tmp_path/'endpoints.json'), executable=combined)
    assert messages(read(api)) == ['legacy-encrypted-history']
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT ciphertext,kms_remote FROM logs_events').fetchone() == (ciphertext,0)
        assert db.execute('SELECT kms_remote FROM logs_groups').fetchone()[0] == 0
    with pytest.raises(ClientError, match='NotFoundException'): service(ke, 'kms').describe_key(KeyId=key)
    put(api, 'application', ['new-local-history'], start=int(time.time()*1000))
    assert messages(read(api)) == ['legacy-encrypted-history','new-local-history']
