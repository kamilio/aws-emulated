"""Pipes stream sources retain source ownership and durable delivery decisions."""
import base64
import json
import os
import sqlite3
import time
import uuid
from types import SimpleNamespace

import pytest
import requests

from test_discovered_logs import services
from test_pipes import client, queue, create, receive, until, ROLE
from test_kinesis import create as create_stream
from test_dynamodb import table
from test_service_discovery import publish


@pytest.fixture(params=['kinesis', 'dynamodb'])
def kind(request):
    return request.param


@pytest.fixture(params=['combined', 'independent'])
def stream(request, kind, services, emulator, tmp_path):
    s = SimpleNamespace(kind=kind, root=tmp_path, independent=request.param == 'independent')
    if s.independent:
        s.process, endpoint, s.database = services('pipes')
        s.source_process, source_endpoint, s.source_database = services(kind)
        _, queue_endpoint, _ = services('sqs')
        def restart():
            s.process.kill(); s.process.wait(timeout=10)
            s.process = services('pipes')[0]
    else:
        binary = os.environ.get('AWS_MOCK_PIPES_STREAMS_BINARY')
        if not binary: pytest.skip('Set AWS_MOCK_PIPES_STREAMS_BINARY')
        s.process, endpoint, s.database = emulator(executable=binary)
        source_endpoint = queue_endpoint = endpoint
        s.source_database = s.database
        def restart():
            s.process.kill(); s.process.wait(timeout=10)
            s.process = emulator(executable=binary)[0]
    s.restart = restart
    s.api = client(endpoint)
    s.source = client(source_endpoint, kind)
    s.sqs = client(queue_endpoint, 'sqs')
    s.key = 'KinesisStreamParameters' if kind == 'kinesis' else 'DynamoDBStreamParameters'
    s.path = '$.data.value' if kind == 'kinesis' else '$.dynamodb.NewImage.pk.S'
    s.arn = (create_stream(s.source, 'events', count=1)['StreamARN'] if kind == 'kinesis' else
             table(s.source, 'events', StreamSpecification={'StreamEnabled': True, 'StreamViewType': 'NEW_AND_OLD_IMAGES'})['LatestStreamArn'])
    def write(value, group='group'):
        if kind == 'kinesis':
            return int(s.source.put_record(StreamName='events', PartitionKey='same', Data=json.dumps({'value': value, 'group': group}).encode())['SequenceNumber'])
        item = {'pk': {'S': value}, 'group': {'S': group}}
        s.source.put_item(TableName='events', Item=item)
        with sqlite3.connect(s.source_database) as db:
            return db.execute('SELECT max(seq) FROM dynamodb_stream_records').fetchone()[0]
    s.write = write
    return s


def start(s, target, **parameters):
    return create(s.api, s.arn, target, SourceParameters={s.key: {'StartingPosition': 'TRIM_HORIZON', **parameters}},
                  TargetParameters={'InputTemplate': '<' + s.path + '>'})


def shards(s):
    with sqlite3.connect(s.database) as db:
        return [json.loads(row[0]) for row in db.execute('SELECT document FROM pipe_stream_shards')]


def settled(s, seq):
    until(lambda: any(d['after'] >= seq and d['pending'] is None for d in shards(s)))


def bodies(s, url, count):
    result = []
    def read():
        result.extend(m['Body'] for m in receive(s.sqs, url))
        return result if len(result) >= count else None
    return until(read)


def value(s, event):
    return (json.loads(base64.b64decode(event['data']))['value'] if s.kind == 'kinesis' else
            event['dynamodb']['NewImage']['pk']['S'])


def test_trim_filter_templates_restart_and_no_body_copies(stream, services):
    s = stream
    url, target = queue(s.sqs, 'target')
    s.write('drop'); seq = s.write('keep-sensitive-payload')
    pattern = {'data': {'value': [{'prefix': 'keep'}]}} if s.kind == 'kinesis' else {'dynamodb': {'NewImage': {'pk': {'S': [{'prefix': 'keep'}]}}}}
    create(s.api, s.arn, target, SourceParameters={s.key: {'StartingPosition': 'TRIM_HORIZON'}, 'FilterCriteria': {'Filters': [{'Pattern': json.dumps(pattern)}]}},
           TargetParameters={'InputTemplate': '<' + s.path + '>'})
    assert bodies(s, url, 1) == ['keep-sensitive-payload']
    settled(s, seq)
    if s.independent:
        s.source_process.kill(); s.source_process.wait(timeout=10); services(s.kind)
        assert b'keep-sensitive-payload' not in s.database.read_bytes()
        with sqlite3.connect(s.database) as db:
            assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('kinesis_records','dynamodb_stream_records')").fetchall()
    s.restart()
    seq = s.write('keep-after-restart')
    assert bodies(s, url, 1) == ['keep-after-restart']
    settled(s, seq)
    assert not s.sqs.receive_message(QueueUrl=url, WaitTimeSeconds=1).get('Messages')


def test_latest_pin_survives_failed_initial_checkpoint_and_crash(stream):
    s = stream
    url, target = queue(s.sqs, 'target')
    s.write('before')
    with sqlite3.connect(s.database) as db:
        db.execute("CREATE TRIGGER refuse_initial BEFORE INSERT ON pipe_stream_shards BEGIN SELECT RAISE(FAIL,'initial checkpoint refused'); END")
    start(s, target, StartingPosition='LATEST')
    def pin():
        with sqlite3.connect(s.source_database) as db:
            row = db.execute('SELECT snapshot FROM stream_source_pins').fetchone()
            return row and row[0]
    snapshot = until(pin)
    seq = s.write('after-pin')
    until(lambda: 'Database operation failed' in s.api.describe_pipe(Name='pipe').get('StateReason', ''))
    s.api.stop_pipe(Name='pipe')
    s.restart()
    with sqlite3.connect(s.database) as db: db.execute('DROP TRIGGER refuse_initial')
    s.api.start_pipe(Name='pipe')
    assert bodies(s, url, 1) == ['after-pin']
    settled(s, seq)
    assert pin() == snapshot


def test_window_keeps_target_and_filter_snapshot_across_stop_update_restart(stream):
    s = stream
    first_url, first = queue(s.sqs, 'first'); second_url, second = queue(s.sqs, 'second')
    start(s, first, BatchSize=2, MaximumBatchingWindowInSeconds=300)
    s.write('old-batch')
    until(lambda: any(d['pending'] and d['pending']['admitted'] for d in shards(s)))
    s.api.stop_pipe(Name='pipe')
    s.api.update_pipe(Name='pipe', RoleArn=ROLE, Target=second,
                      SourceParameters={s.key: {'BatchSize': 1}, 'FilterCriteria': {'Filters': [{'Pattern': '{"eventName":["never"]}'}]}})
    s.restart()
    seq = s.write('same-snapshot')
    s.api.start_pipe(Name='pipe')
    assert bodies(s, first_url, 2) == ['old-batch', 'same-snapshot']
    settled(s, seq)
    seq = s.write('filtered-new-config'); settled(s, seq)
    assert not s.sqs.receive_message(QueueUrl=second_url).get('Messages')


def test_failed_batch_checkpoint_invokes_nothing(stream):
    s = stream
    url, target = queue(s.sqs, 'target')
    with sqlite3.connect(s.database) as db:
        db.execute("CREATE TRIGGER refuse_batch BEFORE UPDATE ON pipe_stream_shards WHEN json_type(NEW.document,'$.pending.end')='integer' BEGIN SELECT RAISE(FAIL,'checkpoint refused'); END")
    start(s, target); seq = s.write('durable-before-delivery')
    until(lambda: 'Database operation failed' in s.api.describe_pipe(Name='pipe').get('StateReason', ''))
    assert not s.sqs.receive_message(QueueUrl=url).get('Messages')
    with sqlite3.connect(s.database) as db: db.execute('DROP TRIGGER refuse_batch')
    assert bodies(s, url, 1) == ['durable-before-delivery']
    settled(s, seq)


def test_per_record_retry_exhaustion_and_dlq_outage_preserve_fresh_tail(stream):
    s = stream
    url, target = queue(s.sqs, 'target.fifo', FifoQueue='true', ContentBasedDeduplication='true')
    dlq = 'arn:aws:sqs:us-east-1:000000000000:dead'
    for text, group in [('first', 'ok'), ('poison', ''), ('last', 'ok')]: seq = s.write(text, group)
    group_path = '$.data.group' if s.kind == 'kinesis' else '$.dynamodb.NewImage.group.S'
    create(s.api, s.arn, target, SourceParameters={s.key: {'StartingPosition': 'TRIM_HORIZON', 'BatchSize': 10, 'MaximumRetryAttempts': 1, 'DeadLetterConfig': {'Arn': dlq}}},
           TargetParameters={'InputTemplate': '<' + s.path + '>', 'SqsQueueParameters': {'MessageGroupId': group_path}})
    assert bodies(s, url, 1) == ['first']
    until(lambda: any(d['pending'] and d['pending'].get('discard') for d in shards(s)))
    s.restart()
    dead_url, _ = queue(s.sqs, 'dead')
    dead = json.loads(bodies(s, dead_url, 1)[0])
    assert value(s, dead) == 'poison' and dead['eventSourceARN'] == s.arn
    assert bodies(s, url, 1) == ['last']
    settled(s, seq)
    assert not s.sqs.receive_message(QueueUrl=url, WaitTimeSeconds=1).get('Messages')


def test_age_discards_only_expired_record(stream):
    s = stream
    url, target = queue(s.sqs, 'target'); dead_url, dead = queue(s.sqs, 'dead')
    s.write('fresh-first'); old = s.write('expired'); seq = s.write('fresh-last')
    relation, timestamp = ('kinesis_records', 'arrival') if s.kind == 'kinesis' else ('dynamodb_stream_records', 'created')
    with sqlite3.connect(s.source_database) as db: db.execute(f'UPDATE {relation} SET {timestamp}=? WHERE seq=?', (time.time()-120, old))
    start(s, target, MaximumRecordAgeInSeconds=60, DeadLetterConfig={'Arn': dead})
    assert value(s, json.loads(bodies(s, dead_url, 1)[0])) == 'expired'
    assert bodies(s, url, 2) == ['fresh-first', 'fresh-last']
    settled(s, seq)


def test_delete_releases_source_pin_and_preserves_source_records(stream):
    s = stream
    url, target = queue(s.sqs, 'target')
    start(s, target, BatchSize=10, MaximumBatchingWindowInSeconds=300)
    s.write('retained')
    until(lambda: any(d['pending'] and d['pending']['admitted'] for d in shards(s)))
    s.api.delete_pipe(Name='pipe')
    def released():
        with sqlite3.connect(s.source_database) as db:
            return db.execute('SELECT count(*) FROM stream_source_pins WHERE snapshot IS NULL').fetchone()[0] == 1
    until(released)
    assert not shards(s)
    start(s, target)
    assert bodies(s, url, 1) == ['retained']


def private(s, action, body, account='000000000000', region='us-east-1'):
    namespace = 'AwsEmulatedKinesis' if s.kind == 'kinesis' else 'AwsEmulatedDynamoDb'
    response = requests.post(s.source.meta.endpoint_url, json={'SourceARN': s.arn, **body}, headers={
        'x-amz-target': namespace + '.' + action,
        'authorization': f'AWS4-HMAC-SHA256 Credential={account}/19700101/{region}/{s.kind}/aws4_request, SignedHeaders=host, Signature=local'}, timeout=10)
    return response.status_code, response.json()


def test_source_pin_is_scoped_idempotent_and_cannot_be_resurrected(stream):
    s = stream; s.write('before')
    request = {'Reader': str(uuid.uuid4()), 'StartingPosition': 'LATEST'}
    status, original = private(s, 'GetPipeSource', request); assert status == 200, original
    s.write('after')
    assert private(s, 'GetPipeSource', request) == (200, original)
    assert private(s, 'GetPipeSource', {**request, 'StartingPosition': 'TRIM_HORIZON'})[0] == 400
    for options in [{'account': '111122223333'}, {'region': 'us-west-2'}]:
        assert private(s, 'ReleasePipeSource', request, **options)[0] == 400
    assert private(s, 'ReleasePipeSource', request)[0] == 200
    assert private(s, 'GetPipeSource', request)[0] == 400
    assert private(s, 'ReleasePipeSource', request)[0] == 200


def test_kinesis_resharding_drains_parent_before_children(stream):
    s = stream
    if s.kind != 'kinesis': pytest.skip('Kinesis resharding')
    url, target = queue(s.sqs, 'target')
    s.write('parent')
    parent = s.source.list_shards(StreamARN=s.arn)['Shards'][0]['ShardId']
    s.source.split_shard(StreamName='events', ShardToSplit=parent, NewStartingHashKey=str(2**127))
    children = [shard for shard in s.source.list_shards(StreamARN=s.arn)['Shards'] if shard.get('ParentShardId') == parent]
    assert len(children) == 2
    for index, child in enumerate(children):
        s.source.put_record(StreamName='events', PartitionKey='same', ExplicitHashKey=child['HashKeyRange']['StartingHashKey'], Data=json.dumps({'value': 'child-'+str(index)}).encode())
    start(s, target, BatchSize=1)
    result = bodies(s, url, 3)
    assert result[0] == 'parent' and set(result[1:]) == {'child-0', 'child-1'}
    until(lambda: any(d['finished'] for d in shards(s)))
    s.source.merge_shards(StreamName='events', ShardToMerge=children[0]['ShardId'], AdjacentShardToMerge=children[1]['ShardId'])
    s.write('merged')
    assert bodies(s, url, 1) == ['merged']
    s.restart()
    assert not s.sqs.receive_message(QueueUrl=url, WaitTimeSeconds=1).get('Messages')


def test_failed_success_checkpoint_replays_instead_of_skipping(stream):
    s = stream
    url, target = queue(s.sqs, 'target')
    with sqlite3.connect(s.database) as db:
        db.execute("CREATE TRIGGER refuse_success BEFORE UPDATE ON pipe_stream_shards WHEN json_extract(NEW.document,'$.after')>json_extract(OLD.document,'$.after') BEGIN SELECT RAISE(FAIL,'success checkpoint refused'); END")
    start(s, target); seq = s.write('at-least-once')
    assert bodies(s, url, 1) == ['at-least-once']
    until(lambda: 'Database operation failed' in s.api.describe_pipe(Name='pipe').get('StateReason', ''))
    s.api.stop_pipe(Name='pipe'); s.restart()
    with sqlite3.connect(s.database) as db: db.execute('DROP TRIGGER refuse_success')
    s.api.start_pipe(Name='pipe')
    assert 'at-least-once' in bodies(s, url, 1)
    settled(s, seq)


def test_source_outage_during_delete_retains_cleanup_driver(stream, services):
    s = stream
    if not s.independent: pytest.skip('Independent source outage')
    url, target = queue(s.sqs, 'target')
    start(s, target); seq = s.write('before'); bodies(s, url, 1); settled(s, seq)
    s.source_process.kill(); s.source_process.wait(timeout=10)
    s.api.delete_pipe(Name='pipe')
    s.restart()
    time.sleep(.3)
    with sqlite3.connect(s.database) as db: assert db.execute('SELECT count(*) FROM pipe_batches').fetchone()[0] == 1
    services(s.kind)
    def cleaned():
        with sqlite3.connect(s.database) as db: return not db.execute('SELECT 1 FROM pipe_batches').fetchone()
    until(cleaned)
    with sqlite3.connect(s.source_database) as db: assert db.execute('SELECT snapshot FROM stream_source_pins').fetchone()[0] is None


@pytest.mark.parametrize('action', ['GetPipeSource', 'GetLambdaSource'])
def test_delete_racing_source_initialization_releases_pin(stream, action):
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    s = stream
    if not s.independent: pytest.skip('Independent source race')
    observed = threading.Event(); release = threading.Event()
    class Proxy(BaseHTTPRequestHandler):
        def log_message(self, *args): pass
        def do_POST(self):
            body = self.rfile.read(int(self.headers['Content-Length']))
            response = requests.post(s.source.meta.endpoint_url, data=body, headers={k: v for k, v in self.headers.items() if k.lower() not in ('host', 'content-length')}, timeout=10)
            if self.headers.get('x-amz-target', '').endswith('.'+action):
                observed.set(); assert release.wait(10)
            self.send_response(response.status_code)
            self.send_header('Content-Length', str(len(response.content))); self.end_headers()
            self.wfile.write(response.content)
    server = ThreadingHTTPServer(('127.0.0.1', 0), Proxy)
    worker = threading.Thread(target=server.serve_forever, daemon=True); worker.start()
    endpoints = json.loads((s.root/'endpoints.json').read_text())['services']
    publish(s.root, {**endpoints, s.kind: f'http://127.0.0.1:{server.server_port}'})
    try:
        url, target = queue(s.sqs, 'target')
        start(s, target)
        assert observed.wait(10)
        s.api.delete_pipe(Name='pipe')
        release.set()
        def cleaned():
            with sqlite3.connect(s.database) as db: return not db.execute('SELECT 1 FROM pipe_batches').fetchone()
        until(cleaned)
        with sqlite3.connect(s.source_database) as db: assert db.execute('SELECT snapshot FROM stream_source_pins').fetchone()[0] is None
        assert not s.sqs.receive_message(QueueUrl=url).get('Messages')
    finally:
        release.set(); server.shutdown(); server.server_close(); worker.join(timeout=5)


@pytest.mark.parametrize('mode', ['batch', 'scalar_enrichment', 'enrichment_failure'])
def test_native_lambda_batch_and_enrichment(stream, services, mode):
    from test_lambda import deployment
    s = stream
    if not s.independent: pytest.skip('Independent native Lambda workload')
    _, endpoint, _ = services('lambda', '--docker', '/usr/bin/false')
    functions = client(endpoint, 'lambda')
    audit_url, _ = queue(s.sqs, 'audit'); dead_url, dead = queue(s.sqs, 'dead')
    source = '''import boto3,json,os
def handler(event, context):
 boto3.client('sqs').send_message(QueueUrl=os.environ['AUDIT'],MessageBody=json.dumps(event))
 return {}
'''
    target = functions.create_function(FunctionName='target', Runtime='python3.12', Handler='app.handler', Role=ROLE,
        Code={'ZipFile': deployment(source)}, Environment={'Variables': {'AUDIT': audit_url}})['FunctionArn']
    options = {}
    if mode != 'batch':
        source = 'def handler(event, context):\n assert isinstance(event, list) and len(event)==2\n '
        source += ('return {"data":"eyJ4IjoxfQ==", "count":len(event)}\n' if mode == 'scalar_enrichment' else 'raise ValueError("failed enrichment")\n')
        options['Enrichment'] = functions.create_function(FunctionName='enrich', Runtime='python3.12', Handler='app.handler', Role=ROLE,
            Code={'ZipFile': deployment(source)})['FunctionArn']
    s.write('one'); seq = s.write('two')
    create(s.api, s.arn, target, SourceParameters={s.key: {'StartingPosition': 'TRIM_HORIZON', 'BatchSize': 2, 'DeadLetterConfig': {'Arn': dead}}}, **options)
    if mode == 'enrichment_failure':
        records = json.loads(bodies(s, dead_url, 1)[0]); assert isinstance(records, list)
        assert [value(s, event) for event in records] == ['one', 'two']
        assert not s.sqs.receive_message(QueueUrl=audit_url).get('Messages')
    else:
        event = json.loads(bodies(s, audit_url, 1)[0])
        if mode == 'scalar_enrichment': assert event == [{'data': 'eyJ4IjoxfQ==', 'count': 2}]
        else:
            assert [value(s, record) for record in event['Records']] == ['one', 'two']
            if s.kind == 'kinesis':
                assert all('kinesis' not in record and record['invokeIdentityArn'] == ROLE for record in event['Records'])
    settled(s, seq)


def test_stream_validation_and_immutable_start_position(stream):
    s = stream
    _, target = queue(s.sqs, 'target')
    headers = {'authorization': 'AWS4-HMAC-SHA256 Credential=000000000000/19700101/us-east-1/pipes/aws4_request, SignedHeaders=host, Signature=local'}
    for parameters in [{'ParallelizationFactor': 0}, {'BatchSize': 10001}, {'MaximumRetryAttempts': -2},
                       {'MaximumRecordAgeInSeconds': 604801}, {'StartingPosition': 'WRONG'},
                       {'StartingPosition': 'AT_TIMESTAMP'}, {'StartingPositionTimestamp': time.time()}]:
        response = requests.post(s.api.meta.endpoint_url+'/v1/pipes/pipe', headers=headers,
            json={'Source': s.arn, 'Target': target, 'RoleArn': ROLE,
                  'SourceParameters': {s.key: {'StartingPosition': 'TRIM_HORIZON', **parameters}}}, timeout=10)
        assert response.status_code == 400, response.text
        assert response.headers['x-amzn-errortype'] == 'ValidationException', response.headers
    start(s, target, StartingPosition='LATEST', ParallelizationFactor=4, OnPartialBatchItemFailure='AUTOMATIC_BISECT')
    s.api.stop_pipe(Name='pipe')
    response = requests.put(s.api.meta.endpoint_url+'/v1/pipes/pipe', headers=headers,
        json={'RoleArn': ROLE, 'SourceParameters': {s.key: {'StartingPosition': 'TRIM_HORIZON'}}}, timeout=10)
    assert response.status_code == 400 and 'Starting position cannot be updated' in response.text, response.text
    s.api.update_pipe(Name='pipe', RoleArn=ROLE, SourceParameters={s.key: {'BatchSize': 5}})
    assert s.api.describe_pipe(Name='pipe')['SourceParameters'][s.key]['StartingPosition'] == 'LATEST'


def test_kinesis_timestamp_and_source_replacement(stream):
    s = stream
    if s.kind != 'kinesis': pytest.skip('Kinesis timestamps and immutable stream ARN')
    url, target = queue(s.sqs, 'target')
    old = s.write('old')
    with sqlite3.connect(s.source_database) as db: db.execute('UPDATE kinesis_records SET arrival=? WHERE seq=?', (time.time()-120, old))
    seq = s.write('new')
    start(s, target, StartingPosition='AT_TIMESTAMP', StartingPositionTimestamp=time.time()-60)
    assert bodies(s, url, 1) == ['new']; settled(s, seq)
    s.api.stop_pipe(Name='pipe')
    s.source.delete_stream(StreamName='events', EnforceConsumerDeletion=True)
    create_stream(s.source, 'events', count=1); s.write('replacement')
    s.api.start_pipe(Name='pipe')
    until(lambda: 'replaced' in s.api.describe_pipe(Name='pipe').get('StateReason', ''))
    assert not s.sqs.receive_message(QueueUrl=url).get('Messages')
    s.api.delete_pipe(Name='pipe')
    start(s, target)
    assert bodies(s, url, 1) == ['replacement']


def test_independent_encrypted_kinesis_source_recovers_key_outage(services):
    key_process, endpoint, _ = services('kms'); kms = client(endpoint, 'kms')
    source_process, endpoint, source_database = services('kinesis'); source = client(endpoint, 'kinesis')
    pipe_process, endpoint, database = services('pipes'); api = client(endpoint)
    _, endpoint, _ = services('sqs'); sqs = client(endpoint, 'sqs')
    key = kms.create_key()['KeyMetadata']['Arn']
    arn = create_stream(source, 'events', count=1)['StreamARN']
    source.start_stream_encryption(StreamName='events', EncryptionType='KMS', KeyId=key)
    secret = 'private-pipes-stream-payload'
    source.put_record(StreamName='events', PartitionKey='same', Data=json.dumps({'value': secret}).encode())
    kms.disable_key(KeyId=key)
    url, target = queue(sqs, 'target')
    create(api, arn, target, SourceParameters={'KinesisStreamParameters': {'StartingPosition': 'TRIM_HORIZON'}},
           TargetParameters={'InputTemplate': '<$.data.value>'})
    until(lambda: api.describe_pipe(Name='pipe').get('StateReason'))
    assert not sqs.receive_message(QueueUrl=url).get('Messages')
    for process, service in [(source_process, 'kinesis'), (pipe_process, 'pipes'), (key_process, 'kms')]:
        process.kill(); process.wait(timeout=10); services(service)
    kms.enable_key(KeyId=key)
    assert receive(sqs, url)[0]['Body'] == secret
    for path in [database, source_database]:
        assert secret.encode() not in path.read_bytes()
        assert base64.b64encode(secret.encode()) not in path.read_bytes()
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('kms_keys','kinesis_records')").fetchall()


def test_templates_decode_source_payload_once_and_preserve_enriched_data(services):
    from test_lambda import deployment
    _, endpoint, _ = services('pipes'); api = client(endpoint)
    _, endpoint, _ = services('sqs'); sqs = client(endpoint, 'sqs')
    _, endpoint, _ = services('lambda', '--docker', '/usr/bin/false'); functions = client(endpoint, 'lambda')
    source_url, source = queue(sqs, 'source'); target_url, target = queue(sqs, 'target')
    create(api, source, target, TargetParameters={'InputTemplate': '{"nested": "<$.body.value.inner>", "literal": <$.body.value>}'})
    sqs.send_message(QueueUrl=source_url, MessageBody=json.dumps({'value': '{"inner":"application-text"}'}))
    assert json.loads(receive(sqs, target_url)[0]['Body']) == {'nested': '', 'literal': '{"inner":"application-text"}'}
    api.delete_pipe(Name='pipe')
    function = functions.create_function(FunctionName='enrich', Runtime='python3.12', Handler='app.handler', Role=ROLE,
        Code={'ZipFile': deployment('def handler(event, context):\n return {"data":"eyJ4IjoxfQ=="}\n')})['FunctionArn']
    create(api, source, target, Enrichment=function, TargetParameters={'InputTemplate': '<$.data>'})
    sqs.send_message(QueueUrl=source_url, MessageBody='application base64')
    assert receive(sqs, target_url)[0]['Body'] == 'eyJ4IjoxfQ=='


def test_kinesis_lambda_batches_respect_six_mib_envelope(services):
    from test_lambda import deployment
    _, endpoint, _ = services('pipes'); api = client(endpoint)
    _, endpoint, _ = services('kinesis'); source = client(endpoint, 'kinesis')
    _, endpoint, _ = services('sqs'); sqs = client(endpoint, 'sqs')
    _, endpoint, _ = services('lambda', '--docker', '/usr/bin/false'); functions = client(endpoint, 'lambda')
    audit, _ = queue(sqs, 'audit')
    code = '''import boto3,json,os
def handler(event, context):
 boto3.client('sqs').send_message(QueueUrl=os.environ['AUDIT'],MessageBody=json.dumps({'count':len(event['Records']), 'bytes':len(json.dumps(event).encode())}))
 return {}
'''
    target = functions.create_function(FunctionName='target', Runtime='python3.12', Handler='app.handler', Role=ROLE,
        Code={'ZipFile': deployment(code)}, Environment={'Variables': {'AUDIT': audit}})['FunctionArn']
    arn = create_stream(source, 'events', count=1)['StreamARN']
    for index in range(6): source.put_record(StreamName='events', PartitionKey='same', Data=json.dumps({'index': index, 'padding': 'x'*900000}).encode())
    create(api, arn, target, SourceParameters={'KinesisStreamParameters': {'StartingPosition': 'TRIM_HORIZON', 'BatchSize': 100, 'MaximumBatchingWindowInSeconds': 1}})
    summaries = []
    def complete():
        summaries.extend(json.loads(message['Body']) for message in receive(sqs, audit))
        return sum(batch['count'] for batch in summaries) >= 6
    until(complete)
    assert [batch['count'] for batch in summaries] == [5, 1]
    assert all(batch['bytes'] <= 6*1024*1024 for batch in summaries)


def test_configuration_update_during_fresh_source_read_applies_to_new_records(stream,services):
    from test_autoscaling_discovered_tracking import cw_delay
    s=stream
    if not s.independent:pytest.skip('Independent source read race')
    old,old_target=queue(s.sqs,'old');new,new_target=queue(s.sqs,'new')
    with cw_delay(s,services,'ReadLambdaSource',service=s.kind,before=True,first_only=True) as (entered,release,_):
        start(s,old_target)
        assert entered.wait(10)
        s.api.update_pipe(Name='pipe',RoleArn=ROLE,Target=new_target)
        seq=s.write('published after update')
        release.set()
        assert bodies(s,new,1)==['published after update'];settled(s,seq)
        assert not s.sqs.receive_message(QueueUrl=old,WaitTimeSeconds=1).get('Messages')
