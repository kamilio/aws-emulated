"""AWS Pipes APIs and real queue delivery, including independent process recovery."""
import json
import os
import sqlite3
import time

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError

from test_discovered_logs import services
from test_service_discovery import publish
from test_lambda import deployment

ROLE = 'arn:aws:iam::000000000000:role/pipes'


def client(endpoint, service='pipes', account='test', region='us-east-1', validation=True):
    return boto3.client(service, endpoint_url=endpoint, aws_access_key_id=account,
                        aws_secret_access_key='test', region_name=region,
                        config=Config(retries={'max_attempts': 0}, read_timeout=20, parameter_validation=validation))


def until(check, timeout=20):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        result = check()
        if result: return result
        time.sleep(.05)
    raise AssertionError('Pipe did not make expected progress')


def queue(sqs, name, **attributes):
    url = sqs.create_queue(QueueName=name, Attributes=attributes)['QueueUrl']
    arn = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    return url, arn


def receive(sqs, url, timeout=20):
    result = until(lambda: sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10).get('Messages'), timeout)
    for message in result: sqs.delete_message(QueueUrl=url, ReceiptHandle=message['ReceiptHandle'])
    return result


def create(api, source, target, name='pipe', **kwargs):
    return api.create_pipe(Name=name, Source=source, Target=target, RoleArn=ROLE, **kwargs)


def pending(database):
    with sqlite3.connect(database) as db:
        return [json.loads(r[0]) for r in db.execute('SELECT document FROM pipe_batches')]


@pytest.fixture(params=['combined', 'independent'])
def stack(request, emulator, services):
    if request.param == 'combined':
        binary = os.environ.get('AWS_MOCK_PIPES_COMBINED_BINARY')
        if not binary: pytest.skip('Set AWS_MOCK_PIPES_COMBINED_BINARY')
        process, endpoint, database = emulator(executable=binary)
        def restart():
            process.kill(); process.wait(timeout=10)
            emulator(executable=binary)
        return client(endpoint), client(endpoint, 'sqs'), database, restart
    process, endpoint, database = services('pipes')
    queue_process, queue_endpoint, _ = services('sqs')
    def restart():
        process.kill(); process.wait(timeout=10)
        queue_process.kill(); queue_process.wait(timeout=10)
        services('pipes'); services('sqs')
    return client(endpoint), client(queue_endpoint, 'sqs'), database, restart


def test_control_scope_pagination_tags_restart(stack):
    api, sqs, database, restart = stack
    _, source = queue(sqs, 'source'); _, target = queue(sqs, 'target')
    for name in ['one', 'two', 'three']:
        result = create(api, source, target, name=name, DesiredState='STOPPED', Tags={'team': 'local'})
        assert result['CurrentState'] == 'STOPPED'
    arn = api.describe_pipe(Name='one')['Arn']
    api.tag_resource(resourceArn=arn, tags={'a': '1', 'b,comma': '2'})
    api.untag_resource(resourceArn=arn, tagKeys=['a', 'b,comma'])
    assert api.list_tags_for_resource(resourceArn=arn)['tags'] == {'team': 'local'}
    page = api.list_pipes(Limit=1, DesiredState='STOPPED')
    assert [p['Name'] for p in page['Pipes']] == ['one']
    assert 'SourceParameters' not in page['Pipes'][0]
    second = api.list_pipes(Limit=1, DesiredState='STOPPED', NextToken=page['NextToken'])
    assert second['Pipes'][0]['Name'] == 'three'
    with pytest.raises(ClientError, match='ValidationException'):
        api.list_pipes(NextToken=page['NextToken'], DesiredState='RUNNING')
    with pytest.raises(ClientError, match='ConflictException'): create(api, source, target, name='one')
    for isolated in [client(api.meta.endpoint_url, account='111122223333'), client(api.meta.endpoint_url, region='us-west-2')]:
        assert isolated.list_pipes()['Pipes'] == []
        with pytest.raises(ClientError, match='NotFoundException'): isolated.describe_pipe(Name='one')
    assert api.start_pipe(Name='one')['CurrentState'] == 'RUNNING'
    assert api.stop_pipe(Name='one')['CurrentState'] == 'STOPPED'
    api.update_pipe(Name='one', RoleArn=ROLE, Description='updated')
    restart()
    assert api.describe_pipe(Name='one')['Description'] == 'updated'
    assert api.list_tags_for_resource(resourceArn=arn)['tags'] == {'team': 'local'}
    for name in ['one', 'two', 'three']: api.delete_pipe(Name=name)
    assert api.list_pipes()['Pipes'] == []
    with pytest.raises(ClientError, match='NotFoundException'): api.describe_pipe(Name='one')


def test_filter_transform_dynamic_fifo_and_stopped(stack):
    api, sqs, database, _ = stack
    source_url, source = queue(sqs, 'source'); target_url, target = queue(sqs, 'target.fifo', FifoQueue='true')
    create(api, source, target, DesiredState='STOPPED',
           SourceParameters={'FilterCriteria': {'Filters': [{'Pattern': json.dumps({'body': {'kind': ['keep']}})}]}},
           TargetParameters={'InputTemplate': '{"text":"<$.body.text>","data":<$.body>,"missing":"<$.missing>"}',
                             'SqsQueueParameters': {'MessageGroupId': '$.body.group', 'MessageDeduplicationId': '$.messageId'}})
    for body in [{'kind': 'discard'}, 'plain text', {'kind': 'keep', 'text': 'quote"\n\\雪', 'group': 123}]:
        sqs.send_message(QueueUrl=source_url, MessageBody=json.dumps(body))
    time.sleep(.3)
    assert sqs.receive_message(QueueUrl=target_url).get('Messages', []) == []
    api.start_pipe(Name='pipe')
    output = receive(sqs, target_url)
    assert len(output) == 1
    assert json.loads(output[0]['Body']) == {'text': 'quote"\n\\雪', 'data': {'kind': 'keep', 'text': 'quote"\n\\雪', 'group': 123}, 'missing': ''}
    until(lambda: not pending(database))
    assert sqs.get_queue_attributes(QueueUrl=source_url, AttributeNames=['ApproximateNumberOfMessages', 'ApproximateNumberOfMessagesNotVisible'])['Attributes'] == {'ApproximateNumberOfMessages': '0', 'ApproximateNumberOfMessagesNotVisible': '0'}


def test_pending_batch_keeps_target_snapshot_across_update_and_crash(stack):
    api, sqs, database, restart = stack
    src_url, src = queue(sqs, 'source'); first_url, first = queue(sqs, 'first'); second_url, second = queue(sqs, 'second')
    create(api, src, first, SourceParameters={'SqsQueueParameters': {'BatchSize': 2, 'MaximumBatchingWindowInSeconds': 3}}, TargetParameters={'InputTemplate': '<$.body>'})
    sqs.send_message(QueueUrl=src_url, MessageBody='snapshot-secret')
    until(lambda: any(b['messages'] for b in pending(database)))
    assert 'snapshot-secret' not in json.dumps(pending(database))
    api.update_pipe(Name='pipe', RoleArn=ROLE, Target=second, TargetParameters={'InputTemplate': 'updated:<$.body>'})
    restart()
    assert receive(sqs, first_url)[0]['Body'] == 'snapshot-secret'
    assert not sqs.receive_message(QueueUrl=second_url).get('Messages')
    sqs.send_message(QueueUrl=src_url, MessageBody='new-config')
    assert receive(sqs, second_url)[0]['Body'] == 'updated:"new-config"'


def test_failed_acknowledgement_does_not_reinvoke_destination(stack):
    api, sqs, database, restart = stack
    src_url, src = queue(sqs, 'source'); dst_url, dst = queue(sqs, 'target')
    # Persisting the target success must precede source settlement. Refuse the
    # latter's checkpoint to force restart recovery from the durable done list.
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER refuse_ack BEFORE UPDATE ON pipe_batches WHEN json_array_length(OLD.document,'$.done')>0 AND json_array_length(NEW.document,'$.done')=0 BEGIN SELECT RAISE(FAIL,'checkpoint refused'); END")
    create(api, src, dst, TargetParameters={'InputTemplate': '<$.body>'})
    sqs.send_message(QueueUrl=src_url, MessageBody='once')
    assert receive(sqs, dst_url)[0]['Body'] == 'once'
    until(lambda: any(b['done'] for b in pending(database)))
    restart()
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER refuse_ack')
    until(lambda: not any(b['done'] for b in pending(database)))
    time.sleep(.3)
    assert not sqs.receive_message(QueueUrl=dst_url).get('Messages')


def test_source_recreation_cannot_redirect_existing_pipe(stack):
    api, sqs, database, _ = stack
    src_url, src = queue(sqs, 'source'); dst_url, dst = queue(sqs, 'target')
    create(api, src, dst, TargetParameters={'InputTemplate': '<$.body>'})
    sqs.send_message(QueueUrl=src_url, MessageBody='before')
    assert receive(sqs, dst_url)[0]['Body'] == 'before'
    api.stop_pipe(Name='pipe')
    sqs.delete_queue(QueueUrl=src_url)
    src_url, _ = queue(sqs, 'source')
    sqs.send_message(QueueUrl=src_url, MessageBody='replacement')
    api.start_pipe(Name='pipe')
    until(lambda: 'replaced' in api.describe_pipe(Name='pipe').get('StateReason', ''))
    assert not sqs.receive_message(QueueUrl=dst_url).get('Messages')
    api.delete_pipe(Name='pipe')
    create(api, src, dst, TargetParameters={'InputTemplate': '<$.body>'})
    assert receive(sqs, dst_url)[0]['Body'] == 'replacement'


def test_stopped_or_deleted_batch_returns_source_messages(stack):
    api, sqs, database, _ = stack
    src_url, src = queue(sqs, 'source'); dst_url, dst = queue(sqs, 'target')
    create(api, src, dst, SourceParameters={'SqsQueueParameters': {'BatchSize': 10, 'MaximumBatchingWindowInSeconds': 300}})
    sqs.send_message(QueueUrl=src_url, MessageBody='retained')
    until(lambda: any(b['messages'] for b in pending(database)))
    api.stop_pipe(Name='pipe')
    assert receive(sqs, src_url)[0]['Body'] == 'retained'
    api.start_pipe(Name='pipe')
    sqs.send_message(QueueUrl=src_url, MessageBody='deleted')
    until(lambda: any(b['messages'] for b in pending(database)))
    api.delete_pipe(Name='pipe')
    assert receive(sqs, src_url)[0]['Body'] == 'deleted'
    assert not sqs.receive_message(QueueUrl=dst_url).get('Messages')


def test_discovery_outage_retains_messages_and_recovers(services, tmp_path):
    _, endpoint, database = services('pipes'); api = client(endpoint)
    process, endpoint, _ = services('sqs'); sqs = client(endpoint, 'sqs')
    src_url, src = queue(sqs, 'source'); dst_url, dst = queue(sqs, 'target')
    create(api, src, dst, TargetParameters={'InputTemplate': '<$.body>'})
    until(lambda: api.describe_pipe(Name='pipe')['CurrentState'] == 'RUNNING')
    publish(tmp_path, {'pipes': api.meta.endpoint_url})
    sqs.send_message(QueueUrl=src_url, MessageBody='outage')
    until(lambda: bool(api.describe_pipe(Name='pipe').get('StateReason')))
    process.kill(); process.wait(timeout=10)
    services('sqs')
    assert receive(sqs, dst_url)[0]['Body'] == 'outage'
    with sqlite3.connect(database) as db:
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert 'queues' not in tables


@pytest.mark.parametrize('result', ['events', 'empty', 'fail'])
def test_native_lambda_enrichment(services, result):
    _, endpoint, database = services('pipes'); api = client(endpoint)
    _, endpoint, _ = services('sqs'); sqs = client(endpoint, 'sqs')
    _, endpoint, _ = services('lambda'); functions = client(endpoint, 'lambda')
    source = {'events': 'return [{"group": "one", "value": record["body"]} for record in event]',
              'empty': 'return []', 'fail': 'raise ValueError("try again")'}[result]
    function = functions.create_function(FunctionName='enrich', Runtime='python3.12', Handler='app.handler', Role=ROLE,
                    Code={'ZipFile': deployment('def handler(event, context):\n assert isinstance(event, list)\n '+source+'\n')})['FunctionArn']
    src_url, src = queue(sqs, 'source'); dst_url, dst = queue(sqs, 'target.fifo', FifoQueue='true', ContentBasedDeduplication='true')
    create(api, src, dst, Enrichment=function, TargetParameters={'InputTemplate': '<$.value>', 'SqsQueueParameters': {'MessageGroupId': '$.group'}})
    sqs.send_message(QueueUrl=src_url, MessageBody='enriched')
    if result == 'events': assert receive(sqs, dst_url)[0]['Body'] == 'enriched'
    elif result == 'fail':
        until(lambda: bool(api.describe_pipe(Name='pipe').get('StateReason')))
        api.stop_pipe(Name='pipe')
        assert receive(sqs, src_url)[0]['Body'] == 'enriched'
    else:
        until(lambda: all(v=='0' for v in sqs.get_queue_attributes(QueueUrl=src_url, AttributeNames=['ApproximateNumberOfMessages', 'ApproximateNumberOfMessagesNotVisible'])['Attributes'].values()))
        assert not sqs.receive_message(QueueUrl=dst_url).get('Messages')


@pytest.mark.parametrize('kind', ['sns', 'events', 'kinesis', 'states', 'lambda'])
def test_independent_targets_deliver_real_data(services, kind):
    _, endpoint, _ = services('pipes'); api = client(endpoint)
    _, endpoint, _ = services('sqs'); sqs = client(endpoint, 'sqs')
    src_url, src = queue(sqs, 'source'); audit_url, audit = queue(sqs, 'audit')
    _, endpoint, _ = services(kind)
    dest = client(endpoint, {'events': 'events', 'states': 'stepfunctions'}.get(kind, kind))
    params = {'InputTemplate': '<$.body>'}
    if kind == 'sns':
        target = dest.create_topic(Name='events')['TopicArn']
        dest.subscribe(TopicArn=target, Protocol='sqs', Endpoint=audit, Attributes={'RawMessageDelivery': 'true'})
    elif kind == 'events':
        target = dest.create_event_bus(Name='events')['EventBusArn']
        dest.put_rule(Name='forward', EventBusName=target, EventPattern=json.dumps({'source': ['test.pipe']}))
        dest.put_targets(Rule='forward', EventBusName=target, Targets=[{'Id': 'queue', 'Arn': audit}])
        params['EventBridgeEventBusParameters'] = {'Source': 'test.pipe', 'DetailType': '$.body.type'}
    elif kind == 'kinesis':
        dest.create_stream(StreamName='events', ShardCount=1)
        target = dest.describe_stream_summary(StreamName='events')['StreamDescriptionSummary']['StreamARN']
        shard = dest.list_shards(StreamName='events')['Shards'][0]['ShardId']
        iterator = dest.get_shard_iterator(StreamName='events', ShardId=shard, ShardIteratorType='TRIM_HORIZON')['ShardIterator']
        params['KinesisStreamParameters'] = {'PartitionKey': '$.body.type'}
    elif kind == 'states':
        target = dest.create_state_machine(name='events', roleArn=ROLE,
                    definition=json.dumps({'StartAt': 'Done', 'States': {'Done': {'Type': 'Pass', 'End': True}}}))['stateMachineArn']
    else:
        source = '''import boto3,json
def handler(event, context):
 assert len(event['Records']) == 1
 boto3.client('sqs').send_message(QueueUrl=%r, MessageBody=event['Records'][0]['body'])
 return {'ok': True}
''' % audit_url
        target = dest.create_function(FunctionName='target', Runtime='python3.12', Handler='app.handler', Role=ROLE,
                    Code={'ZipFile': deployment(source)}, Environment={'Variables': {'AWS_ENDPOINT_URL_SQS': sqs.meta.endpoint_url}})['FunctionArn']
        params = {}
    create(api, src, target, TargetParameters=params)
    payload = {'type': 'test-event', 'value': 'native delivery'}
    sqs.send_message(QueueUrl=src_url, MessageBody=json.dumps(payload))
    if kind == 'kinesis':
        record = until(lambda: dest.get_records(ShardIterator=iterator)['Records'])[0]
        assert json.loads(record['Data']) == payload and record['PartitionKey'] == 'test-event'
    elif kind == 'states':
        execution = until(lambda: dest.list_executions(stateMachineArn=target)['executions'])[0]['executionArn']
        result = until(lambda: (r if (r := dest.describe_execution(executionArn=execution))['status'] == 'SUCCEEDED' else None))
        assert json.loads(result['input']) == payload
    else:
        result = json.loads(receive(sqs, audit_url)[0]['Body'])
        if kind == 'events':
            assert result['source'] == 'test.pipe' and result['detail-type'] == 'test-event'
            result = result['detail']
        assert result == payload


def test_aws_cli_and_validation_rollback(services):
    from test_logs_cli import cli
    _, endpoint, _ = services('pipes'); api = client(endpoint, validation=False)
    _, queue_endpoint, _ = services('sqs'); sqs = client(queue_endpoint, 'sqs')
    _, src = queue(sqs, 'source'); _, dst = queue(sqs, 'target')
    original = json.loads(cli(endpoint, 'pipes', 'create-pipe', '--name', 'cli', '--source', src, '--target', dst, '--role-arn', ROLE, '--desired-state', 'STOPPED'))
    assert original['CurrentState'] == 'STOPPED'
    assert json.loads(cli(endpoint, 'pipes', 'describe-pipe', '--name', 'cli'))['Source'] == src
    for kwargs in [dict(DesiredState='WRONG'), dict(SourceParameters={'SqsQueueParameters': {'BatchSize': 0}}),
                   dict(SourceParameters={'FilterCriteria': {'Filters': [{'Pattern': '{broken'}]}}),
                   dict(TargetParameters={'KinesisStreamParameters': {'PartitionKey': 'unexpected'}}),
                   dict(Target='arn:aws:sqs:us-west-2:000000000000:other')]:
        with pytest.raises(ClientError, match='ValidationException'):
            api.update_pipe(Name='cli', RoleArn=ROLE, Description='must not commit', **kwargs)
        assert 'Description' not in api.describe_pipe(Name='cli')
    cli(endpoint, 'pipes', 'delete-pipe', '--name', 'cli')
    assert api.list_pipes()['Pipes'] == []


def test_slow_enrichment_keeps_receipts_and_other_pipes_progress(services):
    _, endpoint, database = services('pipes'); api = client(endpoint)
    _, endpoint, _ = services('sqs'); sqs = client(endpoint, 'sqs')
    _, endpoint, _ = services('lambda'); functions = client(endpoint, 'lambda')
    src_url, src = queue(sqs, 'slow-source'); dst_url, dst = queue(sqs, 'slow-target')
    fast_url, fast = queue(sqs, 'fast-source'); out_url, out = queue(sqs, 'fast-target')
    audit_url, _ = queue(sqs, 'audit')
    code = '''import boto3,time
def handler(event, context):
 boto3.client('sqs').send_message(QueueUrl=%r, MessageBody='started')
 time.sleep(32)
 return event
''' % audit_url
    function = functions.create_function(FunctionName='slow', Runtime='python3.12', Handler='app.handler', Role=ROLE, Timeout=40,
                    Code={'ZipFile': deployment(code)}, Environment={'Variables': {'AWS_ENDPOINT_URL_SQS': sqs.meta.endpoint_url}})['FunctionArn']
    create(api, src, dst, name='slow', Enrichment=function, TargetParameters={'InputTemplate': '<$.body>'})
    create(api, fast, out, name='fast', TargetParameters={'InputTemplate': '<$.body>'})
    sqs.send_message(QueueUrl=src_url, MessageBody='slow-work')
    assert receive(sqs, audit_url)[0]['Body'] == 'started'
    for value in ['first', 'second']:
        sqs.send_message(QueueUrl=fast_url, MessageBody=value)
        assert receive(sqs, out_url, timeout=3)[0]['Body'] == value
    time.sleep(30)
    # The original visibility was 30 seconds. Heartbeats must keep this receipt
    # unavailable while the slow invocation is still running.
    assert not sqs.receive_message(QueueUrl=src_url).get('Messages')
    assert receive(sqs, dst_url, timeout=10)[0]['Body'] == 'slow-work'
    assert not sqs.receive_message(QueueUrl=audit_url).get('Messages')
    until(lambda: not any(b['messages'] or b['done'] for b in pending(database)))


def test_remote_bindings_survive_module_addition_and_missing_discovery(services, emulator, tmp_path):
    standalone = os.environ.get('AWS_MOCK_PIPES_BINARY')
    combined = os.environ.get('AWS_MOCK_PIPES_COMBINED_BINARY')
    if not standalone or not combined: pytest.skip('Set standalone and combined Pipes executables')
    _, endpoint, _ = services('sqs'); sqs = client(endpoint, 'sqs')
    path = tmp_path / 'endpoints.json'
    process, endpoint, database = emulator('--service-endpoints', str(path), executable=standalone)
    api = client(endpoint)
    src_url, src = queue(sqs, 'source'); dst_url, dst = queue(sqs, 'target')
    create(api, src, dst, TargetParameters={'InputTemplate': '<$.body>'})
    sqs.send_message(QueueUrl=src_url, MessageBody='before-upgrade')
    assert receive(sqs, dst_url)[0]['Body'] == 'before-upgrade'
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator('--service-endpoints', str(tmp_path/'missing.json'), executable=combined)
    local = client(endpoint, 'sqs')
    local_src, _ = queue(local, 'source'); local_dst, _ = queue(local, 'target')
    local.send_message(QueueUrl=local_src, MessageBody='local-must-stay')
    sqs.send_message(QueueUrl=src_url, MessageBody='remote-pending')
    until(lambda: bool(api.describe_pipe(Name='pipe').get('StateReason')))
    assert not local.receive_message(QueueUrl=local_dst).get('Messages')
    assert not sqs.receive_message(QueueUrl=dst_url).get('Messages')
    process.kill(); process.wait(timeout=10)
    emulator('--service-endpoints', str(path), executable=combined)
    assert receive(sqs, dst_url)[0]['Body'] == 'remote-pending'
    assert receive(local, local_src)[0]['Body'] == 'local-must-stay'
    with sqlite3.connect(database) as db:
        bindings = json.loads(db.execute('SELECT bindings FROM pipes').fetchone()[0])
    assert bindings['Source'] == bindings['Target'] == 'remote'


def test_local_binding_does_not_fall_back_after_module_removal(services, emulator, tmp_path):
    standalone = os.environ.get('AWS_MOCK_PIPES_BINARY')
    combined = os.environ.get('AWS_MOCK_PIPES_COMBINED_BINARY')
    if not standalone or not combined: pytest.skip('Set standalone and combined Pipes executables')
    _, other, _ = services('sqs'); other = client(other, 'sqs')
    foreign_src, _ = queue(other, 'source'); foreign_dst, _ = queue(other, 'target')
    path = tmp_path / 'endpoints.json'
    process, endpoint, database = emulator('--service-endpoints', str(path), executable=combined)
    api = client(endpoint); sqs = client(endpoint, 'sqs')
    src_url, src = queue(sqs, 'source'); dst_url, dst = queue(sqs, 'target')
    create(api, src, dst, TargetParameters={'InputTemplate': '<$.body>'})
    sqs.send_message(QueueUrl=src_url, MessageBody='local')
    assert receive(sqs, dst_url)[0]['Body'] == 'local'
    api.stop_pipe(Name='pipe')
    sqs.send_message(QueueUrl=src_url, MessageBody='preserved-local')
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator(executable=standalone)
    api.start_pipe(Name='pipe')
    other.send_message(QueueUrl=foreign_src, MessageBody='foreign')
    until(lambda: 'disabled' in api.describe_pipe(Name='pipe').get('StateReason', '').lower())
    assert not other.receive_message(QueueUrl=foreign_dst).get('Messages')
    process.kill(); process.wait(timeout=10)
    emulator(executable=combined)
    assert receive(sqs, dst_url)[0]['Body'] == 'preserved-local'
    assert receive(other, foreign_src)[0]['Body'] == 'foreign'


def test_s3_paths_are_not_claimed_by_pipes(emulator):
    binary = os.environ.get('AWS_MOCK_PIPES_COMBINED_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_PIPES_COMBINED_BINARY')
    _, endpoint, _ = emulator(executable=binary)
    s3 = client(endpoint, 's3')
    s3.create_bucket(Bucket='tags')
    key = 'arn:aws:pipes:us-east-1:000000000000:pipe/looks-like-a-route'
    s3.put_object(Bucket='tags', Key=key, Body=b'S3 object')
    assert s3.get_object(Bucket='tags', Key=key)['Body'].read() == b'S3 object'


def test_failed_record_redrives_without_replaying_successful_record(stack):
    api, sqs, database, _ = stack
    dead_url, dead = queue(sqs, 'dead')
    src_url, src = queue(sqs, 'source', RedrivePolicy=json.dumps({'deadLetterTargetArn': dead, 'maxReceiveCount': 2}))
    dst_url, dst = queue(sqs, 'target')
    create(api, src, dst, DesiredState='STOPPED', TargetParameters={'InputTemplate': '<$.body.value>',
           'SqsQueueParameters': {'MessageGroupId': '$.body.group'}})
    sqs.send_message(QueueUrl=src_url, MessageBody=json.dumps({'value': 'success', 'group': 'valid'}))
    sqs.send_message(QueueUrl=src_url, MessageBody=json.dumps({'value': 'poison'}))
    api.start_pipe(Name='pipe')
    assert receive(sqs, dst_url)[0]['Body'] == 'success'
    assert json.loads(receive(sqs, dead_url)[0]['Body']) == {'value': 'poison'}
    until(lambda: not any(b['messages'] for b in pending(database)))
    assert not sqs.receive_message(QueueUrl=dst_url).get('Messages')


def test_failed_receive_checkpoint_does_not_deliver_or_discard(services):
    process, endpoint, database = services('pipes'); api = client(endpoint)
    _, endpoint, source_db = services('sqs'); sqs = client(endpoint, 'sqs')
    src_url, src = queue(sqs, 'source'); dst_url, dst = queue(sqs, 'target')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_batch BEFORE UPDATE ON pipe_batches WHEN json_array_length(NEW.document,'$.messages')>0 BEGIN SELECT RAISE(FAIL,'receive checkpoint refused'); END")
    create(api, src, dst, TargetParameters={'InputTemplate': '<$.body>'})
    sqs.send_message(QueueUrl=src_url, MessageBody='receipt-survives')
    until(lambda: 'receive checkpoint refused' in (database.parent / 'server.log').read_text())
    assert not sqs.receive_message(QueueUrl=dst_url).get('Messages')
    with sqlite3.connect(source_db) as db:
        receipt = db.execute('SELECT receipt FROM messages JOIN queues ON messages.queue=queues.id WHERE queues.name=?', ('source',)).fetchone()[0]
    assert receipt
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_batch')
    sqs.change_message_visibility(QueueUrl=src_url, ReceiptHandle=receipt, VisibilityTimeout=0)
    services('pipes')
    assert receive(sqs, dst_url)[0]['Body'] == 'receipt-survives'


@pytest.mark.parametrize('combined',[False,True])
def test_eventbridge_default_source_delivery_and_public_reserved_source_rejection(services,emulator,combined):
    if combined:
        binary=os.environ.get('AWS_MOCK_PIPES_EVENTS_BINARY')
        if not binary:pytest.skip('Set AWS_MOCK_PIPES_EVENTS_BINARY')
        _,endpoint,_=emulator(executable=binary)
        api=client(endpoint);sqs=client(endpoint,'sqs');events=client(endpoint,'events')
    else:
        _,endpoint,_=services('pipes');api=client(endpoint)
        _,endpoint,_=services('sqs');sqs=client(endpoint,'sqs')
        _,endpoint,_=services('events');events=client(endpoint,'events')
    source,source_arn=queue(sqs,'source');target,target_arn=queue(sqs,'target')
    bus=events.create_event_bus(Name='pipe-events')['EventBusArn']
    events.put_rule(Name='forward',EventBusName=bus,EventPattern=json.dumps({'source':['aws.pipes','local.application','aws.ec2']}))
    events.put_targets(Rule='forward',EventBusName=bus,Targets=[{'Id':'queue','Arn':target_arn}])
    for reserved in ['aws.pipes','aws.ec2']:
        response=events.put_events(Entries=[{'EventBusName':bus,'Source':reserved,'DetailType':'public','Detail':'{}'}])
        assert response['FailedEntryCount']==1
        assert response['Entries'][0]['ErrorCode']=='NotAuthorizedForSourceException'
    create(api,source_arn,bus,TargetParameters={'InputTemplate':'<$.body>'})
    sqs.send_message(QueueUrl=source,MessageBody='{"value":"default source"}')
    event=json.loads(receive(sqs,target)[0]['Body'])
    assert event['source']=='aws.pipes' and event['detail-type']=='PipeForwarded'
    assert event['detail']=={'value':'default source'}
    assert event['account']=='000000000000' and event['region']=='us-east-1'
    api.update_pipe(Name='pipe',RoleArn=ROLE,TargetParameters={'InputTemplate':'<$.body>',
        'EventBridgeEventBusParameters':{'Source':'local.application','DetailType':'CustomDetail'}})
    sqs.send_message(QueueUrl=source,MessageBody='{"value":"custom source"}')
    event=json.loads(receive(sqs,target)[0]['Body'])
    assert event['source']=='local.application' and event['detail-type']=='CustomDetail'
    assert event['detail']=={'value':'custom source'}
    api.update_pipe(Name='pipe',RoleArn=ROLE,TargetParameters={'InputTemplate':'<$.body>',
        'EventBridgeEventBusParameters':{'Source':'aws.ec2'}})
    sqs.send_message(QueueUrl=source,MessageBody='{"value":"invalid source"}')
    until(lambda:api.describe_pipe(Name='pipe').get('StateReason'))
    api.stop_pipe(Name='pipe')
    assert not sqs.receive_message(QueueUrl=target,WaitTimeSeconds=1).get('Messages')
