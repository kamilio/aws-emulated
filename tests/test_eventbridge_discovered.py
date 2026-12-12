"""EventBridge hands immutable deliveries to independent AWS service processes."""
import json
import os
import sqlite3
import time

import pytest

from test_discovered_logs import services, until
from test_eventbridge import client, rule, event, pending
from test_sns import client as service, queue, messages
from test_s3_discovered_lambda import SOURCE, captured
from test_lambda_native import native_create
from test_service_discovery import publish


def start(services, account='test', region='us-east-1'):
    process, endpoint, database = services('events')
    api = client(endpoint, account, region)
    rule(api)
    return process, api, database


def attach(api, arn, **kwargs):
    assert api.put_targets(Rule='orders', Targets=[{'Id': 'target', 'Arn': arn, **kwargs}])['FailedEntryCount'] == 0


@pytest.mark.parametrize('fifo', [False, True])
@pytest.mark.parametrize('account,region', [('test', 'us-east-1'), ('111122223333', 'cn-north-1')])
def test_separate_sqs_transformer_fifo_scope_and_restart(services, fifo, account, region):
    source, api, database = start(services, account, region)
    target, endpoint, _ = services('sqs')
    sqs = service(endpoint, 'sqs', account=account, region=region)
    url, arn = queue(sqs, 'orders.fifo' if fifo else 'orders')
    options = {}
    if fifo:
        sqs.set_queue_attributes(QueueUrl=url, Attributes={'ContentBasedDeduplication': 'true'})
        options['SqsParameters'] = {'MessageGroupId': 'ordered'}
    attach(api, arn, InputTransformer={'InputPathsMap': {'order': '$.detail.order'},
        'InputTemplate': '{"order":<order>,"original":<aws.events.event.json>}'}, **options)
    for order in [1, 2]:
        eid = event(api, detail={'order': order})
        row, = messages(sqs, url, wait=5)
        body = json.loads(row['Body'])
        assert body['order'] == order and body['original']['id'] == eid
        assert body['original']['region'] == region
        if fifo: assert row['Attributes']['MessageGroupId'] == 'ordered'
        if order == 1:
            source.kill(); source.wait(timeout=10)
            target.kill(); target.wait(timeout=10)
            services('sqs'); services('events')
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='queues'").fetchone()


def test_missing_discovery_and_failed_send_preserve_snapshot_after_rule_deletion(services, tmp_path):
    source, api, database = start(services)
    target, endpoint, target_db = services('sqs')
    sqs = service(endpoint, 'sqs'); url, arn = queue(sqs, 'retained')
    publish(tmp_path, {'events': api.meta.endpoint_url})
    attach(api, arn, Input='{"snapshot":1}')
    event(api)
    rows = pending(database, lambda rows: rows and rows[0][2] and 'ServiceDisabled' in rows[0][2])
    assert rows[0][1] == 0
    with sqlite3.connect(target_db) as db:
        db.execute("CREATE TRIGGER reject_send BEFORE INSERT ON messages BEGIN SELECT RAISE(FAIL,'temporary failure'); END")
    publish(tmp_path, services.endpoints)
    pending(database, lambda rows: rows and rows[0][1] > 0)
    attach(api, arn, Input='{"snapshot":2}')
    api.remove_targets(Rule='orders', Ids=['target']); api.delete_rule(Name='orders')
    source.kill(); source.wait(timeout=10)
    with sqlite3.connect(target_db) as db: db.execute('DROP TRIGGER reject_send')
    services('events')
    assert json.loads(messages(sqs, url, wait=10)[0]['Body']) == {'snapshot': 1}
    assert not messages(sqs, url, wait=1)
    pending(database, lambda rows: not rows)


def test_remote_dead_letter_failure_is_terminal_after_restart(services):
    source, api, database = start(services)
    _, endpoint, _ = services('sqs'); sqs = service(endpoint, 'sqs')
    arn = 'arn:aws:sqs:us-east-1:000000000000:missing'
    dlq = 'arn:aws:sqs:us-east-1:000000000000:dead'
    attach(api, arn, Input='{"changed":true}', DeadLetterConfig={'Arn': dlq})
    eid = event(api)
    pending(database, lambda rows: rows and rows[0][3] and rows[0][2])
    source.kill(); source.wait(timeout=10)
    target_url, _ = queue(sqs, 'missing'); dlq_url, _ = queue(sqs, 'dead')
    with sqlite3.connect(database) as db: db.execute('UPDATE eventbridge_deliveries SET available=0')
    services('events')
    row, = messages(sqs, dlq_url, wait=5)
    assert json.loads(row['Body'])['id'] == eid
    assert row['MessageAttributes']['ERROR_CODE']['StringValue'] == 'NO_RESOURCE'
    assert row['MessageAttributes']['RETRY_ATTEMPTS']['StringValue'] == '0'
    assert not messages(sqs, target_url, wait=1)
    pending(database, lambda rows: not rows)


def test_lost_acknowledgement_replays_identical_event(services):
    source, api, database = start(services)
    _, endpoint, _ = services('sqs'); sqs = service(endpoint, 'sqs'); url, arn = queue(sqs, 'replayed')
    attach(api, arn)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_ack BEFORE DELETE ON eventbridge_deliveries BEGIN SELECT RAISE(FAIL,'lost source acknowledgement'); END")
    eid = event(api)
    first = json.loads(messages(sqs, url, wait=5)[0]['Body'])
    source.kill(); source.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_ack')
    services('events')
    replayed = [json.loads(m['Body']) for m in messages(sqs, url, wait=5)]
    assert first['id'] == eid and replayed and all(e == first for e in replayed)
    pending(database, lambda rows: not rows)


def test_sns_fanout_and_lambda_native_execution_preserve_recursion(services):
    _, api, database = start(services)
    _, endpoint, sns_db = services('sns'); sns = service(endpoint, 'sns')
    _, endpoint, _ = services('sqs'); sqs = service(endpoint, 'sqs'); url, qarn = queue(sqs, 'fanout')
    topic = sns.create_topic(Name='events')['TopicArn']
    sns.set_topic_attributes(TopicArn=topic,AttributeName='Policy',AttributeValue=json.dumps({'Statement':[{'Effect':'Allow','Principal':{'Service':'events.amazonaws.com'},'Action':'sns:Publish','Resource':topic}]}))
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=qarn, Attributes={'RawMessageDelivery': 'true'})
    attach(api, topic)
    eid = event(api)
    assert json.loads(messages(sqs, url, wait=5)[0]['Body'])['id'] == eid
    _, endpoint, _ = services('logs'); logs = service(endpoint, 'logs')
    _, endpoint, lambda_db = services('lambda', '--docker', '/does-not-exist'); functions = service(endpoint, 'lambda')
    native_create(functions, 'object-handler', SOURCE, Publish=True)
    arn = functions.create_alias(FunctionName='object-handler', Name='live', FunctionVersion='1')['AliasArn']
    attach(api, arn)
    eid = event(api)
    assert until(lambda: captured(logs))[0]['event']['id'] == eid
    pending(database, lambda rows: not rows)
    # Pause delivery at admission, then give the persisted event the depth carried
    # by a Lambda destination chain. Both remote service handoffs must preserve it.
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER delay_admission AFTER INSERT ON eventbridge_deliveries BEGIN UPDATE eventbridge_deliveries SET available=available+3600,chain_depth=16 WHERE id=NEW.id; END")
    event(api, detail={'recursive': True})
    with sqlite3.connect(database) as db: db.execute('UPDATE eventbridge_deliveries SET available=0')
    pending(database, lambda rows: not rows)
    time.sleep(.5)
    assert len(captured(logs)) == 1
    attach(api, topic)
    # Delay SNS's own worker so we can inspect the durable handoff depth.
    with sqlite3.connect(sns_db) as db:
        db.execute("CREATE TRIGGER delay_sns AFTER INSERT ON sns_deliveries BEGIN UPDATE sns_deliveries SET available=available+3600 WHERE id=NEW.id; END")
    event(api)
    with sqlite3.connect(database) as db: db.execute('UPDATE eventbridge_deliveries SET available=0')
    pending(database, lambda rows: not rows)
    with sqlite3.connect(sns_db) as db:
        assert db.execute('SELECT chain_depth FROM sns_deliveries').fetchall() == [(16,)]


@pytest.mark.parametrize('kind', ['kinesis', 'states'])
def test_stream_and_workflow_destinations(services, kind):
    _, api, database = start(services)
    _, endpoint, target_db = services(kind)
    target = service(endpoint, 'stepfunctions' if kind == 'states' else kind)
    options = {}
    if kind == 'kinesis':
        target.create_stream(StreamName='records', ShardCount=1)
        stream = target.describe_stream(StreamName='records')['StreamDescription']
        arn = stream['StreamARN']
        options['KinesisParameters'] = {'PartitionKeyPath': '$.detail.order'}
    else:
        _, iam_endpoint, _ = services('iam'); services('sts')
        iam = service(iam_endpoint, 'iam')
        options['RoleArn'] = iam.create_role(RoleName='events', AssumeRolePolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Principal':{'Service':['events.amazonaws.com','states.amazonaws.com']},'Action':'sts:AssumeRole'}]}))['Role']['Arn']
        arn = target.create_state_machine(name='orders', roleArn=options['RoleArn'],
            definition=json.dumps({'StartAt': 'Done', 'States': {'Done': {'Type': 'Pass', 'End': True}}}))['stateMachineArn']
        iam.put_role_policy(RoleName='events',PolicyName='start',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':'states:StartExecution','Resource':arn}]}))
    attach(api, arn, **options)
    eid = event(api, detail={'order': 'key'})
    pending(database, lambda rows: not rows)
    if kind == 'kinesis':
        iterator = target.get_shard_iterator(StreamName='records', ShardId=stream['Shards'][0]['ShardId'], ShardIteratorType='TRIM_HORIZON')['ShardIterator']
        rows = target.get_records(ShardIterator=iterator)['Records']
        assert len(rows) == 1 and rows[0]['PartitionKey'] == '"key"'
        assert json.loads(rows[0]['Data'])['id'] == eid
    else:
        executions = until(lambda: target.list_executions(stateMachineArn=arn)['executions'])
        result = until(lambda: (v if v['status'] == 'SUCCEEDED' else None) if (v := target.describe_execution(executionArn=executions[0]['executionArn'])) else None)
        assert json.loads(result['output'])['id'] == eid


def test_fresh_firehose_stream_delivers_to_independent_s3(services):
    from test_firehose import create, objects
    _, api, database = start(services)
    _, endpoint, _ = services('s3'); s3 = service(endpoint, 's3')
    _, endpoint, _ = services('firehose'); firehose = service(endpoint, 'firehose')
    s3.create_bucket(Bucket='stream-events')
    arn = create(firehose, 'stream-events')['DeliveryStreamARN']
    attach(api, arn, RoleArn='arn:aws:iam::000000000000:role/events')
    eid = event(api)
    pending(database, lambda rows: not rows)
    obj, = objects(s3, 'stream-events')
    assert json.loads(s3.get_object(Bucket='stream-events', Key=obj['Key'])['Body'].read())['id'] == eid


def test_pending_network_call_releases_source_database(services, tmp_path):
    from test_secretsmanager_discovered_writes import delayed_kms
    _, api, database = start(services)
    _, endpoint, _ = services('sqs'); sqs = service(endpoint, 'sqs'); url, arn = queue(sqs, 'delayed')
    attach(api, arn)
    with delayed_kms(services, tmp_path, endpoint, action='SendMessage', service='sqs') as (accepted, release):
        eid = event(api)
        assert accepted.wait(5)
        began = time.monotonic()
        api.remove_targets(Rule='orders', Ids=['target'])
        api.delete_rule(Name='orders')
        assert time.monotonic() - began < 2
        release.set()
    assert json.loads(messages(sqs, url, wait=5)[0]['Body'])['id'] == eid
    pending(database, lambda rows: not rows)


def test_transient_remote_error_exhaustion_keeps_original_category_during_dlq_retry(services):
    source, api, database = start(services)
    _, endpoint, target_db = services('sqs'); sqs = service(endpoint, 'sqs'); url, arn = queue(sqs, 'failed')
    dlq = 'arn:aws:sqs:us-east-1:000000000000:dead'
    attach(api, arn, RetryPolicy={'MaximumRetryAttempts': 0}, DeadLetterConfig={'Arn': dlq})
    with sqlite3.connect(target_db) as db:
        db.execute("CREATE TRIGGER fail_send BEFORE INSERT ON messages BEGIN SELECT RAISE(FAIL,'temporary server error'); END")
    eid = event(api)
    pending(database, lambda rows: rows and rows[0][3] and rows[0][2])
    source.kill(); source.wait(timeout=10)
    with sqlite3.connect(target_db) as db: db.execute('DROP TRIGGER fail_send')
    dlq_url, _ = queue(sqs, 'dead')
    with sqlite3.connect(database) as db: db.execute('UPDATE eventbridge_deliveries SET available=0')
    services('events')
    row, = messages(sqs, dlq_url, wait=5)
    assert json.loads(row['Body'])['id'] == eid
    assert row['MessageAttributes']['ERROR_CODE']['StringValue'] == 'INTERNAL_ERROR'
    assert row['MessageAttributes']['EXHAUSTED_RETRY_CONDITION']['StringValue'] == 'MaximumRetryAttempts'
    assert not messages(sqs, url, wait=1)


def test_compiled_targets_and_dead_letters_remain_authoritative_and_atomic(emulator, services, tmp_path):
    _, endpoint, _ = services('sqs'); remote = service(endpoint, 'sqs')
    remote_url, arn = queue(remote, 'same-name')
    process, endpoint, database = emulator('--service-endpoints', str(tmp_path/'endpoints.json'),
        executable=os.environ.get('AWS_MOCK_EVENTS_FULL_BINARY'))
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    rule(api); local_url, local_arn = queue(sqs, 'same-name'); assert arn == local_arn
    attach(api, arn)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_local_ack BEFORE DELETE ON eventbridge_deliveries BEGIN SELECT RAISE(ABORT,'atomic local acknowledgement'); END")
    eid = event(api)
    until(lambda: 'atomic local acknowledgement' in (database.parent/'server.log').read_text())
    assert pending(database)[0][1] > 0
    assert not messages(sqs, local_url, wait=1)
    assert not messages(remote, remote_url, wait=1)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM messages').fetchone()[0] == 0
        db.execute('DROP TRIGGER reject_local_ack')
        db.execute('UPDATE eventbridge_deliveries SET available=0')
    assert json.loads(messages(sqs, local_url, wait=5)[0]['Body'])['id'] == eid
    remote_only, missing = queue(remote, 'remote-only')
    local_dlq, dlq = queue(sqs, 'local-dead')
    attach(api, missing, DeadLetterConfig={'Arn': dlq})
    eid = event(api)
    assert json.loads(messages(sqs, local_dlq, wait=5)[0]['Body'])['id'] == eid
    assert not messages(remote, remote_only, wait=1)


def test_remote_expiry_never_invokes_original_target(services, tmp_path):
    source, api, database = start(services)
    _, endpoint, _ = services('sqs'); sqs = service(endpoint, 'sqs')
    url, arn = queue(sqs, 'expired'); dlq_url, dlq = queue(sqs, 'expired-dead')
    publish(tmp_path, {'events': api.meta.endpoint_url})
    attach(api, arn, RetryPolicy={'MaximumEventAgeInSeconds': 60}, DeadLetterConfig={'Arn': dlq})
    eid = event(api)
    pending(database, lambda rows: rows and rows[0][2])
    source.kill(); source.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('UPDATE eventbridge_deliveries SET created=?,available=0', (time.time()-61,))
    publish(tmp_path, services.endpoints)
    services('events')
    row, = messages(sqs, dlq_url, wait=5)
    assert json.loads(row['Body'])['id'] == eid
    assert row['MessageAttributes']['EXHAUSTED_RETRY_CONDITION']['StringValue'] == 'MaximumEventAgeInSeconds'
    assert not messages(sqs, url, wait=1)


def test_existing_outbox_upgrades_to_independent_delivery(emulator, services, tmp_path):
    from test_service_discovery import publish
    # This executable predates the discovery worker and stored terminal Status.
    previous = os.environ.get('AWS_MOCK_EVENTS_OLD_BINARY')
    if not previous: pytest.skip('Set AWS_MOCK_EVENTS_OLD_BINARY to a pre-discovery full executable')
    process, endpoint, database = emulator(executable=previous)
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    rule(api); _, arn = queue(sqs, 'upgrade')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_old BEFORE INSERT ON messages BEGIN SELECT RAISE(FAIL,'old pending delivery'); END")
    attach(api, arn); eid = event(api)
    pending(database, lambda rows: rows and rows[0][1] > 0)
    process.kill(); process.wait(timeout=10)
    _, target_endpoint, _ = services('sqs'); remote = service(target_endpoint, 'sqs')
    url, target_arn = queue(remote, 'upgrade'); assert target_arn == arn
    services.endpoints['events'] = endpoint; publish(tmp_path, services.endpoints)
    emulator('--service-endpoints', str(tmp_path/'endpoints.json'), executable=os.environ['AWS_MOCK_EVENTS_BINARY'])
    assert json.loads(messages(remote, url, wait=5)[0]['Body'])['id'] == eid
    pending(database, lambda rows: not rows)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM messages').fetchone()[0] == 0


def test_target_process_outage_retries_after_independent_restarts(services):
    source, api, database = start(services)
    target, endpoint, _ = services('sqs'); sqs = service(endpoint, 'sqs'); url, arn = queue(sqs, 'outage')
    attach(api, arn)
    target.kill(); target.wait(timeout=10)
    eid = event(api)
    pending(database, lambda rows: rows and rows[0][1] > 0)
    source.kill(); source.wait(timeout=10)
    services('sqs'); services('events')
    assert json.loads(messages(sqs, url, wait=10)[0]['Body'])['id'] == eid
    pending(database, lambda rows: not rows)


def test_cross_account_bus_forwarding_preserves_envelope_and_one_hop_limit(services):
    _, api, database = start(services)
    destination = client(api.meta.endpoint_url, account='111122223333', region='eu-west-1')
    bus = destination.create_event_bus(Name='foreign')['EventBusArn']
    rule(destination, bus='foreign')
    attach(api, bus, RoleArn='arn:aws:iam::000000000000:role/events')
    _, endpoint, _ = services('sqs')
    sqs = service(endpoint, 'sqs', account='111122223333', region='eu-west-1')
    url, arn = queue(sqs, 'foreign')
    another = destination.create_event_bus(Name='third')['EventBusArn']
    rule(destination, name='third-rule', bus='third')
    destination.put_targets(Rule='third-rule', EventBusName='third', Targets=[{'Id': 'queue', 'Arn': arn, 'Input': '"forbidden second hop"'}])
    result = destination.put_targets(Rule='orders', EventBusName='foreign', Targets=[{'Id': 'queue', 'Arn': arn}, {'Id': 'again', 'Arn': another}])
    assert result['FailedEntryCount'] == 0
    eid = event(api)
    row, = messages(sqs, url, wait=5)
    body = json.loads(row['Body'])
    assert body['id'] == eid and body['account'] == '000000000000' and body['region'] == 'us-east-1'
    pending(database, lambda rows: not rows)
    assert not messages(sqs, url, wait=1)
