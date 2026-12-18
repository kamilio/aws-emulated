"""Universal Kinesis targets deliver native records and batches across shards."""
import base64
import hashlib
import json
import time

import pytest

from test_discovered_logs import services
from test_eventbridge_kinesis import records as stream_records, wait_records
from test_kinesis import create
from test_scheduler import config, describe, error, execute, execution_role, records, wait
from test_sns import client, messages, queue

TARGET = 'arn:aws:scheduler:::aws-sdk:kinesis:'


def universal(name, operation, payload):
    request = config(name, target=TARGET + operation)
    request['Target']['Input'] = json.dumps(payload)
    return request


def allow_batch(endpoint):
    client(endpoint, 'iam').put_role_policy(
        RoleName='scheduler', PolicyName='batch',
        PolicyDocument=json.dumps({'Version': '2012-10-17', 'Statement': [
            {'Effect': 'Allow', 'Action': 'kinesis:PutRecords', 'Resource': '*'}]}))


def test_universal_put_record_context_hash_routing_ordering_and_restart(emulator):
    process, endpoint, database = emulator()
    execution_role(endpoint)
    scheduler, kinesis = client(endpoint, 'scheduler'), client(endpoint, 'kinesis')
    arn = create(kinesis, count=3)['StreamARN']
    data = b'\x00\xff\x10' + 'λ café'.encode()
    payload = {'StreamARN': arn, 'Data': base64.b64encode(data).decode(),
               'PartitionKey': '<aws.scheduler.schedule-arn>|<aws.scheduler.execution-id>|'
                               '<aws.scheduler.attempt-number>|<aws.scheduler.scheduled-time>'}
    request = universal('record', 'putRecord', payload)
    request['Target']['Input'] = request['Target']['Input'].replace('<', r'\u003c').replace('>', r'\u003e')
    schedule = scheduler.create_schedule(**request)['ScheduleArn']
    first, = wait_records(kinesis, 1)
    key = first['PartitionKey']
    schedule_key, execution, attempt, scheduled = key.split('|')
    assert schedule_key == schedule and execution and attempt == '1' and scheduled.endswith('Z')
    assert first['Data'] == data
    hashed = int.from_bytes(hashlib.md5(key.encode()).digest(), 'big')
    shards = kinesis.list_shards(StreamName='events')['Shards']
    expected = next(s['ShardId'] for s in shards
                    if int(s['HashKeyRange']['StartingHashKey']) <= hashed <= int(s['HashKeyRange']['EndingHashKey']))
    assert first['ShardId'] == expected
    scheduler.create_schedule(**universal('ordered', 'putRecord', {
        'StreamName': 'events', 'Data': 'b3JkZXJlZA==', 'PartitionKey': key,
        'SequenceNumberForOrdering': first['SequenceNumber']}))
    batch = wait_records(kinesis, 2)
    assert [record['Data'] for record in batch] == [data, b'ordered']
    assert int(batch[1]['SequenceNumber']) > int(first['SequenceNumber'])
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
    process.terminate()
    process.wait(timeout=30)
    emulator()
    assert scheduler.get_schedule(Name='record')['Target']['Input'] == request['Target']['Input']
    assert stream_records(kinesis) == batch


def test_universal_put_records_explicit_hash_keys_and_native_readback(emulator):
    _, endpoint, database = emulator()
    execution_role(endpoint)
    allow_batch(endpoint)
    scheduler, kinesis = client(endpoint, 'scheduler'), client(endpoint, 'kinesis')
    arn = create(kinesis, count=3)['StreamARN']
    shards = kinesis.list_shards(StreamName='events')['Shards']
    entries = [{'Data': base64.b64encode(bytes([index, 0, 255])).decode(),
                'PartitionKey': 'batch-<aws.scheduler.attempt-number>',
                'ExplicitHashKey': shard['HashKeyRange']['StartingHashKey']}
               for index, shard in enumerate(shards)]
    scheduler.create_schedule(**universal('batch', 'putRecords', {'StreamARN': arn, 'Records': entries}))
    received = wait_records(kinesis, 3)
    assert len(received) == 3
    for index, shard in enumerate(shards):
        record, = [record for record in received if record['ShardId'] == shard['ShardId']]
        assert record['Data'] == bytes([index, 0, 255]) and record['PartitionKey'] == 'batch-1'
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))


@pytest.mark.parametrize('operation', ['putRecord', 'putRecords'])
def test_universal_kinesis_validation_preserves_schedule(emulator, operation):
    _, endpoint, _ = emulator()
    execution_role(endpoint)
    allow_batch(endpoint)
    scheduler = client(endpoint, 'scheduler')
    entry = {'Data': 'AP8Q', 'PartitionKey': 'valid'}
    payload = {'StreamName': 'events', **(entry if operation == 'putRecord' else {'Records': [entry]})}
    request = universal('existing', operation, payload)
    request['State'] = 'DISABLED'
    scheduler.create_schedule(**request)
    original = describe(scheduler, Name='existing')
    invalid = [None, [], {}, dict(payload, Unknown=True), dict(payload, StreamName=3),
               dict(payload, StreamName='')]
    invalid += [{key: value for key, value in payload.items() if key != 'StreamName'}]
    invalid += [dict(payload, StreamARN=arn) for arn in [
        'arn:aws:kinesis:eu-west-1:000000000000:stream/events',
        'arn:aws:kinesis:us-east-1:123456789012:stream/events',
        'arn:aws:kinesis:us-east-1:000000000000:stream/other']]
    bad_entries = [dict(entry, **fields) for fields in [
        {'Data': 3}, {'Data': 'not base64!'}, {'PartitionKey': 3}, {'PartitionKey': ''},
        {'PartitionKey': 'x' * 257}, {'ExplicitHashKey': '-1'}, {'ExplicitHashKey': str(2**128)},
        {'ExplicitHashKey': 3}, {'Unknown': True}]]
    bad_entries += [{'PartitionKey': 'valid'}]
    if operation == 'putRecord':
        invalid += [dict(StreamName='events', **entry) for entry in bad_entries]
        invalid += [dict(payload, SequenceNumberForOrdering=value) for value in [3, '', 'abc', '1' * 130]]
    else:
        invalid += [dict(payload, Records=value) for value in [[], {}, [None], [{}], [entry] * 501]]
        invalid += [dict(payload, Records=[entry, bad]) for bad in bad_entries]
        invalid += [dict(payload, Records=[dict(entry, SequenceNumberForOrdering='1')])]
    for body in invalid:
        updated = dict(request, Target=dict(request['Target'], Input=json.dumps(body)))
        error('ValidationException', scheduler.update_schedule, **updated)
        assert describe(scheduler, Name='existing') == original
        error('ValidationException', scheduler.create_schedule, **dict(updated, Name='invalid'))
    for body in ('not JSON', None):
        target = dict(request['Target'])
        if body is None:
            target.pop('Input')
        else:
            target['Input'] = body
        error('ValidationException', scheduler.create_schedule, **dict(request, Name='invalid', Target=target))
    target = dict(request['Target'], KinesisParameters={'PartitionKey': 'ambiguous'})
    error('ValidationException', scheduler.update_schedule, **dict(request, Target=target))
    assert describe(scheduler, Name='existing') == original
    assert [item['Name'] for item in scheduler.list_schedules()['Schedules']] == ['existing']


@pytest.mark.parametrize('operation', ['putRecord', 'putRecords'])
def test_universal_kinesis_retry_restart_and_dead_letter(emulator, operation):
    process, endpoint, database = emulator()
    execution_role(endpoint)
    allow_batch(endpoint)
    scheduler, kinesis, sqs = [client(endpoint, service) for service in ('scheduler', 'kinesis', 'sqs')]
    entry = {'Data': 'AP8Q', 'PartitionKey': 'attempt-<aws.scheduler.attempt-number>'}
    payload = {'StreamName': 'events', **(entry if operation == 'putRecord' else {'Records': [entry]})}
    scheduler.create_schedule(**universal('retry', operation, payload))
    wait(lambda: records(database, "SELECT attempts FROM scheduler_deliveries WHERE schedule LIKE '%/retry' AND attempts=1"))
    execute(database, "UPDATE scheduler_deliveries SET available=? WHERE schedule LIKE '%/retry'", (time.time()+3600,))
    process.terminate()
    process.wait(timeout=30)
    emulator()
    create(kinesis)
    execute(database, "UPDATE scheduler_deliveries SET available=? WHERE schedule LIKE '%/retry'", (time.time()-1,))
    first, = wait_records(kinesis, 1)
    assert first['Data'] == b'\x00\xff\x10' and first['PartitionKey'] == 'attempt-2'
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
    dead, dead_arn = queue(sqs, 'kinesis-dead')
    request = universal('dead', operation, dict(payload, StreamName='missing'))
    request['Target'].update(DeadLetterConfig={'Arn': dead_arn}, RetryPolicy={'MaximumRetryAttempts': 1})
    scheduler.create_schedule(**request)
    letter, = messages(sqs, dead, wait=10)
    expected = json.loads(request['Target']['Input'].replace('<aws.scheduler.attempt-number>', '2'))
    assert json.loads(letter['Body']) == expected
    attributes = letter['MessageAttributes']
    assert attributes['TARGET_ARN']['StringValue'] == TARGET + operation
    assert attributes['ERROR_CODE']['StringValue'] == 'ResourceNotFoundException'
    assert attributes['RETRY_ATTEMPTS']['StringValue'] == '1'
    assert attributes['EXHAUSTED_RETRY_CONDITION']['StringValue'] == 'MaximumRetryAttempts'
    assert stream_records(kinesis) == [first]


@pytest.mark.parametrize('operation', ['putRecord', 'putRecords'])
def test_universal_kinesis_standalone_discovery(services, operation):
    _, iam, _ = services('iam')
    services('sts')
    execution_role(iam)
    allow_batch(iam)
    _, endpoint, _ = services('kinesis')
    kinesis = client(endpoint, 'kinesis')
    create(kinesis, count=3)
    _, endpoint, database = services('scheduler')
    scheduler = client(endpoint, 'scheduler')
    entry = {'Data': 'AP8Q', 'PartitionKey': 'standalone-<aws.scheduler.attempt-number>',
             'ExplicitHashKey': str(2**128 - 1)}
    payload = {'StreamName': 'events', **(entry if operation == 'putRecord' else {'Records': [entry]})}
    scheduler.create_schedule(**universal('standalone', operation, payload))
    first, = wait_records(kinesis, 1)
    assert first['Data'] == b'\x00\xff\x10' and first['PartitionKey'] == 'standalone-1'
    assert first['ShardId'] == kinesis.list_shards(StreamName='events')['Shards'][-1]['ShardId']
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))


def test_maximum_batch_uses_distribution_strategy_at_delivery(emulator):
    _, endpoint, database = emulator()
    execution_role(endpoint)
    allow_batch(endpoint)
    scheduler, kinesis, sqs = [client(endpoint, name) for name in ('scheduler', 'kinesis', 'sqs')]
    kinesis.create_stream(StreamName='events', StreamModeDetails={'StreamMode': 'ON_DEMAND'},
                          RecordDistributionStrategy='AUTO')
    arn = kinesis.describe_stream_summary(StreamName='events')['StreamDescriptionSummary']['StreamARN']
    entries = [{'Data': base64.b64encode(i.to_bytes(2, 'big')).decode()} for i in range(500)]
    payload = dict(StreamARN=arn, Records=entries)
    scheduler.create_schedule(**universal('auto', 'putRecords', payload))
    batch = wait_records(kinesis, 500)
    assert sorted(int.from_bytes(row['Data'], 'big') for row in batch) == list(range(500))
    assert {row['ShardId'] for row in batch} == {
        shard['ShardId'] for shard in kinesis.list_shards(StreamARN=arn)['Shards']}
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))

    kinesis.update_stream_record_distribution_strategy(
        StreamARN=arn, RecordDistributionStrategy='USER_PARTITION_KEY')
    dead, dead_arn = queue(sqs, 'key-required')
    request = universal('manual', 'putRecords', payload)
    request['Target'].update(DeadLetterConfig={'Arn': dead_arn}, RetryPolicy={'MaximumRetryAttempts': 0})
    scheduler.create_schedule(**request)
    letter, = messages(sqs, dead, wait=10)
    assert 'PartitionKey' in letter['MessageAttributes']['ERROR_MESSAGE']['StringValue']
    assert json.loads(letter['Body']) == payload
    assert len(stream_records(kinesis)) == 500
