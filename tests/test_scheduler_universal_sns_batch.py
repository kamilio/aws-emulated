"""Universal SNS batches use native fanout, FIFO deduplication and retries."""
import json
import time

from test_scheduler import boot, config, describe, error, execute, records, wait
from test_sns import client, messages, queue

TARGET = 'arn:aws:scheduler:::aws-sdk:sns:publishBatch'
TOPIC = 'arn:aws:sns:us-east-1:000000000000:batch-later'


def universal(name, topic, entries):
    request = config(name, target=TARGET)
    request['Target']['Input'] = json.dumps({'TopicArn': topic, 'PublishBatchRequestEntries': entries})
    return request


def test_universal_sns_batch_context_attributes_and_restart(emulator):
    process, endpoint, database = boot(emulator)
    scheduler, sns, sqs = [client(endpoint, service) for service in ('scheduler', 'sns', 'sqs')]
    topic = sns.create_topic(Name='batch-context')['TopicArn']
    raw, raw_arn = queue(sqs, 'batch-raw')
    wrapped, wrapped_arn = queue(sqs, 'batch-wrapped')
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=raw_arn, Attributes={'RawMessageDelivery': 'true'})
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=wrapped_arn)
    body = json.dumps({'schedule': '<aws.scheduler.schedule-arn>',
                       'execution': '<aws.scheduler.execution-id>',
                       'attempt': '<aws.scheduler.attempt-number>',
                       'time': '<aws.scheduler.scheduled-time>',
                       'large': 9007199254740993, 'text': 'λ café'})
    attrs = {'schedule': {'DataType': 'String', 'StringValue': '<aws.scheduler.schedule-arn>'},
             'amount': {'DataType': 'Number', 'StringValue': '42.5'},
             'binary': {'DataType': 'Binary', 'BinaryValue': 'AP8Q'}}
    entries = [{'Id': 'context', 'Message': body, 'Subject': 'attempt-<aws.scheduler.attempt-number>',
                'MessageAttributes': attrs},
               {'Id': 'protocol', 'Message': json.dumps({'default': 'fallback', 'sqs': 'attempt=<aws.scheduler.attempt-number>'}),
                'MessageStructure': 'json'}]
    request = universal('context', topic, entries)
    request['Target']['Input'] = request['Target']['Input'].replace('<', r'\u003c').replace('>', r'\u003e')
    schedule = scheduler.create_schedule(**request)['ScheduleArn']
    batch = messages(sqs, raw, count=2, wait=5)
    assert len(batch) == 2
    received, = [row for row in batch if row['Body'].startswith('{')]
    payload = json.loads(received['Body'])
    assert payload['schedule'] == schedule and payload['attempt'] == '1'
    assert payload['execution'] and payload['time'].endswith('Z')
    assert payload['large'] == 9007199254740993 and payload['text'] == 'λ café'
    assert received['MessageAttributes'] == {
        'schedule': {'DataType': 'String', 'StringValue': schedule},
        'amount': attrs['amount'], 'binary': {'DataType': 'Binary', 'BinaryValue': b'\x00\xff\x10'}}
    assert [row['Body'] for row in batch if not row['Body'].startswith('{')] == ['attempt=1']
    envelopes = [json.loads(row['Body']) for row in messages(sqs, wrapped, count=2, wait=5)]
    assert len(envelopes) == 2 and all(row['TopicArn'] == topic for row in envelopes)
    envelope, = [row for row in envelopes if row['Message'].startswith('{')]
    assert envelope['Message'] == received['Body'] and envelope['Subject'] == 'attempt-1'
    assert envelope['MessageAttributes']['binary'] == {'Type': 'Binary', 'Value': 'AP8Q'}
    assert [row['Message'] for row in envelopes if not row['Message'].startswith('{')] == ['attempt=1']
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
    process.terminate()
    process.wait(timeout=30)
    boot(emulator)
    stored = scheduler.get_schedule(Name='context')['Target']
    assert stored['Arn'] == TARGET and stored['Input'] == request['Target']['Input']
    assert not sqs.receive_message(QueueUrl=raw).get('Messages')
    assert not sqs.receive_message(QueueUrl=wrapped).get('Messages')


def test_universal_sns_batch_maximum_fifo_order_and_deduplication(emulator):
    _, endpoint, database = boot(emulator)
    scheduler, sns, sqs = [client(endpoint, service) for service in ('scheduler', 'sns', 'sqs')]
    topic = sns.create_topic(Name='batch-order.fifo', Attributes={'FifoTopic': 'true'})['TopicArn']
    url, arn = queue(sqs, 'batch-order.fifo')
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=arn, Attributes={'RawMessageDelivery': 'true'})
    entries = [{'Id': f'entry_{index}-ok', 'Message': f'message-{index}',
                'MessageGroupId': 'group-<aws.scheduler.attempt-number>',
                'MessageDeduplicationId': f'token-{index}'} for index in range(10)]
    scheduler.create_schedule(**universal('first', topic, entries))
    batch = messages(sqs, url, count=10, wait=5)
    assert [row['Body'] for row in batch] == [f'message-{index}' for index in range(10)]
    assert all(row['Attributes']['MessageGroupId'] == 'group-1' for row in batch)
    sequence = [int(row['Attributes']['SequenceNumber']) for row in batch]
    assert all(left < right for left, right in zip(sequence, sequence[1:]))
    scheduler.create_schedule(**universal('duplicate', topic, entries))
    wait(lambda: records(database, "SELECT name FROM scheduler_schedules WHERE name='duplicate' AND due>?", (time.time(),)))
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
    assert not sqs.receive_message(QueueUrl=url).get('Messages')


def test_universal_sns_batch_validation_preserves_existing_schedule(emulator):
    _, endpoint, _ = boot(emulator)
    scheduler = client(endpoint, 'scheduler')
    entry = {'Id': 'valid', 'Message': 'body'}
    request = universal('existing', TOPIC, [entry])
    request['State'] = 'DISABLED'
    scheduler.create_schedule(**request)
    original = describe(scheduler, Name='existing')
    payload = {'TopicArn': TOPIC, 'PublishBatchRequestEntries': [entry]}
    invalid = [None, [], {}, {'TopicArn': TOPIC}, {'PublishBatchRequestEntries': [entry]},
               dict(payload, TopicArn=3), dict(payload, Unknown=True)]
    invalid += [dict(payload, PublishBatchRequestEntries=value) for value in [
        None, {}, [], [None], [{}], [entry, entry],
        [dict(entry, Id=str(index)) for index in range(11)]]]
    invalid += [dict(payload, PublishBatchRequestEntries=[entry, dict(entry, Id='second', **fields)])
                for fields in [
                    {'Message': ''}, {'Message': 3}, {'Unknown': True}, {'Subject': 3},
                    {'Subject': 'x' * 101}, {'MessageStructure': 'text'}, {'MessageAttributes': []},
                    {'MessageAttributes': {'kind': {'DataType': 'String'}}},
                    {'MessageAttributes': {'kind': {'DataType': 'Binary', 'BinaryValue': 'not-base64!'}}},
                    {'MessageGroupId': 3}, {'MessageDeduplicationId': 'standard-topic'}]]
    invalid += [dict(payload, PublishBatchRequestEntries=[dict(entry, Id=value)])
                for value in [None, 3, '', 'bad id', 'bad.id', 'λ', 'x' * 81]]
    invalid += [dict(payload, PublishBatchRequestEntries=[{key: value for key, value in entry.items() if key != missing}])
                for missing in entry]
    invalid += [dict(payload, TopicArn=foreign) for foreign in [
        TARGET, 'arn:aws:sqs:us-east-1:000000000000:q',
        TOPIC.replace('us-east-1', 'eu-west-1'), TOPIC.replace('000000000000', '123456789012'),
        TOPIC.replace('arn:aws:', 'arn:aws-cn:'), TOPIC + '.fifo']]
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
    assert [item['Name'] for item in scheduler.list_schedules()['Schedules']] == ['existing']


def test_universal_sns_batch_retry_restart_and_dead_letter(emulator):
    process, endpoint, database = boot(emulator)
    scheduler, sns, sqs = [client(endpoint, service) for service in ('scheduler', 'sns', 'sqs')]
    entries = [{'Id': str(index), 'Message': f'{index}:attempt=<aws.scheduler.attempt-number>',
                'Subject': 'retry-<aws.scheduler.attempt-number>'} for index in range(2)]
    scheduler.create_schedule(**universal('retry', TOPIC, entries))
    wait(lambda: records(database, "SELECT attempts FROM scheduler_deliveries WHERE schedule LIKE '%/retry' AND attempts=1"))
    execute(database, "UPDATE scheduler_deliveries SET available=? WHERE schedule LIKE '%/retry'", (time.time()+3600,))
    process.terminate()
    process.wait(timeout=30)
    boot(emulator)
    topic = sns.create_topic(Name='batch-later')['TopicArn']
    assert topic == TOPIC
    url, arn = queue(sqs, 'batch-recovered')
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=arn, Attributes={'RawMessageDelivery': 'true'})
    execute(database, "UPDATE scheduler_deliveries SET available=? WHERE schedule LIKE '%/retry'", (time.time()-1,))
    assert sorted(row['Body'] for row in messages(sqs, url, count=2, wait=5)) == ['0:attempt=2', '1:attempt=2']
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
    dead, dead_arn = queue(sqs, 'batch-dead')
    request = universal('dead', TOPIC+'-missing', entries)
    request['Target'].update(DeadLetterConfig={'Arn': dead_arn}, RetryPolicy={'MaximumRetryAttempts': 1})
    schedule = scheduler.create_schedule(**request)['ScheduleArn']
    letter, = messages(sqs, dead, wait=10)
    assert json.loads(letter['Body']) == json.loads(request['Target']['Input'].replace('<aws.scheduler.attempt-number>', '2'))
    attrs = {key: value['StringValue'] for key, value in letter['MessageAttributes'].items()}
    assert attrs['TARGET_ARN'] == TARGET and attrs['SCHEDULE_ARN'] == schedule
    assert attrs['EXHAUSTED_RETRY_CONDITION'] == 'MaximumRetryAttempts' and attrs['RETRY_ATTEMPTS'] == '1'
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
    assert not sqs.receive_message(QueueUrl=url).get('Messages')
