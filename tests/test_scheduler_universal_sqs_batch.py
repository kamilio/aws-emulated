"""Universal SQS batches deliver ordered native messages and persist retries."""
import json
import time

from test_scheduler import boot, config, describe, error, execute, records, wait
from test_sns import client, messages, queue

TARGET = 'arn:aws:scheduler:::aws-sdk:sqs:sendMessageBatch'


def universal(name, url, entries):
    request = config(name, target=TARGET)
    request['Target']['Input'] = json.dumps({'QueueUrl': url, 'Entries': entries})
    return request


def test_universal_sqs_batch_context_attributes_and_restart(emulator):
    process, endpoint, database = boot(emulator)
    scheduler, sqs = client(endpoint, 'scheduler'), client(endpoint, 'sqs')
    url, _ = queue(sqs, 'batch-context')
    body = json.dumps({'nested': [{'schedule': '<aws.scheduler.schedule-arn>',
                                   'execution': '<aws.scheduler.execution-id>',
                                   'attempt': '<aws.scheduler.attempt-number>',
                                   'time': '<aws.scheduler.scheduled-time>'}],
                       'large': 9007199254740993, 'text': 'λ café'})
    body = body.replace('<', r'\u003c').replace('>', r'\u003e')
    trace = 'Root=1-5759e988-bd862e3fe1be46a994272793;Parent=53995c3f42cd8ad8;Sampled=1'
    attributes = {'schedule': {'DataType': 'String', 'StringValue': '<aws.scheduler.schedule-arn>'},
                  'number': {'DataType': 'Number', 'StringValue': '42'},
                  'binary': {'DataType': 'Binary', 'BinaryValue': 'AP8Q'}}
    entries = [{'Id': 'context', 'MessageBody': body, 'DelaySeconds': 0,
                'MessageAttributes': attributes,
                'MessageSystemAttributes': {'AWSTraceHeader': {'DataType': 'String', 'StringValue': trace}}},
               {'Id': 'plain', 'MessageBody': 'attempt=<aws.scheduler.attempt-number>'}]
    request = universal('context', url, entries)
    request['Target']['Input'] = request['Target']['Input'].replace('<', r'\u003c').replace('>', r'\u003e')
    schedule = scheduler.create_schedule(**request)['ScheduleArn']
    batch = messages(sqs, url, count=2, wait=5)
    assert len(batch) == 2
    received, = [row for row in batch if row['Body'].startswith('{')]
    payload = json.loads(received['Body'])
    context = payload['nested'][0]
    assert context['schedule'] == schedule and context['attempt'] == '1'
    assert context['execution'] and context['time'].endswith('Z')
    assert payload['large'] == 9007199254740993 and payload['text'] == 'λ café'
    assert received['MessageAttributes'] == {
        'schedule': {'DataType': 'String', 'StringValue': schedule},
        'number': attributes['number'], 'binary': {'DataType': 'Binary', 'BinaryValue': b'\x00\xff\x10'}}
    assert received['Attributes']['AWSTraceHeader'] == trace
    assert [row['Body'] for row in batch if not row['Body'].startswith('{')] == ['attempt=1']
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
    process.terminate()
    process.wait(timeout=30)
    boot(emulator)
    stored = scheduler.get_schedule(Name='context')['Target']
    assert stored['Arn'] == TARGET and stored['Input'] == request['Target']['Input']
    assert not sqs.receive_message(QueueUrl=url).get('Messages')


def test_universal_sqs_batch_maximum_fifo_order_and_deduplication(emulator):
    _, endpoint, database = boot(emulator)
    scheduler, sqs = client(endpoint, 'scheduler'), client(endpoint, 'sqs')
    url, _ = queue(sqs, 'batch-order.fifo')
    entries = [{'Id': f'entry_{index}-ok', 'MessageBody': f'message-{index}',
                'MessageGroupId': 'group-<aws.scheduler.attempt-number>',
                'MessageDeduplicationId': f'token-{index}'} for index in range(10)]
    entries[0]["DelaySeconds"] = 0
    scheduler.create_schedule(**universal('first', url, entries))
    batch = messages(sqs, url, count=10, wait=5)
    assert [row['Body'] for row in batch] == [f'message-{index}' for index in range(10)]
    assert all(row['Attributes']['MessageGroupId'] == 'group-1' for row in batch)
    assert [row['Attributes']['MessageDeduplicationId'] for row in batch] == [f'token-{index}' for index in range(10)]
    sequence = [int(row['Attributes']['SequenceNumber']) for row in batch]
    assert all(left < right for left, right in zip(sequence, sequence[1:]))
    scheduler.create_schedule(**universal('duplicate', url, entries))
    wait(lambda: records(database, "SELECT name FROM scheduler_schedules WHERE name='duplicate' AND due>?", (time.time(),)))
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
    assert not sqs.receive_message(QueueUrl=url).get('Messages')


def test_universal_sqs_batch_validation_preserves_existing_schedule(emulator):
    _, endpoint, _ = boot(emulator)
    scheduler, sqs = client(endpoint, 'scheduler'), client(endpoint, 'sqs')
    url, _ = queue(sqs, 'batch-validation')
    entry = {'Id': 'valid', 'MessageBody': 'body'}
    request = universal('existing', url, [entry])
    request['State'] = 'DISABLED'
    scheduler.create_schedule(**request)
    original = describe(scheduler, Name='existing')
    payload = {'QueueUrl': url, 'Entries': [entry]}
    invalid = [None, [], {}, {'QueueUrl': url}, {'Entries': [entry]},
               dict(payload, QueueUrl=3), dict(payload, Unknown=True)]
    invalid += [dict(payload, Entries=value) for value in [
        None, {}, [], [None], [{}], [entry, entry],
        [dict(entry, Id=str(index)) for index in range(11)]]]
    invalid += [dict(payload, Entries=[dict(entry, **fields)]) for fields in [
        {'Id': None}, {'Id': 3}, {'Id': ''}, {'Id': 'bad id'}, {'Id': 'bad.id'},
        {'Id': 'λ'}, {'Id': 'x' * 81}, {'MessageBody': ''}, {'MessageBody': 3},
        {'Unknown': True}, {'DelaySeconds': -1}, {'DelaySeconds': 901}, {'DelaySeconds': '1'},
        {'MessageGroupId': 3}, {'MessageDeduplicationId': 3}, {'MessageAttributes': []},
        {'MessageSystemAttributes': []},
        {'MessageSystemAttributes': {'Unknown': {'DataType': 'String', 'StringValue': 'value'}}}]]
    invalid += [dict(payload, Entries=[{key: value for key, value in entry.items() if key != missing}])
                for missing in entry]
    invalid += [dict(payload, QueueUrl=foreign) for foreign in [
        'https://sqs.eu-west-1.amazonaws.com/000000000000/batch-validation',
        'https://sqs.us-east-1.amazonaws.com/123456789012/batch-validation',
        'https://example.com/000000000000/batch-validation', 'not-a-url',
        url+'?ignored=true', url+'#fragment', url+'/extra']]
    invalid += [dict(payload, QueueUrl=url + ".fifo", Entries=[entry]),
                dict(payload, QueueUrl=url + ".fifo", Entries=[dict(entry, MessageGroupId="jobs", DelaySeconds=1)])]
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


def test_universal_sqs_batch_retry_restart_and_dead_letter(emulator):
    process, endpoint, database = boot(emulator)
    scheduler, sqs = client(endpoint, 'scheduler'), client(endpoint, 'sqs')
    url, _ = queue(sqs, 'batch-later')
    sqs.delete_queue(QueueUrl=url)
    entries = [{'Id': str(index), 'MessageBody': f'{index}:attempt=<aws.scheduler.attempt-number>'}
               for index in range(2)]
    scheduler.create_schedule(**universal('retry', url, entries))
    wait(lambda: records(database, "SELECT attempts FROM scheduler_deliveries WHERE schedule LIKE '%/retry' AND attempts=1"))
    execute(database, "UPDATE scheduler_deliveries SET available=? WHERE schedule LIKE '%/retry'", (time.time()+3600,))
    process.terminate()
    process.wait(timeout=30)
    boot(emulator)
    assert queue(sqs, 'batch-later')[0] == url
    execute(database, "UPDATE scheduler_deliveries SET available=? WHERE schedule LIKE '%/retry'", (time.time()-1,))
    assert sorted(row['Body'] for row in messages(sqs, url, count=2, wait=5)) == ['0:attempt=2', '1:attempt=2']
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
    dead, arn = queue(sqs, 'batch-dead')
    request = universal('dead', url+'-missing', entries)
    request['Target'].update(DeadLetterConfig={'Arn': arn}, RetryPolicy={'MaximumRetryAttempts': 1})
    scheduler.create_schedule(**request)
    letter, = messages(sqs, dead, wait=10)
    assert json.loads(letter['Body']) == json.loads(request['Target']['Input'].replace('<aws.scheduler.attempt-number>', '2'))
    attrs = letter['MessageAttributes']
    assert attrs['TARGET_ARN']['StringValue'] == TARGET
    assert attrs['EXHAUSTED_RETRY_CONDITION']['StringValue'] == 'MaximumRetryAttempts'
    assert attrs['RETRY_ATTEMPTS']['StringValue'] == '1'
    assert not sqs.receive_message(QueueUrl=url).get('Messages')
