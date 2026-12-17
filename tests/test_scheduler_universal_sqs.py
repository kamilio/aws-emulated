"""Universal SQS SendMessage targets use the native queue delivery path."""
import json
import time

import pytest
from botocore.exceptions import ClientError

from test_scheduler import boot, config, describe, execute, records, wait
from test_sns import client, messages, queue

TARGET = 'arn:aws:scheduler:::aws-sdk:sqs:sendMessage'


def universal(name, url, **fields):
    request = config(name, target=TARGET)
    request['Target']['Input'] = json.dumps({'QueueUrl': url, 'MessageBody': 'scheduled', **fields})
    return request


def test_universal_sqs_body_attributes_context_and_restart(emulator):
    process, endpoint, database = boot(emulator)
    scheduler, sqs = client(endpoint, 'scheduler'), client(endpoint, 'sqs')
    url, _ = queue(sqs, 'universal')
    body = json.dumps({'schedule': '<aws.scheduler.schedule-arn>', 'execution': '<aws.scheduler.execution-id>',
                       'attempt': '<aws.scheduler.attempt-number>', 'time': '<aws.scheduler.scheduled-time>',
                       'large': 9007199254740993, 'text': 'λ café'})
    attributes = {'schedule': {'DataType': 'String', 'StringValue': '<aws.scheduler.schedule-arn>'},
                  'number': {'DataType': 'Number', 'StringValue': '42'},
                  'binary': {'DataType': 'Binary', 'BinaryValue': 'AP8Q'}}
    trace = 'Root=1-5759e988-bd862e3fe1be46a994272793;Parent=53995c3f42cd8ad8;Sampled=1;Attempt=<aws.scheduler.attempt-number>'
    request = universal('universal', url, MessageBody=body, DelaySeconds=0, MessageAttributes=attributes,
                        MessageSystemAttributes={'AWSTraceHeader': {'DataType': 'String', 'StringValue': trace}})
    request['Target']['Input'] = request['Target']['Input'].replace('<', r'\u003c').replace('>', r'\u003e')
    schedule = scheduler.create_schedule(**request)['ScheduleArn']
    received = messages(sqs, url, wait=5)[0]
    payload = json.loads(received['Body'])
    assert payload['schedule'] == schedule and payload['attempt'] == '1'
    assert payload['execution'] and payload['time'].endswith('Z')
    assert payload['large'] == 9007199254740993 and payload['text'] == 'λ café'
    assert received['MessageAttributes'] == {
        'schedule': {'DataType': 'String', 'StringValue': schedule},
        'number': attributes['number'], 'binary': {'DataType': 'Binary', 'BinaryValue': b'\x00\xff\x10'}}
    assert received['Attributes']['AWSTraceHeader'] == trace.replace('<aws.scheduler.attempt-number>', '1')
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
    process.terminate(); process.wait(timeout=30); boot(emulator)
    target = scheduler.get_schedule(Name='universal')['Target']
    assert target['Arn'] == TARGET and target['Input'] == request['Target']['Input']
    assert not sqs.receive_message(QueueUrl=url).get('Messages')


@pytest.mark.parametrize('content_based', [False, True])
def test_universal_sqs_fifo_group_and_deduplication(emulator, content_based):
    _, endpoint, database = boot(emulator)
    scheduler, sqs = client(endpoint, 'scheduler'), client(endpoint, 'sqs')
    url, _ = queue(sqs, 'universal.fifo')
    if content_based:
        sqs.set_queue_attributes(QueueUrl=url, Attributes={'ContentBasedDeduplication': 'true'})
    fields = {'MessageGroupId': 'jobs'}
    if not content_based:
        fields['MessageDeduplicationId'] = 'same-token'
    scheduler.create_schedule(**universal('first', url, **fields))
    first = messages(sqs, url, wait=5)[0]
    assert first['Body'] == 'scheduled' and first['Attributes']['MessageGroupId'] == 'jobs'
    if not content_based:
        assert first['Attributes']['MessageDeduplicationId'] == 'same-token'
    scheduler.create_schedule(**universal('duplicate', url, **fields))
    wait(lambda: records(database, "SELECT name FROM scheduler_schedules WHERE name='duplicate' AND due>?", (time.time(),)))
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
    assert not sqs.receive_message(QueueUrl=url).get('Messages')


def test_universal_sqs_validation_preserves_existing_schedule(emulator):
    _, endpoint, _ = boot(emulator)
    scheduler, sqs = client(endpoint, 'scheduler'), client(endpoint, 'sqs')
    url, _ = queue(sqs, 'validation')
    request = universal('valid', url, MessageSystemAttributes={
        'AWSTraceHeader': {'DataType': 'String', 'StringValue': 'validated-by-sqs-at-delivery'}})
    request['State'] = 'DISABLED'
    scheduler.create_schedule(**request)
    original = describe(scheduler, Name='valid')
    invalid = [None, [], {}, {'QueueUrl': url}, {'MessageBody': 'body'},
               {'QueueUrl': 3, 'MessageBody': 'body'}, {'QueueUrl': url, 'MessageBody': 3},
               {'QueueUrl': url, 'MessageBody': ''}]
    invalid += [{'QueueUrl': url, 'MessageBody': 'body', **fields} for fields in [
        {'Unknown': True}, {'DelaySeconds': -1}, {'DelaySeconds': 901}, {'DelaySeconds': '1'},
        {'MessageGroupId': 3}, {'MessageDeduplicationId': 3}, {'MessageAttributes': []}]]
    invalid += [{'QueueUrl': url, 'MessageBody': 'body', 'MessageSystemAttributes': attributes} for attributes in [
        None, [], {'Unknown': {'DataType': 'String', 'StringValue': 'value'}},
        {'AWSTraceHeader': None}, {'AWSTraceHeader': {}},
        {'AWSTraceHeader': {'DataType': 'Number', 'StringValue': '1'}},
        {'AWSTraceHeader': {'DataType': 'String.custom', 'StringValue': 'value'}},
        {'AWSTraceHeader': {'DataType': 'String'}},
        {'AWSTraceHeader': {'DataType': 'String', 'StringValue': 1}},
        {'AWSTraceHeader': {'DataType': 'String', 'StringValue': 'value', 'BinaryValue': 'AA=='}}]]
    invalid += [{'QueueUrl': foreign, 'MessageBody': 'body'} for foreign in [
        'https://sqs.eu-west-1.amazonaws.com/000000000000/validation',
        'https://sqs.us-east-1.amazonaws.com/123456789012/validation',
        'https://example.com/000000000000/validation', 'not-a-url',
        url+'?ignored=true', url+'#fragment', url+'/extra']]
    for fields in invalid:
        updated = dict(request, Target=dict(request['Target'], Input=json.dumps(fields)))
        with pytest.raises(ClientError):
            scheduler.update_schedule(**updated)
        assert describe(scheduler, Name='valid') == original
    for value in ['not JSON', None]:
        target = dict(request['Target'])
        if value is None:
            target.pop('Input')
        else:
            target['Input'] = value
        with pytest.raises(ClientError):
            scheduler.create_schedule(**dict(request, Name='invalid', Target=target))
    assert [item['Name'] for item in scheduler.list_schedules()['Schedules']] == ['valid']


def test_universal_sqs_retry_restart_and_dead_letter(emulator):
    process, endpoint, database = boot(emulator)
    scheduler, sqs = client(endpoint, 'scheduler'), client(endpoint, 'sqs')
    url, _ = queue(sqs, 'later')
    sqs.delete_queue(QueueUrl=url)
    request = universal('retry', url, MessageBody='attempt=<aws.scheduler.attempt-number>')
    scheduler.create_schedule(**request)
    wait(lambda: records(database, "SELECT attempts FROM scheduler_deliveries WHERE schedule LIKE '%/retry' AND attempts=1"))
    execute(database, "UPDATE scheduler_deliveries SET available=? WHERE schedule LIKE '%/retry'", (time.time()+3600,))
    process.terminate(); process.wait(timeout=30); boot(emulator)
    assert queue(sqs, 'later')[0] == url
    execute(database, "UPDATE scheduler_deliveries SET available=? WHERE schedule LIKE '%/retry'", (time.time()-1,))
    assert messages(sqs, url, wait=5)[0]['Body'] == 'attempt=2'
    wait(lambda: not records(database, "SELECT id FROM scheduler_deliveries WHERE schedule LIKE '%/retry'"))
    dead, dead_arn = queue(sqs, 'universal-dead')
    request = universal('dead', url+'-missing', MessageBody='attempt=<aws.scheduler.attempt-number>')
    request['Target'].update(DeadLetterConfig={'Arn': dead_arn}, RetryPolicy={'MaximumRetryAttempts': 1})
    scheduler.create_schedule(**request)
    result = messages(sqs, dead, wait=10)[0]
    assert json.loads(result['Body']) == {'QueueUrl': url+'-missing', 'MessageBody': 'attempt=2'}
    assert result['MessageAttributes']['TARGET_ARN']['StringValue'] == TARGET
    assert result['MessageAttributes']['EXHAUSTED_RETRY_CONDITION']['StringValue'] == 'MaximumRetryAttempts'
    assert result['MessageAttributes']['RETRY_ATTEMPTS']['StringValue'] == '1'
    assert not sqs.receive_message(QueueUrl=url).get('Messages')


def test_templated_sqs_preserves_application_body(emulator):
    _, endpoint, _ = boot(emulator)
    scheduler, sqs = client(endpoint, 'scheduler'), client(endpoint, 'sqs')
    url, arn = queue(sqs, 'templated')
    body = json.dumps({'QueueUrl': 'application data', 'MessageBody': 'application body'})
    request = config('templated', target=arn)
    request['Target']['Input'] = body
    scheduler.create_schedule(**request)
    assert messages(sqs, url, wait=5)[0]['Body'] == body


@pytest.mark.parametrize('region,partition,suffix', [
    ('us-east-1', 'aws', 'amazonaws.com'),
    ('cn-north-1', 'aws-cn', 'amazonaws.com.cn'),
])
def test_aws_queue_url_resolves_to_local_queue(emulator, region, partition, suffix):
    from test_scheduler import execution_role

    _, endpoint, _ = boot(emulator)
    scheduler = client(endpoint, 'scheduler', region=region)
    sqs = client(endpoint, 'sqs', region=region)
    local, _ = queue(sqs, 'regional')
    request = universal('regional', f'https://sqs.{region}.{suffix}/000000000000/regional')
    request['Target']['Arn'] = f'arn:{partition}:scheduler:::aws-sdk:sqs:sendMessage'
    request['Target']['RoleArn'] = execution_role(endpoint, region=region)
    scheduler.create_schedule(**request)
    assert messages(sqs, local, wait=5)[0]['Body'] == 'scheduled'
