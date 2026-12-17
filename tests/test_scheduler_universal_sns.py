"""Universal SNS Publish uses the native topic delivery and Scheduler retries."""
import base64
import json
import time

from test_scheduler import boot, config, describe, error, execute, records, wait
from test_sns import client, messages, queue

TARGET = 'arn:aws:scheduler:::aws-sdk:sns:publish'
TOPIC = 'arn:aws:sns:us-east-1:000000000000:scheduled'


def universal(name, arn=TOPIC, **fields):
    request = config(name, target=TARGET)
    request['Target']['Input'] = json.dumps({'TopicArn': arn, 'Message': 'scheduled', **fields})
    return request


def test_universal_sns_subject_attributes_context_and_restart(emulator):
    process, endpoint, database = boot(emulator)
    scheduler, sns, sqs = [client(endpoint, service) for service in ('scheduler', 'sns', 'sqs')]
    topic = sns.create_topic(Name='scheduled')['TopicArn']
    raw, raw_arn = queue(sqs, 'raw')
    wrapped, wrapped_arn = queue(sqs, 'wrapped')
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=raw_arn, Attributes={'RawMessageDelivery': 'true'})
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=wrapped_arn)
    attrs = {
        'schedule': {'DataType': 'String', 'StringValue': '<aws.scheduler.schedule-arn>'},
        'amount': {'DataType': 'Number', 'StringValue': '42.5'},
        'payload': {'DataType': 'Binary', 'BinaryValue': base64.b64encode(b'binary-data').decode()},
    }
    payload = json.dumps({'schedule': '<aws.scheduler.schedule-arn>', 'execution': '<aws.scheduler.execution-id>', 'attempt': '<aws.scheduler.attempt-number>', 'time': '<aws.scheduler.scheduled-time>', 'large': 9007199254740993})
    request = universal('publish', topic, Message=payload, Subject='attempt-<aws.scheduler.attempt-number>', MessageAttributes=attrs)
    request['Target']['Input'] = request['Target']['Input'].replace('<', r'\u003c').replace('>', r'\u003e')
    schedule = scheduler.create_schedule(**request)['ScheduleArn']
    result = messages(sqs, raw)[0]
    body = json.loads(result['Body'])
    assert body['schedule'] == schedule and body['attempt'] == '1'
    assert body['execution'] and body['time'].endswith('Z') and body['large'] == 9007199254740993
    assert result['MessageAttributes'] == {
        'schedule': {'DataType': 'String', 'StringValue': schedule},
        'amount': attrs['amount'],
        'payload': {'DataType': 'Binary', 'BinaryValue': b'binary-data'},
    }
    envelope = json.loads(messages(sqs, wrapped)[0]['Body'])
    assert envelope['TopicArn'] == topic and envelope['Message'] == result['Body']
    assert envelope['Subject'] == 'attempt-1'
    assert envelope['MessageAttributes']['payload'] == {'Type': 'Binary', 'Value': attrs['payload']['BinaryValue']}
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
    process.terminate(); process.wait(timeout=30); boot(emulator)
    stored = scheduler.get_schedule(Name='publish')['Target']
    assert stored['Arn'] == TARGET and stored['Input'] == request['Target']['Input']
    assert not sqs.receive_message(QueueUrl=raw).get('Messages')
    assert not sqs.receive_message(QueueUrl=wrapped).get('Messages')


def test_universal_sns_retry_restart_and_dead_letter(emulator):
    process, endpoint, database = boot(emulator)
    scheduler, sns, sqs = [client(endpoint, service) for service in ('scheduler', 'sns', 'sqs')]
    request = universal('retry', Message='attempt=<aws.scheduler.attempt-number>;id=<aws.scheduler.execution-id>', Subject='retry')
    scheduler.create_schedule(**request)
    wait(lambda: records(database, "SELECT attempts FROM scheduler_deliveries WHERE schedule LIKE '%/retry' AND attempts=1"))
    execute(database, "UPDATE scheduler_deliveries SET available=? WHERE schedule LIKE '%/retry'", (time.time()+3600,))
    process.terminate(); process.wait(timeout=30); boot(emulator)
    topic = sns.create_topic(Name='scheduled')['TopicArn']
    assert topic == TOPIC
    url, arn = queue(sqs, 'recovered')
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=arn, Attributes={'RawMessageDelivery': 'true'})
    execute(database, "UPDATE scheduler_deliveries SET available=? WHERE schedule LIKE '%/retry'", (time.time()-1,))
    assert messages(sqs, url)[0]['Body'].startswith('attempt=2;id=')
    wait(lambda: not records(database, "SELECT id FROM scheduler_deliveries WHERE schedule LIKE '%/retry'"))
    dead, dead_arn = queue(sqs, 'dead')
    request = universal('dead', TOPIC+'-missing', Message='failed-<aws.scheduler.attempt-number>', Subject='failed', MessageAttributes={'kind': {'DataType': 'String', 'StringValue': 'failure'}})
    request['Target'].update(DeadLetterConfig={'Arn': dead_arn}, RetryPolicy={'MaximumRetryAttempts': 1})
    schedule = scheduler.create_schedule(**request)['ScheduleArn']
    result = messages(sqs, dead, wait=10)[0]
    expected = json.loads(request['Target']['Input'])
    expected['Message'] = 'failed-2'
    assert json.loads(result['Body']) == expected
    attrs = {key: value['StringValue'] for key, value in result['MessageAttributes'].items()}
    assert attrs['TARGET_ARN'] == TARGET and attrs['SCHEDULE_ARN'] == schedule
    assert attrs['EXHAUSTED_RETRY_CONDITION'] == 'MaximumRetryAttempts' and attrs['RETRY_ATTEMPTS'] == '1'
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
    assert not sqs.receive_message(QueueUrl=url).get('Messages')


def test_universal_sns_validation_preserves_existing_schedule(emulator):
    _, endpoint, _ = boot(emulator)
    scheduler = client(endpoint, 'scheduler')
    request = universal('existing')
    request['State'] = 'DISABLED'
    scheduler.create_schedule(**request)
    original = describe(scheduler, Name='existing')
    valid = {'TopicArn': TOPIC, 'Message': 'scheduled'}
    invalid = [None, [], {}, {'TopicArn': TOPIC}, {'Message': 'scheduled'}]
    invalid += [dict(valid, **fields) for fields in [
        {'TopicArn': 3}, {'TopicArn': TARGET}, {'TopicArn': 'arn:aws:sqs:us-east-1:000000000000:q'},
        {'TopicArn': TOPIC.replace('us-east-1', 'eu-west-1')},
        {'TopicArn': TOPIC.replace('000000000000', '123456789012')},
        {'TopicArn': TOPIC.replace('arn:aws:', 'arn:aws-cn:')},
        {'Message': {}}, {'Message': ''}, {'Subject': 3}, {'Subject': 'x'*101},
        {'MessageAttributes': []}, {'MessageAttributes': {'kind': {'DataType': 'String'}}},
        {'MessageAttributes': {'kind': {'DataType': 'Binary', 'BinaryValue': 'not-base64!'}}},
        {'unknown': True},
    ]]
    for fields in invalid:
        request['Target']['Input'] = json.dumps(fields)
        error('ValidationException', scheduler.update_schedule, **request)
        assert describe(scheduler, Name='existing') == original
        error('ValidationException', scheduler.create_schedule, **dict(request, Name='invalid'))
    for payload in ('not JSON', None):
        if payload is None:
            request['Target'].pop('Input')
        else:
            request['Target']['Input'] = payload
        error('ValidationException', scheduler.create_schedule, **dict(request, Name='invalid'))
    assert [item['Name'] for item in scheduler.list_schedules()['Schedules']] == ['existing']


def test_templated_sns_keeps_application_input_unchanged(emulator):
    _, endpoint, _ = boot(emulator)
    scheduler, sns, sqs = [client(endpoint, service) for service in ('scheduler', 'sns', 'sqs')]
    topic = sns.create_topic(Name='scheduled')['TopicArn']
    url, arn = queue(sqs, 'templated')
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=arn, Attributes={'RawMessageDelivery': 'true'})
    request = config('templated', target=topic)
    request['Target']['Input'] = json.dumps({'TopicArn': 'application data', 'Message': 'application message', 'Subject': 'application subject'})
    scheduler.create_schedule(**request)
    assert messages(sqs, url)[0]['Body'] == request['Target']['Input']
