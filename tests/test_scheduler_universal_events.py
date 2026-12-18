"""Universal PutEvents delivers complete batches through native EventBridge rules."""
import json
from datetime import datetime

from test_discovered_logs import services
from test_scheduler import config, describe, error, execution_role, records, wait
from test_sns import client, messages, queue

TARGET = 'arn:aws:scheduler:::aws-sdk:eventbridge:putEvents'


def universal(name, entries):
    request = config(name, target=TARGET)
    request['Target']['Input'] = json.dumps({'Entries': entries})
    return request


def route(events, sqs, bus):
    url, arn = queue(sqs, bus)
    events.put_rule(Name='scheduled', EventBusName=bus,
                    EventPattern=json.dumps({'source': [{'prefix': 'scheduled.'}]}))
    assert events.put_targets(Rule='scheduled', EventBusName=bus,
                              Targets=[{'Id': 'queue', 'Arn': arn}])['FailedEntryCount'] == 0
    return url


def test_universal_events_batch_context_fields_and_restart(emulator):
    process, endpoint, database = emulator()
    execution_role(endpoint)
    scheduler, events, sqs = [client(endpoint, service) for service in ('scheduler', 'events', 'sqs')]
    bus = events.create_event_bus(Name='scheduled')['EventBusArn']
    default = route(events, sqs, 'default')
    custom = route(events, sqs, 'scheduled')
    detail = json.dumps({'nested': [{'schedule': '<aws.scheduler.schedule-arn>',
                                   'execution': '<aws.scheduler.execution-id>',
                                   'attempt': '<aws.scheduler.attempt-number>',
                                   'time': '<aws.scheduler.scheduled-time>'}],
                         'large': 9007199254740993}).replace('<', r'\u003c').replace('>', r'\u003e')
    entries = [
        {'Source': 'scheduled.first', 'DetailType': 'first', 'Detail': '{"index":1}'},
        {'Source': 'scheduled.context', 'DetailType': 'attempt-<aws.scheduler.attempt-number>',
         'Detail': detail, 'EventBusName': 'scheduled',
         'Resources': ['<aws.scheduler.schedule-arn>'], 'Time': 1700000000,
         'TraceHeader': 'Root=1-67891233-abcdef012345678912345678'},
        {'Source': 'scheduled.third', 'DetailType': 'third', 'Detail': '{"index":3}',
         'EventBusName': bus, 'Resources': ['arn:aws:s3:::scheduled-resource'],
         'Time': '<aws.scheduler.scheduled-time>'},
    ]
    request = universal('batch', entries)
    schedule = scheduler.create_schedule(**request)['ScheduleArn']
    first, = messages(sqs, default, wait=5)
    first = json.loads(first['Body'])
    assert first['source'] == 'scheduled.first' and first['detail'] == {'index': 1}
    assert first['detail-type'] == 'first' and first['resources'] == []
    batch = [json.loads(row['Body']) for row in messages(sqs, custom, count=2, wait=5)]
    assert len(batch) == 2
    context = next(event for event in batch if event['source'] == 'scheduled.context')
    third = next(event for event in batch if event['source'] == 'scheduled.third')
    nested = context['detail']['nested'][0]
    assert nested['schedule'] == schedule and nested['attempt'] == '1'
    assert nested['execution'] and nested['time'].endswith('Z')
    assert context['detail']['large'] == 9007199254740993
    assert context['detail-type'] == 'attempt-1' and context['resources'] == [schedule]
    assert context['time'] == '2023-11-14T22:13:20Z'
    assert third['detail'] == {'index': 3} and third['detail-type'] == 'third'
    assert third['resources'] == ['arn:aws:s3:::scheduled-resource']
    assert datetime.fromisoformat(third['time']).timestamp() == int(datetime.fromisoformat(nested['time']).timestamp())
    assert len({event['id'] for event in [first, *batch]}) == 3
    assert all(event['account'] == '000000000000' and event['region'] == 'us-east-1'
               for event in [first, *batch])
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
    process.terminate()
    process.wait(timeout=30)
    emulator()
    stored = scheduler.get_schedule(Name='batch')['Target']
    assert stored['Arn'] == TARGET and stored['Input'] == request['Target']['Input']
    assert not sqs.receive_message(QueueUrl=default).get('Messages')
    assert not sqs.receive_message(QueueUrl=custom).get('Messages')


def test_universal_events_validation_preserves_existing_schedule(emulator):
    _, endpoint, _ = emulator()
    execution_role(endpoint)
    scheduler = client(endpoint, 'scheduler')
    entry = {'Source': 'scheduled.valid', 'DetailType': 'valid', 'Detail': '{}'}
    request = universal('existing', [entry])
    request['State'] = 'DISABLED'
    scheduler.create_schedule(**request)
    original = describe(scheduler, Name='existing')
    invalid = [None, [], {}, {'entries': [entry]}, {'Entries': {}}, {'Entries': []},
               {'Entries': [entry] * 11}, {'Entries': [None]}, {'Entries': [{}]},
               {'Entries': [entry], 'unknown': True}]
    invalid += [{'Entries': [dict(entry, **fields)]} for fields in [
        {'Source': 3}, {'Source': ''}, {'DetailType': 3}, {'DetailType': ''},
        {'Detail': {}}, {'Detail': 'not JSON'}, {'Detail': '[]'},
        {'EventBusName': 3}, {'Resources': 'resource'}, {'Resources': [3]},
        {'Time': {}}, {'Time': 'not a timestamp'}, {'TraceHeader': 3}, {'unknown': True},
    ]]
    invalid += [{'Entries': [{key: value for key, value in entry.items() if key != missing}]}
                for missing in entry]
    for payload in invalid:
        request['Target']['Input'] = json.dumps(payload)
        error('ValidationException', scheduler.update_schedule, **request)
        assert describe(scheduler, Name='existing') == original
        error('ValidationException', scheduler.create_schedule, **dict(request, Name='invalid'))
    request['Target']['Input'] = json.dumps({'Entries': [entry]})
    for target in ('arn:aws:scheduler:::aws-sdk:events:putEvents',
                   'arn:aws:scheduler:::aws-sdk:eventbridge:PutEvents',
                   'arn:aws:scheduler:::aws-sdk:eventbridge:putRule'):
        request['Target']['Arn'] = target
        error('ValidationException', scheduler.update_schedule, **request)
        assert describe(scheduler, Name='existing') == original
        error('ValidationException', scheduler.create_schedule, **dict(request, Name='invalid'))
    request['Target']['Arn'] = TARGET
    for payload in ('not JSON', None):
        if payload is None:
            request['Target'].pop('Input')
        else:
            request['Target']['Input'] = payload
        error('ValidationException', scheduler.create_schedule, **dict(request, Name='invalid'))
    assert [item['Name'] for item in scheduler.list_schedules()['Schedules']] == ['existing']


def test_universal_events_standalone_discovered_services(services):
    _, iam, _ = services('iam')
    services('sts')
    execution_role(iam)
    _, endpoint, _ = services('sqs')
    sqs = client(endpoint, 'sqs')
    _, endpoint, _ = services('events')
    events = client(endpoint, 'events')
    url = route(events, sqs, 'default')
    _, endpoint, database = services('scheduler')
    scheduler = client(endpoint, 'scheduler')
    entries = [{'Source': 'scheduled.standalone', 'DetailType': 'independent',
                'Detail': json.dumps({'index': index, 'attempt': '<aws.scheduler.attempt-number>'})}
               for index in range(2)]
    scheduler.create_schedule(**universal('standalone', entries))
    batch = [json.loads(row['Body']) for row in messages(sqs, url, count=2, wait=5)]
    assert sorted(event['detail']['index'] for event in batch) == [0, 1]
    assert all(event['detail']['attempt'] == '1' and event['source'] == 'scheduled.standalone'
               and event['detail-type'] == 'independent' for event in batch)
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))


def test_put_events_dead_letter_reports_failure_after_successful_entry(emulator):
    _, endpoint, _ = emulator()
    execution_role(endpoint)
    scheduler, sqs = client(endpoint, 'scheduler'), client(endpoint, 'sqs')
    dead, arn = queue(sqs, 'batch-errors')
    entry = dict(Source='scheduled.example', DetailType='batch', Detail='{}')
    # A numeric timestamp outside EventBridge's date range fails during ingestion.
    request = universal('bad-date', [entry, dict(entry, Time=10**15)])
    request['Target'].update(DeadLetterConfig={'Arn': arn}, RetryPolicy={'MaximumRetryAttempts': 0})
    scheduler.create_schedule(**request)
    letter, = messages(sqs, dead, wait=5)
    attrs = letter['MessageAttributes']
    assert attrs['ERROR_CODE']['StringValue'] == 'InvalidArgument'
    assert attrs['ERROR_MESSAGE']['StringValue'] == 'Invalid Time'
    assert json.loads(letter['Body']) == json.loads(request['Target']['Input'])
