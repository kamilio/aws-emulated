import time
from datetime import datetime, timezone

import pytest

from test_scheduler import boot, config, execute, records, wait
from test_sns import client, messages, queue


# https://docs.aws.amazon.com/scheduler/latest/UserGuide/managing-schedule-flexible-time-windows.html
@pytest.mark.parametrize('window', [
    {'Mode': 'OFF'},
    {'Mode': 'FLEXIBLE', 'MaximumWindowInMinutes': 1},
])
def test_delayed_occurrence_keeps_original_window_and_event_age(emulator, window):
    _, endpoint, database = boot(emulator)
    api, sqs = client(endpoint, 'scheduler'), client(endpoint, 'sqs')
    url, arn = queue(sqs, 'scheduled')
    dead_url, dead_arn = queue(sqs, 'expired')
    request = config(target=arn)
    request['StartDate'] = datetime.fromtimestamp(time.time() + 3600, timezone.utc)
    request['FlexibleTimeWindow'] = window
    request['Target']['RetryPolicy'] = {'MaximumEventAgeInSeconds': 60}
    request['Target']['DeadLetterConfig'] = {'Arn': dead_arn}
    api.create_schedule(**request)
    # Model a worker resuming after missing several hourly occurrences.
    due = int(time.time()) - 7205
    execute(database, 'UPDATE scheduler_schedules SET due=?', (due,))
    dead = messages(sqs, dead_url, wait=5)[0]
    assert dead['MessageAttributes']['ERROR_CODE']['StringValue'] == 'EventAgeExceeded'
    assert dead['MessageAttributes']['SCHEDULED_TIME']['StringValue'] == datetime.fromtimestamp(
        due, timezone.utc
    ).strftime('%Y-%m-%dT%H:%M:%SZ')
    assert not sqs.receive_message(QueueUrl=url).get('Messages')
    next_due = records(database, 'SELECT due FROM scheduler_schedules')[0][0]
    assert next_due > time.time()
    assert (next_due - due) % 3600 == 0
    wait(lambda: not records(database, 'SELECT * FROM scheduler_deliveries'))


@pytest.mark.parametrize(('expression', 'zone', 'start', 'expected'), [
    ('cron(30 2 * * ? *)', 'America/New_York', '2030-03-10T00:00:00+00:00',
     '2030-03-11T06:30:00+00:00'),
    ('cron(30 1 * * ? *)', 'America/New_York', '2030-11-03T00:00:00+00:00',
     '2030-11-03T05:30:00+00:00'),
    ('cron(0 9 ? * MON#2 *)', 'Asia/Kolkata', '2030-01-01T00:00:00+00:00',
     '2030-01-14T03:30:00+00:00'),
])
def test_cron_calendar_and_timezone_at_native_api(emulator, expression, zone, start, expected):
    _, endpoint, database = boot(emulator)
    api = client(endpoint, 'scheduler')
    request = config()
    request.update(ScheduleExpression=expression, ScheduleExpressionTimezone=zone,
                   StartDate=datetime.fromisoformat(start))
    api.create_schedule(**request)
    assert records(database, 'SELECT due FROM scheduler_schedules') == [
        (datetime.fromisoformat(expected).timestamp(),)
    ]
    stored = api.get_schedule(Name=request['Name'])
    assert stored['ScheduleExpression'] == expression
    assert stored['ScheduleExpressionTimezone'] == zone
