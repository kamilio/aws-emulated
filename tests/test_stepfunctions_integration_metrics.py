"""Native AWS/States service integration metrics, including durable task attempts.

https://docs.aws.amazon.com/step-functions/latest/dg/procedure-cw-metrics.html
"""
import json
import time

import pytest

from test_cloudwatch_metrics import client as cloudwatch_client
from test_scheduler import records, wait
from test_sns import client as service, queue
from test_stepfunctions import client, finished, history, machine, start, wait_for_history
from test_stepfunctions_sqs import task


COUNTERS = ['ServiceIntegrationsScheduled', 'ServiceIntegrationsStarted',
            'ServiceIntegrationsSucceeded', 'ServiceIntegrationsFailed']
TIMINGS = ['ServiceIntegrationRunTime', 'ServiceIntegrationScheduleTime',
           'ServiceIntegrationTime']


def metrics(api, resource, since):
    return {name: sorted(api.get_metric_statistics(
        Namespace='AWS/States', MetricName=name,
        Dimensions=[{'Name': 'ServiceIntegrationResourceArn', 'Value': resource}],
        StartTime=since, EndTime=since + 600, Period=60,
        Statistics=['Sum', 'SampleCount', 'Minimum', 'Maximum'],
        Unit='Count' if name in COUNTERS else 'Milliseconds')['Datapoints'],
        key=lambda point: point['Timestamp']) for name in COUNTERS + TIMINGS}


def assert_counts(points, scheduled, started, succeeded, failed):
    for name, expected in zip(COUNTERS, [scheduled, started, succeeded, failed]):
        assert sum(point['Sum'] for point in points[name]) == expected, (name, points)


def assert_timings(points, events):
    scheduled = [event['timestamp'] for event in events if event['type'] == 'TaskScheduled']
    started = [event['timestamp'] for event in events if event['type'] == 'TaskStarted']
    closed = [event['timestamp'] for event in events
              if event['type'] in ['TaskSucceeded', 'TaskFailed']]
    assert len(scheduled) == len(started) == len(closed) > 0
    for name, beginnings, endings in zip(TIMINGS,
            [started, scheduled, scheduled], [closed, started, closed]):
        assert sum(point['SampleCount'] for point in points[name]) == len(closed), name
        assert all(point['Unit'] == 'Milliseconds' and point['Minimum'] >= 0
                   for point in points[name]), (name, points)
        expected = sum((end - begin).total_seconds() * 1000
                       for begin, end in zip(beginnings, endings))
        # History and metrics can independently round timestamps to milliseconds.
        assert sum(point['Sum'] for point in points[name]) == pytest.approx(
            expected, abs=2 * len(closed)), (name, points)


@pytest.mark.parametrize('retries', [0, 2])
def test_failed_attempt_metrics_survive_catch_and_success(emulator, retries):
    _, endpoint, database = emulator()
    api, sqs, cw = client(endpoint), service(endpoint, 'sqs'), cloudwatch_client(endpoint)
    since = int(time.time() // 60) * 60 - 60
    url, queue_arn = queue(sqs, 'notifications')
    lookup = task('getQueueUrl', {'QueueName': 'missing'}, Next='Unexpected',
        Retry=[{'ErrorEquals': ['States.ALL'], 'MaxAttempts': retries,
                'IntervalSeconds': 1, 'BackoffRate': 1}],
        Catch=[{'ErrorEquals': ['States.ALL'], 'ResultPath': '$.failure', 'Next': 'Notify'}])
    notify = {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage',
              'Parameters': {'QueueUrl': url, 'MessageBody': 'caught'},
              'ResultPath': '$.sent', 'End': True}
    arn = machine(api, {
        'Lookup': lookup, 'Unexpected': {'Type': 'Fail'}, 'Notify': notify,
    }, type='STANDARD')['stateMachineArn']
    execution = start(api, arn)
    output = json.loads(finished(api, execution)['output'])
    assert output['failure']['Error'] == 'Sqs.QueueDoesNotExistException'
    assert sqs.receive_message(QueueUrl=url)['Messages'][0]['Body'] == 'caught'
    events = history(api, execution)
    attempts = retries + 1
    assert sum(event['type'] == 'TaskFailed' for event in events) == attempts
    assert sum(event['type'] == 'TaskSucceeded' for event in events) == 1
    wait(lambda: not records(database, 'SELECT 1 FROM service_metric_pending LIMIT 1'))
    failed = metrics(cw, lookup['Resource'], since)
    succeeded = metrics(cw, notify['Resource'], since)
    assert_counts(failed, attempts, attempts, 0, attempts)
    assert_counts(succeeded, 1, 1, 1, 0)
    # The final task's scheduled, started and succeeded events follow all failures.
    task_events = [event for event in events if event['type'] in
                   ['TaskScheduled', 'TaskStarted', 'TaskSucceeded', 'TaskFailed']]
    assert_timings(failed, task_events[:-3])
    assert_timings(succeeded, task_events[-3:])
    execution_points = cw.get_metric_statistics(Namespace='AWS/States',
        MetricName='ExecutionsSucceeded', Dimensions=[{'Name': 'StateMachineArn', 'Value': arn}],
        StartTime=since, EndTime=since + 600, Period=60, Statistics=['Sum'])['Datapoints']
    assert sum(point['Sum'] for point in execution_points) == 1
    execution_points = cw.get_metric_statistics(Namespace='AWS/States',
        MetricName='ExecutionsFailed', Dimensions=[{'Name': 'StateMachineArn', 'Value': arn}],
        StartTime=since, EndTime=since + 600, Period=60, Statistics=['Sum'])['Datapoints']
    assert sum(point['Sum'] for point in execution_points) == 0
    # The dimension is the full Task Resource, not the destination queue ARN.
    assert all(not points for points in metrics(cw, queue_arn, since).values())


def test_integration_metrics_resume_once_and_persist_after_completion(emulator):
    process, endpoint, database = emulator()
    api, sqs, cw = client(endpoint), service(endpoint, 'sqs'), cloudwatch_client(endpoint)
    since = int(time.time() // 60) * 60 - 60
    url, _ = queue(sqs, 'work')
    poll = task('receiveMessage', {'QueueUrl': url, 'WaitTimeSeconds': 20}, End=True)
    arn = machine(api, {'Poll': poll}, type='STANDARD')['stateMachineArn']
    execution = start(api, arn)
    wait_for_history(api, execution, 'TaskStarted')
    assert api.describe_execution(executionArn=execution)['status'] == 'RUNNING'
    wait(lambda: not records(database, 'SELECT 1 FROM service_metric_pending LIMIT 1'))
    before = metrics(cw, poll['Resource'], since)
    assert_counts(before, 1, 1, 0, 0)
    process.kill()
    process.wait(timeout=10)
    process, _, _ = emulator()
    assert metrics(cw, poll['Resource'], since) == before
    sent = sqs.send_message(QueueUrl=url, MessageBody='resume')
    output = json.loads(finished(api, execution)['output'])
    assert output['Messages'][0]['MessageId'] == sent['MessageId']
    events = history(api, execution)
    for kind in ['TaskScheduled', 'TaskStarted', 'TaskSucceeded']:
        assert sum(event['type'] == kind for event in events) == 1
    wait(lambda: not records(database, 'SELECT 1 FROM service_metric_pending LIMIT 1'))
    completed = metrics(cw, poll['Resource'], since)
    assert_counts(completed, 1, 1, 1, 0)
    assert_timings(completed, events)
    assert sum(point['Sum'] for point in completed['ServiceIntegrationRunTime']) > 0
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert finished(api, execution)['status'] == 'SUCCEEDED'
    assert history(api, execution) == events
    assert metrics(cw, poll['Resource'], since) == completed


def test_timed_out_long_poll_is_counted_separately_from_failure(emulator):
    _, endpoint, database = emulator()
    api, sqs, cw = client(endpoint), service(endpoint, 'sqs'), cloudwatch_client(endpoint)
    since = int(time.time() // 60) * 60 - 60
    url, _ = queue(sqs, 'timeouts')
    poll = task('receiveMessage', {'QueueUrl': url, 'WaitTimeSeconds': 20}, TimeoutSeconds=1, End=True)
    arn = machine(api, {'Poll': poll})['stateMachineArn']
    assert finished(api, start(api, arn), 'FAILED')['error'] == 'States.Timeout'
    wait(lambda: not records(database, 'SELECT 1 FROM service_metric_pending LIMIT 1'))
    points = metrics(cw, poll['Resource'], since)
    assert_counts(points, 1, 1, 0, 0)
    assert sum(p['Sum'] for p in points['ServiceIntegrationRunTime']) >= 950
    timed_out = cw.get_metric_statistics(
        Namespace='AWS/States', MetricName='ServiceIntegrationsTimedOut',
        Dimensions=[{'Name': 'ServiceIntegrationResourceArn', 'Value': poll['Resource']}],
        StartTime=since, EndTime=since + 600, Period=60, Statistics=['Sum'])['Datapoints']
    assert sum(p['Sum'] for p in timed_out) == 1
