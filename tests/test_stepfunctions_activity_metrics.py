"""Activity metrics from the Step Functions procedure-cw-metrics AWS guide."""
import time

import pytest

from test_cloudwatch_metrics import client as cloudwatch_client
from test_scheduler import wait
from test_stepfunctions import finished, history, machine, start, wait_for_history
from test_stepfunctions_activities import activity, client, task


def metric(api, arn, name, since, unit):
    points = wait(lambda: api.get_metric_statistics(
        Namespace='AWS/States', MetricName=name,
        Dimensions=[{'Name': 'ActivityArn', 'Value': arn}],
        StartTime=since - 60, EndTime=time.time() + 60, Period=60,
        Statistics=['Sum', 'SampleCount'], Unit=unit)['Datapoints'])
    return sum(point['Sum'] for point in points), sum(point['SampleCount'] for point in points)


def test_activity_delayed_claim_and_success_publish_counts_and_durations(emulator):
    _, endpoint, _ = emulator()
    api, metrics = client(endpoint), cloudwatch_client(endpoint)
    arn = activity(api)
    workflow = machine(api, {'Work': task(arn)})['stateMachineArn']
    since = time.time()
    execution = start(api, workflow)
    wait_for_history(api, execution, 'ActivityScheduled')
    time.sleep(.25)
    job = api.get_activity_task(activityArn=arn, workerName='metrics-worker')
    time.sleep(.25)
    api.send_task_success(taskToken=job['taskToken'], output='true')
    finished(api, execution)

    for name in ['ActivitiesScheduled', 'ActivitiesStarted', 'ActivitiesSucceeded']:
        assert metric(metrics, arn, name, since, 'Count') == (1, 1)
    events = {event['type']: event['timestamp'] for event in history(api, execution)}
    intervals = {
        'ActivityScheduleTime': ('ActivityScheduled', 'ActivityStarted'),
        'ActivityRunTime': ('ActivityStarted', 'ActivitySucceeded'),
        'ActivityTime': ('ActivityScheduled', 'ActivitySucceeded'),
    }
    for name, (begin, end) in intervals.items():
        duration, count = metric(metrics, arn, name, since, 'Milliseconds')
        assert count == 1
        assert duration >= 200
        expected = (events[end] - events[begin]).total_seconds() * 1000
        assert duration == pytest.approx(expected, abs=100)
    listed = metrics.list_metrics(Namespace='AWS/States', MetricName='ActivityTime')['Metrics']
    assert {'Namespace': 'AWS/States', 'MetricName': 'ActivityTime',
            'Dimensions': [{'Name': 'ActivityArn', 'Value': arn}]} in listed


def test_activity_heartbeat_timeout_publishes_both_timeout_counts(emulator):
    _, endpoint, _ = emulator()
    api, metrics = client(endpoint), cloudwatch_client(endpoint)
    arn = activity(api)
    workflow = machine(api, {'Work': task(arn, HeartbeatSeconds=1, TimeoutSeconds=10)})['stateMachineArn']
    since = time.time()
    execution = start(api, workflow)
    job = api.get_activity_task(activityArn=arn)
    assert job['taskToken']
    result = finished(api, execution, 'FAILED', timeout=5)
    assert result['error'] == 'States.HeartbeatTimeout'
    for name in ['ActivitiesScheduled', 'ActivitiesStarted',
                 'ActivitiesHeartbeatTimedOut', 'ActivitiesTimedOut']:
        assert metric(metrics, arn, name, since, 'Count') == (1, 1)


def test_activity_failed_attempt_publishes_failure_count(emulator):
    _, endpoint, _ = emulator()
    api, metrics = client(endpoint), cloudwatch_client(endpoint)
    arn = activity(api)
    workflow = machine(api, {'Work': task(arn)})['stateMachineArn']
    since = time.time()
    execution = start(api, workflow)
    job = api.get_activity_task(activityArn=arn)
    api.send_task_failure(taskToken=job['taskToken'], error='WorkerFailed', cause='Activity failed')
    assert finished(api, execution, 'FAILED')['error'] == 'WorkerFailed'
    for name in ['ActivitiesScheduled', 'ActivitiesStarted', 'ActivitiesFailed']:
        assert metric(metrics, arn, name, since, 'Count') == (1, 1)
