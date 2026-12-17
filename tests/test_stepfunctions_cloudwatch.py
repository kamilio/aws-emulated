import json
import os
import sqlite3
import time

from test_cloudwatch_alarms import info, request, state
from test_cloudwatch_metrics import client as cloudwatch_client
from test_stepfunctions import client, finished, machine, start


def task(operation, parameters, **options):
    return dict(Type='Task', Resource='arn:aws:states:::aws-sdk:cloudwatch:' + operation,
        Parameters=parameters, **options)


def test_cloudwatch_metric_workflow_reads_and_restart(emulator):
    executable = os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY')
    process, endpoint, _ = emulator(executable=executable)
    api, metrics = client(endpoint), cloudwatch_client(endpoint)
    stamp = int(time.time() // 60) * 60 - 600
    dimensions = [{'Name': 'Service', 'Value': 'workflow'}]
    query = dict(Namespace='WorkflowTests', MetricName='Requests', Dimensions=dimensions,
        StartTime=stamp, EndTime=stamp + 60, Period=60,
        Statistics=['Sum', 'SampleCount', 'Average'], Unit='Count')
    states = {
        'Put': task('putMetricData', {'Namespace': 'WorkflowTests', 'MetricData': [
            {'MetricName': 'Requests', 'Timestamp': stamp + 1, 'Value': 4, 'Unit': 'Count', 'Dimensions': dimensions},
            {'MetricName': 'Requests', 'Timestamp': stamp + 2, 'Value': 8, 'Unit': 'Count', 'Dimensions': dimensions},
        ]}, ResultPath=None, Next='Statistics'),
        'Statistics': task('getMetricStatistics', query, ResultPath='$.statistics', Next='List'),
        'List': task('listMetrics', {'Namespace': 'WorkflowTests', 'MetricName': 'Requests'},
            ResultPath='$.metrics', End=True),
    }
    arn = machine(api, states)['stateMachineArn']
    execution = start(api, arn)
    output = json.loads(finished(api, execution)['output'])
    points = output['statistics']['Datapoints']
    assert len(points) == 1
    assert points[0]['Sum'] == 12 and points[0]['SampleCount'] == 2 and points[0]['Average'] == 6
    expected = [{'Namespace': 'WorkflowTests', 'MetricName': 'Requests', 'Dimensions': dimensions}]
    assert output['metrics']['Metrics'] == expected
    direct = metrics.get_metric_statistics(**query)['Datapoints']
    assert len(direct) == 1 and direct[0]['Sum'] == 12
    assert direct[0]['Timestamp'].timestamp() == stamp
    process.kill(); process.wait(timeout=10); emulator(executable=executable)
    assert metrics.get_metric_statistics(**query)['Datapoints'] == direct
    assert metrics.list_metrics(Namespace='WorkflowTests')['Metrics'] == expected
    assert json.loads(api.describe_execution(executionArn=execution)['output']) == output
    reader = machine(api, {'Read': task('getMetricStatistics', query, End=True)}, name='reader')['stateMachineArn']
    assert json.loads(finished(api, start(api, reader))['output'])['Datapoints'] == points


def test_cloudwatch_alarm_workflow_overdue_evaluation_and_delete(emulator):
    executable = os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY')
    process, endpoint, database = emulator(executable=executable)
    api, metrics = client(endpoint), cloudwatch_client(endpoint)
    config = request(TreatMissingData='ignore')
    arn = machine(api, {
        'Create': task('putMetricAlarm', config, ResultPath=None, Next='Describe'),
        'Describe': task('describeAlarms', {'AlarmNames': ['requests']}, End=True),
    })['stateMachineArn']
    alarm = json.loads(finished(api, start(api, arn))['output'])['MetricAlarms'][0]
    assert alarm['AlarmName'] == 'requests' and alarm['Threshold'] == 5
    assert info(metrics)['StateValue'] == 'INSUFFICIENT_DATA'
    writer = machine(api, {'Put': task('putMetricData', {
        'Namespace': 'AlarmTests', 'MetricData.$': '$.points'}, End=True)}, name='writer')['stateMachineArn']
    stamp = int(time.time() // 60) * 60 - 59
    finished(api, start(api, writer, {'points': [{'MetricName': 'Requests', 'Timestamp': stamp, 'Value': 10}]}))
    state(metrics, 'ALARM')
    process.kill(); process.wait(timeout=10)
    # Make evaluation overdue while the service is stopped; the persisted metric
    # must be evaluated again without manufacturing another transition.
    with sqlite3.connect(database) as db:
        db.execute('UPDATE cloudwatch_alarms SET evaluated_boundary=0 WHERE name=?', ('requests',))
    emulator(executable=executable)
    state(metrics, 'ALARM')
    finished(api, start(api, writer, {'points': [{'MetricName': 'Requests', 'Timestamp': stamp, 'Value': -10}]}))
    state(metrics, 'OK')
    points = metrics.get_metric_statistics(Namespace='AlarmTests', MetricName='Requests',
        StartTime=stamp - 1, EndTime=stamp + 59, Period=60, Statistics=['Average', 'SampleCount'])['Datapoints']
    assert len(points) == 1 and points[0]['Average'] == 0 and points[0]['SampleCount'] == 2
    changes = metrics.describe_alarm_history(AlarmName='requests', HistoryItemType='StateUpdate',
        ScanBy='TimestampAscending')['AlarmHistoryItems']
    assert [json.loads(item['HistoryData'])['newState']['stateValue'] for item in changes] == ['ALARM', 'OK']
    remover = machine(api, {
        'Delete': task('deleteAlarms', {'AlarmNames': ['requests']}, ResultPath=None, Next='Describe'),
        'Describe': task('describeAlarms', {'AlarmNames': ['requests']}, End=True),
    }, name='remover')['stateMachineArn']
    assert json.loads(finished(api, start(api, remover))['output'])['MetricAlarms'] == []
    assert metrics.describe_alarms(AlarmNames=['requests'])['MetricAlarms'] == []


def test_cloudwatch_alarm_transitions_when_evaluation_is_overdue_after_restart(emulator):
    executable = os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY')
    process, endpoint, _ = emulator(executable=executable)
    api, metrics = client(endpoint), cloudwatch_client(endpoint)
    stamp = int(time.time() // 10) * 10 - 1
    config = dict(request(TreatMissingData='missing'), Period=10)
    arn = machine(api, {
        'Put': task('putMetricData', {'Namespace': 'AlarmTests', 'MetricData': [
            {'MetricName': 'Requests', 'Timestamp': stamp, 'Value': 10, 'StorageResolution': 1},
        ]}, ResultPath=None, Next='Alarm'),
        'Alarm': task('putMetricAlarm', config, End=True),
    })['stateMachineArn']
    finished(api, start(api, arn))
    state(metrics, 'ALARM')
    process.kill(); process.wait(timeout=10)
    # High-resolution evaluation looks back three ten-second periods. Let the
    # real sample expire while no evaluator can run.
    time.sleep(max(0, stamp + 41 - time.time()))
    emulator(executable=executable)
    state(metrics, 'INSUFFICIENT_DATA')
    changes = metrics.describe_alarm_history(AlarmName='requests', HistoryItemType='StateUpdate',
        ScanBy='TimestampAscending')['AlarmHistoryItems']
    assert [json.loads(item['HistoryData'])['newState']['stateValue'] for item in changes] == ['ALARM', 'INSUFFICIENT_DATA']
    points = metrics.get_metric_statistics(Namespace='AlarmTests', MetricName='Requests',
        StartTime=stamp - 60, EndTime=stamp + 60, Period=60, Statistics=['Sum'])['Datapoints']
    assert len(points) == 1 and points[0]['Sum'] == 10
