import json
from datetime import datetime, timedelta, timezone

import pytest

from test_scheduler import boot, config, records, wait
from test_sns import client, messages, queue


# https://docs.aws.amazon.com/scheduler/latest/UserGuide/monitoring-cloudwatch.html
def metric_total(cw, name, dimensions):
    now = datetime.now(timezone.utc)
    points = cw.get_metric_statistics(
        Namespace='AWS/Scheduler', MetricName=name, Dimensions=dimensions,
        StartTime=now - timedelta(hours=1), EndTime=now + timedelta(minutes=1),
        Period=60, Statistics=['Sum'], Unit='Count',
    )['Datapoints']
    return sum(point['Sum'] for point in points)


def check_delivery(result, payload, cw, database):
    body = json.loads(result['Body'])
    truncated = len(payload.encode('utf-8')) > 1024
    assert result['MessageAttributes']['IS_PAYLOAD_TRUNCATED']['StringValue'] == str(truncated).lower()
    assert body['QueueUrl'] == 'https://sqs.us-east-1.amazonaws.com/000000000000/scheduled'
    if truncated:
        assert 0 < len(body['MessageBody'].encode('utf-8')) < len(payload.encode('utf-8'))
        assert payload.startswith(body['MessageBody'])
    else:
        assert body['MessageBody'] == payload
    size = len(result['Body'].encode('utf-8')) + sum(
        len(name.encode('utf-8')) + len(attr['DataType'].encode('utf-8'))
        + len(attr['StringValue'].encode('utf-8'))
        for name, attr in result['MessageAttributes'].items()
    )
    assert size <= 1024
    if truncated:
        following = payload[len(body['MessageBody'])]
        assert size + len(json.dumps(following, ensure_ascii=False).encode()) - 2 > 1024
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
    for dimensions in [[], [{'Name': 'ScheduleGroup', 'Value': 'jobs'}]]:
        wait(lambda: metric_total(cw, 'InvocationsSentToDeadLetterCount', dimensions) == 1)
        assert metric_total(cw, 'InvocationsSentToDeadLetterCount_Truncated_MessageSizeExceeded', dimensions) == int(truncated)
        assert metric_total(cw, 'InvocationsFailedToBeSentToDeadLetterCount', dimensions) == 0
        assert metric_total(cw, 'InvocationAttemptCount', dimensions) == 1


@pytest.mark.parametrize('payload', ['unchanged: 雪', '雪🙂' * 2048, '雪"\\\n🙂' * 1000],
                         ids=['unchanged', 'unicode', 'escaped'])
def test_dead_letter_payload_size_and_success_metrics(emulator, payload):
    process, endpoint, database = boot(emulator)
    api, sqs = client(endpoint, 'scheduler'), client(endpoint, 'sqs')
    cw = client(endpoint, 'cloudwatch')
    dead, dead_arn = queue(sqs, 'dead')
    sqs.set_queue_attributes(QueueUrl=dead, Attributes={'MaximumMessageSize': '1024'})
    api.create_schedule_group(Name='jobs')
    request = config(GroupName='jobs')
    request['Target'].update(Input=payload, RetryPolicy={'MaximumRetryAttempts': 0},
                             DeadLetterConfig={'Arn': dead_arn})
    api.create_schedule(**request)
    result = messages(sqs, dead, wait=5)[0]
    check_delivery(result, payload, cw, database)
    original, _ = queue(sqs, 'scheduled')
    process.kill()
    process.wait(timeout=15)
    boot(emulator)
    assert not sqs.receive_message(QueueUrl=original, WaitTimeSeconds=2).get('Messages')
    assert not sqs.receive_message(QueueUrl=dead).get('Messages')


def test_missing_dead_letter_queue_metrics_and_restart_rescue(emulator):
    process, endpoint, database = boot(emulator)
    api, sqs = client(endpoint, 'scheduler'), client(endpoint, 'sqs')
    cw = client(endpoint, 'cloudwatch')
    api.create_schedule_group(Name='jobs')
    request = config(GroupName='jobs')
    request['Target'].update(
        Input='unchanged: 雪', RetryPolicy={'MaximumRetryAttempts': 0},
        DeadLetterConfig={'Arn': 'arn:aws:sqs:us-east-1:000000000000:dead'},
    )
    detailed = 'InvocationsFailedToBeSentToDeadLetterCount_AWS.SimpleQueueService.NonExistentQueue'
    cw.put_metric_alarm(AlarmName='missing-dlq', Namespace='AWS/Scheduler', MetricName=detailed,
                        Statistic='Sum', Period=60, EvaluationPeriods=1, Threshold=1,
                        ComparisonOperator='GreaterThanOrEqualToThreshold')
    api.create_schedule(**request)
    wait(lambda: cw.describe_alarms(AlarmNames=['missing-dlq'])['MetricAlarms'][0]['StateValue'] == 'ALARM', timeout=75)
    wait(lambda: metric_total(cw, detailed, []) >= 1)
    terminal = json.loads(records(database, 'SELECT terminal FROM scheduler_deliveries')[0][0])
    process.kill()
    process.wait(timeout=15)
    boot(emulator)
    original, _ = queue(sqs, 'scheduled')
    dead, _ = queue(sqs, 'dead')
    result = messages(sqs, dead, wait=5)[0]
    assert json.loads(result['Body']) == terminal['Request']
    assert json.loads(result['Body'])['MessageBody'] == request['Target']['Input']
    assert {name: attr['StringValue'] for name, attr in result['MessageAttributes'].items()} == terminal['Attributes']
    assert result['MessageAttributes']['IS_PAYLOAD_TRUNCATED']['StringValue'] == 'false'
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
    for dimensions in [[], [{'Name': 'ScheduleGroup', 'Value': 'jobs'}]]:
        wait(lambda: metric_total(cw, 'InvocationsSentToDeadLetterCount', dimensions) == 1)
        failed = metric_total(cw, 'InvocationsFailedToBeSentToDeadLetterCount', dimensions)
        assert failed >= 1
        assert metric_total(cw, detailed, dimensions) == failed
        assert metric_total(cw, 'InvocationAttemptCount', dimensions) == 1
        assert metric_total(cw, 'InvocationsSentToDeadLetterCount_Truncated_MessageSizeExceeded', dimensions) == 0
    assert not sqs.receive_message(QueueUrl=original, WaitTimeSeconds=2).get('Messages')
    assert not sqs.receive_message(QueueUrl=dead).get('Messages')


def test_truncated_workflow_keeps_execution_parameters(emulator):
    from test_scheduler_universal_states import universal

    _, endpoint, database = boot(emulator)
    sqs = client(endpoint, 'sqs')
    dead, dead_arn = queue(sqs, 'dead')
    sqs.set_queue_attributes(QueueUrl=dead, Attributes={'MaximumMessageSize': '1024'})
    arn = 'arn:aws:states:us-east-1:000000000000:stateMachine:missing'
    payload = json.dumps({'items': '雪' * 2048}, ensure_ascii=False)
    request = universal('workflow', arn, Name='cleanup-<aws.scheduler.attempt-number>', Input=payload)
    request['Target'].update(RetryPolicy={'MaximumRetryAttempts': 0}, DeadLetterConfig={'Arn': dead_arn})
    client(endpoint, 'scheduler').create_schedule(**request)
    result = messages(sqs, dead, wait=5)[0]
    body = json.loads(result['Body'])
    assert result['MessageAttributes']['IS_PAYLOAD_TRUNCATED']['StringValue'] == 'true'
    assert body['stateMachineArn'] == arn and body['name'] == 'cleanup-1'
    assert 0 < len(body['input']) < len(payload) and payload.startswith(body['input'])
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
