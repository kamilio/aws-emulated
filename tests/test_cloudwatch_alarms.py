import datetime as dt
import json
import sqlite3
import time

import botocore.model
import pytest
from botocore.exceptions import ClientError
from test_cloudwatch_metrics import client
from test_sns import client as service, queue, messages


def request(name='requests', **changes):
    return dict(AlarmName=name, Namespace='AlarmTests', MetricName='Requests', Statistic='Average',
        Period=60, EvaluationPeriods=1, Threshold=5, ComparisonOperator='GreaterThanThreshold', **changes)


def info(api, name='requests'):
    return api.describe_alarms(AlarmNames=[name])['MetricAlarms'][0]


def state(api, value, name='requests'):
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        alarm = info(api, name)
        if alarm['StateValue'] == value: return alarm
        time.sleep(.05)
    raise AssertionError(alarm)


def recent(minutes=1):
    return dt.datetime.fromtimestamp(int(time.time() // 60) * 60 - minutes * 60 + 1, dt.timezone.utc)


def datapoint(api, value, timestamp=None, metric='Requests'):
    api.put_metric_data(Namespace='AlarmTests', MetricData=[{'MetricName': metric, 'Value': value, 'Timestamp': timestamp or recent()}])


def notification(sqs, url, expected):
    received = messages(sqs, url, wait=5)
    assert len(received) == 1, received
    envelope = json.loads(received[0]['Body'])
    payload = json.loads(envelope['Message'])
    assert payload['NewStateValue'] == expected, payload
    assert payload['AlarmName'] == 'requests'
    assert payload['Trigger']['MetricName'] == 'Requests'
    return payload


@pytest.mark.parametrize("fifo", [False, True])
def test_real_metric_transitions_sns_delivery_update_and_restart(emulator, fifo):
    process, endpoint, _ = emulator()
    api, sns, sqs = client(endpoint), service(endpoint, 'sns'), service(endpoint, 'sqs')
    name = 'alarm-events.fifo' if fifo else 'alarm-events'
    topic = sns.create_topic(Name=name, **({'Attributes': {'FifoTopic': 'true'}} if fifo else {}))['TopicArn']
    url, arn = queue(sqs, name)
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=arn)
    config = request(AlarmActions=[topic], OKActions=[topic], InsufficientDataActions=[topic], Tags=[{'Key': 'Owner', 'Value': 'local'}])
    at = recent()
    datapoint(api, 10, at)
    api.put_metric_alarm(**config)
    alarm = state(api, 'ALARM')
    payload = notification(sqs, url, 'ALARM')
    assert payload['OldStateValue'] == 'INSUFFICIENT_DATA'
    assert payload['AlarmArn'] == alarm['AlarmArn']
    datapoint(api, -10, at)
    state(api, 'OK')
    payload = notification(sqs, url, 'OK')
    assert payload['OldStateValue'] == 'ALARM'
    history = api.describe_alarm_history(AlarmName='requests', HistoryItemType='StateUpdate', ScanBy='TimestampAscending')['AlarmHistoryItems']
    assert [json.loads(h['HistoryData'])['newState']['stateValue'] for h in history] == ['ALARM', 'OK']
    process.kill(); process.wait(timeout=10); emulator()
    assert info(api)['StateValue'] == 'OK'
    assert messages(sqs, url, wait=1) == []
    api.put_metric_alarm(**dict(config, Threshold=15, Tags=[{'Key': 'Owner', 'Value': 'ignored'}]))
    assert info(api)['Threshold'] == 15
    assert api.list_tags_for_resource(ResourceARN=alarm['AlarmArn'])['Tags'] == [{'Key': 'Owner', 'Value': 'local'}]
    # Explicitly switch the metric to one with no data.
    api.put_metric_alarm(**dict(config, MetricName='Absent'))
    state(api, 'INSUFFICIENT_DATA')
    received = messages(sqs, url, wait=5)
    assert len(received) == 1
    assert json.loads(json.loads(received[0]['Body'])['Message'])['Trigger']['MetricName'] == 'Absent'
    api.delete_alarms(AlarmNames=['requests', 'missing'])
    assert api.describe_alarms()['MetricAlarms'] == []
    assert len(api.describe_alarm_history(AlarmName='requests')['AlarmHistoryItems']) >= 6


@pytest.mark.parametrize('protocol', ['json', 'query', 'smithy-rpc-v2-cbor'])
def test_alarm_control_plane_tags_pagination_scope_and_modeled_errors(emulator, monkeypatch, protocol):
    monkeypatch.setattr(botocore.model, 'PRIORITY_ORDERED_SUPPORTED_PROTOCOLS', [protocol, *botocore.model.PRIORITY_ORDERED_SUPPORTED_PROTOCOLS])
    _, endpoint, _ = emulator()
    api = client(endpoint)
    for name in ['app-a', 'app-b', 'other']:
        api.put_metric_alarm(**request(name, TreatMissingData='ignore', Tags=[{'Key': 'Release', 'Value': '123'}]))
    alarm = info(api, 'app-a')
    assert alarm['AlarmConfigurationUpdatedTimestamp'].tzinfo is not None
    assert alarm['StateTransitionedTimestamp'].tzinfo is not None
    assert len(api.describe_alarms_for_metric(Namespace='AlarmTests', MetricName='Requests')['MetricAlarms']) == 3
    assert api.describe_alarms_for_metric(Namespace='AlarmTests', MetricName='Requests', Dimensions=[{'Name': 'other', 'Value': 'dimension'}])['MetricAlarms'] == []
    page = api.describe_alarms(AlarmNamePrefix='app-', MaxRecords=1)
    following = api.describe_alarms(AlarmNamePrefix='app-', MaxRecords=1, NextToken=page['NextToken'])
    assert [a['AlarmName'] for a in page['MetricAlarms'] + following['MetricAlarms']] == ['app-a', 'app-b']
    assert 'NextToken' not in following
    with pytest.raises(ClientError): api.describe_alarms(AlarmNamePrefix='other', MaxRecords=1, NextToken=page['NextToken'])
    for other in [client(endpoint, 'eu-west-1'), client(endpoint, account='123456789012')]:
        assert other.describe_alarms()['MetricAlarms'] == []
        with pytest.raises(ClientError): other.list_tags_for_resource(ResourceARN=alarm['AlarmArn'])
    api.tag_resource(ResourceARN=alarm['AlarmArn'], Tags=[{'Key': 'Owner', 'Value': 'team'}])
    api.untag_resource(ResourceARN=alarm['AlarmArn'], TagKeys=['Release'])
    assert api.list_tags_for_resource(ResourceARN=alarm['AlarmArn'])['Tags'] == [{'Key': 'Owner', 'Value': 'team'}]
    api.disable_alarm_actions(AlarmNames=['app-a'])
    assert info(api, 'app-a')['ActionsEnabled'] is False
    api.enable_alarm_actions(AlarmNames=['app-a'])
    assert info(api, 'app-a')['ActionsEnabled'] is True
    api.set_alarm_state(AlarmName='app-a', StateValue='ALARM', StateReason='Manual check', StateReasonData='{"version":"1.0"}')
    alarm = info(api, 'app-a')
    assert alarm['StateValue'] == 'ALARM' and alarm['StateReasonData'] == '{"version":"1.0"}'
    history = list(api.get_paginator('describe_alarm_history').paginate(AlarmName='app-a', PaginationConfig={'PageSize': 1}))
    assert sum(len(p['AlarmHistoryItems']) for p in history) == 4
    with pytest.raises(ClientError) as error: api.set_alarm_state(AlarmName='missing', StateValue='OK', StateReason='Missing alarm')
    assert error.value.response['Error']['Code'] == 'ResourceNotFound'
    assert error.value.response['ResponseMetadata']['HTTPStatusCode'] == 404
    with pytest.raises(ClientError) as error: api.set_alarm_state(AlarmName='app-a', StateValue='OK', StateReason='Invalid data', StateReasonData='{')
    assert error.value.response['Error']['Code'] == 'InvalidFormat'
    assert info(api, 'app-a')['StateValue'] == 'ALARM'


def test_m_of_n_and_missing_data_policies(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    for policy, expected in [('missing', 'INSUFFICIENT_DATA'), ('ignore', 'INSUFFICIENT_DATA'), ('breaching', 'ALARM'), ('notBreaching', 'OK')]:
        config = dict(request(policy, TreatMissingData=policy), MetricName='missing-' + policy, EvaluationPeriods=3, DatapointsToAlarm=2)
        api.put_metric_alarm(**config)
        state(api, expected, policy)
    stamps = [recent(i) for i in [3, 2, 1]]
    for at, value in zip(stamps, [10, 1, 10]): datapoint(api, value, at)
    api.put_metric_alarm(**dict(request(), EvaluationPeriods=3, DatapointsToAlarm=2))
    state(api, 'ALARM')
    for at in [stamps[0], stamps[2]]: datapoint(api, -100, at)
    state(api, 'OK')
    assert client(endpoint, 'eu-west-1').describe_alarms()['MetricAlarms'] == []


def test_invalid_alarm_configuration_is_atomic_and_unsupported_actions_are_explicit(emulator):
    import boto3
    from botocore.config import Config
    _, endpoint, _ = emulator()
    api = boto3.client('cloudwatch', endpoint_url=endpoint, region_name='us-east-1', aws_access_key_id='test',
        aws_secret_access_key='test', config=Config(parameter_validation=False, retries={'max_attempts': 0}))
    invalid = [dict(request(), Period=5), dict(request(), EvaluationPeriods=0), dict(request(), DatapointsToAlarm=2),
        dict(request(), Period=60, EvaluationPeriods=2000), dict(request(), TreatMissingData='invalid'),
        dict(request(), AlarmActions=['arn:aws:automate:us-east-1:ec2:stop']), dict(request(), ExtendedStatistic='p99')]
    for config in invalid:
        with pytest.raises(ClientError): api.put_metric_alarm(**config)
        assert api.describe_alarms()['MetricAlarms'] == []
    api.put_metric_alarm(**request(TreatMissingData='ignore'))
    with pytest.raises(ClientError): api.put_metric_alarm(**dict(request(), Period=7))
    assert info(api)['Period'] == 60
    with pytest.raises(ClientError): api.describe_alarm_history(AlarmTypes=['invalid'])
    with pytest.raises(ClientError): api.describe_alarms_for_metric(Namespace='AlarmTests', MetricName='Requests', Period=0)
    with pytest.raises(ClientError): api.describe_alarms_for_metric(Namespace='AlarmTests', MetricName='Requests', Unit='invalid')


def test_failed_sns_action_retries_after_restart_without_duplicate_delivery(emulator):
    process, endpoint, state_file = emulator()
    api, sns, sqs = client(endpoint), service(endpoint, 'sns'), service(endpoint, 'sqs')
    topic = 'arn:aws:sns:us-east-1:000000000000:created-later'
    api.put_metric_alarm(**request(TreatMissingData='ignore', AlarmActions=[topic]))
    api.set_alarm_state(AlarmName='requests', StateValue='ALARM', StateReason='Durable pending action')
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        history = api.describe_alarm_history(AlarmName='requests', HistoryItemType='Action')['AlarmHistoryItems']
        if history: break
        time.sleep(.05)
    assert json.loads(history[0]['HistoryData'])['actionState'] == 'Failed'
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(state_file) as db:
        assert db.execute('SELECT count(*) FROM cloudwatch_alarm_actions').fetchone()[0] == 1
        db.execute('UPDATE cloudwatch_alarm_actions SET available=?', (time.time() + 3,))
    emulator()
    url, arn = queue(sqs, 'retry-alarm')
    assert sns.create_topic(Name='created-later')['TopicArn'] == topic
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=arn)
    notification(sqs, url, 'ALARM')
    assert messages(sqs, url, wait=1) == []
    history = api.describe_alarm_history(AlarmName='requests', HistoryItemType='Action')['AlarmHistoryItems']
    assert [json.loads(h['HistoryData'])['actionState'] for h in history] == ['Succeeded', 'Failed']
    api.delete_alarms(AlarmNames=['requests'])


def test_notification_publish_and_acknowledgement_roll_back_together(emulator):
    process, endpoint, state_file = emulator()
    api, sns, sqs = client(endpoint), service(endpoint, 'sns'), service(endpoint, 'sqs')
    topic = sns.create_topic(Name='atomic-alarm')['TopicArn']
    url, arn = queue(sqs, 'atomic-alarm')
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=arn)
    api.put_metric_alarm(**request(TreatMissingData='ignore', AlarmActions=[topic]))
    with sqlite3.connect(state_file) as db:
        db.execute("""CREATE TRIGGER fail_alarm_ack BEFORE INSERT ON cloudwatch_alarm_history
            WHEN NEW.kind='Action' AND json_extract(NEW.data,'$.actionState')='Succeeded'
            BEGIN SELECT RAISE(ABORT,'injected notification acknowledgement failure'); END""")
    api.set_alarm_state(AlarmName='requests', StateValue='ALARM', StateReason='Atomic notification')
    # The monitor runs every second. Wait for evidence that publish reached the failing acknowledgement.
    log = state_file.parent / 'server.log'
    deadline = time.monotonic() + 5
    while 'injected notification acknowledgement failure' not in log.read_text() and time.monotonic() < deadline:
        time.sleep(.05)
    assert 'injected notification acknowledgement failure' in log.read_text()
    assert messages(sqs, url, wait=1) == []
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(state_file) as db:
        assert db.execute('SELECT count(*) FROM cloudwatch_alarm_actions').fetchone()[0] == 1
        assert db.execute('SELECT count(*) FROM sns_deliveries').fetchone()[0] == 0
        assert db.execute('SELECT count(*) FROM messages').fetchone()[0] == 0
        db.execute('DROP TRIGGER fail_alarm_ack')
    emulator()
    notification(sqs, url, 'ALARM')
    assert messages(sqs, url, wait=1) == []
    with sqlite3.connect(state_file) as db:
        assert db.execute('SELECT count(*) FROM cloudwatch_alarm_actions').fetchone()[0] == 0


def test_cloudwatch_only_evaluates_and_preserves_pending_notifications(emulator):
    import os
    binary = os.environ.get('AWS_MOCK_CLOUDWATCH_ONLY_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_CLOUDWATCH_ONLY_BINARY to a cli,cloudwatch build')
    process, endpoint, state_file = emulator()
    api, sns, sqs = client(endpoint), service(endpoint, 'sns'), service(endpoint, 'sqs')
    topic = sns.create_topic(Name='module-alarm')['TopicArn']
    url, arn = queue(sqs, 'module-alarm')
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=arn)
    process.terminate(); process.wait(timeout=15)
    process, _, _ = emulator(executable=binary)
    datapoint(api, 10)
    api.put_metric_alarm(**request(AlarmActions=[topic], TreatMissingData='ignore'))
    state(api, 'ALARM')
    with sqlite3.connect(state_file) as db:
        assert db.execute('SELECT count(*) FROM cloudwatch_alarm_actions').fetchone()[0] == 1
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator(executable=binary)
    assert info(api)['StateValue'] == 'ALARM'
    process.terminate(); process.wait(timeout=15)
    emulator()
    notification(sqs, url, 'ALARM')
    assert messages(sqs, url, wait=1) == []


def test_sparse_breach_sends_once_survives_restart_and_recovers_on_real_good_data(emulator):
    process, endpoint, _ = emulator()
    api, sns, sqs = client(endpoint), service(endpoint, 'sns'), service(endpoint, 'sqs')
    topic = sns.create_topic(Name='sparse-alarm')['TopicArn']
    url, arn = queue(sqs, 'sparse-alarm')
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=arn)
    datapoint(api, 10, recent(3))
    api.put_metric_alarm(**dict(request(AlarmActions=[topic], TreatMissingData='missing'), EvaluationPeriods=3))
    alarm = state(api, 'ALARM')
    details = json.loads(alarm['StateReasonData'])
    assert details['recentDatapoints'] == [10]
    assert len(details['evaluatedDatapoints']) == 1  # No invented observations for missing minutes.
    assert 'oldest breach' in alarm['StateReason']
    notification(sqs, url, 'ALARM')
    process.kill(); process.wait(timeout=10); emulator()
    assert state(api, 'ALARM')['StateReasonData']
    assert not messages(sqs, url, wait=1)
    datapoint(api, 0, recent(1))
    state(api, 'OK')
    assert not messages(sqs, url, wait=1)
    api.delete_alarms(AlarmNames=['requests'])
    sns.delete_topic(TopicArn=topic)
    sqs.delete_queue(QueueUrl=url)
