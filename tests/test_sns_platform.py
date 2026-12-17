"""Native SNS platform applications and observable local-only device delivery."""
import concurrent.futures
import json
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from test_sns import client, queue, messages


def application(sns, name='mobile', platform='GCM', **attributes):
    credentials = {'PlatformCredential': 'local-placeholder'}
    if platform != 'GCM': credentials['PlatformPrincipal'] = 'local-placeholder'
    return sns.create_platform_application(Name=name, Platform=platform, Attributes=credentials | attributes)['PlatformApplicationArn']


def endpoint(sns, app, token='device-token', **kwargs):
    return sns.create_platform_endpoint(PlatformApplicationArn=app, Token=token, **kwargs)['EndpointArn']


def inbox(database, arn=None):
    with sqlite3.connect(database) as db:
        return [json.loads(row[0]) for row in db.execute('SELECT document FROM sns_platform_messages WHERE (?1 IS NULL OR endpoint=?1) ORDER BY id', (arn,))]


def until(read, predicate, timeout=10):
    end = time.monotonic()+timeout
    while True:
        value = read()
        if predicate(value): return value
        assert time.monotonic()<end, value
        time.sleep(.03)


def test_mobile_crud_publish_and_durable_inbox_restart(emulator):
    process, address, database = emulator(); sns = client(address, 'sns')
    app = application(sns)
    assert application(sns) == app
    arn = endpoint(sns, app, CustomUserData='local user')
    assert endpoint(sns, app, CustomUserData='local user') == arn
    with pytest.raises(ClientError, match='different attributes'):
        endpoint(sns, app, CustomUserData='another user')
    sns.set_endpoint_attributes(EndpointArn=arn, Attributes={'Token': 'updated-token', 'CustomUserData': ''})
    assert sns.get_endpoint_attributes(EndpointArn=arn)['Attributes'] == {'Enabled': 'true', 'Token': 'updated-token', 'CustomUserData': ''}
    sent = sns.publish(TargetArn=arn, Message='hello', MessageAttributes={'kind': {'DataType': 'String', 'StringValue': 'local'}})
    row = inbox(database, arn)[0]
    assert row['MessageId'] == sent['MessageId'] and row['Message'] == 'hello'
    assert row['Token'] == 'updated-token' and row['DeliveryMode'] == 'LOCAL'
    assert row['MessageAttributes']['kind']['StringValue'] == 'local'
    assert 'PlatformCredential' not in sns.get_platform_application_attributes(PlatformApplicationArn=app)['Attributes']
    sns.set_platform_application_attributes(PlatformApplicationArn=app, Attributes={'PlatformCredential': 'rotated-local-placeholder'})
    process.kill(); process.wait(timeout=10); emulator()
    assert inbox(database, arn) == [row]
    assert sns.get_endpoint_attributes(EndpointArn=arn)['Attributes']['Token'] == 'updated-token'
    sns.delete_endpoint(EndpointArn=arn); sns.delete_endpoint(EndpointArn=arn)
    with pytest.raises(ClientError, match='NotFound'):
        sns.publish(TargetArn=arn, Message='gone')
    assert inbox(database, arn) == [row]
    sns.delete_platform_application(PlatformApplicationArn=app)
    assert sns.list_platform_applications()['PlatformApplications'] == []


@pytest.mark.parametrize('platform', ['GCM', 'APNS', 'APNS_SANDBOX', 'ADM', 'WNS', 'MPNS', 'BAIDU'])
def test_mobile_platform_payload_selection_tokens_and_errors(emulator, platform):
    _, address, database = emulator(); sns = client(address, 'sns')
    app = application(sns, platform=platform)
    attributes = {'UserId': 'user', 'ChannelId': 'ABC'} if platform == 'BAIDU' else {}
    arn = endpoint(sns, app, token='ABC', Attributes=attributes)
    assert sns.get_endpoint_attributes(EndpointArn=arn)['Attributes']['Token'] == ('abc' if platform.startswith('APNS') else 'ABC')
    selected = json.dumps({'aps': {'alert': 'hello'}}) if platform.startswith('APNS') else json.dumps({'message': 'hello'})
    response = sns.publish(TargetArn=arn, MessageStructure='json', Message=json.dumps({'default': 'fallback', platform: selected}))
    assert inbox(database, arn)[0]['Message'] == selected
    assert inbox(database, arn)[0]['MessageId'] == response['MessageId']
    sns.publish(TargetArn=arn, MessageStructure='json', Message=json.dumps({'default': ''}))
    assert inbox(database, arn)[-1]['Message'] == ''
    sns.set_endpoint_attributes(EndpointArn=arn, Attributes={'Enabled': 'false'})
    with pytest.raises(ClientError, match='EndpointDisabled'):
        sns.publish(TargetArn=arn, Message='disabled')
    assert len(inbox(database, arn)) == 2
    sns.set_endpoint_attributes(EndpointArn=arn, Attributes={'Enabled': 'true'})
    for args in [dict(MessageStructure='json', Message='{}'), dict(Message='x'*262145), dict(Message='valid', MessageDeduplicationId='fifo')]:
        with pytest.raises(ClientError, match='InvalidParameter'):
            sns.publish(TargetArn=arn, **args)


def test_mobile_list_pages_scope_and_concurrent_idempotency(emulator):
    _, address, _ = emulator(); sns = client(address, 'sns')
    app = application(sns)
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        arns = list(pool.map(lambda _: endpoint(sns, app), range(16)))
    assert len(set(arns)) == 1
    for n in range(100): endpoint(sns, app, token=f'device-{n:03}')
    pages = list(sns.get_paginator('list_endpoints_by_platform_application').paginate(PlatformApplicationArn=app))
    assert [len(p['Endpoints']) for p in pages] == [100, 1]
    other = application(sns, name='other')
    with pytest.raises(ClientError, match='InvalidParameter'):
        sns.list_endpoints_by_platform_application(PlatformApplicationArn=other, NextToken=pages[0]['NextToken'])
    other_account = client(address, 'sns', account='111122223333')
    assert other_account.list_platform_applications()['PlatformApplications'] == []
    with pytest.raises(ClientError): other_account.get_endpoint_attributes(EndpointArn=arns[0])
    for n in range(99): application(sns, name=f'page-{n:03}')
    pages = list(sns.get_paginator('list_platform_applications').paginate())
    assert [len(p['PlatformApplications']) for p in pages] == [100, 1]
    sns.delete_platform_application(PlatformApplicationArn=app)
    with pytest.raises(ClientError, match='NotFound'):
        sns.get_endpoint_attributes(EndpointArn=arns[0])


def test_mobile_topic_fanout_filtering_deleted_targets_and_targetarn_alias(emulator):
    _, address, database = emulator(); sns = client(address, 'sns'); sqs = client(address, 'sqs')
    app = application(sns, platform='APNS')
    arn = endpoint(sns, app)
    topic = sns.create_topic(Name='notifications')['TopicArn']
    sns.subscribe(TopicArn=topic, Protocol='application', Endpoint=arn, Attributes={'FilterPolicy': json.dumps({'kind': ['send']})})
    url, queue_arn = queue(sqs, 'healthy')
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=queue_arn)
    payload = json.dumps({'default': 'generic', 'APNS': json.dumps({'aps': {'alert': 'mobile'}})})
    sns.publish(TopicArn=topic, MessageStructure='json', Message=payload, MessageAttributes={'kind': {'DataType': 'String', 'StringValue': 'skip'}})
    response = sns.publish(TargetArn=topic, MessageStructure='json', Message=payload, MessageAttributes={'kind': {'DataType': 'String', 'StringValue': 'send'}})
    row = until(lambda: inbox(database, arn), lambda rows: len(rows) == 1)[0]
    assert row['MessageId'] == response['MessageId'] and json.loads(row['Message']) == {'aps': {'alert': 'mobile'}}
    assert row['TopicArn'] == topic
    assert len(messages(sqs, url, 2)) == 2
    sns.delete_endpoint(EndpointArn=arn)
    sns.publish(TopicArn=topic, Message='deleted endpoint', MessageAttributes={'kind': {'DataType': 'String', 'StringValue': 'send'}})
    assert len(messages(sqs, url)) == 1
    second = endpoint(sns, app, token='second')
    sns.subscribe(TopicArn=topic, Protocol='application', Endpoint=second)
    sns.delete_platform_application(PlatformApplicationArn=app)
    sns.publish(TopicArn=topic, Message='deleted application')
    assert len(messages(sqs, url)) == 1
    assert len(inbox(database)) == 1


def test_mobile_application_events_use_existing_topic_delivery(emulator):
    _, address, _ = emulator(); sns = client(address, 'sns'); sqs = client(address, 'sqs')
    topic = sns.create_topic(Name='endpoint-events')['TopicArn']
    url, queue_arn = queue(sqs, 'events')
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=queue_arn)
    app = application(sns, EventEndpointCreated=topic, EventEndpointUpdated=topic, EventEndpointDeleted=topic)
    arn = endpoint(sns, app)
    sns.set_endpoint_attributes(EndpointArn=arn, Attributes={'CustomUserData': 'changed'})
    sns.delete_endpoint(EndpointArn=arn)
    events = [json.loads(json.loads(row['Body'])['Message']) for row in messages(sqs, url, 3)]
    assert [e['EventType'] for e in events] == ['EndpointCreated', 'EndpointUpdated', 'EndpointDeleted']
    assert all(e['EndpointArn'] == arn for e in events)


def test_mobile_disabled_endpoint_create_is_idempotent_without_reenabling(emulator):
    _, address, _ = emulator(); sns = client(address, 'sns')
    app = application(sns); arn = endpoint(sns, app)
    sns.set_endpoint_attributes(EndpointArn=arn, Attributes={'Enabled': 'false'})
    assert endpoint(sns, app) == arn
    assert sns.get_endpoint_attributes(EndpointArn=arn)['Attributes']['Enabled'] == 'false'
    with pytest.raises(ClientError, match='different attributes'):
        endpoint(sns, app, Attributes={'Enabled': 'true'})


def test_mobile_inbox_and_source_ack_roll_back_together_then_resume_after_restart(emulator):
    process, address, database = emulator(); sns = client(address, 'sns')
    arn = endpoint(sns, application(sns))
    topic = sns.create_topic(Name='atomic-mobile')['TopicArn']
    sns.subscribe(TopicArn=topic, Protocol='application', Endpoint=arn)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER refuse_mobile_ack BEFORE DELETE ON sns_deliveries BEGIN SELECT RAISE(ABORT,'mobile acknowledgement failure'); END")
    published = sns.publish(TopicArn=topic, Message='durable')
    until(lambda: (database.parent/'server.log').read_text(), lambda text: 'mobile acknowledgement failure' in text)
    assert inbox(database, arn) == []
    process.kill(); process.wait(timeout=10); process, _, _ = emulator()
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM sns_deliveries').fetchone()[0] == 1
        db.execute('DROP TRIGGER refuse_mobile_ack')
    result = until(lambda: inbox(database, arn), lambda rows: len(rows) == 1)
    assert result[0]['MessageId'] == published['MessageId']
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM sns_deliveries').fetchone()[0] == 0
    process.kill(); process.wait(timeout=10); process, _, _ = emulator()
    time.sleep(.15)
    assert inbox(database, arn) == result


def test_cloudwatch_alarm_mobile_and_sqs_payloads_match_across_restart(emulator):
    from test_cloudwatch_alarms import request, datapoint, recent, state
    from test_cloudwatch_metrics import client as cloudwatch_client
    process, address, database = emulator()
    sns = client(address, 'sns'); sqs = client(address, 'sqs'); cloudwatch = cloudwatch_client(address)
    arn = endpoint(sns, application(sns))
    topic = sns.create_topic(Name='mobile-alarm')['TopicArn']
    sns.subscribe(TopicArn=topic, Protocol='application', Endpoint=arn)
    url, queue_arn = queue(sqs, 'mobile-alarm')
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=queue_arn)
    at = recent()
    datapoint(cloudwatch, 10, at)
    cloudwatch.put_metric_alarm(**request(AlarmActions=[topic], OKActions=[topic]))
    state(cloudwatch, 'ALARM')
    alarm_envelope = json.loads(messages(sqs, url)[0]['Body'])
    alarm_mobile = until(lambda: inbox(database, arn), lambda rows: len(rows) == 1)[0]
    assert alarm_mobile['MessageId'] == alarm_envelope['MessageId']
    assert alarm_mobile['Message'] == alarm_envelope['Message']
    assert json.loads(alarm_mobile['Message'])['NewStateValue'] == 'ALARM'
    process.kill(); process.wait(timeout=10); emulator()
    datapoint(cloudwatch, -10, at)
    state(cloudwatch, 'OK')
    ok_envelope = json.loads(messages(sqs, url)[0]['Body'])
    rows = until(lambda: inbox(database, arn), lambda rows: len(rows) == 2)
    assert rows[0] == alarm_mobile
    assert rows[1]['MessageId'] == ok_envelope['MessageId']
    assert rows[1]['Message'] == ok_envelope['Message']
    assert json.loads(rows[1]['Message'])['NewStateValue'] == 'OK'
    assert rows[0]['MessageId'] != rows[1]['MessageId']
