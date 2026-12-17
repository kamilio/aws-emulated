import time

from test_s3_eventbridge import listen, received
from test_sns import client, messages
from test_xray import put, segment, window


def test_insight_notifications_observations_replay_and_restart(emulator):
    process, endpoint, _ = emulator()
    api, events, sqs = [client(endpoint, service) for service in ['xray', 'events', 'sqs']]
    url = listen(events, sqs, 'insights', {
        'source': ['aws.xray'], 'detail-type': ['AWS X-Ray Insight Update'],
    })
    group = api.create_group(
        GroupName='orders', FilterExpression='service("orders")',
        InsightsConfiguration={'InsightsEnabled': True, 'NotificationsEnabled': True},
    )['Group']
    begin = int(time.time()) - 30
    observations = [
        segment(fault=True, start_time=begin, end_time=begin + 1),
        segment(fault=True, start_time=begin + 5, end_time=begin + 6),
        segment(start_time=begin + 10, end_time=begin + 11),
    ]
    notifications = []
    insight_id = None
    for observation, state in zip(observations, ['ACTIVE', 'ACTIVE', 'CLOSED']):
        assert put(api, observation) == []
        event = received(sqs, url)
        notifications.append(event)
        row, = api.get_insight_summaries(**window(), GroupName='orders')['InsightSummaries']
        if insight_id is None:
            insight_id = row['InsightId']
        assert row['InsightId'] == insight_id
        assert event['source'] == 'aws.xray'
        assert event['detail-type'] == 'AWS X-Ray Insight Update'
        assert event['account'] == '000000000000' and event['region'] == 'us-east-1'
        assert event['detail']['InsightId'] == insight_id
        assert event['detail']['GroupName'] == group['GroupName']
        assert event['detail']['GroupARN'] == group['GroupARN']
        assert event['detail']['State'] == state
        assert event['detail']['Category'] == 'FAULT'
        assert event['detail']['Summary'] == row['Summary']
        assert event['detail']['Summary']
        assert put(api, observation) == []
        assert messages(sqs, url, wait=1) == []
    assert len({event['id'] for event in notifications}) == 3
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert api.get_group(GroupName='orders')['Group'] == group
    assert put(api, *observations) == []
    assert messages(sqs, url, wait=1) == []
    assert put(api, segment(fault=True, start_time=begin + 15, end_time=begin + 16)) == []
    reopened = received(sqs, url)['detail']
    assert reopened['State'] == 'ACTIVE' and reopened['InsightId'] != insight_id
    assert reopened['GroupARN'] == group['GroupARN']
    assert messages(sqs, url, wait=1) == []


def test_notification_settings_and_group_filter_changes(emulator):
    _, endpoint, _ = emulator()
    api, events, sqs = [client(endpoint, service) for service in ['xray', 'events', 'sqs']]
    url = listen(events, sqs, 'settings', {'source': ['aws.xray']})
    api.create_group(GroupName='orders', FilterExpression='service("orders")',
                     InsightsConfiguration={'InsightsEnabled': True, 'NotificationsEnabled': False})
    begin = int(time.time()) - 30
    first = segment(fault=True, start_time=begin, end_time=begin + 1)
    assert put(api, first) == []
    row, = api.get_insight_summaries(**window(), GroupName='orders')['InsightSummaries']
    assert row['State'] == 'ACTIVE'
    assert messages(sqs, url, wait=1) == []
    api.update_group(GroupName='orders', InsightsConfiguration={'NotificationsEnabled': True})
    assert put(api, first) == []
    assert messages(sqs, url, wait=1) == []
    assert put(api, segment(fault=True, start_time=begin + 5, end_time=begin + 6)) == []
    assert received(sqs, url)['detail']['InsightId'] == row['InsightId']
    api.update_group(GroupName='orders', InsightsConfiguration={'NotificationsEnabled': False})
    recovery = segment(start_time=begin + 10, end_time=begin + 11)
    assert put(api, recovery) == []
    assert api.get_insight(InsightId=row['InsightId'])['Insight']['State'] == 'CLOSED'
    assert messages(sqs, url, wait=1) == []
    api.update_group(GroupName='orders', FilterExpression='service("payments")',
                     InsightsConfiguration={'NotificationsEnabled': True})
    assert put(api, recovery, segment(fault=True, start_time=begin + 15, end_time=begin + 16)) == []
    assert messages(sqs, url, wait=1) == []
    assert put(api, segment('payments', fault=True, start_time=begin + 20, end_time=begin + 21)) == []
    detail = received(sqs, url)['detail']
    assert detail['GroupName'] == 'orders' and detail['State'] == 'ACTIVE'
    assert detail['InsightId'] != row['InsightId']
    assert messages(sqs, url, wait=1) == []


def test_notification_eventbridge_filters_and_account_region_isolation(emulator):
    _, endpoint, _ = emulator()
    api, events, sqs = [client(endpoint, service, region='us-west-2')
                        for service in ['xray', 'events', 'sqs']]
    pattern = {'source': ['aws.xray'], 'detail-type': ['AWS X-Ray Insight Update'],
               'detail': {'State': ['CLOSED'], 'Category': ['FAULT'], 'GroupName': ['orders']}}
    url = listen(events, sqs, 'scoped', pattern)
    wrong_region = client(endpoint, 'sqs')
    region_url = listen(client(endpoint, 'events'), wrong_region, 'scoped', {'source': ['aws.xray']})
    wrong_account = client(endpoint, 'sqs', account='123456789012', region='us-west-2')
    account_url = listen(client(endpoint, 'events', account='123456789012', region='us-west-2'),
                         wrong_account, 'scoped', {'source': ['aws.xray']})
    for name in ['orders', 'payments']:
        api.create_group(GroupName=name, FilterExpression=f'service("{name}")',
                         InsightsConfiguration={'InsightsEnabled': True, 'NotificationsEnabled': True})
    begin = int(time.time()) - 20
    assert put(api, segment(fault=True, start_time=begin, end_time=begin + 1),
               segment('payments', fault=True, start_time=begin, end_time=begin + 1)) == []
    assert messages(sqs, url, wait=1) == []
    assert put(api, segment('payments', start_time=begin + 5, end_time=begin + 6)) == []
    assert messages(sqs, url, wait=1) == []
    assert put(api, segment(start_time=begin + 10, end_time=begin + 11)) == []
    event = received(sqs, url)
    assert event['region'] == 'us-west-2' and event['account'] == '000000000000'
    assert event['detail']['State'] == 'CLOSED' and event['detail']['GroupName'] == 'orders'
    assert messages(sqs, url, wait=1) == []
    assert messages(wrong_region, region_url, wait=1) == []
    assert messages(wrong_account, account_url, wait=1) == []
