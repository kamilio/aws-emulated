import json
import time

import pytest
from botocore.exceptions import ClientError

from test_discovered_logs import services
from test_logs import client, messages, setup
from test_logs_insights import put, rows, start, wait


def policy(pattern='ORD-[0-9]{6}'):
    return json.dumps({
        'Name': 'order-data-protection',
        'Description': 'Mask custom order identifiers',
        'Version': '2021-06-01',
        'Configuration': {'CustomDataIdentifier': [{'Name': 'OrderId', 'Regex': pattern}]},
        'Statement': [
            {'Sid': 'audit', 'DataIdentifier': ['OrderId'],
             'Operation': {'Audit': {'FindingsDestination': {}}}},
            {'Sid': 'mask', 'DataIdentifier': ['OrderId'],
             'Operation': {'Deidentify': {'MaskConfig': {}}}},
        ],
    })


def test_masking_is_applied_at_ingestion_and_survives_restart(emulator, name):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    setup(api, name)
    base = int(time.time() * 1000) - 10000
    original = ['before ORD-123456', 'after ORD-234567 and ORD-345678', 'plain order']
    put(api, name, original[:1], start=base)
    document = policy()
    api.put_data_protection_policy(logGroupIdentifier=name, policyDocument=document)
    saved = api.get_data_protection_policy(logGroupIdentifier=name)
    assert json.loads(saved['policyDocument']) == json.loads(document)
    assert saved['lastUpdatedTime'] > 0
    put(api, name, original[1:], start=base + 1)
    masked = ['before ORD-123456', 'after ********** and **********', 'plain order']
    for unmask, expected in [(False, masked), (True, original)]:
        assert messages(api.get_log_events(logGroupName=name, logStreamName='app', startFromHead=True, unmask=unmask)) == expected
        assert messages(api.filter_log_events(logGroupName=name, unmask=unmask)) == expected
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert json.loads(api.get_data_protection_policy(logGroupIdentifier=name)['policyDocument']) == json.loads(document)
    put(api, name, ['restart ORD-456789'], start=base + 3)
    masked.append('restart **********')
    original.append('restart ORD-456789')
    assert messages(api.get_log_events(logGroupName=name, logStreamName='app', startFromHead=True)) == masked
    assert messages(api.filter_log_events(logGroupName=name, unmask=True)) == original
    pages = api.get_paginator('filter_log_events').paginate(logGroupName=name, PaginationConfig={'PageSize': 1})
    assert [event['message'] for page in pages for event in page['events']] == masked


def test_masking_insights_and_record_pointer_unmask(emulator, name):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    setup(api, name)
    api.put_data_protection_policy(logGroupIdentifier=name, policyDocument=policy())
    put(api, name, ['first ORD-123456', 'second ORD-654321'])
    result = rows(wait(api, start(api, name, 'fields @message | sort @timestamp asc')))
    assert [row['@message'] for row in result] == ['first **********', 'second **********']
    pointer = result[0]['@ptr']
    assert api.get_log_record(logRecordPointer=pointer)['logRecord']['@message'] == 'first **********'
    assert api.get_log_record(logRecordPointer=pointer, unmask=True)['logRecord']['@message'] == 'first ORD-123456'
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert api.get_log_record(logRecordPointer=pointer)['logRecord']['@message'] == 'first **********'
    assert api.get_log_record(logRecordPointer=pointer, unmask=True)['logRecord']['@message'] == 'first ORD-123456'
    api.delete_log_stream(logGroupName=name, logStreamName='app')
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        api.get_log_record(logRecordPointer=pointer, unmask=True)


def test_masking_insights_unmask_and_restart(emulator, name):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    setup(api, name)
    api.put_data_protection_policy(logGroupIdentifier=name, policyDocument=policy())
    original = ['first ORD-123456', 'plain', 'last ORD-654321']
    masked = ['first **********', 'plain', 'last **********']
    put(api, name, original)
    query = 'fields @message | sort @timestamp asc'
    identifier = start(api, name, query + ' | unmask')
    result = rows(wait(api, identifier))
    assert [row['@message'] for row in result] == original
    assert [row['@message'] for row in rows(wait(api, start(api, name, query)))] == masked
    assert messages(api.get_log_events(logGroupName=name, logStreamName='app', startFromHead=True)) == masked
    assert messages(api.filter_log_events(logGroupName=name)) == masked
    assert api.get_log_record(logRecordPointer=result[0]['@ptr'])['logRecord']['@message'] == masked[0]
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert rows(api.get_query_results(queryId=identifier)) == result
    for suffix, expected in [('', masked), (' | unmask', original)]:
        assert [row['@message'] for row in rows(wait(api, start(api, name, query + suffix)))] == expected


def test_masking_insights_unmask_requires_a_valid_command(emulator, name):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    setup(api, name)
    api.put_data_protection_policy(logGroupIdentifier=name, policyDocument=policy())
    put(api, name, ['order ORD-123456'])
    for literal in ['unmask', 'text | unmask']:
        query = "fields @message | filter @message != '" + literal + "'"
        assert [row['@message'] for row in rows(wait(api, start(api, name, query)))] == ['order **********']
    for command in ['unmask @message', 'unmask true', 'unmask()']:
        response = wait(api, start(api, name, 'fields @message | ' + command), 'Failed')
        assert response['results'] == []
        assert response['statistics']['recordsMatched'] == 0


def test_masking_policy_replacement_deletion_and_group_recreation(emulator, name):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    setup(api, name)
    arn = api.describe_log_groups(logGroupNamePrefix=name)['logGroups'][0]['logGroupArn']
    base = int(time.time() * 1000) - 10000
    api.put_data_protection_policy(logGroupIdentifier=arn, policyDocument=policy())
    put(api, name, ['old ORD-123456 INV-123456'], start=base)
    replacement = policy('INV-[0-9]{6}')
    api.put_data_protection_policy(logGroupIdentifier=arn, policyDocument=replacement)
    assert json.loads(api.get_data_protection_policy(logGroupIdentifier=name)['policyDocument']) == json.loads(replacement)
    put(api, name, ['new ORD-234567 INV-234567'], start=base + 1)
    api.delete_data_protection_policy(logGroupIdentifier=arn)
    assert not api.get_data_protection_policy(logGroupIdentifier=name).get('policyDocument')
    put(api, name, ['deleted ORD-345678 INV-345678'], start=base + 2)
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert not api.get_data_protection_policy(logGroupIdentifier=name).get('policyDocument')
    assert messages(api.filter_log_events(logGroupName=name)) == [
        'old ********** INV-123456', 'new ORD-234567 **********', 'deleted ORD-345678 INV-345678',
    ]
    api.put_data_protection_policy(logGroupIdentifier=name, policyDocument=policy())
    api.delete_log_group(logGroupName=name)
    setup(api, name)
    assert not api.get_data_protection_policy(logGroupIdentifier=name).get('policyDocument')
    put(api, name, ['recreated ORD-456789'], start=base + 3)
    assert messages(api.filter_log_events(logGroupName=name)) == ['recreated ORD-456789']


def test_account_and_group_masking_count_each_event_once(emulator, name):
    from datetime import datetime, timedelta, timezone
    from test_sns import client as service

    _, endpoint, _ = emulator()
    api = client(endpoint)
    setup(api, name)
    account = json.loads(policy())
    del account['Configuration']
    for statement in account['Statement']:
        statement['DataIdentifier'] = ['arn:aws:dataprotection::aws:data-identifier/EmailAddress']
    api.put_account_policy(policyName='mail', policyType='DATA_PROTECTION_POLICY',
                           policyDocument=json.dumps(account))
    api.put_data_protection_policy(logGroupIdentifier=name, policyDocument=policy())
    group = api.describe_log_groups(logGroupNamePrefix=name)['logGroups'][0]
    assert group['dataProtectionStatus'] == 'ACTIVATED'
    assert group['inheritedProperties'] == ['ACCOUNT_DATA_PROTECTION']
    put(api, name, ['ORD-123456 a@example.com', 'ORD-432100', 'plain'])
    assert messages(api.filter_log_events(logGroupName=name)) == [
        '********** *************', '**********', 'plain']
    now = datetime.now(timezone.utc)
    points = service(endpoint, 'cloudwatch').get_metric_statistics(
        Namespace='AWS/Logs', MetricName='LogEventsWithFindings', Statistics=['Sum'],
        StartTime=now-timedelta(minutes=5), EndTime=now+timedelta(minutes=1), Period=60)['Datapoints']
    assert sum(point['Sum'] for point in points) == 2
    api.delete_data_protection_policy(logGroupIdentifier=name)
    assert api.describe_log_groups(logGroupNamePrefix=name)['logGroups'][0]['dataProtectionStatus'] == 'DELETED'
    setup(api, 'later')
    put(api, 'later', ['ORD-123456 a@example.com'])
    assert messages(api.filter_log_events(logGroupName='later')) == ['ORD-123456 *************']


def test_encrypted_originals_and_masked_payloads(emulator, name):
    import sqlite3
    from test_sns import client as service
    from test_logs_encryption import encrypted

    _, endpoint, database = emulator()
    api = client(endpoint)
    encrypted(api, service(endpoint, 'kms'), name)
    api.put_data_protection_policy(logGroupIdentifier=name, policyDocument=policy())
    original = ['ORD-000001', 'unchanged', 'ORD-000002']
    put(api, name, original)
    assert messages(api.filter_log_events(logGroupName=name)) == ['**********', 'unchanged', '**********']
    assert messages(api.filter_log_events(logGroupName=name, unmask=True)) == original
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT count(*) FROM logs_original_events WHERE message='' AND ciphertext IS NOT NULL").fetchone() == (2,)
    api.delete_log_group(logGroupName=name)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM logs_original_events').fetchone() == (0,)


def test_invalid_policy_preserves_active_masks(emulator, name):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    setup(api, name)
    api.put_data_protection_policy(logGroupIdentifier=name, policyDocument=policy())
    for bad in ['{}', policy('['), policy().replace('OrderId', 'Missing', 1)]:
        with pytest.raises(ClientError, match='InvalidParameterException'):
            api.put_data_protection_policy(logGroupIdentifier=name, policyDocument=bad)
    assert api.get_data_protection_policy(logGroupIdentifier=name)['policyDocument'] == policy()


def test_standalone_masking_with_independent_kms_and_restart(services, name):
    from test_logs_encryption import encrypted
    from test_sns import client as service

    _, kms, _ = services('kms')
    process, endpoint, _ = services('logs')
    api = client(endpoint)
    encrypted(api, service(kms, 'kms'), name)
    api.put_data_protection_policy(logGroupIdentifier=name, policyDocument=policy())
    original = ['first ORD-123456', 'plain', 'last ORD-654321']
    put(api, name, original)
    process.terminate()
    process.wait(timeout=10)
    _, endpoint, _ = services('logs')
    api = client(endpoint)
    assert messages(api.filter_log_events(logGroupName=name)) == ['first **********', 'plain', 'last **********']
    assert messages(api.filter_log_events(logGroupName=name, unmask=True)) == original
    query = 'fields @message | sort @timestamp asc | unmask'
    assert [row['@message'] for row in rows(wait(api, start(api, name, query)))] == original


def test_subscription_and_metric_filters_receive_masked_data(emulator, name):
    import gzip
    from test_kinesis import create
    from test_logs_metrics import points
    from test_logs_subscriptions import records
    from test_sns import client as service

    _, endpoint, _ = emulator()
    api = client(endpoint)
    setup(api, name)
    api.put_data_protection_policy(logGroupIdentifier=name, policyDocument=policy())
    stream = service(endpoint, 'kinesis')
    destination = create(stream, 'destination', count=1)['StreamARN']
    api.put_subscription_filter(logGroupName=name, filterName='masked', filterPattern='',
                                destinationArn=destination, roleArn='arn:aws:iam::000000000000:role/logs')
    for metric, pattern in [('Original', '"ORD-123456"'), ('Visible', 'order')]:
        api.put_metric_filter(logGroupName=name, filterName=metric, filterPattern=pattern,
                              metricTransformations=[{'metricNamespace': 'Application',
                                                      'metricName': metric, 'metricValue': '1'}])
    put(api, name, ['order ORD-123456'])
    payload = json.loads(gzip.decompress(records(stream)[0]['Data']))
    assert payload['logEvents'][0]['message'] == 'order **********'
    metrics = service(endpoint, 'cloudwatch')
    assert sum(v['Sum'] for v in points(metrics, name='Visible')) == 1
    assert points(metrics, name='Original') == []


def test_insights_unmask_rejects_infrequent_access_group(emulator, name):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    api.create_log_group(logGroupName=name, logGroupClass='INFREQUENT_ACCESS')
    with pytest.raises(ClientError, match='InvalidParameterException'):
        start(api, name, 'fields @message | unmask')


def test_pending_unmask_query_requires_saved_approval_after_restart(emulator, name):
    import sqlite3

    process, endpoint, database = emulator()
    api = client(endpoint)
    setup(api, name)
    api.put_data_protection_policy(logGroupIdentifier=name, policyDocument=policy())
    put(api, name, ['ORD-123456'])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER pause_queries BEFORE UPDATE OF status ON logs_queries "
                   "WHEN NEW.status='Running' BEGIN SELECT RAISE(ABORT,'pause'); END")
    current, legacy = [start(api, name, 'fields @message | unmask') for _ in range(2)]
    process.kill()
    process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER pause_queries')
        # Before unmask was implemented, the queue accepted unsupported syntax for async failure.
        db.execute("UPDATE logs_queries SET request=json_remove(request,'$.unmask') WHERE id=?", (legacy,))
    emulator()
    assert rows(wait(api, current))[0]['@message'] == 'ORD-123456'
    assert wait(api, legacy, 'Failed')['results'] == []
