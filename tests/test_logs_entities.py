"""PutLogEvents entities follow the CloudWatch related-telemetry key attributes.

https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/adding-your-own-related-telemetry.html
https://docs.aws.amazon.com/AmazonCloudWatchLogs/latest/APIReference/API_RejectedEntityInfo.html
"""
import time

import pytest

from test_logs import client, messages, setup
from test_logs_insights import execute


@pytest.mark.parametrize('key_attributes', [
    {'Type': 'Service', 'Name': 'checkout', 'Environment': 'production'},
    {'Type': 'Resource', 'ResourceType': 'K8s::Pod', 'Identifier': 'cluster|default|checkout'},
    {'Type': 'AWS::Resource', 'ResourceType': 'AWS::DynamoDB::Table', 'Identifier': 'jobs'},
    {'Type': 'AWS::Service', 'Name': 'AWS::DynamoDB'},
    {'Type': 'RemoteService', 'Name': 'api.example.com'},
], ids=['service', 'resource', 'aws-resource', 'aws-service', 'remote'])
def test_entity_fields_apply_to_every_event_and_survive_restart(emulator, name, key_attributes):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    setup(api, name)
    attributes = {'PlatformType': 'AWS::EC2', 'EC2.InstanceId': 'i-1234567890abcdef0'}
    timestamp = int(time.time() * 1000) - 1000
    response = api.put_log_events(logGroupName=name, logStreamName='app',
        entity={'keyAttributes': key_attributes, 'attributes': attributes},
        logEvents=[{'timestamp': timestamp + i, 'message': message}
                   for i, message in enumerate(['first', 'second'])])
    assert response['ResponseMetadata']['HTTPStatusCode'] == 200
    assert 'rejectedEntityInfo' not in response
    expected = {**{'@entity.KeyAttributes.' + key: value for key, value in key_attributes.items()},
                **{'@entity.Attributes.' + key: value for key, value in attributes.items()}}
    query = 'fields @message, ' + ', '.join(expected) + ' | sort @timestamp asc'
    for restarted in [False, True]:
        if restarted:
            process.kill()
            process.wait(timeout=10)
            emulator()
        result = execute(api, name, query)
        assert [row['@message'] for row in result] == ['first', 'second']
        totals = execute(api, name, 'stats count(*) as n by @entity.KeyAttributes.Type')
        assert totals == [{'@entity.KeyAttributes.Type': key_attributes['Type'], 'n': '2'}]
        for row in result:
            assert {key: row[key] for key in expected} == expected
            record = api.get_log_record(logRecordPointer=row['@ptr'])['logRecord']
            assert {key: record[key] for key in expected} == expected
        assert messages(api.get_log_events(logGroupName=name, logStreamName='app', startFromHead=True)) == ['first', 'second']


@pytest.mark.parametrize('key_attributes,error', [
    ({'Type': 'Unknown', 'Name': 'checkout', 'Environment': 'production'}, 'InvalidTypeValue'),
    ({'Name': 'checkout', 'Environment': 'production'}, 'MissingRequiredFields'),
    ({'Type': 'Service', 'Environment': 'production'}, 'MissingRequiredFields'),
    ({'Type': 'Service', 'Name': 'checkout'}, 'MissingRequiredFields'),
    ({'Type': 'Resource', 'Identifier': 'pod'}, 'MissingRequiredFields'),
    ({'Type': 'Resource', 'ResourceType': 'K8s::Pod'}, 'MissingRequiredFields'),
    ({'Type': 'Service', 'Name': 'checkout', 'Environment': 'production', 'Unknown': 'value'}, 'InvalidKeyAttributes'),
    ({'Type': 'Service', 'Name': 'x' * 513, 'Environment': 'production'}, 'InvalidKeyAttributes'),
])
def test_rejected_entity_still_ingests_events(emulator, name, key_attributes, error):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    setup(api, name)
    response = api.put_log_events(logGroupName=name, logStreamName='app',
        entity={'keyAttributes': key_attributes, 'attributes': {'EC2.InstanceId': 'i-1234567890abcdef0'}},
        logEvents=[{'timestamp': int(time.time() * 1000) - 1000, 'message': 'retained'}])
    assert response['ResponseMetadata']['HTTPStatusCode'] == 200
    assert response['rejectedEntityInfo'] == {'errorType': error}
    assert 'rejectedLogEventsInfo' not in response
    assert messages(api.get_log_events(logGroupName=name, logStreamName='app')) == ['retained']
    result = execute(api, name, 'fields @message, @entity.KeyAttributes.Type, @entity.Attributes.EC2.InstanceId')
    assert len(result) == 1 and result[0]['@message'] == 'retained'
    assert not any(value for key, value in result[0].items() if key.startswith('@entity'))
    record = api.get_log_record(logRecordPointer=result[0]['@ptr'])['logRecord']
    assert not any(key.startswith('@entity') for key in record)


def test_entities_are_per_batch_and_event_rejection_is_independent(emulator, name):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    setup(api, name)
    timestamp = int(time.time() * 1000) - 1000
    for offset, (label, entity) in enumerate([
        ('service', {'keyAttributes': {'Type': 'Service', 'Name': 'checkout', 'Environment': 'production'}}),
        ('rejected', {'keyAttributes': {'Type': 'Unknown', 'Name': 'checkout'}}),
        ('plain', None),
        ('resource', {'keyAttributes': {'Type': 'Resource', 'ResourceType': 'K8s::Pod', 'Identifier': 'pod'}}),
    ]):
        response = api.put_log_events(logGroupName=name, logStreamName='app',
            logEvents=[{'timestamp': timestamp + offset, 'message': label},
                       {'timestamp': timestamp + 3 * 3600 * 1000, 'message': 'future-' + label}],
            **({'entity': entity} if entity is not None else {}))
        assert response['rejectedLogEventsInfo'] == {'tooNewLogEventStartIndex': 1}
        if label == 'rejected':
            assert response['rejectedEntityInfo'] == {'errorType': 'InvalidTypeValue'}
        else:
            assert 'rejectedEntityInfo' not in response
    process.kill()
    process.wait(timeout=10)
    emulator()
    result = execute(api, name, 'fields @message, @entity.KeyAttributes.Type | sort @timestamp asc')
    assert [row['@message'] for row in result] == ['service', 'rejected', 'plain', 'resource']
    assert [row.get('@entity.KeyAttributes.Type') or None for row in result] == ['Service', None, None, 'Resource']
    assert messages(api.get_log_events(logGroupName=name, logStreamName='app', startFromHead=True)) == ['service', 'rejected', 'plain', 'resource']


@pytest.mark.parametrize('attributes', [{'a': 'x' * 513}, {str(i): 'value' for i in range(11)}])
def test_attribute_limits_and_entity_filter(emulator, name, attributes):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    setup(api, name)
    timestamp = int(time.time() * 1000) - 1000
    keys = {'Type': 'RemoteService', 'Name': 'billing'}
    for offset, attrs in enumerate([attributes, {'Host': 'worker'}]):
        result = api.put_log_events(logGroupName=name, logStreamName='app',
            entity={'keyAttributes': keys, 'attributes': attrs},
            logEvents=[{'timestamp': timestamp + offset, 'message': str(offset)}])
        if offset == 0:
            assert result['rejectedEntityInfo'] == {'errorType': 'InvalidAttributes'}
        else:
            assert 'rejectedEntityInfo' not in result
    rows = execute(api, name, 'fields @message | filter @entity.KeyAttributes.Name = "billing"')
    assert [row['@message'] for row in rows] == ['1']
    assert messages(api.get_log_events(logGroupName=name, logStreamName='app')) == ['0', '1']
