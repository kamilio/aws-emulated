import hashlib
import struct

import pytest
from test_rds import client, error


TRACE = 'Root=1-67891233-abcdef012345678912345678;Parent=53995c3f42cd8ad8;Sampled=1'
OTHER_TRACE = 'Root=1-67891234-0123456789abcdef01234567;Parent=0123456789abcdef;Sampled=0'


def trace_md5(value):
    # SQS attribute encoding: length-prefixed name/type, transport byte, value.
    name = b'AWSTraceHeader'
    data_type = b'String'
    value = value.encode('utf-8')
    encoded = (struct.pack('!I', len(name)) + name
               + struct.pack('!I', len(data_type)) + data_type + b'\x01'
               + struct.pack('!I', len(value)) + value)
    return hashlib.md5(encoded).hexdigest()


def test_send_trace_header_has_independent_digest_and_survives_restart(emulator, name):
    process, endpoint, _ = emulator()
    api = client(endpoint, 'sqs')
    url = api.create_queue(QueueName=name)['QueueUrl']
    sent = api.send_message(QueueUrl=url, MessageBody='traced message',
                            MessageAttributes={'application': {'DataType': 'String', 'StringValue': 'value'}},
                            MessageSystemAttributes={'AWSTraceHeader': {'DataType': 'String', 'StringValue': TRACE}})
    assert sent['MD5OfMessageSystemAttributes'] == trace_md5(TRACE)
    assert sent['MD5OfMessageBody'] == hashlib.md5(b'traced message').hexdigest()
    assert sent['MD5OfMessageAttributes'] != sent['MD5OfMessageSystemAttributes']
    process.kill()
    process.wait(timeout=10)
    emulator()
    received = api.receive_message(QueueUrl=url, MessageSystemAttributeNames=['All'],
                                   MessageAttributeNames=['All'])['Messages'][0]
    assert received['MessageId'] == sent['MessageId']
    assert received['Attributes']['AWSTraceHeader'] == TRACE
    assert received['MessageAttributes'] == {'application': {'DataType': 'String', 'StringValue': 'value'}}
    assert received['MD5OfMessageAttributes'] == sent['MD5OfMessageAttributes']


def test_batch_trace_digests_belong_to_each_entry(emulator, name):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'sqs')
    url = api.create_queue(QueueName=name)['QueueUrl']
    result = api.send_message_batch(QueueUrl=url, Entries=[
        {'Id': 'one', 'MessageBody': 'first', 'MessageSystemAttributes': {
            'AWSTraceHeader': {'DataType': 'String', 'StringValue': TRACE}}},
        {'Id': 'two', 'MessageBody': 'second', 'MessageSystemAttributes': {
            'AWSTraceHeader': {'DataType': 'String', 'StringValue': OTHER_TRACE}}},
        {'Id': 'plain', 'MessageBody': 'plain'},
    ])
    assert not result.get('Failed')
    entries = {entry['Id']: entry for entry in result['Successful']}
    assert set(entries) == {'one', 'two', 'plain'}
    assert entries['one']['MD5OfMessageSystemAttributes'] == trace_md5(TRACE)
    assert entries['two']['MD5OfMessageSystemAttributes'] == trace_md5(OTHER_TRACE)
    assert 'MD5OfMessageSystemAttributes' not in entries['plain']
    messages = api.receive_message(QueueUrl=url, MaxNumberOfMessages=10,
                                   MessageSystemAttributeNames=['AWSTraceHeader'])['Messages']
    assert {row['Body']: row.get('Attributes', {}).get('AWSTraceHeader') for row in messages} == {
        'first': TRACE, 'second': OTHER_TRACE, 'plain': None}


@pytest.mark.parametrize('selection, expected', [
    ({}, False),
    ({'MessageAttributeNames': ['All']}, False),
    ({'MessageSystemAttributeNames': ['SentTimestamp']}, False),
    ({'MessageSystemAttributeNames': ['AWSTraceHeader']}, True),
    ({'MessageSystemAttributeNames': ['All']}, True),
    ({'AttributeNames': ['AWSTraceHeader']}, True),
    ({'AttributeNames': ['All']}, True),
])
def test_trace_header_receive_selection(emulator, name, selection, expected):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'sqs')
    url = api.create_queue(QueueName=name)['QueueUrl']
    api.send_message(QueueUrl=url, MessageBody='selection', MessageSystemAttributes={
        'AWSTraceHeader': {'DataType': 'String', 'StringValue': TRACE}})
    message = api.receive_message(QueueUrl=url, **selection)['Messages'][0]
    assert message.get('Attributes', {}).get('AWSTraceHeader') == (TRACE if expected else None)
    assert 'AWSTraceHeader' not in message.get('MessageAttributes', {})
    if selection == {'MessageSystemAttributeNames': ['AWSTraceHeader']}:
        assert message['Attributes'] == {'AWSTraceHeader': TRACE}


@pytest.mark.parametrize('batch', [False, True])
def test_trace_header_does_not_count_towards_queue_message_size(emulator, name, batch):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'sqs')
    url = api.create_queue(QueueName=name, Attributes={'MaximumMessageSize': '1024'})['QueueUrl']
    message = {'MessageBody': 'x' * 1024, 'MessageSystemAttributes': {
        'AWSTraceHeader': {'DataType': 'String', 'StringValue': TRACE}}}
    if batch:
        result = api.send_message_batch(QueueUrl=url, Entries=[{'Id': 'full', **message}])
        assert not result.get('Failed')
        sent = result['Successful'][0]
    else:
        sent = api.send_message(QueueUrl=url, **message)
    assert sent['MD5OfMessageSystemAttributes'] == trace_md5(TRACE)
    received = api.receive_message(QueueUrl=url, MessageSystemAttributeNames=['AWSTraceHeader'])['Messages'][0]
    assert received['Body'] == 'x' * 1024
    assert received['Attributes']['AWSTraceHeader'] == TRACE


@pytest.mark.parametrize('attributes', [
    {'UnknownSystemAttribute': {'DataType': 'String', 'StringValue': TRACE}},
    {'AWSTraceHeader': {'DataType': 'Number', 'StringValue': '1'}},
    {'AWSTraceHeader': {'DataType': 'Binary', 'BinaryValue': b'trace'}},
])
def test_invalid_system_attribute_name_or_type_is_rejected(emulator, name, attributes):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'sqs')
    url = api.create_queue(QueueName=name)['QueueUrl']
    error('InvalidParameterValue', api.send_message, QueueUrl=url, MessageBody='invalid',
          MessageSystemAttributes=attributes)
    assert not api.receive_message(QueueUrl=url).get('Messages')


def test_fifo_trace_header_preserves_order_and_deduplication(emulator, name):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'sqs')
    url = api.create_queue(QueueName=name + '.fifo', Attributes={
        'FifoQueue': 'true', 'ContentBasedDeduplication': 'true'})['QueueUrl']
    first = api.send_message(QueueUrl=url, MessageBody='first', MessageGroupId='group',
                             MessageSystemAttributes={'AWSTraceHeader': {'DataType': 'String', 'StringValue': TRACE}})
    duplicate = api.send_message(QueueUrl=url, MessageBody='first', MessageGroupId='group',
                                 MessageSystemAttributes={'AWSTraceHeader': {'DataType': 'String', 'StringValue': OTHER_TRACE}})
    assert duplicate['MessageId'] == first['MessageId']
    second = api.send_message(QueueUrl=url, MessageBody='second', MessageGroupId='group',
                              MessageSystemAttributes={'AWSTraceHeader': {'DataType': 'String', 'StringValue': OTHER_TRACE}})
    assert first['MD5OfMessageSystemAttributes'] == trace_md5(TRACE)
    assert second['MD5OfMessageSystemAttributes'] == trace_md5(OTHER_TRACE)
    for sent, trace in [(first, TRACE), (second, OTHER_TRACE)]:
        received = api.receive_message(QueueUrl=url, MessageSystemAttributeNames=['All'])['Messages'][0]
        assert received['MessageId'] == sent['MessageId']
        assert received['Attributes']['AWSTraceHeader'] == trace
        assert received['Attributes']['MessageGroupId'] == 'group'
        assert received['Attributes']['SequenceNumber'] == sent['SequenceNumber']
        api.delete_message(QueueUrl=url, ReceiptHandle=received['ReceiptHandle'])
    assert not api.receive_message(QueueUrl=url).get('Messages')


def test_trace_http_header_and_query_override(emulator, name):
    import requests
    import xml.etree.ElementTree as ET

    _, endpoint, _ = emulator()
    api = client(endpoint, 'sqs')
    url = api.create_queue(QueueName=name)['QueueUrl']

    def query(action, **fields):
        response = requests.post(endpoint, timeout=5, headers={'X-Amzn-Trace-Id': TRACE},
                                 data={'Action': action, 'Version': '2012-11-05', 'QueueUrl': url, **fields})
        response.raise_for_status()
        return ET.fromstring(response.content)

    prefix = 'SendMessageBatchRequestEntry.'
    result = query('SendMessageBatch', **{
        prefix+'1.Id': 'http', prefix+'1.MessageBody': 'http',
        prefix+'2.Id': 'explicit', prefix+'2.MessageBody': 'explicit',
        prefix+'2.MessageSystemAttribute.1.Name': 'AWSTraceHeader',
        prefix+'2.MessageSystemAttribute.1.Value.DataType': 'String',
        prefix+'2.MessageSystemAttribute.1.Value.StringValue': OTHER_TRACE,
    })
    assert result.findtext('.//{*}MD5OfMessageSystemAttributes') == trace_md5(OTHER_TRACE)
    result = query('ReceiveMessage', MaxNumberOfMessages=2,
                   **{'MessageSystemAttributeName.1': 'AWSTraceHeader'})
    messages = {}
    for item in result.findall('.//{*}Message'):
        assert item.findtext('{*}Attribute/{*}Name') == 'AWSTraceHeader'
        messages[item.findtext('{*}Body')] = item.findtext('{*}Attribute/{*}Value')
    assert messages == {'http': TRACE, 'explicit': OTHER_TRACE}
    api.send_message(QueueUrl=url, MessageBody='no-trace')
    received = api.receive_message(QueueUrl=url, MessageSystemAttributeNames=['All'])['Messages'][0]
    assert 'AWSTraceHeader' not in received['Attributes']


def test_invalid_trace_fails_only_its_batch_entry(emulator, name):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'sqs')
    url = api.create_queue(QueueName=name)['QueueUrl']
    result = api.send_message_batch(QueueUrl=url, Entries=[
        dict(Id='good', MessageBody='good'),
        dict(Id='bad', MessageBody='bad', MessageSystemAttributes={
            'AWSTraceHeader': dict(DataType='String', StringValue='Root=invalid')}),
    ])
    assert [item['Id'] for item in result['Successful']] == ['good']
    assert result['Failed'][0]['Id'] == 'bad'
    assert result['Failed'][0]['Code'] == 'InvalidParameterValue'
    assert result['Failed'][0]['SenderFault']
    assert [item['Body'] for item in api.receive_message(
        QueueUrl=url, MaxNumberOfMessages=10)['Messages']] == ['good']


def test_pre_trace_database_keeps_pending_messages(emulator, name):
    import sqlite3

    process, endpoint, state = emulator()
    api = client(endpoint, 'sqs')
    url = api.create_queue(QueueName=name)['QueueUrl']
    api.send_message(QueueUrl=url, MessageBody='legacy')
    process.terminate()
    process.wait(timeout=15)
    with sqlite3.connect(state) as db:
        db.execute('ALTER TABLE messages DROP COLUMN trace_header')
    emulator()
    message = api.receive_message(QueueUrl=url, MessageSystemAttributeNames=['All'])['Messages'][0]
    assert message['Body'] == 'legacy'
    assert 'AWSTraceHeader' not in message['Attributes']
