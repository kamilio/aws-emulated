import os
import sqlite3
import xml.etree.ElementTree as ET

import pytest
import requests
from test_rds import client, error


@pytest.mark.parametrize('protocol', ['json', 'query'])
@pytest.mark.parametrize('fifo', [False, True])
def test_queue_type_parameters_reject_entire_batch_without_consuming_deduplication(emulator, protocol, fifo):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_SQS_BINARY'))
    api = client(endpoint, 'sqs')
    url = api.create_queue(QueueName='work' + ('.fifo' if fifo else ''),
                          Attributes={'FifoQueue': 'true'} if fifo else {})['QueueUrl']
    extra = {'MessageGroupId': 'jobs', 'MessageDeduplicationId': 'retry'} if fifo else {}
    args = dict(QueueUrl=url, MessageBody='retry this message', **extra)
    unsupported = {'DelaySeconds': 1} if fifo else {'MessageDeduplicationId': 'not-fifo'}
    error('InvalidParameterValue', api.send_message, **args, **unsupported)
    response = requests.post(endpoint, data={'Action': 'SendMessage', 'Version': '2012-11-05', **args, **unsupported}, timeout=5)
    assert response.status_code == 400
    assert ET.fromstring(response.content).findtext('.//{*}Code') == 'InvalidParameterValue'
    entries = [dict(Id='bad', MessageBody='retry this message', **extra, **unsupported),
               dict(Id='good', MessageBody='valid batch member', **({'MessageGroupId': 'other', 'MessageDeduplicationId': 'good'} if fifo else {}))]
    for ordered in [entries, list(reversed(entries))]:
        if protocol == 'json':
            error('InvalidParameterValue', api.send_message_batch, QueueUrl=url, Entries=ordered)
        else:
            fields = {'Action': 'SendMessageBatch', 'Version': '2012-11-05', 'QueueUrl': url}
            for index, entry in enumerate(ordered, 1):
                fields.update({f'SendMessageBatchRequestEntry.{index}.{key}': value for key, value in entry.items()})
            response = requests.post(endpoint, data=fields, timeout=5)
            assert response.status_code == 400
            assert ET.fromstring(response.content).findtext('.//{*}Code') == 'InvalidParameterValue'
        assert not api.receive_message(QueueUrl=url).get('Messages')
        with sqlite3.connect(database) as db:
            assert db.execute('SELECT count(*) FROM messages').fetchone()[0] == 0
            assert db.execute('SELECT count(*) FROM deduplication').fetchone()[0] == 0
    accepted = api.send_message(**args)
    rows = api.receive_message(QueueUrl=url, MaxNumberOfMessages=10)['Messages']
    assert [row['MessageId'] for row in rows] == [accepted['MessageId']]
    if fifo:
        assert api.send_message(**args)['MessageId'] == accepted['MessageId']


@pytest.mark.parametrize('protocol', ['json', 'query'])
def test_zero_message_delay_is_accepted_by_fifo_single_and_batch_sends(emulator, protocol):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_SQS_BINARY'))
    api = client(endpoint, 'sqs')
    url = api.create_queue(QueueName='zero.fifo', Attributes={'FifoQueue': 'true', 'ContentBasedDeduplication': 'true'})['QueueUrl']
    if protocol == 'json':
        api.send_message(QueueUrl=url, MessageBody='single', MessageGroupId='one', DelaySeconds=0)
        result = api.send_message_batch(QueueUrl=url, Entries=[{'Id': 'batch', 'MessageBody': 'batch', 'MessageGroupId': 'two', 'DelaySeconds': 0}])
        assert [entry['Id'] for entry in result['Successful']] == ['batch']
    else:
        for fields in [{'Action': 'SendMessage', 'MessageBody': 'single', 'MessageGroupId': 'one', 'DelaySeconds': '0'},
                       {'Action': 'SendMessageBatch', 'SendMessageBatchRequestEntry.1.Id': 'batch',
                        'SendMessageBatchRequestEntry.1.MessageBody': 'batch', 'SendMessageBatchRequestEntry.1.MessageGroupId': 'two',
                        'SendMessageBatchRequestEntry.1.DelaySeconds': '0'}]:
            response = requests.post(endpoint, data={'Version': '2012-11-05', 'QueueUrl': url, **fields}, timeout=5)
            assert response.status_code == 200, response.text
    assert {row['Body'] for row in api.receive_message(QueueUrl=url, MaxNumberOfMessages=10)['Messages']} == {'single', 'batch'}


@pytest.mark.parametrize('message_delay', [None, 0])
def test_fifo_queue_delay_applies_when_message_delay_is_omitted_or_zero(emulator, message_delay):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_SQS_BINARY'))
    api = client(endpoint, 'sqs')
    url = api.create_queue(QueueName='delayed.fifo', Attributes={'FifoQueue': 'true', 'DelaySeconds': '1', 'ContentBasedDeduplication': 'true'})['QueueUrl']
    accepted = api.send_message(QueueUrl=url, MessageBody='queue delay', MessageGroupId='jobs',
                                **({'DelaySeconds': message_delay} if message_delay is not None else {}))
    assert not api.receive_message(QueueUrl=url).get('Messages')
    rows = api.receive_message(QueueUrl=url, WaitTimeSeconds=2)['Messages']
    assert rows[0]['MessageId'] == accepted['MessageId'] and rows[0]['Body'] == 'queue delay'
