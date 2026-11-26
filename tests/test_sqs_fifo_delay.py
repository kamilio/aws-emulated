import xml.etree.ElementTree as ET

import pytest
import requests
from test_rds import client, error


@pytest.mark.parametrize('delay', [0, 1])
def test_fifo_rejects_per_message_delay_in_json_query_and_batch_without_consuming_deduplication(emulator, delay):
    _, endpoint, _ = emulator(); api = client(endpoint, 'sqs')
    url = api.create_queue(QueueName='work.fifo', Attributes={'FifoQueue':'true'})['QueueUrl']
    args = dict(QueueUrl=url, MessageBody='retry this message', MessageGroupId='jobs', MessageDeduplicationId='retry')
    error('InvalidParameterValue', api.send_message, **args, DelaySeconds=delay)
    response = requests.post(endpoint, data={'Action':'SendMessage','Version':'2012-11-05', **args, 'DelaySeconds':str(delay)}, timeout=5)
    assert response.status_code == 400
    assert ET.fromstring(response.content).findtext('.//{*}Code') == 'InvalidParameterValue'
    batch = api.send_message_batch(QueueUrl=url, Entries=[{
        'Id':'bad', 'MessageBody':args['MessageBody'], 'MessageGroupId':'jobs', 'MessageDeduplicationId':'retry', 'DelaySeconds':delay,
    }, {
        'Id':'good', 'MessageBody':'valid batch member', 'MessageGroupId':'other', 'MessageDeduplicationId':'good',
    }])
    assert [item['Id'] for item in batch['Successful']] == ['good']
    assert batch['Failed'][0]['Id'] == 'bad' and batch['Failed'][0]['SenderFault']
    assert batch['Failed'][0]['Code'] == 'InvalidParameterValue'
    accepted = api.send_message(**args)
    rows = api.receive_message(QueueUrl=url, MaxNumberOfMessages=10)['Messages']
    assert {row['Body'] for row in rows} == {'valid batch member','retry this message'}
    assert accepted['MessageId'] in {row['MessageId'] for row in rows}
    assert api.send_message(**args)['MessageId'] == accepted['MessageId']


def test_fifo_queue_delay_still_applies_when_message_delay_is_omitted(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint, 'sqs')
    url = api.create_queue(QueueName='delayed.fifo', Attributes={'FifoQueue':'true','DelaySeconds':'1','ContentBasedDeduplication':'true'})['QueueUrl']
    accepted = api.send_message(QueueUrl=url, MessageBody='queue delay', MessageGroupId='jobs')
    assert not api.receive_message(QueueUrl=url).get('Messages')
    rows = api.receive_message(QueueUrl=url, WaitTimeSeconds=2)['Messages']
    assert rows[0]['MessageId'] == accepted['MessageId'] and rows[0]['Body'] == 'queue delay'
