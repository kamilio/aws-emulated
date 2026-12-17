import json

from test_stepfunctions import client, finished, machine, start
from test_sns import client as service, messages, queue


def test_sns_sdk_topic_subscription_and_batch_fanout(emulator):
    _, endpoint, _ = emulator()
    api, sns, sqs = client(endpoint), service(endpoint, 'sns'), service(endpoint, 'sqs')
    raw_url, raw_arn = queue(sqs, 'workflow-raw')
    wrapped_url, wrapped_arn = queue(sqs, 'workflow-wrapped')
    attrs = {'kind': {'DataType': 'String', 'StringValue': 'created'},
             'amount': {'DataType': 'Number', 'StringValue': '42'}}
    states = {
        'Create': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:sns:createTopic',
                   'Parameters': {'Name': 'workflow-fanout', 'Attributes': {'DisplayName': 'workflow'},
                                  'Tags': [{'Key': 'owner', 'Value': 'workflow'}]},
                   'ResultPath': '$.topic', 'Next': 'Raw'},
        'Raw': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:sns:subscribe',
                'Parameters': {'TopicArn.$': '$.topic.TopicArn', 'Protocol': 'sqs', 'Endpoint': raw_arn,
                               'Attributes': {'RawMessageDelivery': 'true', 'FilterPolicy': json.dumps({'kind': ['created']})}},
                'ResultPath': '$.raw', 'Next': 'Wrapped'},
        'Wrapped': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:sns:subscribe',
                    'Parameters': {'TopicArn.$': '$.topic.TopicArn', 'Protocol': 'sqs', 'Endpoint': wrapped_arn},
                    'ResultPath': '$.wrapped', 'Next': 'Publish'},
        'Publish': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:sns:publishBatch',
                    'Parameters': {'TopicArn.$': '$.topic.TopicArn', 'PublishBatchRequestEntries': [
                        {'Id': 'accepted', 'Message': 'created order', 'MessageAttributes': attrs},
                        {'Id': 'invalid', 'Message': ''},
                        {'Id': 'filtered', 'Message': 'deleted order', 'MessageAttributes': {'kind': {'DataType': 'String', 'StringValue': 'deleted'}}}]},
                    'ResultPath': '$.batch', 'End': True},
    }
    arn = machine(api, states)['stateMachineArn']
    result = json.loads(finished(api, start(api, arn))['output'])
    assert [entry['Id'] for entry in result['batch']['Successful']] == ['accepted', 'filtered']
    assert len(result['batch']['Failed']) == 1
    failure = result['batch']['Failed'][0]
    assert failure['Id'] == 'invalid' and failure['SenderFault'] is True and failure['Code']
    raw = messages(sqs, raw_url)
    assert len(raw) == 1 and raw[0]['Body'] == 'created order'
    assert raw[0]['MessageAttributes'] == attrs
    assert messages(sqs, raw_url, wait=1) == []
    wrapped = [json.loads(message['Body']) for message in messages(sqs, wrapped_url, count=2)]
    assert {message['Message'] for message in wrapped} == {'created order', 'deleted order'}
    assert {message['MessageId'] for message in wrapped} == {entry['MessageId'] for entry in result['batch']['Successful']}
    topic = result['topic']['TopicArn']
    assert sns.get_topic_attributes(TopicArn=topic)['Attributes']['DisplayName'] == 'workflow'
    assert sns.list_tags_for_resource(ResourceArn=topic)['Tags'] == [{'Key': 'owner', 'Value': 'workflow'}]
    subscription = result['raw']['SubscriptionArn']
    changes = {
        'Filter': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:sns:setSubscriptionAttributes',
                   'Parameters': {'SubscriptionArn': subscription, 'AttributeName': 'FilterPolicy', 'AttributeValue': json.dumps({'kind': ['deleted']})},
                   'ResultPath': None, 'Next': 'Envelope'},
        'Envelope': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:sns:setSubscriptionAttributes',
                     'Parameters': {'SubscriptionArn': subscription, 'AttributeName': 'RawMessageDelivery', 'AttributeValue': 'false'},
                     'ResultPath': None, 'Next': 'Publish'},
        'Publish': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:sns:publish',
                    'Parameters': {'TopicArn': topic, 'Message': 'changed subscription', 'MessageAttributes': {'kind': {'DataType': 'String', 'StringValue': 'deleted'}}}, 'End': True},
    }
    changed = machine(api, changes, name='change-subscription')['stateMachineArn']
    published = json.loads(finished(api, start(api, changed))['output'])
    received = messages(sqs, raw_url)
    assert len(received) == 1
    envelope = json.loads(received[0]['Body'])
    assert envelope['Message'] == 'changed subscription' and envelope['MessageId'] == published['MessageId']
    teardown = {
        'Tag': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:sns:tagResource',
                'Parameters': {'ResourceArn': topic, 'Tags': [{'Key': 'env', 'Value': 'test'}]}, 'Next': 'Untag'},
        'Untag': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:sns:untagResource',
                  'Parameters': {'ResourceArn': topic, 'TagKeys': ['owner']}, 'Next': 'Tags'},
        'Tags': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:sns:listTagsForResource',
                 'Parameters': {'ResourceArn': topic}, 'Next': 'Unsubscribe'},
        'Unsubscribe': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:sns:unsubscribe',
                        'Parameters': {'SubscriptionArn': subscription}, 'ResultPath': None, 'Next': 'Delete'},
        'Delete': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:sns:deleteTopic',
                   'Parameters': {'TopicArn': topic}, 'ResultPath': None, 'End': True},
    }
    cleanup = machine(api, teardown, name='cleanup')['stateMachineArn']
    assert json.loads(finished(api, start(api, cleanup))['output'])['Tags'] == [{'Key': 'env', 'Value': 'test'}]
    assert sns.list_topics()['Topics'] == []
    assert sns.list_subscriptions()['Subscriptions'] == []


def test_sns_sdk_fifo_batch_sequence_and_deduplication(emulator):
    _, endpoint, _ = emulator()
    api, sns, sqs = client(endpoint), service(endpoint, 'sns'), service(endpoint, 'sqs')
    url, queue_arn = queue(sqs, 'workflow.fifo')
    states = {
        'Create': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:sns:createTopic',
                   'Parameters': {'Name': 'workflow.fifo', 'Attributes': {'FifoTopic': 'true', 'ContentBasedDeduplication': 'true'}},
                   'ResultPath': '$.topic', 'Next': 'Subscribe'},
        'Subscribe': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:sns:subscribe',
                      'Parameters': {'TopicArn.$': '$.topic.TopicArn', 'Protocol': 'sqs', 'Endpoint': queue_arn,
                                     'Attributes': {'RawMessageDelivery': 'true'}},
                      'ResultPath': None, 'Next': 'Batch'},
        'Batch': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:sns:publishBatch',
                  'Parameters': {'TopicArn.$': '$.topic.TopicArn', 'PublishBatchRequestEntries': [
                      {'Id': 'one', 'Message': 'first', 'MessageGroupId': 'orders', 'MessageDeduplicationId': 'first'},
                      {'Id': 'two', 'Message': 'second', 'MessageGroupId': 'orders', 'MessageDeduplicationId': 'second'}]},
                  'ResultPath': '$.batch', 'Next': 'Duplicate'},
        'Duplicate': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:sns:publish',
                      'Parameters': {'TopicArn.$': '$.topic.TopicArn', 'Message': 'first', 'MessageGroupId': 'orders', 'MessageDeduplicationId': 'first'},
                      'ResultPath': '$.duplicate', 'End': True},
    }
    arn = machine(api, states)['stateMachineArn']
    result = json.loads(finished(api, start(api, arn))['output'])
    assert result['batch']['Failed'] == []
    first, second = result['batch']['Successful']
    assert int(first['SequenceNumber']) < int(second['SequenceNumber'])
    assert result['duplicate']['MessageId'] == first['MessageId']
    received = messages(sqs, url, count=2)
    assert [message['Body'] for message in received] == ['first', 'second']
    assert all(message['Attributes']['MessageGroupId'] == 'orders' for message in received)
    assert messages(sqs, url, wait=1) == []
