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


def test_sdk_resources_match_supported_sns_operations(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    states = {}
    for op in service(endpoint, 'sns').meta.service_model.operation_names:
        if states:
            states[next(reversed(states))]['Next'] = op
        states[op] = {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:sns:' + op[0].lower() + op[1:]}
    states[next(reversed(states))]['End'] = True
    definition = json.dumps({'StartAt': next(iter(states)), 'States': states})
    assert api.validate_state_machine_definition(definition=definition)['result'] == 'OK'


def test_express_duplicate_ids_fail_without_delivery(emulator):
    _, endpoint, _ = emulator()
    api, sns, sqs = client(endpoint), service(endpoint, 'sns'), service(endpoint, 'sqs')
    url, target = queue(sqs, 'jobs')
    topic = sns.create_topic(Name='cleanup')['TopicArn']
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=target)
    arn = machine(api, {
        'Publish': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:sns:publishBatch',
            'Parameters': {'TopicArn': topic, 'PublishBatchRequestEntries': [
                {'Id': 'job', 'Message': 'first'}, {'Id': 'job', 'Message': 'second'}]},
            'Catch': [{'ErrorEquals': ['Sns.BatchEntryIdsNotDistinctException'], 'Next': 'Caught'}],
            'Next': 'Unexpected'},
        'Caught': {'Type': 'Pass', 'End': True},
        'Unexpected': {'Type': 'Fail'},
    }, type='EXPRESS')['stateMachineArn']
    result = api.start_sync_execution(stateMachineArn=arn)
    assert result['status'] == 'SUCCEEDED', result
    assert json.loads(result['output'])['Error'] == 'Sns.BatchEntryIdsNotDistinctException'
    assert messages(sqs, url, wait=1) == []


def test_sdk_batch_callback_registration_rolls_back_deliveries(emulator):
    import sqlite3
    from test_scheduler import wait

    process, endpoint, database = emulator()
    api, sns, sqs = client(endpoint), service(endpoint, 'sns'), service(endpoint, 'sqs')
    url, target = queue(sqs, 'cleanup')
    topic = sns.create_topic(Name='jobs')['TopicArn']
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=target, Attributes={'RawMessageDelivery': 'true'})
    arn = machine(api, {'Submit': {
        'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:sns:publishBatch.waitForTaskToken',
        'Parameters': {'TopicArn': topic, 'PublishBatchRequestEntries': [
            {'Id': 'batch', 'Message.$': '$$.Task.Token'}, {'Id': 'audit', 'Message': 'accepted'}]},
        'TimeoutSeconds': 60, 'End': True,
    }})['stateMachineArn']
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TRIGGER fail_submission BEFORE INSERT ON stepfunctions_callbacks
                      BEGIN SELECT RAISE(ABORT,'batch registration failed'); END""")
    execution = start(api, arn)
    wait(lambda: 'batch registration failed' in (database.parent / 'server.log').read_text())
    assert messages(sqs, url, wait=1) == []
    process.kill()
    process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER fail_submission')
    emulator()
    received = [item['Body'] for item in messages(sqs, url, count=2, wait=5)]
    received.remove('accepted')
    token, = received
    api.send_task_success(taskToken=token, output='{"removed": 3}')
    assert json.loads(finished(api, execution)['output']) == {'removed': 3}
    assert messages(sqs, url, wait=1) == []


def test_sdk_unsubscribe_uses_workflow_account(emulator):
    _, endpoint, _ = emulator()
    sns, sqs = service(endpoint, 'sns'), service(endpoint, 'sqs')
    _, target = queue(sqs, 'jobs')
    topic = sns.create_topic(Name='jobs')['TopicArn']
    sub = sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=target)['SubscriptionArn']
    other = client(endpoint, account='111222333444')
    arn = other.create_state_machine(
        name='other', roleArn='arn:aws:iam::111222333444:role/workflows',
        definition=json.dumps({'StartAt': 'Remove', 'States': {
            'Remove': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:sns:unsubscribe',
                       'Parameters': {'SubscriptionArn': sub}, 'End': True}
        }}))['stateMachineArn']
    assert finished(other, start(other, arn), 'FAILED')['error'] == 'Sns.AuthorizationErrorException'
    assert sns.list_subscriptions_by_topic(TopicArn=topic)['Subscriptions'][0]['SubscriptionArn'] == sub


def test_sdk_sms_settings_and_empty_sandbox(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    arn = machine(api, {
        'Set': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:sns:setSMSAttributes',
                'Parameters': {'Attributes': {'DefaultSMSType': 'Transactional'}}, 'Next': 'Get'},
        'Get': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:sns:getSMSAttributes',
                'Parameters': {'Attributes': ['DefaultSMSType']}, 'Next': 'List'},
        'List': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:sns:listSMSSandboxPhoneNumbers',
                 'Parameters': {'MaxResults': 1}, 'ResultPath': '$.sandbox', 'End': True},
    })['stateMachineArn']
    result = json.loads(finished(api, start(api, arn))['output'])
    assert result['attributes'] == {'DefaultSMSType': 'Transactional'}
    assert result['sandbox']['PhoneNumbers'] == []


def test_sdk_policy_and_carrier_operations(emulator):
    import sqlite3
    from test_sns_data_policy import policy

    _, endpoint, database = emulator()
    api, sns = client(endpoint), service(endpoint, 'sns')
    topic = sns.create_topic(Name='workflow-policy')['TopicArn']
    number = '+12025550100'
    with sqlite3.connect(database) as db:
        db.execute("INSERT INTO sns_sms_opt_outs(partition,account,region,phone) VALUES('aws','000000000000','us-east-1',?)", (number,))
    steps = [
        ('putDataProtectionPolicy', {'ResourceArn': topic, 'DataProtectionPolicy': policy()}),
        ('getDataProtectionPolicy', {'ResourceArn': topic}),
        ('listOriginationNumbers', {'MaxResults': 2}),
        ('listPhoneNumbersOptedOut', {}),
        ('optInPhoneNumber', {'PhoneNumber': number}),
        ('checkIfPhoneNumberIsOptedOut', {'PhoneNumber': number}),
    ]
    states = {}
    for i, (action, params) in enumerate(steps):
        states[action] = {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:sns:' + action,
                          'Parameters': params, 'ResultPath': '$.' + action,
                          **({'Next': steps[i+1][0]} if i+1 < len(steps) else {'End': True})}
    arn = machine(api, states)['stateMachineArn']
    result = json.loads(finished(api, start(api, arn))['output'])
    assert result['getDataProtectionPolicy']['DataProtectionPolicy'] == policy()
    assert result['listOriginationNumbers']['PhoneNumbers'] == []
    assert result['listPhoneNumbersOptedOut']['phoneNumbers'] == [number]
    assert not result['checkIfPhoneNumberIsOptedOut']['isOptedOut']
    assert not sns.check_if_phone_number_is_opted_out(phoneNumber=number)['isOptedOut']
