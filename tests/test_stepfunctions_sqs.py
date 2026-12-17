import hashlib
import json

from test_sns import client as service, queue
from test_stepfunctions import client, finished, machine, start


def task(operation, parameters, **options):
    return dict(Type='Task', Resource='arn:aws:states:::aws-sdk:sqs:' + operation,
        Parameters=parameters, **options)


def test_sqs_sdk_queue_lifecycle(emulator):
    _, endpoint, _ = emulator()
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    arn = machine(api, {
        'Create': task('createQueue', {'QueueName': 'workflow-queue',
            'Attributes': {'VisibilityTimeout': '30'}, 'tags': {'Owner': 'workflow', 'Remove': 'yes'}},
            ResultPath='$.created', Next='Lookup'),
        'Lookup': task('getQueueUrl', {'QueueName': 'workflow-queue'},
            ResultPath='$.lookup', Next='List'),
        'List': task('listQueues', {'QueueNamePrefix': 'workflow-'},
            ResultPath='$.listed', Next='Tag'),
        'Tag': task('tagQueue', {'QueueUrl.$': '$.created.QueueUrl', 'Tags': {'Environment': 'test'}},
            ResultPath=None, Next='Untag'),
        'Untag': task('untagQueue', {'QueueUrl.$': '$.created.QueueUrl', 'TagKeys': ['Remove']},
            ResultPath=None, Next='Tags'),
        'Tags': task('listQueueTags', {'QueueUrl.$': '$.created.QueueUrl'},
            ResultPath='$.tags', Next='SetAttributes'),
        'SetAttributes': task('setQueueAttributes', {'QueueUrl.$': '$.created.QueueUrl',
            'Attributes': {'VisibilityTimeout': '45', 'MaximumMessageSize': '1024'}},
            ResultPath=None, Next='Attributes'),
        'Attributes': task('getQueueAttributes', {'QueueUrl.$': '$.created.QueueUrl',
            'AttributeNames': ['VisibilityTimeout', 'MaximumMessageSize', 'QueueArn']},
            ResultPath='$.attributes', End=True),
    })['stateMachineArn']
    output = json.loads(finished(api, start(api, arn))['output'])
    url = output['created']['QueueUrl']
    assert output['lookup']['QueueUrl'] == url
    assert output['listed']['QueueUrls'] == [url]
    assert output['tags']['Tags'] == {'Owner': 'workflow', 'Environment': 'test'}
    assert sqs.list_queue_tags(QueueUrl=url)['Tags'] == output['tags']['Tags']
    attributes = output['attributes']['Attributes']
    assert attributes['VisibilityTimeout'] == '45'
    assert attributes['MaximumMessageSize'] == '1024'
    assert attributes == sqs.get_queue_attributes(QueueUrl=url,
        AttributeNames=['VisibilityTimeout', 'MaximumMessageSize', 'QueueArn'])['Attributes']
    sqs.send_message(QueueUrl=url, MessageBody='purge me')
    cleanup = machine(api, {
        'Purge': task('purgeQueue', {'QueueUrl': url}, ResultPath=None, Next='Receive'),
        'Receive': task('receiveMessage', {'QueueUrl': url, 'WaitTimeSeconds': 0},
            ResultPath='$.received', Next='Delete'),
        'Delete': task('deleteQueue', {'QueueUrl': url}, ResultPath=None, Next='List'),
        'List': task('listQueues', {'QueueNamePrefix': 'workflow-'}, ResultPath='$.listed', End=True),
    }, name='cleanup')['stateMachineArn']
    output = json.loads(finished(api, start(api, cleanup))['output'])
    assert not output['received'].get('Messages')
    assert not output['listed'].get('QueueUrls')
    assert not sqs.list_queues(QueueNamePrefix='workflow-').get('QueueUrls')


def test_sqs_sdk_batches_preserve_partial_results(emulator):
    _, endpoint, _ = emulator()
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, _ = queue(sqs, 'batch')
    sqs.set_queue_attributes(QueueUrl=url, Attributes={'MaximumMessageSize': '1024'})
    attributes = {'kind': {'DataType': 'String', 'StringValue': 'workflow'}}
    arn = machine(api, {
        'Send': task('sendMessageBatch', {'QueueUrl': url, 'Entries': [
            {'Id': 'good', 'MessageBody': 'hello λ', 'MessageAttributes': attributes},
            {'Id': 'large', 'MessageBody': 'x' * 1025}]}, ResultPath='$.sent', Next='Receive'),
        'Receive': task('receiveMessage', {'QueueUrl': url, 'MaxNumberOfMessages': 10,
            'WaitTimeSeconds': 0, 'MessageAttributeNames': ['All']},
            ResultPath='$.received', Next='Visibility'),
        'Visibility': task('changeMessageVisibilityBatch', {'QueueUrl': url, 'Entries': [
            {'Id': 'good', 'ReceiptHandle.$': '$.received.Messages[0].ReceiptHandle', 'VisibilityTimeout': 0},
            {'Id': 'bad', 'ReceiptHandle': 'invalid', 'VisibilityTimeout': 0}]},
            ResultPath='$.visibility', Next='Redeliver'),
        'Redeliver': task('receiveMessage', {'QueueUrl': url, 'WaitTimeSeconds': 0,
            'MessageSystemAttributeNames': ['ApproximateReceiveCount']},
            ResultPath='$.redelivered', Next='Delete'),
        'Delete': task('deleteMessageBatch', {'QueueUrl': url, 'Entries': [
            {'Id': 'good', 'ReceiptHandle.$': '$.redelivered.Messages[0].ReceiptHandle'},
            {'Id': 'bad', 'ReceiptHandle': 'invalid'}]}, ResultPath='$.deleted', End=True),
    })['stateMachineArn']
    output = json.loads(finished(api, start(api, arn))['output'])
    sent = output['sent']
    assert [entry['Id'] for entry in sent['Successful']] == ['good']
    assert len(sent['Failed']) == 1
    assert sent['Failed'][0]['Id'] == 'large'
    assert sent['Failed'][0]['Code'] == 'InvalidParameterValue'
    assert sent['Failed'][0]['SenderFault'] is True
    received = output['received']['Messages']
    assert len(received) == 1
    assert received[0]['Body'] == 'hello λ'
    assert received[0]['MessageAttributes'] == attributes
    assert received[0]['MessageId'] == sent['Successful'][0]['MessageId']
    assert received[0]['MD5OfBody'] == hashlib.md5('hello λ'.encode()).hexdigest()
    assert received[0]['MD5OfMessageAttributes'] == sent['Successful'][0]['MD5OfMessageAttributes']
    redelivered = output['redelivered']['Messages']
    assert len(redelivered) == 1
    assert redelivered[0]['MessageId'] == received[0]['MessageId']
    assert redelivered[0]['Attributes']['ApproximateReceiveCount'] == '2'
    for key in ['visibility', 'deleted']:
        assert output[key]['Successful'] == [{'Id': 'good'}]
        assert len(output[key]['Failed']) == 1
        assert output[key]['Failed'][0]['Id'] == 'bad'
        assert output[key]['Failed'][0]['Code'] == 'ReceiptHandleIsInvalid'
        assert output[key]['Failed'][0]['SenderFault'] is True
    assert not sqs.receive_message(QueueUrl=url, WaitTimeSeconds=0).get('Messages')


def test_sqs_sdk_fifo_order_and_deduplication(emulator):
    _, endpoint, _ = emulator()
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, _ = queue(sqs, 'workflow.fifo')
    entries = [{'Id': str(index), 'MessageBody': body, 'MessageGroupId': 'orders',
        'MessageDeduplicationId': str(index)} for index, body in enumerate(['first', 'second'])]
    arn = machine(api, {
        'Send': task('sendMessageBatch', {'QueueUrl': url, 'Entries': entries},
            ResultPath='$.sent', Next='Duplicate'),
        'Duplicate': task('sendMessageBatch', {'QueueUrl': url, 'Entries': entries},
            ResultPath='$.duplicate', Next='Receive'),
        'Receive': task('receiveMessage', {'QueueUrl': url, 'MaxNumberOfMessages': 10,
            'WaitTimeSeconds': 0, 'MessageSystemAttributeNames': ['All']}, End=True,
            ResultPath='$.received'),
    })['stateMachineArn']
    output = json.loads(finished(api, start(api, arn))['output'])
    assert output['sent']['Failed'] == output['duplicate']['Failed'] == []
    sent = output['sent']['Successful']
    assert len(sent) == 2
    assert int(sent[0]['SequenceNumber']) < int(sent[1]['SequenceNumber'])
    assert [entry['MessageId'] for entry in output['duplicate']['Successful']] == [entry['MessageId'] for entry in sent]
    received = output['received']['Messages']
    assert [entry['Body'] for entry in received] == ['first', 'second']
    assert [entry['MessageId'] for entry in received] == [entry['MessageId'] for entry in sent]
    assert [entry['Attributes']['MessageDeduplicationId'] for entry in received] == ['0', '1']
    assert all(entry['Attributes']['MessageGroupId'] == 'orders' for entry in received)
    for entry in received:
        sqs.delete_message(QueueUrl=url, ReceiptHandle=entry['ReceiptHandle'])
    assert not sqs.receive_message(QueueUrl=url, WaitTimeSeconds=0).get('Messages')


def test_receive_waits_across_restart_and_acknowledges_once(emulator):
    from test_stepfunctions import history, wait_for_history

    process, endpoint, _ = emulator()
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    url = sqs.create_queue(QueueName='work', Attributes={'ReceiveMessageWaitTimeSeconds': '15'})['QueueUrl']
    arn = machine(api, {
        'Poll': task('receiveMessage', {'QueueUrl': url}, Next='Ack'),
        'Ack': task('deleteMessage', {'QueueUrl': url, 'ReceiptHandle.$': '$.Messages[0].ReceiptHandle'},
                    ResultPath=None, End=True),
    })['stateMachineArn']
    execution = start(api, arn)
    wait_for_history(api, execution, 'TaskStarted')
    assert api.describe_execution(executionArn=execution)['status'] == 'RUNNING'
    process.kill()
    process.wait(timeout=10)
    emulator()
    sender = machine(api, {'Send': task('sendMessage', {'QueueUrl': url, 'MessageBody': 'cleanup'},
                                       End=True)}, name='sender')['stateMachineArn']
    sent = json.loads(finished(api, start(api, sender))['output'])
    message, = json.loads(finished(api, execution)['output'])['Messages']
    assert message['MessageId'] == sent['MessageId'] and message['Body'] == 'cleanup'
    for kind in ['TaskScheduled', 'TaskStarted', 'TaskSucceeded']:
        assert sum(e['type'] == kind for e in history(api, execution)) == 2
    counts = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=['All'])['Attributes']
    assert counts['ApproximateNumberOfMessagesNotVisible'] == counts['ApproximateNumberOfMessages'] == '0'


def test_receive_expiration_timeout_and_cancellation(emulator):
    import time
    from test_stepfunctions import wait_for_history

    _, endpoint, _ = emulator()
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, _ = queue(sqs, 'work')
    arn = machine(api, {'Poll': task('receiveMessage', {'QueueUrl': url, 'WaitTimeSeconds': 1},
                                     End=True)}, type='EXPRESS')['stateMachineArn']
    before = time.monotonic()
    result = api.start_sync_execution(stateMachineArn=arn)
    assert time.monotonic() - before >= 0.95
    assert json.loads(result['output']) == {}
    arn = machine(api, {'Poll': task('receiveMessage', {'QueueUrl': url, 'WaitTimeSeconds': 20},
                                     TimeoutSeconds=1, End=True)}, name='timeout')['stateMachineArn']
    assert finished(api, start(api, arn), 'FAILED')['error'] == 'States.Timeout'
    execution = start(api, arn)
    wait_for_history(api, execution, 'TaskStarted')
    api.stop_execution(executionArn=execution)
    sqs.send_message(QueueUrl=url, MessageBody='still visible')
    time.sleep(.3)
    assert sqs.receive_message(QueueUrl=url)['Messages'][0]['Body'] == 'still visible'


def test_receipt_and_workflow_checkpoint_roll_back_together(emulator):
    import sqlite3
    from test_scheduler import wait

    _, endpoint, database = emulator()
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, _ = queue(sqs, 'work')
    sqs.send_message(QueueUrl=url, MessageBody='recover')
    arn = machine(api, {'Read': task('receiveMessage', {
        'QueueUrl': url, 'MessageSystemAttributeNames': ['ApproximateReceiveCount']}, End=True)
    })['stateMachineArn']
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TRIGGER reject_read BEFORE INSERT ON stepfunctions_history
            WHEN json_extract(NEW.document,'$.type')='TaskSucceeded'
            BEGIN SELECT RAISE(ABORT,'reject read checkpoint'); END""")
    execution = start(api, arn)
    wait(lambda: 'reject read checkpoint' in (database.parent / 'server.log').read_text())
    counts = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=['All'])['Attributes']
    assert counts['ApproximateNumberOfMessages'] == '1'
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_read')
    message, = json.loads(finished(api, execution)['output'])['Messages']
    assert message['Attributes']['ApproximateReceiveCount'] == '1'


def test_sdk_model_and_missing_queue_error(emulator):
    _, endpoint, _ = emulator()
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    states = {}
    for name in sqs.meta.service_model.operation_names:
        if states:
            states[next(reversed(states))]['Next'] = name
        states[name] = task(name[0].lower() + name[1:], {})
    states[next(reversed(states))]['End'] = True
    definition = json.dumps({'StartAt': next(iter(states)), 'States': states})
    assert api.validate_state_machine_definition(definition=definition)['result'] == 'OK'
    arn = machine(api, {
        'Lookup': task('getQueueUrl', {'QueueName': 'missing'}, Next='Unexpected',
                       Catch=[{'ErrorEquals': ['Sqs.QueueDoesNotExistException'], 'Next': 'Missing'}]),
        'Unexpected': {'Type': 'Fail'},
        'Missing': {'Type': 'Pass', 'End': True},
    })['stateMachineArn']
    assert json.loads(finished(api, start(api, arn))['output'])['Error'] == 'Sqs.QueueDoesNotExistException'


def test_parallel_sender_unblocks_poll_without_history_growth(emulator):
    from test_stepfunctions import history

    _, endpoint, _ = emulator()
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, _ = queue(sqs, 'parallel')
    arn = machine(api, {'Work': {'Type': 'Parallel', 'End': True, 'Branches': [
        {'StartAt': 'Read', 'States': {'Read': task('receiveMessage',
            {'QueueUrl': url, 'WaitTimeSeconds': 15}, End=True)}},
        {'StartAt': 'Delay', 'States': {
            'Delay': {'Type': 'Wait', 'Seconds': 1, 'Next': 'Write'},
            'Write': task('sendMessage', {'QueueUrl': url, 'MessageBody': 'ready'}, End=True)}},
    ]}})['stateMachineArn']
    execution = start(api, arn)
    read, sent = json.loads(finished(api, execution)['output'])
    assert read['Messages'][0]['MessageId'] == sent['MessageId']
    assert sum(e['type'] == 'TaskScheduled' for e in history(api, execution)) == 2
