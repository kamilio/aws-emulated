import base64
import json
import sqlite3

import pytest
from botocore.exceptions import ClientError

from test_kinesis import iterator
from test_scheduler import wait
from test_sns import client as service
from test_stepfunctions import client, finished, history, machine, start


def task(operation, parameters, **options):
    return dict(Type='Task', Resource='arn:aws:states:::aws-sdk:kinesis:' + operation,
                Parameters=parameters, **options)


def test_sdk_kinesis_binary_records_and_restart(emulator):
    process, endpoint, _ = emulator()
    api, kinesis = client(endpoint), service(endpoint, 'kinesis')
    payloads = [b'\x00\xff\x80binary', b'second\x00record']
    encoded = [base64.b64encode(value).decode() for value in payloads]
    arn = machine(api, {
        'Create': task('createStream', {'StreamName': 'events', 'ShardCount': 1},
                       ResultPath=None, Next='Put'),
        'Put': task('putRecords', {'StreamName': 'events', 'Records.$': '$.records'},
                    ResultPath='$.written', Next='Iterator'),
        'Iterator': task('getShardIterator', {'StreamName': 'events',
            'ShardId.$': '$.written.Records[0].ShardId', 'ShardIteratorType': 'TRIM_HORIZON'},
            ResultPath='$.iterator', Next='Read'),
        'Read': task('getRecords', {'ShardIterator.$': '$.iterator.ShardIterator'},
                     ResultPath='$.page', End=True),
    })['stateMachineArn']
    execution = start(api, arn, {'records': [
        {'PartitionKey': 'key', 'Data': value} for value in encoded]})
    output = json.loads(finished(api, execution)['output'])
    assert output['written']['FailedRecordCount'] == 0
    records = output['page']['Records']
    assert [record['Data'] for record in records] == encoded
    assert [record['PartitionKey'] for record in records] == ['key', 'key']
    assert [record['SequenceNumber'] for record in records] == [
        record['SequenceNumber'] for record in output['written']['Records']]
    assert sum(event['type'] == 'TaskSucceeded' for event in history(api, execution)) == 4
    shard = output['written']['Records'][0]['ShardId']
    assert [record['Data'] for record in kinesis.get_records(
        ShardIterator=iterator(kinesis, shard))['Records']] == payloads
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert json.loads(api.describe_execution(executionArn=execution)['output']) == output
    assert [record['Data'] for record in kinesis.get_records(
        ShardIterator=iterator(kinesis, shard))['Records']] == payloads
    reader = machine(api, {
        'Read': task('getRecords', {'ShardIterator.$': '$.iterator'}, End=True),
    }, name='reader')['stateMachineArn']
    result = json.loads(finished(api, start(api, reader, {
        'iterator': iterator(kinesis, shard)}))['output'])
    assert [record['Data'] for record in result['Records']] == encoded


def test_sdk_kinesis_missing_stream_is_catchable(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    arn = machine(api, {
        'Read': task('getShardIterator', {'StreamName': 'missing',
            'ShardId': 'shardId-000000000000', 'ShardIteratorType': 'TRIM_HORIZON'},
            Next='Unexpected', Catch=[{'ErrorEquals': ['Kinesis.ResourceNotFoundException'],
                                       'Next': 'Caught'}]),
        'Unexpected': {'Type': 'Fail'},
        'Caught': {'Type': 'Pass', 'End': True},
    })['stateMachineArn']
    execution = start(api, arn)
    output = json.loads(finished(api, execution)['output'])
    assert output['Error'] == 'Kinesis.ResourceNotFoundException'
    failed = [event['taskFailedEventDetails'] for event in history(api, execution)
              if event['type'] == 'TaskFailed']
    assert len(failed) == 1
    assert failed[0]['error'] == 'Kinesis.ResourceNotFoundException'


def test_sdk_kinesis_subscribe_to_shard_is_unsupported(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    with pytest.raises(ClientError, match='NotImplemented'):
        machine(api, {'Subscribe': task('subscribeToShard', {}, End=True)})
    assert api.list_state_machines()['stateMachines'] == []


def test_sdk_kinesis_write_rolls_back_with_failed_workflow_checkpoint(emulator):
    process, endpoint, database = emulator()
    api, kinesis = client(endpoint), service(endpoint, 'kinesis')
    kinesis.create_stream(StreamName='events', ShardCount=1)
    shard = kinesis.list_shards(StreamName='events')['Shards'][0]['ShardId']
    payload = b'\x00\xffcheckpoint'
    arn = machine(api, {'Put': task('putRecords', {'StreamName': 'events',
        'Records': [{'PartitionKey': 'key', 'Data': base64.b64encode(payload).decode()}]},
        End=True)})['stateMachineArn']
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TRIGGER reject_history BEFORE INSERT ON stepfunctions_history
            WHEN json_extract(NEW.document,'$.type')='TaskSucceeded'
            BEGIN SELECT RAISE(ABORT,'reject workflow write checkpoint'); END""")
    execution = start(api, arn)
    wait(lambda: 'reject workflow write checkpoint' in (database.parent / 'server.log').read_text())
    assert kinesis.get_records(ShardIterator=iterator(kinesis, shard))['Records'] == []
    process.kill()
    process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_history')
    emulator()
    output = json.loads(finished(api, execution)['output'])
    assert output['FailedRecordCount'] == 0
    records = kinesis.get_records(ShardIterator=iterator(kinesis, shard))['Records']
    assert [record['Data'] for record in records] == [payload]
    assert records[0]['SequenceNumber'] == output['Records'][0]['SequenceNumber']
    assert sum(event['type'] == 'TaskSucceeded' for event in history(api, execution)) == 1


def test_callback_record_survives_restart_without_republishing(emulator):
    from test_stepfunctions import wait_for_history

    process, endpoint, _ = emulator()
    api, kinesis = client(endpoint), service(endpoint, 'kinesis')
    kinesis.create_stream(StreamName='events', ShardCount=1)
    shard = kinesis.list_shards(StreamName='events')['Shards'][0]['ShardId']
    arn = machine(api, {'Submit': task('putRecord.waitForTaskToken', {
        'StreamName': 'events', 'PartitionKey': 'cleanup',
        'Data.$': 'States.Base64Encode($$.Task.Token)'}, TimeoutSeconds=60, End=True)})['stateMachineArn']
    execution = start(api, arn)
    wait_for_history(api, execution, 'TaskSubmitted')
    process.kill()
    process.wait(timeout=10)
    emulator()
    records = kinesis.get_records(ShardIterator=iterator(kinesis, shard))['Records']
    assert len(records) == 1
    token = records[0]['Data'].decode()
    api.send_task_heartbeat(taskToken=token)
    api.send_task_success(taskToken=token, output='{"deleted":3}')
    assert json.loads(finished(api, execution)['output']) == {'deleted': 3}
    events = history(api, execution)
    assert [event['type'] for event in events if event['type'].startswith('Task')
            and 'State' not in event['type']] == ['TaskScheduled', 'TaskStarted', 'TaskSubmitted', 'TaskSucceeded']
    assert len(kinesis.get_records(ShardIterator=iterator(kinesis, shard))['Records']) == 1


def test_shard_pages_and_timestamp_inputs(emulator):
    _, endpoint, _ = emulator()
    api, kinesis = client(endpoint), service(endpoint, 'kinesis')
    kinesis.create_stream(StreamName='events', ShardCount=2)
    stream = kinesis.describe_stream_summary(StreamName='events')['StreamDescriptionSummary']
    stamp = stream['StreamCreationTimestamp'].isoformat()
    kinesis.put_record(StreamName='events', Data=b'receipt', PartitionKey='cleanup', ExplicitHashKey='0')
    arn = machine(api, {
        'First': task('listShards', {'StreamName': 'events', 'MaxResults': 1,
            'StreamCreationTimestamp': stamp, 'ShardFilter': {'Type': 'AT_TIMESTAMP', 'Timestamp': stamp}},
            ResultPath='$.first', Next='Second'),
        'Second': task('listShards', {'NextToken.$': '$.first.NextToken'},
                       ResultPath='$.second', Next='Iterator'),
        'Iterator': task('getShardIterator', {'StreamName': 'events',
            'ShardId.$': '$.first.Shards[0].ShardId', 'ShardIteratorType': 'AT_TIMESTAMP', 'Timestamp': stamp},
            ResultPath='$.iterator', Next='Read'),
        'Read': task('getRecords', {'ShardIterator.$': '$.iterator.ShardIterator'},
                     ResultPath='$.page', End=True),
    })['stateMachineArn']
    result = json.loads(finished(api, start(api, arn))['output'])
    assert result['first']['Shards'] + result['second']['Shards'] == kinesis.list_shards(StreamName='events')['Shards']
    assert [base64.b64decode(item['Data']) for item in result['page']['Records']] == [b'receipt']


def test_kinesis_sdk_resource_support_matches_service_model(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    model = service(endpoint, 'kinesis').meta.service_model
    # AWS excludes streaming SubscribeToShard. The local Kinesis service also
    # lacks resource-policy operations, so reject these at definition time.
    unsupported = {'SubscribeToShard', 'GetResourcePolicy', 'PutResourcePolicy', 'DeleteResourcePolicy'}
    for name in model.operation_names:
        action = name[0].lower() + name[1:]
        definition = {'StartAt': 'Call', 'States': {'Call': task(action, {}, End=True)}}
        if name in unsupported:
            with pytest.raises(ClientError, match='NotImplemented'):
                api.validate_state_machine_definition(definition=json.dumps(definition))
        else:
            validation = api.validate_state_machine_definition(definition=json.dumps(definition))
            assert validation['result'] == 'OK', (name, validation)


def test_queue_long_poll_restart_and_acknowledgment(emulator):
    from test_kinesis_queues_channels import stream, queue, receive
    from test_stepfunctions import wait_for_history

    process, endpoint, _ = emulator()
    api, kinesis = client(endpoint), service(endpoint, 'kinesis')
    source = stream(kinesis)
    work = queue(kinesis, source)
    arn = machine(api, {
        'Receive': task('receiveQueueRecords', {'QueueARN': work, 'WaitTimeSeconds': 15},
                        ResultPath='$.page', Next='Ack'),
        'Ack': task('acknowledgeQueueRecords', {'QueueARN': work, 'Entries': [
            {'ReceiptHandle.$': '$.page.QueueRecords[0].ReceiptHandle'}]}, ResultPath='$.ack', End=True),
    })['stateMachineArn']
    execution = start(api, arn)
    wait_for_history(api, execution, 'TaskStarted')
    assert api.describe_execution(executionArn=execution)['status'] == 'RUNNING'
    process.kill()
    process.wait(timeout=10)
    emulator()
    kinesis.put_record(StreamARN=source, PartitionKey='cleanup', Data=b'pending\x00\xff')
    result = json.loads(finished(api, execution)['output'])
    assert [base64.b64decode(row['Data']) for row in result['page']['QueueRecords']] == [b'pending\x00\xff']
    assert len(result['ack']['Successful']) == 1 and not result['ack']['Failed']
    assert receive(kinesis, work) == []
    assert [e['taskStartedEventDetails']['resource'] for e in history(api, execution)
            if e['type'] == 'TaskStarted'] == ['receiveQueueRecords', 'acknowledgeQueueRecords']


def test_empty_queue_poll_and_task_timeout(emulator):
    import time
    from test_kinesis_queues_channels import stream, queue

    _, endpoint, _ = emulator()
    api, kinesis = client(endpoint), service(endpoint, 'kinesis')
    work = queue(kinesis, stream(kinesis))
    arn = machine(api, {'Poll': task('receiveQueueRecords', {'QueueARN': work, 'WaitTimeSeconds': 1},
                                    End=True)})['stateMachineArn']
    before = time.monotonic()
    assert json.loads(finished(api, start(api, arn))['output']) == {'QueueRecords': []}
    assert time.monotonic() - before >= .9
    arn = machine(api, {'Poll': task('receiveQueueRecords', {'QueueARN': work, 'WaitTimeSeconds': 20},
                                    TimeoutSeconds=1, End=True)}, name='timeout')['stateMachineArn']
    assert finished(api, start(api, arn), 'FAILED')['error'] == 'States.Timeout'


def test_queue_timestamp_filters_and_dead_letter_recovery(emulator):
    from test_kinesis_queues_channels import stream

    _, endpoint, _ = emulator()
    api, kinesis = client(endpoint), service(endpoint, 'kinesis')
    source = stream(kinesis)
    stamp = kinesis.describe_stream_summary(StreamARN=source)['StreamDescriptionSummary']['StreamCreationTimestamp'].isoformat()
    kinesis.put_record(StreamARN=source, PartitionKey='batch', Data=b'expired')
    queue = {'QueueARN.$': '$.created.QueueDescription.QueueARN'}
    receive = {**queue, 'WaitTimeSeconds': 1}
    arn = machine(api, {
        'Create': task('createQueue', {'QueueName': 'cleanup',
            'StreamConfigurationList': [{'StreamARN': source, 'StartingPosition': {
                'Type': 'AT_TIMESTAMP', 'Timestamp': stamp}}],
            'QueueAttributes': {'DeadLetterConfiguration': {'TargetType': 'BUILT_IN', 'MaxReceiveCount': 1}}},
            ResultPath='$.created', Next='Wait'),
        'Wait': {'Type': 'Wait', 'Seconds': 1, 'Next': 'List'},
        'List': task('listQueues', {'StreamFilter': [{'StreamARN': source, 'StreamCreationTimestamp': stamp}]},
                     ResultPath='$.listed', Next='Receive'),
        'Receive': task('receiveQueueRecords', receive, ResultPath='$.normal', Next='Expire'),
        'Expire': task('updateQueueRecordsVisibility', {**queue, 'Entries': [{
            'ReceiptHandle.$': '$.normal.QueueRecords[0].ReceiptHandle', 'VisibilityTimeoutSeconds': 0}]},
            ResultPath='$.expired', Next='Dead'),
        'Dead': task('receiveDeadLetterQueueRecords', receive, ResultPath='$.dead', Next='Restore'),
        'Restore': task('restoreDeadLetterQueueRecords', {**queue, 'Entries': [
            {'ReceiptHandle.$': '$.dead.QueueRecords[0].ReceiptHandle'}]},
            ResultPath='$.restored', Next='Redeliver'),
        'Redeliver': task('receiveQueueRecords', receive, ResultPath='$.retry', End=True),
    })['stateMachineArn']
    output = json.loads(finished(api, start(api, arn))['output'])
    assert output['listed']['QueueSummaries'][0]['QueueARN'] == output['created']['QueueDescription']['QueueARN']
    assert output['expired']['Successful'] and output['restored']['Successful']
    deliveries = [output[key]['QueueRecords'][0] for key in ('normal', 'dead', 'retry')]
    assert len({row['RecordId'] for row in deliveries}) == 1
    assert len({row['ReceiptHandle'] for row in deliveries}) == 3
    assert all(base64.b64decode(row['Data']) == b'expired' for row in deliveries)
