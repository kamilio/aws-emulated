"""A cleanup receipt retries independently of a completed DynamoDB transaction."""
import json

from test_kinesis import iterator
from test_scheduler import boot, wait
from test_scheduler_universal_states import universal
from test_sns import client
from test_stepfunctions import machine, finished, history, wait_for_history
from test_stepfunctions_dynamodb_cleanup import setup, task as dynamodb
from test_stepfunctions_kinesis import task as kinesis


def test_scheduled_cleanup_retries_only_receipt_after_restart(emulator):
    process, endpoint, _ = boot(emulator)
    db, items = setup(endpoint)
    scheduler = client(endpoint, 'scheduler')
    states = client(endpoint, 'stepfunctions')
    stream = client(endpoint, 'kinesis')
    deletes = [{'Delete': {'TableName': 'records', 'Key': {k: item[k] for k in ('pk', 'sk')},
                           'ConditionExpression': 'attribute_exists(pk)'}} for item in items[:2]]
    arn = machine(states, {
        'Cleanup': dynamodb('transactWriteItems', {'TransactItems': deletes}, ResultPath=None, Next='Receipt'),
        'Receipt': kinesis('putRecord', {'StreamName': 'events', 'PartitionKey': 'cleanup',
            'Data.$': 'States.Base64Encode($.receipt)'}, End=True,
            Retry=[{'ErrorEquals': ['Kinesis.ResourceNotFoundException'], 'IntervalSeconds': 3,
                    'BackoffRate': 1, 'MaxAttempts': 3}]),
    })['stateMachineArn']
    request = universal('cleanup', arn, Input=json.dumps({'receipt': 'deleted:2:<aws.scheduler.execution-id>'}))
    scheduler.create_schedule(**request)
    execution = wait(lambda: states.list_executions(stateMachineArn=arn)['executions'])[0]['executionArn']
    wait_for_history(states, execution, 'TaskFailed')
    assert db.scan(TableName='records', ConsistentRead=True)['Count'] == 3
    process.kill()
    process.wait(timeout=10)
    emulator()
    stream.create_stream(StreamName='events', ShardCount=1)
    result = finished(states, execution, timeout=15)
    output = json.loads(result['output'])
    shard = output['ShardId']
    rows = stream.get_records(ShardIterator=iterator(stream, shard))['Records']
    assert len(rows) == 1
    assert rows[0]['SequenceNumber'] == output['SequenceNumber']
    assert rows[0]['Data'].decode() == json.loads(result['input'])['receipt']
    assert rows[0]['Data'].startswith(b'deleted:2:') and b'<' not in rows[0]['Data']
    succeeded = [e['taskSucceededEventDetails']['resource'] for e in history(states, execution)
                 if e['type'] == 'TaskSucceeded']
    assert succeeded == ['transactWriteItems', 'putRecord']
    assert len(states.list_executions(stateMachineArn=arn)['executions']) == 1
    assert sorted(db.scan(TableName='records', ConsistentRead=True)['Items'],
                  key=lambda item: item['sk']['S']) == items[2:]
