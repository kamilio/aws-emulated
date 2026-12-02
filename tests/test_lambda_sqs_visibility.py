"""Handler visibility decisions survive local and independent Lambda pollers."""
import json
import os
import sqlite3
import time
from types import SimpleNamespace

import pytest

from test_discovered_logs import services, until
from test_iam_service_linked import client
from test_lambda_native import native_create
from test_lambda_sqs import arn, receive
from test_service_discovery import publish


HANDLER = '''import boto3, json, os
sqs = boto3.client('sqs')
def handler(event, context):
 records = event['Records']
 change = {'ReceiptHandle':records[0]['receiptHandle'], 'VisibilityTimeout':int(os.environ['VISIBILITY'])}
 if os.environ['MODE'] == 'partial':
  result = sqs.change_message_visibility_batch(QueueUrl=os.environ['SOURCE'], Entries=[dict(change, Id='changed')])
  assert len(result['Successful']) == 1
 else:
  sqs.change_message_visibility(QueueUrl=os.environ['SOURCE'], **change)
 sqs.send_message(QueueUrl=os.environ['AUDIT'], MessageBody=json.dumps(records))
 while not sqs.receive_message(QueueUrl=os.environ['CONTROL'], WaitTimeSeconds=1).get('Messages'):
  pass
 if os.environ['MODE'] == 'failure':
  raise ValueError('failed after changing visibility')
 return {'batchItemFailures':[{'itemIdentifier':records[0]['messageId']}] if os.environ['MODE'] == 'partial' else []}
'''


@pytest.fixture(params=['combined', 'independent'])
def visibility_source(request, emulator, services, tmp_path):
    independent = request.param == 'independent'
    variable = 'AWS_MOCK_LAMBDA_BINARY' if independent else 'AWS_MOCK_LAMBDA_SQS_BINARY'
    binary = os.environ.get(variable)
    if not binary:
        pytest.skip('Set '+variable)
    if independent:
        _, queue_endpoint, queue_database = services('sqs')
    _, endpoint, database = emulator('--docker', '/usr/bin/false', '--service-endpoints', str(tmp_path/'endpoints.json'), executable=binary)
    if not independent:
        queue_endpoint, queue_database = endpoint, database
    services.endpoints['lambda'] = endpoint
    publish(tmp_path, services.endpoints)
    api, sqs = client(endpoint, 'lambda'), client(queue_endpoint, 'sqs')
    queue = sqs.create_queue(QueueName='source', Attributes={'VisibilityTimeout':'30'})['QueueUrl']
    audit = sqs.create_queue(QueueName='audit')['QueueUrl']
    control = sqs.create_queue(QueueName='control')['QueueUrl']
    return SimpleNamespace(api=api, sqs=sqs, queue=queue, audit=audit, control=control,
                           queue_endpoint=queue_endpoint, qd=queue_database, database=database)


@pytest.mark.parametrize('mode', ['failure', 'partial', 'success'])
@pytest.mark.parametrize('visibility', [120, 1], ids=['extend', 'shorten'])
def test_handler_deadline_survives_heartbeat_and_completion(visibility_source, mode, visibility):
    s = visibility_source
    env = {'AWS_ENDPOINT_URL_SQS':s.queue_endpoint, 'SOURCE':s.queue, 'AUDIT':s.audit,
           'CONTROL':s.control, 'MODE':mode, 'VISIBILITY':str(visibility)}
    native_create(s.api, 'worker', HANDLER, Environment={'Variables':env})
    s.api.update_function_configuration(FunctionName='worker', Timeout=30)
    changed, untouched = [s.sqs.send_message(QueueUrl=s.queue, MessageBody=body)['MessageId'] for body in ['changed', 'ordinary']]
    mapping = s.api.create_event_source_mapping(FunctionName='worker', EventSourceArn=arn(s.sqs,s.queue),
        BatchSize=2, FunctionResponseTypes=['ReportBatchItemFailures'])
    records = receive(s.sqs, s.audit)
    assert [r['messageId'] for r in records] == [changed, untouched]
    def deadlines():
        with sqlite3.connect(s.qd) as db:
            return dict(db.execute('SELECT id,available FROM messages WHERE id IN (?,?)', [changed, untouched]))
    before = deadlines()
    # The ordinary message proves that a heartbeat actually ran during invocation.
    until(lambda:deadlines()[untouched] > before[untouched]+100, timeout=12)
    assert deadlines()[changed] == before[changed]
    replacement = None
    if visibility == 1:
        replacement = s.sqs.receive_message(QueueUrl=s.queue, VisibilityTimeout=120)['Messages'][0]
        assert replacement['MessageId'] == changed
        assert replacement['ReceiptHandle'] != records[0]['receiptHandle']
        before[changed] = deadlines()[changed]
    s.sqs.send_message(QueueUrl=s.control, MessageBody='finish')
    def completed():
        with sqlite3.connect(s.database) as db:
            row = db.execute('SELECT claimed,pending,document FROM lambda_mappings WHERE id=?',[mapping['UUID']]).fetchone()
            return row[0] == 0 and row[1] == '[]' and json.loads(row[2]).get('LastProcessingResult') in ['OK','PROBLEM: Function call failed'] and db.execute('SELECT count(*) FROM lambda_sqs_settlements').fetchone()[0] == 0
    until(completed)
    s.api.update_event_source_mapping(UUID=mapping['UUID'], Enabled=False)
    after = deadlines()
    if mode == 'success' and replacement is None:
        assert changed not in after
    else:
        assert after[changed] == before[changed]
    if mode == 'failure':
        assert abs(after[untouched] - time.time()*1000 - 30000) < 3000
    else:
        assert untouched not in after
    assert not s.sqs.receive_message(QueueUrl=s.audit).get('Messages')
