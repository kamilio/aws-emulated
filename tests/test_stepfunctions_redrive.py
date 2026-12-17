"""Standard execution redrive resumes the saved unsuccessful task over AWS JSON."""
import json
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import socket
import threading
from urllib.parse import urlsplit
import time

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError


def test_redrive_http_sdk_idempotency_saved_input_and_no_duplicate_completed_task(emulator):
    process, endpoint, _ = emulator()
    options = dict(endpoint_url=endpoint, region_name='us-east-1', aws_access_key_id='test', aws_secret_access_key='test',
                   config=Config(retries={'max_attempts': 2, 'mode': 'standard'}, read_timeout=10))
    states = boto3.client('stepfunctions', **options)
    sqs = boto3.client('sqs', **options)
    queue = sqs.create_queue(QueueName='completed')['QueueUrl']
    missing = queue.replace('/completed', '/recoverable')
    definition = {'StartAt': 'Completed', 'States': {
        'Completed': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage',
                      'Parameters': {'QueueUrl': queue, 'MessageBody': 'once'}, 'ResultPath': None, 'Next': 'Recover'},
        'Recover': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage',
                    'Parameters': {'QueueUrl': missing, 'MessageBody.$': 'States.JsonToString($)'},
                    'ResultPath': None, 'Next': 'Done'},
        'Done': {'Type': 'Pass', 'Parameters': {'input.$': '$', 'count.$': '$$.Execution.RedriveCount',
                                              'time.$': '$$.Execution.RedriveTime'}, 'End': True}}}
    machine = states.create_state_machine(name='redrive', roleArn='arn:aws:iam::000000000000:role/workflow',
                                          definition=json.dumps(definition))['stateMachineArn']
    execution = states.start_execution(stateMachineArn=machine, input='{"value":42}')['executionArn']

    def finished():
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            result = states.describe_execution(executionArn=execution)
            if result['status'] != 'RUNNING':
                return result
            time.sleep(.05)
        raise AssertionError('execution did not finish')

    failed = finished()
    assert failed['status'] == 'FAILED' and failed['redriveStatus'] == 'REDRIVABLE'
    before = states.get_execution_history(executionArn=execution)['events']
    sqs.create_queue(QueueName='recoverable')
    tokens = []
    origin = urlsplit(endpoint)

    class LostResponse(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            body = self.rfile.read(int(self.headers['Content-Length']))
            tokens.append(json.loads(body)['clientToken'])
            connection = http.client.HTTPConnection(origin.hostname, origin.port, timeout=10)
            connection.request('POST', self.path, body, dict(self.headers))
            response = connection.getresponse()
            data = response.read()
            connection.close()
            if len(tokens) == 1:
                # The request committed, but its response never reaches the SDK.
                self.connection.shutdown(socket.SHUT_RDWR)
                self.connection.close()
                return
            self.send_response(response.status)
            self.send_header('Content-Type', 'application/x-amz-json-1.0')
            self.end_headers()
            self.wfile.write(data)

    proxy = ThreadingHTTPServer(('127.0.0.1', 0), LostResponse)
    thread = threading.Thread(target=proxy.serve_forever, daemon=True)
    thread.start()
    try:
        retrying = boto3.client('stepfunctions', **dict(options, endpoint_url=f'http://127.0.0.1:{proxy.server_port}'))
        first = retrying.redrive_execution(executionArn=execution)
    finally:
        proxy.shutdown()
        proxy.server_close()
        thread.join(timeout=5)
    assert len(tokens) == 2 and tokens[0] == tokens[1]
    assert first['ResponseMetadata']['RetryAttempts'] == 1
    duplicate = states.redrive_execution(executionArn=execution, clientToken=tokens[0])
    assert first['redriveDate'] == duplicate['redriveDate']
    result = finished()
    assert result['status'] == 'SUCCEEDED' and result['redriveCount'] == 1
    assert result['startDate'] == failed['startDate'] and result['redriveDate'] == first['redriveDate']
    assert json.loads(result['output']) == {'input': {'value': 42}, 'count': 1, 'time': first['redriveDate'].isoformat(timespec='milliseconds').replace('+00:00', 'Z')}
    after = states.get_execution_history(executionArn=execution)['events']
    assert after[:len(before)] == before
    assert [e['executionRedrivenEventDetails'] for e in after if e['type'] == 'ExecutionRedriven'] == [{'redriveCount': 1}]
    assert sum(e['type'] == 'TaskStateEntered' and e['stateEnteredEventDetails']['name'] == 'Completed' for e in after) == 1
    assert sqs.get_queue_attributes(QueueUrl=queue, AttributeNames=['ApproximateNumberOfMessages'])['Attributes']['ApproximateNumberOfMessages'] == '1'
    assert states.list_executions(stateMachineArn=machine, redriveFilter='REDRIVEN')['executions'][0]['redriveCount'] == 1
    assert states.list_executions(stateMachineArn=machine, redriveFilter='NOT_REDRIVEN')['executions'] == []
    process.terminate()
    process.wait(timeout=30)
    emulator()
    assert states.redrive_execution(executionArn=execution, clientToken=tokens[0])['redriveDate'] == first['redriveDate']
    try:
        # Let the SDK generate its idempotency token for a distinct request.
        states.redrive_execution(executionArn=execution)
    except ClientError as error:
        assert error.response['Error']['Code'] == 'ExecutionNotRedrivable'
    else:
        raise AssertionError('successful execution was redriven')
