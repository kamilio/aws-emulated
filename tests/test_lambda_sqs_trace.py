import json
import time

from test_lambda_native import native, native_create
from test_lambda_sqs import arn, wait_empty
from test_sqs_system_attributes import TRACE
from test_sns import client


def test_native_lambda_receives_trace_as_system_attribute(native, name, tmp_path):
    _, functions, _ = native
    sqs = client(functions.meta.endpoint_url, 'sqs')
    url = sqs.create_queue(QueueName=name)['QueueUrl']
    result = tmp_path / 'trace-event.json'
    native_create(functions, name, '''import json, os
def handler(event, context):
 with open(os.environ["RESULT_FILE"], "w") as output:
  json.dump(event["Records"][0], output)
''', Environment={'Variables': {'RESULT_FILE': str(result)}})
    functions.create_event_source_mapping(FunctionName=name, EventSourceArn=arn(sqs, url), BatchSize=1)
    sent = sqs.send_message(QueueUrl=url, MessageBody='traced',
                            MessageSystemAttributes={'AWSTraceHeader': {'DataType': 'String', 'StringValue': TRACE}})
    deadline = time.monotonic() + 15
    while not result.exists() and time.monotonic() < deadline:
        time.sleep(.05)
    wait_empty(sqs, url)
    event = json.loads(result.read_text())
    assert event['messageId'] == sent['MessageId']
    assert event['attributes']['AWSTraceHeader'] == TRACE
    assert 'AWSTraceHeader' not in event['messageAttributes']
