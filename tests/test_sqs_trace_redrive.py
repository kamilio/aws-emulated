import pytest

from test_sns import client
from test_sqs_dead_letters import queues, receive
from test_sqs_redrive import arn, wait_task


@pytest.mark.parametrize('fifo', [False, True])
@pytest.mark.parametrize('explicit_destination', [False, True])
def test_trace_header_survives_dead_letter_and_redrive(emulator, name, fifo, explicit_destination):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'sqs')
    source, dlq, _ = queues(api, name, fifo)
    trace = 'Root=1-5759e988-bd862e3fe1be46a994272793;Parent=53995c3f42cd8ad8;Sampled=1'
    options = {'MessageGroupId': 'group', 'MessageDeduplicationId': 'trace'} if fifo else {}
    sent = api.send_message(
        QueueUrl=source,
        MessageBody='trace through redrive',
        MessageSystemAttributes={'AWSTraceHeader': {'DataType': 'String', 'StringValue': trace}},
        **options,
    )
    first = receive(api, source)[0]
    assert first['Attributes']['AWSTraceHeader'] == trace
    assert receive(api, source) == []
    dead = receive(api, dlq)[0]
    assert dead['Attributes']['AWSTraceHeader'] == trace

    destination = source
    move_options = {}
    if explicit_destination:
        attributes = {'FifoQueue': 'true'} if fifo else {}
        destination = api.create_queue(
            QueueName=name + '-destination' + ('.fifo' if fifo else ''),
            Attributes=attributes,
        )['QueueUrl']
        move_options['DestinationArn'] = arn(api, destination)
    dead_arn = arn(api, dlq)
    api.start_message_move_task(SourceArn=dead_arn, **move_options)
    assert wait_task(api, dead_arn)['ApproximateNumberOfMessagesMoved'] == 1
    moved = receive(api, destination)[0]
    assert moved['MessageId'] != sent['MessageId']
    assert moved['Body'] == first['Body']
    assert moved['Attributes']['AWSTraceHeader'] == trace
    assert 'AWSTraceHeader' not in moved.get('MessageAttributes', {})
