import json

import pytest

from test_scheduler import boot, wait
from test_scheduler_universal_states import universal
from test_sns import client, messages, queue
from test_sqs_system_attributes import TRACE, OTHER_TRACE, trace_md5
from test_stepfunctions import finished, machine, start, wait_for_history


@pytest.mark.parametrize('resource', ['arn:aws:states:::sqs:sendMessage', 'arn:aws:states:::aws-sdk:sqs:sendMessage'])
def test_scheduled_trace_survives_wait_restart_and_configuration_update(emulator, resource):
    process, endpoint, _ = boot(emulator)
    states = client(endpoint, 'stepfunctions')
    scheduler = client(endpoint, 'scheduler')
    sqs = client(endpoint, 'sqs')
    url, _ = queue(sqs, 'scheduled-traces')
    created = machine(states, {
        'Wait': {'Type': 'Wait', 'Seconds': 5, 'Next': 'Send'},
        'Send': {'Type': 'Task', 'Resource': resource,
                 'Parameters': {'QueueUrl': url, 'MessageBody.$': '$$.Execution.Name'}, 'End': True},
    }, tracingConfiguration={'enabled': True}, publish=True)
    arn, version = created['stateMachineArn'], created['stateMachineVersionArn']
    assert states.describe_state_machine(stateMachineArn=arn)['tracingConfiguration'] == {'enabled': True}
    scheduler.create_schedule(**universal('traced', arn, Name='scheduled', Input='{}', TraceHeader=TRACE))
    execution = wait(lambda: states.list_executions(stateMachineArn=arn)['executions'])[0]['executionArn']
    wait_for_history(states, execution, 'WaitStateEntered')
    assert states.describe_execution(executionArn=execution)['traceHeader'] == TRACE
    disabled = states.update_state_machine(stateMachineArn=arn, tracingConfiguration={'enabled': False}, publish=True)['stateMachineVersionArn']
    process.kill()
    process.wait(timeout=10)
    boot(emulator)
    assert states.describe_state_machine(stateMachineArn=arn)['tracingConfiguration'] == {'enabled': False}
    assert states.describe_state_machine(stateMachineArn=version)['tracingConfiguration'] == {'enabled': True}
    assert states.describe_state_machine(stateMachineArn=disabled)['tracingConfiguration'] == {'enabled': False}
    assert states.describe_state_machine_for_execution(executionArn=execution)['tracingConfiguration'] == {'enabled': True}
    result = finished(states, execution)
    assert result['traceHeader'] == TRACE
    sent = json.loads(result['output'])
    assert 'MD5OfMessageSystemAttributes' not in sent
    received = messages(sqs, url)
    assert len(received) == 1
    assert received[0]['Body'] == 'scheduled'
    assert received[0]['MessageId'] == sent['MessageId']
    assert received[0]['Attributes']['AWSTraceHeader'] == TRACE

    # Published versions retain tracing configuration when the latest revision changes.
    for target, name, enabled in [(version, 'enabled-version', True), (disabled, 'disabled-version', False), (arn, 'latest', False)]:
        execution = start(states, target, name=name, traceHeader=TRACE)
        result = finished(states, execution)
        assert result['traceHeader'] == TRACE
        assert 'MD5OfMessageSystemAttributes' not in json.loads(result['output'])
        received = messages(sqs, url)
        assert len(received) == 1 and received[0]['Body'] == name
        assert received[0].get('Attributes', {}).get('AWSTraceHeader') == (TRACE if enabled else None)


@pytest.mark.parametrize('enabled', [False, True])
@pytest.mark.parametrize('resource', ['arn:aws:states:::sqs:sendMessage', 'arn:aws:states:::aws-sdk:sqs:sendMessage'])
def test_explicit_sqs_trace_overrides_workflow_trace(emulator, enabled, resource):
    _, endpoint, _ = boot(emulator)
    states = client(endpoint, 'stepfunctions')
    sqs = client(endpoint, 'sqs')
    url, _ = queue(sqs, 'explicit-trace')
    arn = machine(states, {'Send': {'Type': 'Task', 'Resource': resource, 'Parameters': {
        'QueueUrl': url, 'MessageBody': 'explicit',
        'MessageSystemAttributes': {'AWSTraceHeader': {'DataType': 'String', 'StringValue': OTHER_TRACE}},
    }, 'End': True}}, tracingConfiguration={'enabled': enabled})['stateMachineArn']
    result = finished(states, start(states, arn, traceHeader=TRACE))
    assert result['traceHeader'] == TRACE
    sent = json.loads(result['output'])
    assert sent['MD5OfMessageSystemAttributes'] == trace_md5(OTHER_TRACE)
    received = messages(sqs, url)
    assert len(received) == 1
    assert received[0]['MessageId'] == sent['MessageId']
    assert received[0]['Attributes']['AWSTraceHeader'] == OTHER_TRACE


def test_enabling_tracing_only_changes_new_execution_snapshots(emulator):
    _, endpoint, _ = boot(emulator)
    states = client(endpoint, 'stepfunctions')
    sqs = client(endpoint, 'sqs')
    url, _ = queue(sqs, 'enable-trace')
    arn = machine(states, {
        'Wait': {'Type': 'Wait', 'Seconds': 3, 'Next': 'Send'},
        'Send': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage',
                 'Parameters': {'QueueUrl': url, 'MessageBody.$': '$$.Execution.Name'}, 'End': True},
    })['stateMachineArn']
    assert states.describe_state_machine(stateMachineArn=arn)['tracingConfiguration'] == {'enabled': False}
    old = start(states, arn, name='before', traceHeader=TRACE)
    wait_for_history(states, old, 'WaitStateEntered')
    states.update_state_machine(stateMachineArn=arn, tracingConfiguration={'enabled': True})
    assert states.describe_state_machine(stateMachineArn=arn)['tracingConfiguration'] == {'enabled': True}
    new = start(states, arn, name='after', traceHeader=TRACE)
    for execution, enabled in [(old, False), (new, True)]:
        assert states.describe_state_machine_for_execution(executionArn=execution)['tracingConfiguration'] == {'enabled': enabled}
        assert 'MD5OfMessageSystemAttributes' not in json.loads(finished(states, execution)['output'])
    received = messages(sqs, url, count=2)
    assert len(received) == 2
    by_body = {message['Body']: message for message in received}
    assert 'AWSTraceHeader' not in by_body['before'].get('Attributes', {})
    assert by_body['after']['Attributes']['AWSTraceHeader'] == TRACE
