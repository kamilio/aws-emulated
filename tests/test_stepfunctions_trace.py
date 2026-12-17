import json
import os

import pytest
from botocore.exceptions import ClientError

from test_stepfunctions import client, finished, machine


BODY_TRACE = 'Root=1-67891233-abcdef012345678912345678;Parent=0123456789abcdef;Sampled=0'
HTTP_TRACE = 'Root=1-67891233-123456789abcdef012345678;Parent=fedcba9876543210;Sampled=1'


@pytest.mark.parametrize('header,body,expected', [
    (HTTP_TRACE, BODY_TRACE, HTTP_TRACE),
    (HTTP_TRACE, None, HTTP_TRACE),
    (None, BODY_TRACE, BODY_TRACE),
    (None, '', ''),
    (None, 'x' * 256, 'x' * 256),
    (None, None, None),
])
def test_start_execution_trace_precedence_and_body_fallback(emulator, header, body, expected):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    api = client(endpoint)
    arn = machine(api)['stateMachineArn']
    if header is not None:
        def add_trace(request, **kwargs):
            request.headers['X-Amzn-Trace-Id'] = header
        api.meta.events.register('before-sign.sfn.StartExecution', add_trace)
    response = api.start_execution(stateMachineArn=arn, **({} if body is None else {'traceHeader': body}))
    result = finished(api, response['executionArn'])
    if expected is None:
        assert 'traceHeader' not in result
    else:
        assert result['traceHeader'] == expected


def test_running_execution_keeps_original_trace_on_retry_and_restart(emulator):
    process, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    api = client(endpoint)
    arn = machine(api, {'Wait': {'Type': 'Wait', 'Seconds': 3600, 'End': True}})['stateMachineArn']

    def add_trace(request, **kwargs):
        request.headers['x-amzn-trace-id'] = HTTP_TRACE

    api.meta.events.register('before-sign.sfn.StartExecution', add_trace)
    request = {'stateMachineArn': arn, 'name': 'same-execution', 'input': '{"value":1}'}
    original = api.start_execution(**request, traceHeader=BODY_TRACE)
    execution = original['executionArn']
    api.meta.events.unregister('before-sign.sfn.StartExecution', add_trace)
    for restart in [False, True]:
        if restart:
            process.kill()
            process.wait(timeout=10)
            emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
        repeated = api.start_execution(**request, traceHeader='Root=retry')
        assert repeated['executionArn'] == execution
        assert repeated['startDate'] == original['startDate']
        description = api.describe_execution(executionArn=execution)
        assert description['status'] == 'RUNNING'
        assert description['traceHeader'] == HTTP_TRACE
        with pytest.raises(ClientError, match='ExecutionAlreadyExists'):
            api.start_execution(**{**request, 'input': '{"value":2}'}, traceHeader=BODY_TRACE)
    assert len(api.list_executions(stateMachineArn=arn)['executions']) == 1
    api.stop_execution(executionArn=execution)
    assert finished(api, execution, 'ABORTED')['traceHeader'] == HTTP_TRACE
    with pytest.raises(ClientError, match='ExecutionAlreadyExists'):
        api.start_execution(**request, traceHeader=BODY_TRACE)


@pytest.mark.parametrize('operation,kind', [('start_execution', 'STANDARD'), ('start_sync_execution', 'EXPRESS')])
@pytest.mark.parametrize('trace', ['x' * 257, 'Root=é', 'Root=界'])
def test_trace_body_rejects_overlong_and_non_ascii_values(emulator, operation, kind, trace):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    api = client(endpoint)
    arn = machine(api, type=kind)['stateMachineArn']
    with pytest.raises(ClientError) as rejected:
        getattr(api, operation)(stateMachineArn=arn, name='invalid-trace', traceHeader=trace)
    assert rejected.value.response['Error']['Code'] == 'ValidationException'
    assert rejected.value.response['ResponseMetadata']['HTTPStatusCode'] == 400
    # A rejected request must not reserve the execution name.
    result = getattr(api, operation)(stateMachineArn=arn, name='invalid-trace', traceHeader='x' * 256)
    if kind == 'STANDARD':
        result = finished(api, result['executionArn'])
    assert result['status'] == 'SUCCEEDED'
    assert result['traceHeader'] == 'x' * 256


@pytest.mark.parametrize('failed', [False, True])
@pytest.mark.parametrize('header', [None, HTTP_TRACE])
def test_sync_express_returns_selected_trace_on_success_and_failure(emulator, failed, header):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    api = client(endpoint)
    states = {'Rejected': {'Type': 'Fail', 'Error': 'Rejected', 'Cause': 'trace test'}} if failed else None
    arn = machine(api, states, type='EXPRESS')['stateMachineArn']
    if header is not None:
        def add_trace(request, **kwargs):
            request.headers['X-Amzn-Trace-Id'] = header
        api.meta.events.register('before-sign.sfn.StartSyncExecution', add_trace)
    result = api.start_sync_execution(stateMachineArn=arn, input='{"value":1}', traceHeader=BODY_TRACE)
    assert result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert result['traceHeader'] == (header if header is not None else BODY_TRACE)
    assert result['status'] == ('FAILED' if failed else 'SUCCEEDED')
    if failed:
        assert result['error'] == 'Rejected'
        assert result['cause'] == 'trace test'
        assert 'output' not in result
    else:
        assert json.loads(result['output']) == {'value': 1}


@pytest.mark.parametrize('enabled', [False, True])
def test_child_trace_follows_parent_configuration(emulator, enabled):
    from test_stepfunctions_nested import nested

    _, endpoint, _ = emulator()
    api = client(endpoint)
    child = machine(api, name='child')['stateMachineArn']
    task = nested(child)
    task['Parameters']['TraceHeader'] = BODY_TRACE
    parent = machine(api, {'Child': task}, tracingConfiguration={'enabled': enabled})['stateMachineArn']
    execution = api.start_execution(stateMachineArn=parent, traceHeader=HTTP_TRACE)
    result = json.loads(finished(api, execution['executionArn'])['output'])
    expected = HTTP_TRACE if enabled else BODY_TRACE
    assert result['TraceHeader'] == expected
    assert finished(api, result['ExecutionArn'])['traceHeader'] == expected
