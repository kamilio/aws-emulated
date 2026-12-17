"""Public SDK execution controls, idempotency, and failure transitions."""
import json
import uuid

import pytest

from test_launch_templates import error
from test_ssm import client
from test_ssm_automation_actions import complete, execution, start, update, wait_status


def test_start_client_token_replays_and_rejects_changed_parameters(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    api.create_document(Name='token-control', DocumentType='Automation', Content=json.dumps({
        'schemaVersion': '0.3',
        'parameters': {'Delay': {'type': 'String', 'default': 'PT1S'}},
        'mainSteps': [{'name': 'wait', 'action': 'aws:sleep', 'inputs': {'Duration': '{{ Delay }}'}}],
    }))
    args = dict(DocumentName='token-control', ClientToken=str(uuid.uuid4()), Parameters={'Delay': ['PT1S']})
    run = api.start_automation_execution(**args)['AutomationExecutionId']
    assert api.start_automation_execution(**args)['AutomationExecutionId'] == run
    error('IdempotentParameterMismatch', api.start_automation_execution,
          **{**args, 'Parameters': {'Delay': ['PT2S']}})
    assert complete(api, run)['AutomationExecutionStatus'] == 'Success'
    assert api.start_automation_execution(**args)['AutomationExecutionId'] == run


def test_pause_requires_resume_signal_before_next_step(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    run = start(api, 'pause-control', [
        {'name': 'pause', 'action': 'aws:pause', 'inputs': {}},
        update('after', 'resumed'),
    ], {'result': {'type': 'String', 'default': 'before'}})
    paused = wait_status(api, run, "Waiting")
    assert paused['AutomationExecutionStatus'] == 'Waiting'
    assert paused['Variables']['result'] == ['before']
    api.send_automation_signal(AutomationExecutionId=run, SignalType='Resume', Payload={'StepName': ['pause']})
    result = complete(api, run)
    assert result['AutomationExecutionStatus'] == 'Success'
    assert result['Variables']['result'] == ['resumed']
    assert [s['StepStatus'] for s in result['StepExecutions']] == ['Success', 'Success']


def test_interactive_start_step_runs_only_selected_step(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    api.create_document(Name='interactive-control', DocumentType='Automation', Content=json.dumps({
        'schemaVersion': '0.3',
        'variables': {'result': {'type': 'String', 'default': 'initial'}},
        'mainSteps': [update('first', 'first'), update('second', 'second')],
    }))
    run = api.start_automation_execution(DocumentName='interactive-control', Mode='Interactive')['AutomationExecutionId']
    initial = wait_status(api, run, "Waiting")
    assert initial['AutomationExecutionStatus'] == 'Waiting'
    assert initial['Variables']['result'] == ['initial']
    api.send_automation_signal(AutomationExecutionId=run, SignalType='StartStep', Payload={'StepName': ['first']})
    first = wait_status(api, run, "Waiting")
    assert first['AutomationExecutionStatus'] == 'Waiting'
    assert first['Variables']['result'] == ['first']
    assert not any(s['StepName'] == 'second' and s['StepStatus'] == 'Success' for s in first['StepExecutions'])
    api.send_automation_signal(AutomationExecutionId=run, SignalType='StartStep', Payload={'StepName': ['second']})
    second = wait_status(api, run, "Waiting")
    assert second['Variables']['result'] == ['second']
    assert [s['StepStatus'] for s in second['StepExecutions']] == ['Success', 'Success']
    api.stop_automation_execution(AutomationExecutionId=run, Type='Complete')
    assert execution(api, run)['AutomationExecutionStatus'] == 'Success'


def test_cancel_sleep_prevents_later_steps(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    run = start(api, 'cancel-control', [
        {'name': 'wait', 'action': 'aws:sleep', 'inputs': {'Duration': 'PT1H'}},
        update('after', 'unexpected'),
    ], {'result': {'type': 'String', 'default': 'initial'}})
    wait_status(api, run, 'InProgress')
    api.stop_automation_execution(AutomationExecutionId=run, Type='Cancel')
    result = complete(api, run)
    assert result['AutomationExecutionStatus'] == 'Cancelled'
    assert result['Variables']['result'] == ['initial']
    assert not any(s['StepName'] == 'after' and s['StepStatus'] == 'Success' for s in result['StepExecutions'])


def test_sleep_step_timeout(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    run = start(api, 'timeout-control', [
        {'name': 'wait', 'action': 'aws:sleep', 'timeoutSeconds': 1, 'inputs': {'Duration': 'PT1H'}},
        update('after', 'unexpected'),
    ], {'result': {'type': 'String', 'default': 'initial'}})
    result = complete(api, run)
    assert result['AutomationExecutionStatus'] == 'TimedOut'
    assert result['StepExecutions'][0]['StepStatus'] == 'TimedOut'
    assert result['Variables']['result'] == ['initial']


@pytest.mark.parametrize('continue_on_failure', [False, True])
def test_unsupported_action_fails_or_continues_explicitly(emulator, continue_on_failure):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    step = {'name': 'unsupported', 'action': 'aws:executeScript', 'inputs': {
        'Runtime': 'python3.11', 'Handler': 'main', 'Script': 'def main(events, context):\n    return {}',
    }}
    if continue_on_failure:
        step['onFailure'] = 'Continue'
    run = start(api, 'unsupported-control', [step, update('after', 'continued')],
                {'result': {'type': 'String', 'default': 'initial'}})
    result = complete(api, run)
    assert result['StepExecutions'][0]['StepStatus'] == 'Failed'
    assert result['StepExecutions'][0]['FailureMessage']
    assert result['AutomationExecutionStatus'] == ('Success' if continue_on_failure else 'Failed')
    assert result['Variables']['result'] == ['continued' if continue_on_failure else 'initial']


def test_cancelled_pause_cannot_resume(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    run = start(api, 'cancel-pause', [{'name': 'pause', 'action': 'aws:pause'}])
    wait_status(api, run, 'Waiting')
    api.stop_automation_execution(AutomationExecutionId=run)
    error('InvalidAutomationSignalException', api.send_automation_signal,
          AutomationExecutionId=run, SignalType='Resume', Payload={'StepName': ['pause']})
    assert execution(api, run)['AutomationExecutionStatus'] == 'Cancelled'
