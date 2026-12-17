"""Automation local actions execute through the public SSM SDK."""
import json
import time

import pytest

from test_ssm import client


def start(api, name, steps, variables=None):
    book = {'schemaVersion': '0.3', 'mainSteps': steps}
    if variables is not None:
        book['variables'] = variables
    api.create_document(Name=name, DocumentType='Automation', Content=json.dumps(book))
    return api.start_automation_execution(DocumentName=name)['AutomationExecutionId']


def execution(api, run):
    return api.get_automation_execution(AutomationExecutionId=run)['AutomationExecution']


def wait_status(api, run, expected):
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        result = execution(api, run)
        if result['AutomationExecutionStatus'] == expected:
            return result
        time.sleep(0.05)
    raise AssertionError(result)


def complete(api, run):
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        result = execution(api, run)
        if result['AutomationExecutionStatus'] not in ('Pending', 'InProgress', 'Waiting'):
            return result
        time.sleep(0.05)
    raise AssertionError('Automation did not finish')


def update(name, value, **extra):
    return dict(name=name, action='aws:updateVariable', inputs={'Name': 'variable:result', 'Value': value}, **extra)


def test_branch_uses_updated_variable_and_first_matching_choice(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    run = start(api, 'branch-updated-variable', [
        update('set', 'linux'),
        {'name': 'choose', 'action': 'aws:branch', 'inputs': {'Choices': [
            {'NextStep': 'selected', 'And': [
                {'Variable': '{{ variable:result }}', 'EqualsIgnoreCase': 'LINUX'},
                {'Not': {'Variable': '4', 'NumericLesser': 3}},
                {'Or': [{'Variable': False, 'BooleanEquals': True},
                        {'Variable': 'linux', 'StartsWith': 'lin'}]},
            ]},
            {'NextStep': 'wrong', 'Variable': 'linux', 'StringEquals': 'linux'},
        ], 'Default': 'wrong'}},
        update('wrong', 'wrong', isEnd=True),
        update('selected', 'selected', isEnd=True),
    ], {'result': {'type': 'String', 'default': 'initial'}})
    result = complete(api, run)
    assert result['AutomationExecutionStatus'] == 'Success'
    assert result['Variables']['result'] == ['selected']
    assert [step['StepName'] for step in result['StepExecutions']] == ['set', 'choose', 'selected']


@pytest.mark.parametrize('default', [False, True])
def test_branch_default_and_fallthrough(emulator, default):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    inputs = {'Choices': [{'NextStep': 'last', 'Variable': 'abc', 'EndsWith': 'z'}]}
    if default:
        inputs['Default'] = 'last'
    run = start(api, 'branch-default', [
        {'name': 'choose', 'action': 'aws:branch', 'inputs': inputs},
        update('next', 'fallthrough', isEnd=True),
        update('last', 'default', isEnd=True),
    ], {'result': {'type': 'String', 'default': 'initial'}})
    result = complete(api, run)
    assert result['AutomationExecutionStatus'] == 'Success'
    assert result['Variables']['result'] == ['default' if default else 'fallthrough']


def test_sleep_waits_then_resumes_and_past_timestamp_finishes(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    run = start(api, 'sleep-resume', [
        {'name': 'wait', 'action': 'aws:sleep', 'inputs': {'Duration': 'PT1S'}},
        {'name': 'past', 'action': 'aws:sleep', 'inputs': {'Timestamp': '2020-01-01T00:00:00Z'}},
    ])
    wait_status(api, run, 'InProgress')
    result = complete(api, run)
    assert result['AutomationExecutionStatus'] == 'Success'
    assert all(s['StepStatus'] == 'Success' for s in result['StepExecutions'])


@pytest.mark.parametrize('kind,value,expected', [
    ('Boolean', True, ['true']), ('Integer', 42, ['42']),
    ('StringList', ['a', 'b'], ['a', 'b']),
    ('StringMap', {'a': 'b'}, ['{"a":"b"}']),
    ('MapList', [{'a': 'b'}], ['[{"a":"b"}]']),
])
def test_update_variable_types(emulator, kind, value, expected):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    run = start(api, 'update-types', [update('set', value)], {'result': {'type': kind, 'default': value}})
    result = complete(api, run)
    assert result['AutomationExecutionStatus'] == 'Success'
    assert result['Variables']['result'] == expected


def test_update_variable_rejects_type_conversion(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    run = start(api, 'update-invalid', [update('set', '42')], {'result': {'type': 'Integer', 'default': 0}})
    result = complete(api, run)
    assert result['AutomationExecutionStatus'] == 'Failed'
    assert result['Variables']['result'] == ['0']
