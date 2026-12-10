import json

import pytest
from botocore.exceptions import ClientError
from test_stepfunctions import client, machine, start, finished


def choice(condition):
    return {
        'Check': {'Type': 'Choice', 'QueryLanguage': 'JSONata', 'Choices': [
            {'Condition': condition, 'Next': 'Succeeded'}], 'Default': 'Failed'},
        'Succeeded': {'Type': 'Succeed'},
        'Failed': {'Type': 'Fail', 'Error': 'CleanupFailed'},
    }


def test_cleanup_exit_codes_and_container_order(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    arn = machine(api, choice("{% $count($states.input.Containers[Name = 'runtime' and ExitCode = 0]) = 1 %}"))['stateMachineArn']
    init = {'Name': 'configuration', 'ExitCode': 0}
    runtime = {'Name': 'runtime', 'ExitCode': 0}
    for containers, status in [([init, runtime], 'SUCCEEDED'), ([runtime, init], 'SUCCEEDED'),
                               ([init], 'FAILED'), ([{'Name': 'runtime', 'ExitCode': 1}], 'FAILED'),
                               ([{'Name': 'runtime'}], 'FAILED')]:
        value = {'Containers': containers}
        result = finished(api, start(api, arn, value), status)
        if status == 'SUCCEEDED':
            assert json.loads(result['output']) == value
        else:
            assert result['error'] == 'CleanupFailed'


@pytest.mark.parametrize('condition', [True, '{% $states.context.Execution.Name = "context" %}'])
def test_boolean_and_context(emulator, condition):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    arn = machine(api, choice(condition))['stateMachineArn']
    finished(api, start(api, arn, name='context'))


@pytest.mark.parametrize('condition', ['{% $error("broken") %}', '{% 42 %}'])
def test_query_evaluation_errors(emulator, condition):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    arn = machine(api, choice(condition))['stateMachineArn']
    result = finished(api, start(api, arn), 'FAILED')
    assert result['error'] == 'States.QueryEvaluationError'


@pytest.mark.parametrize('condition', ['plain string', '{% ( %}', 5])
def test_invalid_condition_rejected_at_creation(emulator, condition):
    _, endpoint, _ = emulator()
    with pytest.raises(ClientError, match='InvalidDefinition'):
        machine(client(endpoint), choice(condition))
