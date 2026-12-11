"""ASL state variables: entry snapshots, scoped assignments and durable execution."""
import json
import os

import pytest
from botocore.exceptions import ClientError
from test_stepfunctions import client, machine, start, finished, wait_for_history
from test_stepfunctions_jsonata import jsonata_machine


@pytest.mark.parametrize('kind', ['STANDARD', 'EXPRESS'])
def test_assignments_and_output_read_entry_values(emulator, kind):
    _, endpoint, _ = emulator(); api = client(endpoint)
    arn = jsonata_machine(api, {
        'Seed': {'Type': 'Pass', 'Assign': {'x': 3, 'a': 6}, 'Next': 'Swap'},
        'Swap': {'Type': 'Pass', 'Assign': {'x': '{% $a %}', 'nextX': '{% $x %}'},
            'Output': '{% $x %}', 'Next': 'Done'},
        'Done': {'Type': 'Succeed', 'Output': {'x': '{% $x %}', 'nextX': '{% $nextX %}', 'outputSaw': '{% $states.input %}'}},
    }, type=kind)
    result = api.start_sync_execution(stateMachineArn=arn, input='{}') if kind == 'EXPRESS' else finished(api, start(api, arn))
    assert json.loads(result['output']) == {'x': 6, 'nextX': 3, 'outputSaw': 3}


def test_jsonpath_variables_assign_raw_result_and_cross_query_languages(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    arn = machine(api, {
        'Seed': {'Type': 'Pass', 'Result': {'value': 4}, 'ResultPath': '$.result',
            'Assign': {'saved.$': '$.value', 'obj': {'name': 'Ada'}, 'delay': 0}, 'Next': 'Wait'},
        'Wait': {'Type': 'Wait', 'SecondsPath': '$delay', 'InputPath': '$obj', 'Assign': {'name.$': '$.name'}, 'Next': 'Check'},
        'Check': {'Type': 'Choice', 'Choices': [{'Variable': '$saved', 'NumericEquals': 4,
            'Assign': {'greeting.$': "States.Format('Hello {}', $name)"}, 'Next': 'JSONata'}], 'Default': 'Fail'},
        'JSONata': {'Type': 'Pass', 'QueryLanguage': 'JSONata', 'Assign': {'answer': '{% $saved + 38 %}'}, 'Next': 'Done'},
        'Done': {'Type': 'Pass', 'Parameters': {'answer.$': '$answer', 'greeting.$': '$greeting', 'name.$': '$obj.name'}, 'End': True},
        'Fail': {'Type': 'Fail'},
    })['stateMachineArn']
    assert json.loads(finished(api, start(api, arn, {'original': True}))['output']) == {'answer': 42, 'greeting': 'Hello Ada', 'name': 'Ada'}


@pytest.mark.parametrize('selected', [True, False])
def test_choice_rule_overrides_state_assign_and_output(emulator, selected):
    _, endpoint, _ = emulator(); api = client(endpoint)
    arn = jsonata_machine(api, {
        'Choose': {'Type': 'Choice', 'Assign': {'selected': False}, 'Output': 'default',
            'Choices': [{'Condition': '{% $states.input.pick %}', 'Assign': {'selected': True}, 'Output': 'rule', 'Next': 'Done'}], 'Default': 'Done'},
        'Done': {'Type': 'Succeed', 'Output': {'assigned': '{% $selected %}', 'input': '{% $states.input %}'}},
    })
    assert json.loads(finished(api, start(api, arn, {'pick': selected}))['output']) == {'assigned': selected, 'input': 'rule' if selected else 'default'}


def test_selected_choice_without_assign_or_output_does_not_use_state_defaults(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    arn = jsonata_machine(api, {
        'Seed': {'Type': 'Pass', 'Assign': {'x': 1}, 'Next': 'Choose'},
        'Choose': {'Type': 'Choice', 'Assign': {'x': 2}, 'Output': 'not used',
            'Choices': [{'Condition': True, 'Next': 'Done'}]},
        'Done': {'Type': 'Succeed', 'Output': {'x': '{% $x %}', 'input': '{% $states.input %}'}},
    })
    assert json.loads(finished(api, start(api, arn, {'kept': True}))['output']) == {'x': 1, 'input': {'kept': True}}


def test_map_and_parallel_variables_are_isolated_and_inherit_entry_values(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    child = {'StartAt': 'Set', 'States': {
        'Set': {'Type': 'Pass', 'Assign': {'local': '{% $states.input + $outer %}'}, 'Next': 'Done'},
        'Done': {'Type': 'Succeed', 'Output': '{% $local %}'},
    }}
    arn = jsonata_machine(api, {
        'Seed': {'Type': 'Pass', 'Assign': {'outer': 10}, 'Next': 'Map'},
        'Map': {'Type': 'Map', 'Items': [1, 2, 3], 'MaxConcurrency': 2, 'ItemProcessor': child,
            'Assign': {'outer': 20, 'mapped': '{% $states.result %}'}, 'Next': 'Parallel'},
        'Parallel': {'Type': 'Parallel', 'Arguments': 4, 'Branches': [child, child],
            'Assign': {'branched': '{% $states.result %}'}, 'Next': 'Done'},
        'Done': {'Type': 'Succeed', 'Output': {'mapped': '{% $mapped %}', 'branched': '{% $branched %}',
            'outer': '{% $outer %}', 'localExists': '{% $exists($local) %}'}},
    })
    assert json.loads(finished(api, start(api, arn))['output']) == {'mapped': [11, 12, 13], 'branched': [24, 24], 'outer': 20, 'localExists': False}


def test_variables_survive_restart_and_definition_update(emulator):
    process, endpoint, _ = emulator(); api = client(endpoint)
    arn = jsonata_machine(api, {
        'Seed': {'Type': 'Pass', 'Assign': {'saved': '{% $states.input.value %}'}, 'Next': 'Pause'},
        'Pause': {'Type': 'Wait', 'Seconds': 2, 'Next': 'Done'},
        'Done': {'Type': 'Succeed', 'Output': '{% $saved %}'},
    })
    execution = start(api, arn, {'value': 42}); wait_for_history(api, execution, 'WaitStateEntered')
    api.update_state_machine(stateMachineArn=arn, definition=json.dumps({'StartAt': 'Done', 'States': {'Done': {'Type': 'Succeed'}}}))
    process.kill(); process.wait(timeout=10); emulator()
    assert json.loads(finished(api, execution)['output']) == 42


@pytest.mark.parametrize('name', ['states', '', '1name', '_name', 'with.dot', 'x' * 81])
def test_invalid_assignment_names_are_rejected(emulator, name):
    _, endpoint, _ = emulator()
    with pytest.raises(ClientError, match='InvalidDefinition'):
        jsonata_machine(client(endpoint), {'Bad': {'Type': 'Pass', 'Assign': {name: True}, 'End': True}})


def test_inner_scope_cannot_shadow_later_outer_assignment(emulator):
    _, endpoint, _ = emulator()
    with pytest.raises(ClientError, match='InvalidDefinition'):
        jsonata_machine(client(endpoint), {
            'Branches': {'Type': 'Parallel', 'Branches': [{'StartAt': 'Bad', 'States': {'Bad': {'Type': 'Pass', 'Assign': {'name': 'inner'}, 'End': True}}}], 'Next': 'Later'},
            'Later': {'Type': 'Pass', 'Assign': {'name': 'outer'}, 'End': True},
        })


def test_jsonata_assignment_failure_is_atomic_and_catch_can_assign(emulator):
    from test_sns import client as service, queue
    _, endpoint, _ = emulator(); api = client(endpoint); sqs = service(endpoint, 'sqs'); url, _ = queue(sqs, 'variables')
    arn = jsonata_machine(api, {
        'Seed': {'Type': 'Pass', 'Assign': {'x': 'old'}, 'Next': 'Send'},
        'Send': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage', 'Arguments': {'QueueUrl': url, 'MessageBody': 'sent'},
            'Assign': {'x': 'new', 'bad': '{% $states.result.absent %}'},
            'Catch': [{'ErrorEquals': ['States.QueryEvaluationError'], 'Assign': {'caught': '{% $states.errorOutput.Error %}'},
                'Output': '{% $x %}', 'Next': 'Done'}], 'End': True},
        'Done': {'Type': 'Succeed', 'Output': {'x': '{% $x %}', 'caught': '{% $caught %}', 'catchSaw': '{% $states.input %}'}},
    })
    assert json.loads(finished(api, start(api, arn))['output']) == {'x': 'old', 'caught': 'States.QueryEvaluationError', 'catchSaw': 'old'}


@pytest.mark.parametrize('language', ['JSONPath', 'JSONata'])
def test_task_assign_reads_raw_response_before_result_shaping(emulator, language):
    from test_sns import client as service, queue, messages
    _, endpoint, _ = emulator(); api = client(endpoint); sqs = service(endpoint, 'sqs'); url, _ = queue(sqs, 'raw-response')
    state = {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage', 'Next': 'Done'}
    if language == 'JSONPath':
        state.update(Parameters={'QueueUrl': url, 'MessageBody': 'sent'}, Assign={'message.$': '$.MessageId'}, ResultSelector={'changed': True}, ResultPath='$.result')
        arn = machine(api, {'Send': state, 'Done': {'Type': 'Pass', 'Parameters': {'message.$': '$message', 'output.$': '$'}, 'End': True}})['stateMachineArn']
    else:
        state.update(Arguments={'QueueUrl': url, 'MessageBody': 'sent'}, Assign={'message': '{% $states.result.MessageId %}'}, Output={'changed': True})
        arn = jsonata_machine(api, {'Send': state, 'Done': {'Type': 'Succeed', 'Output': {'message': '{% $message %}', 'output': '{% $states.input %}'}}})
    result = json.loads(finished(api, start(api, arn))['output'])
    assert result == {'message': messages(sqs, url, wait=5)[0]['MessageId'], 'output': {'result': {'changed': True}} if language == 'JSONPath' else {'changed': True}}


def test_output_failure_retries_without_committing_assignments(emulator):
    from test_sns import client as service, queue, messages
    _, endpoint, _ = emulator(); api = client(endpoint); sqs = service(endpoint, 'sqs'); url, _ = queue(sqs, 'assignment-retry')
    arn = jsonata_machine(api, {
        'Seed': {'Type': 'Pass', 'Assign': {'count': 0}, 'Next': 'Send'},
        'Send': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage', 'Arguments': {'QueueUrl': url, 'MessageBody': 'sent'},
            'Assign': {'count': '{% $count + 1 %}'}, 'Output': '{% $states.context.State.RetryCount = 0 ? $states.result.absent : $count %}',
            'Retry': [{'ErrorEquals': ['States.QueryEvaluationError'], 'IntervalSeconds': 1, 'MaxAttempts': 1}], 'Next': 'Done'},
        'Done': {'Type': 'Succeed', 'Output': {'count': '{% $count %}', 'outputSaw': '{% $states.input %}'}},
    })
    assert json.loads(finished(api, start(api, arn))['output']) == {'count': 1, 'outputSaw': 0}
    assert len(messages(sqs, url, wait=5)) == 2


def test_jsonpath_catch_assigns_error_before_result_path_merge(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    arn = machine(api, {
        'Seed': {'Type': 'Pass', 'Assign': {'old': 7}, 'Next': 'Reply'},
        'Reply': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:sfn:sendTaskSuccess',
            'Parameters': {'TaskToken': 'unknown', 'Output': '{}'}, 'Assign': {'old': 'not assigned'},
            'Catch': [{'ErrorEquals': ['States.ALL'], 'Assign': {'error.$': '$.Error', 'copy.$': '$old'}, 'ResultPath': '$.failure', 'Next': 'Done'}], 'End': True},
        'Done': {'Type': 'Pass', 'Parameters': {'old.$': '$old', 'copy.$': '$copy', 'error.$': '$error', 'input.$': '$'}, 'End': True},
    })['stateMachineArn']
    result = json.loads(finished(api, start(api, arn, {'id': 42}))['output'])
    assert result['old'] == result['copy'] == 7
    assert result['error'] == result['input']['failure']['Error'] == 'Sfn.InvalidTokenException'
    assert result['input']['id'] == 42


def test_jsonpath_map_and_result_selector_read_variables(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    arn = machine(api, {
        'Seed': {'Type': 'Pass', 'Assign': {'items': [2, 3], 'concurrency': 2, 'prefix': 'item'}, 'Next': 'Map'},
        'Map': {'Type': 'Map', 'ItemsPath': '$items', 'MaxConcurrencyPath': '$concurrency',
            'ItemSelector': {'label.$': "States.Format('{} {}', $prefix, $$.Map.Item.Value)"},
            'ItemProcessor': {'StartAt': 'Keep', 'States': {'Keep': {'Type': 'Pass', 'End': True}}},
            'Assign': {'raw.$': '$'}, 'ResultSelector': {'items.$': '$', 'prefix.$': '$prefix'}, 'Next': 'Done'},
        'Done': {'Type': 'Pass', 'OutputPath': '$raw[1].label', 'End': True},
    })['stateMachineArn']
    assert json.loads(finished(api, start(api, arn))['output']) == 'item 3'


def test_unicode_names_and_expression_local_assignments(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    arn = jsonata_machine(api, {
        'Seed': {'Type': 'Pass', 'Assign': {'café': 1, '名字': 2}, 'Next': 'Local'},
        'Local': {'Type': 'Pass', 'Output': '{% ($café := 100; $café) %}', 'Next': 'Done'},
        'Done': {'Type': 'Succeed', 'Output': {'sum': '{% $café + $名字 %}', 'local': '{% $states.input %}'}},
    })
    assert json.loads(finished(api, start(api, arn))['output']) == {'sum': 3, 'local': 100}


@pytest.mark.parametrize('assign', [None, [], 'text', {'value': 1, 'value.$': '$'}])
def test_invalid_jsonpath_assignments_rejected(emulator, assign):
    _, endpoint, _ = emulator()
    with pytest.raises(ClientError, match='InvalidDefinition'):
        machine(client(endpoint), {'Bad': {'Type': 'Pass', 'Assign': assign, 'End': True}})


@pytest.mark.parametrize('state', [
    {'Type': 'Succeed', 'Assign': {'value': 1}},
    {'Type': 'Fail', 'Assign': {'value': 1}},
    {'Type': 'Pass', 'Assign': {'value': '{% $states.result %}'}, 'End': True},
    {'Type': 'Choice', 'Choices': [{'Condition': True, 'Output': '{% $states.errorOutput %}', 'Next': 'Bad'}]},
])
def test_assign_and_choice_reserved_fields_obey_state_rules(emulator, state):
    _, endpoint, _ = emulator()
    with pytest.raises(ClientError, match='InvalidDefinition|NotImplemented'):
        jsonata_machine(client(endpoint), {'Bad': state})


@pytest.mark.parametrize('catch', [False, True])
def test_result_path_cannot_write_variables(emulator, catch):
    _, endpoint, _ = emulator(); api = client(endpoint)
    state = {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage', 'End': True}
    if catch: state['Catch'] = [{'ErrorEquals': ['States.ALL'], 'ResultPath': '$value', 'Next': 'Done'}]
    else: state['ResultPath'] = '$value'; state['Next'] = 'Done'; del state['End']
    with pytest.raises(ClientError, match='InvalidDefinition'):
        machine(api, {'Work': state, 'Done': {'Type': 'Succeed'}})


def test_assign_size_limit_and_execution_variable_limit(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    arn = jsonata_machine(api, {'Large': {'Type': 'Pass', 'Assign': {'first': '{% $states.input.blob %}', 'second': '{% $states.input.blob %}'}, 'End': True}})
    assert finished(api, start(api, arn, {'blob': 'x' * (130 * 1024)}), 'FAILED')['error'] == 'States.DataLimitExceeded'
    api.delete_state_machine(stateMachineArn=arn)
    # Each assignment fits 256 KiB, but together the retained variables exceed 10 MiB.
    states = {f'Store{i}': {'Type': 'Pass', 'Assign': {f'var{i}': '{% $states.input.blob %}'}, 'Next': f'Store{i+1}'} for i in range(42)}
    states['Store41'].pop('Next'); states['Store41']['End'] = True
    arn = jsonata_machine(api, states)
    assert finished(api, start(api, arn, {'blob': 'x' * (250 * 1024)}), 'FAILED', timeout=60)['error'] == 'States.DataLimitExceeded'


def test_completed_branches_release_variables_without_counting_inherited_copies(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    child = {'StartAt': 'Copy', 'States': {'Copy': {'Type': 'Pass', 'Assign': {'local': '{% $shared %}'}, 'Output': True, 'End': True}}}
    arn = jsonata_machine(api, {
        'Seed': {'Type': 'Pass', 'Assign': {'shared': '{% $states.input.blob %}'}, 'Output': {}, 'Next': 'Branches'},
        'Branches': {'Type': 'Parallel', 'Branches': [child] * 45, 'Output': '{% $count($states.result) %}', 'End': True},
    })
    assert json.loads(finished(api, start(api, arn, {'blob': 'x' * (250 * 1024)}), timeout=60)['output']) == 45


@pytest.mark.parametrize('modular', [False, True])
def test_nested_variables_and_callback_assignment_survive_restart(emulator, modular):
    from test_sns import client as service, queue
    from test_stepfunctions_callbacks import receive
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY') if modular else None
    if modular and not binary: pytest.skip('Set AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY')
    process, endpoint, _ = emulator(); api = client(endpoint); sqs = service(endpoint, 'sqs'); url, _ = queue(sqs, 'scoped-restart')
    arn = jsonata_machine(api, {
        'Seed': {'Type': 'Pass', 'Assign': {'prefix': 'item'}, 'Next': 'Map'},
        'Map': {'Type': 'Map', 'Items': [1, 2], 'ItemProcessor': {'StartAt': 'Local', 'States': {
            'Local': {'Type': 'Pass', 'Assign': {'local': '{% $prefix & $states.input %}'}, 'Next': 'Work'},
            'Work': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage.waitForTaskToken',
                'Arguments': {'QueueUrl': url, 'MessageBody': '{% $string({"token": $states.context.Task.Token, "value": $local}) %}'},
                'Assign': {'answer': '{% $states.result.answer %}'}, 'Output': None, 'Next': 'Done'},
            'Done': {'Type': 'Succeed', 'Output': {'label': '{% $local %}', 'answer': '{% $answer %}'}},
        }}, 'Assign': {'answers': '{% $states.result %}'}, 'Next': 'Done'},
        'Done': {'Type': 'Succeed', 'Output': '{% $answers %}'},
    })
    execution = start(api, arn); jobs = receive(sqs, url, count=2)
    assert {job['value'] for job in jobs} == {'item1', 'item2'}
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    for job in jobs: api.send_task_success(taskToken=job['token'], output=json.dumps({'answer': job['value'] + '-done'}))
    assert json.loads(finished(api, execution)['output']) == [{'label': 'item1', 'answer': 'item1-done'}, {'label': 'item2', 'answer': 'item2-done'}]


def test_parallel_failure_assigns_in_parent_scope_and_discards_child_variables(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    arn = jsonata_machine(api, {
        'Seed': {'Type': 'Pass', 'Assign': {'parent': 'old'}, 'Next': 'Branches'},
        'Branches': {'Type': 'Parallel', 'Assign': {'parent': 'not committed'}, 'Branches': [
            {'StartAt': 'Local', 'States': {'Local': {'Type': 'Pass', 'Assign': {'local': 5}, 'Next': 'Fail'}, 'Fail': {'Type': 'Fail', 'Error': 'ChildFailed'}}},
            {'StartAt': 'Pause', 'States': {'Pause': {'Type': 'Wait', 'Seconds': 20, 'End': True}}},
        ], 'Catch': [{'ErrorEquals': ['ChildFailed'], 'Assign': {'parent': '{% $states.errorOutput.Error %}'}, 'Output': '{% $parent %}', 'Next': 'Done'}], 'End': True},
        'Done': {'Type': 'Succeed', 'Output': {'parent': '{% $parent %}', 'catchSaw': '{% $states.input %}'}},
    })
    assert json.loads(finished(api, start(api, arn))['output']) == {'parent': 'ChildFailed', 'catchSaw': 'old'}


def test_assignment_limit_can_be_caught_explicitly(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    arn = jsonata_machine(api, {
        'Branches': {'Type': 'Parallel', 'Branches': [{'StartAt': 'Done', 'States': {'Done': {'Type': 'Succeed', 'Output': None}}}],
            'Assign': {'one': '{% $states.input.blob %}', 'two': '{% $states.input.blob %}'},
            'Catch': [{'ErrorEquals': ['States.DataLimitExceeded'], 'Assign': {'limit': True}, 'Output': None, 'Next': 'Done'}], 'End': True},
        'Done': {'Type': 'Succeed', 'Output': '{% $limit %}'},
    })
    assert json.loads(finished(api, start(api, arn, {'blob': 'x' * (130 * 1024)}))['output']) is True


def test_history_serializes_assigned_values_and_hides_them_on_request(emulator):
    from test_stepfunctions import history
    _, endpoint, _ = emulator(); api = client(endpoint)
    arn = jsonata_machine(api, {'Store': {'Type': 'Pass', 'Assign': {'text': 'private-value', 'object': {'n': 1}, 'empty': None}, 'Output': None, 'End': True}})
    execution = start(api, arn); finished(api, execution)
    details = next(row['stateExitedEventDetails'] for row in history(api, execution) if row['type'] == 'PassStateExited')
    assert details['assignedVariables'] == {'text': '"private-value"', 'object': '{"n":1}', 'empty': 'null'}
    assert details['assignedVariablesDetails'] == {'truncated': False}
    without_data = api.get_execution_history(executionArn=execution, includeExecutionData=False)['events']
    assert 'private-value' not in str(without_data)


@pytest.mark.parametrize('include', [False, True])
def test_variable_logs_respect_execution_data_configuration(emulator, include):
    from test_stepfunctions_logging import logs_client, group, config, logged
    _, endpoint, _ = emulator(); api = client(endpoint); logs = logs_client(endpoint)
    arn = jsonata_machine(api, {'Store': {'Type': 'Pass', 'Assign': {'secret': 'private-value'}, 'Output': None, 'End': True}},
        loggingConfiguration=config(group(logs, 'variable-logs'), data=include))
    execution = start(api, arn); finished(api, execution)
    rows = logged(logs, 'variable-logs', execution)
    exited = next(row['details'] for row in rows if row['type'] == 'PassStateExited')
    if include: assert exited['assignedVariables'] == {'secret': '"private-value"'}
    else: assert 'assignedVariables' not in exited and 'private-value' not in json.dumps(rows)


def test_variable_log_truncation_keeps_full_history(emulator):
    from test_stepfunctions import history
    from test_stepfunctions_logging import logs_client, group, config, logged
    _, endpoint, _ = emulator(); api = client(endpoint); logs = logs_client(endpoint)
    value = '界' * 85000
    arn = jsonata_machine(api, {'Store': {'Type': 'Pass', 'Assign': {'large': value}, 'Output': None, 'End': True}},
        loggingConfiguration=config(group(logs, 'variable-logs')))
    execution = start(api, arn); finished(api, execution)
    rows = logged(logs, 'variable-logs', execution)
    exited = next(row['details'] for row in rows if row['type'] == 'PassStateExited')
    assert exited['assignedVariablesDetails'] == {'truncated': True}
    assert len(exited['assignedVariables']['large']) < len(value)
    assert max(len(json.dumps(row, ensure_ascii=False).encode()) for row in rows) < 256 * 1024
    details = next(row['stateExitedEventDetails'] for row in history(api, execution) if row['type'] == 'PassStateExited')
    assert json.loads(details['assignedVariables']['large']) == value
    assert details['assignedVariablesDetails'] == {'truncated': False}
