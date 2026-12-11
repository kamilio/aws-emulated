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


def jsonata_machine(api, states, **kwargs):
    from test_stepfunctions import ROLE
    return api.create_state_machine(name='jsonata-workflow', roleArn=ROLE,
        definition=json.dumps({'QueryLanguage': 'JSONata', 'StartAt': next(iter(states)), 'States': states}),
        **kwargs)['stateMachineArn']


@pytest.mark.parametrize('kind', ['STANDARD', 'EXPRESS'])
def test_jsonata_outputs_and_state_input(kind, emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    arn = jsonata_machine(api, {
        'Shape': {'Type': 'Pass', 'Output': {'total': '{% $sum($states.input.prices) %}',
            'nested': [None, '{% $states.context.Execution.Input.customer %}'], 'literal': 'prefix {% not evaluated %}'}, 'Next': 'Check'},
        'Check': {'Type': 'Choice', 'Choices': [{'Condition': '{% $states.input.total = 12 %}', 'Next': 'Done'}],
            'Default': 'Wrong', 'Output': '{% $states.input.nested %}'},
        'Done': {'Type': 'Succeed', 'Output': {'value': '{% $states.input %}'}},
        'Wrong': {'Type': 'Fail', 'Error': 'WrongTotal'},
    }, type=kind)
    value = {'prices': [2, 4, 6], 'customer': 'alice'}
    if kind == 'EXPRESS': result = api.start_sync_execution(stateMachineArn=arn, input=json.dumps(value))
    else: result = finished(api, start(api, arn, value))
    assert result['status'] == 'SUCCEEDED'
    assert json.loads(result['output']) == {'value': [None, 'alice']}


@pytest.mark.parametrize('output', ['{% $states.input.absent %}', '{% $sum %}', '{% 1/0 %}', {'nested': ['{% $states.input.absent %}']}])
def test_jsonata_undefined_functions_and_nonfinite_are_not_null(emulator, output):
    _, endpoint, _ = emulator(); api = client(endpoint)
    arn = jsonata_machine(api, {'Shape': {'Type': 'Pass', 'Output': output, 'End': True}})
    assert finished(api, start(api, arn), 'FAILED')['error'] == 'States.QueryEvaluationError'


def test_jsonata_null_is_a_valid_output(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    arn = jsonata_machine(api, {'Shape': {'Type': 'Pass', 'Output': '{% null %}', 'End': True}})
    assert json.loads(finished(api, start(api, arn))['output']) is None


def test_jsonata_wait_and_query_language_survive_restart(emulator):
    from test_stepfunctions import wait_for_history
    process, endpoint, _ = emulator(); api = client(endpoint)
    arn = jsonata_machine(api, {
        'Pause': {'Type': 'Wait', 'Seconds': '{% $states.input.delay + 1 %}', 'Next': 'Done'},
        'Done': {'Type': 'Succeed', 'Output': '{% $states.context.Execution.Input.value %}'},
    })
    execution = start(api, arn, {'delay': 1, 'value': {'kept': True}})
    wait_for_history(api, execution, 'WaitStateEntered')
    process.kill(); process.wait(timeout=10); emulator()
    assert json.loads(finished(api, execution)['output']) == {'kept': True}


def test_jsonata_task_arguments_results_and_original_input(emulator):
    from test_sns import client as service, queue, messages
    _, endpoint, _ = emulator(); api = client(endpoint); sqs = service(endpoint, 'sqs')
    url, _ = queue(sqs, 'jsonata-arguments')
    arn = jsonata_machine(api, {'Send': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage',
        'Arguments': {'QueueUrl': url, 'MessageBody': '{% $string($states.input.order) %}', 'DelaySeconds': '{% 1 - 1 %}'},
        'TimeoutSeconds': '{% $states.input.timeout + 1 %}',
        'Output': {'order': '{% $states.input.order %}', 'message': '{% $states.result.MessageId %}'}, 'End': True}})
    result = json.loads(finished(api, start(api, arn, {'order': {'id': 42}, 'timeout': 4}))['output'])
    received = messages(sqs, url, wait=5)[0]
    assert result == {'order': {'id': 42}, 'message': received['MessageId']}
    assert json.loads(received['Body']) == {'id': 42}


def test_jsonata_argument_error_is_caught_before_side_effects(emulator):
    from test_sns import client as service, queue
    _, endpoint, _ = emulator(); api = client(endpoint); sqs = service(endpoint, 'sqs')
    url, _ = queue(sqs, 'jsonata-catch')
    arn = jsonata_machine(api, {
        'Send': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage',
            'Arguments': {'QueueUrl': url, 'MessageBody': '{% $states.input.missing %}'},
            'Catch': [{'ErrorEquals': ['States.QueryEvaluationError'], 'Output': {
                'error': '{% $states.errorOutput.Error %}', 'input': '{% $states.input %}'}, 'Next': 'Done'}], 'End': True},
        'Done': {'Type': 'Succeed'},
    })
    value = {'id': 42}
    assert json.loads(finished(api, start(api, arn, value))['output']) == {'error': 'States.QueryEvaluationError', 'input': value}
    assert sqs.receive_message(QueueUrl=url, WaitTimeSeconds=0).get('Messages', []) == []


def test_jsonata_output_error_retries_the_task_and_catches(emulator):
    from test_sns import client as service, queue, messages
    from test_stepfunctions import history
    _, endpoint, _ = emulator(); api = client(endpoint); sqs = service(endpoint, 'sqs')
    url, _ = queue(sqs, 'jsonata-output-retry')
    arn = jsonata_machine(api, {
        'Send': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage',
            'Arguments': {'QueueUrl': url, 'MessageBody': 'sent'}, 'Output': '{% $states.result.missing %}',
            'Retry': [{'ErrorEquals': ['States.QueryEvaluationError'], 'IntervalSeconds': 1, 'MaxAttempts': 1}],
            'Catch': [{'ErrorEquals': ['States.ALL'], 'Output': '{% $states.errorOutput.Error %}', 'Next': 'Done'}], 'End': True},
        'Done': {'Type': 'Succeed'},
    })
    execution = start(api, arn)
    assert json.loads(finished(api, execution)['output']) == 'States.QueryEvaluationError'
    assert len([e for e in history(api, execution) if e['type'] == 'TaskSucceeded']) == 2
    assert len(messages(sqs, url, wait=5)) == 2


def test_jsonata_map_items_selector_and_parallel_results(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    arn = jsonata_machine(api, {
        'Map': {'Type': 'Map', 'Items': '{% $states.input.values %}', 'MaxConcurrency': '{% 1 + 1 %}',
            'ItemSelector': {'value': '{% $states.context.Map.Item.Value %}', 'index': '{% $states.context.Map.Item.Index %}'},
            'ItemProcessor': {'StartAt': 'Double', 'States': {'Double': {'Type': 'Pass', 'Output': '{% $states.input.value * 2 + $states.input.index %}', 'End': True}}},
            'Output': {'mapped': '{% $states.result %}', 'original': '{% $states.input.values %}'}, 'Next': 'Branches'},
        'Branches': {'Type': 'Parallel', 'Arguments': '{% $states.input.mapped %}',
            'Branches': [
                {'StartAt': 'Sum', 'States': {'Sum': {'Type': 'Succeed', 'Output': '{% $sum($states.input) %}'}}},
                {'StartAt': 'Count', 'States': {'Count': {'Type': 'Succeed', 'Output': '{% $count($states.input) %}'}}}],
            'Output': {'results': '{% $states.result %}', 'original': '{% $states.input.original %}'}, 'End': True},
    })
    assert json.loads(finished(api, start(api, arn, {'values': [2, 3, 4]}))['output']) == {'results': [21, 3], 'original': [2, 3, 4]}


def test_parent_state_query_language_does_not_override_branch_default(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    arn = machine(api, {'Branches': {'Type': 'Parallel', 'QueryLanguage': 'JSONata',
        'Branches': [{'StartAt': 'Child', 'States': {'Child': {'Type': 'Pass', 'Result': 'JSONPath', 'End': True}}}],
        'Output': '{% $states.result[0] %}', 'End': True}})['stateMachineArn']
    assert json.loads(finished(api, start(api, arn))['output']) == 'JSONPath'


def test_jsonata_fail_fields(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    arn = jsonata_machine(api, {'Fail': {'Type': 'Fail', 'Error': '{% $states.input.code %}', 'Cause': '{% "order " & $states.input.id %}'}})
    result = finished(api, start(api, arn, {'code': 'OrderFailed', 'id': 42}), 'FAILED')
    assert (result['error'], result['cause']) == ('OrderFailed', 'order 42')


@pytest.mark.parametrize('state', [
    {'Type': 'Pass', 'InputPath': '$', 'End': True},
    {'Type': 'Pass', 'Parameters': {}, 'End': True},
    {'Type': 'Pass', 'Output': '{% ( %}', 'End': True},
    {'Type': 'Pass', 'QueryLanguage': 'JSONPath', 'End': True},
    {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage', 'Arguments': {'nested': ['{% broken']}, 'End': True},
    {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage', 'Catch': [{'ErrorEquals': ['States.ALL'], 'ResultPath': '$', 'Next': 'State'}], 'End': True},
])
def test_jsonata_invalid_definitions_fail_before_execution(emulator, state):
    _, endpoint, _ = emulator()
    with pytest.raises(ClientError, match='InvalidDefinition'):
        jsonata_machine(client(endpoint), {'State': state})


def test_jsonata_unsupported_catch_assign_is_not_silently_ignored(emulator):
    _, endpoint, _ = emulator()
    with pytest.raises(ClientError, match='NotImplemented'):
        jsonata_machine(client(endpoint), {
            'Work': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage',
                'Catch': [{'ErrorEquals': ['States.ALL'], 'Assign': {'failure': True}, 'Next': 'Done'}], 'End': True},
            'Done': {'Type': 'Succeed'},
        })


@pytest.mark.parametrize('expression', ['$', '$$', '$.name', 'name', '$states.result', '$states.errorOutput', '$sum([1, $.name])'])
def test_jsonata_rejects_unavailable_document_and_result_references(emulator, expression):
    _, endpoint, _ = emulator()
    with pytest.raises(ClientError, match='InvalidDefinition'):
        jsonata_machine(client(endpoint), {'Shape': {'Type': 'Pass', 'Output': '{% ' + expression + ' %}', 'End': True}})


def test_jsonata_contextual_filters_and_quoted_references_are_valid(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    arn = jsonata_machine(api, {'Shape': {'Type': 'Pass', 'Output': {
        'filtered': '{% $states.input.items[$.enabled = true].name %}',
        'literal': '{% "$states.result and $$ are text" %}'}, 'End': True}})
    result = finished(api, start(api, arn, {'items': [{'enabled': True, 'name': 'keep'}, {'enabled': False, 'name': 'skip'}]}))
    assert json.loads(result['output']) == {'filtered': 'keep', 'literal': '$states.result and $$ are text'}


@pytest.mark.parametrize('field,value', [('TimeoutSeconds', 'bad'), ('TimeoutSeconds', 0), ('TimeoutSeconds', 1.5)])
def test_jsonata_runtime_field_type_errors_can_be_caught(emulator, field, value):
    _, endpoint, _ = emulator(); api = client(endpoint)
    arn = jsonata_machine(api, {
        'Send': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage', field: '{% $states.input.value %}',
            'Arguments': {}, 'Catch': [{'ErrorEquals': ['States.QueryEvaluationError'], 'Next': 'Done'}], 'End': True},
        'Done': {'Type': 'Succeed', 'Output': '{% $states.input.Error %}'},
    })
    assert json.loads(finished(api, start(api, arn, {'value': value}))['output']) == 'States.QueryEvaluationError'


def test_jsonata_callback_keeps_arguments_and_input_across_restart(emulator):
    from test_sns import client as service, queue
    from test_stepfunctions_callbacks import receive
    process, endpoint, _ = emulator(); api = client(endpoint); sqs = service(endpoint, 'sqs')
    url, _ = queue(sqs, 'jsonata-callback')
    arn = jsonata_machine(api, {'Work': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage.waitForTaskToken',
        'Arguments': {'QueueUrl': url, 'MessageBody': '{% $string({"token": $states.context.Task.Token, "value": $states.input}) %}'},
        'TimeoutSeconds': '{% 20 + 10 %}', 'HeartbeatSeconds': '{% 5 + 5 %}',
        'Output': {'original': '{% $states.input %}', 'answer': '{% $states.result.answer %}'}, 'End': True}})
    execution = start(api, arn, {'id': 42})
    received = receive(sqs, url)[0]
    assert received['value'] == {'id': 42}
    process.kill(); process.wait(timeout=10); emulator()
    api.send_task_heartbeat(taskToken=received['token'])
    api.send_task_success(taskToken=received['token'], output=json.dumps({'answer': 7}))
    assert json.loads(finished(api, execution)['output']) == {'original': {'id': 42}, 'answer': 7}


def test_jsonata_invalid_heartbeat_relationship_can_be_caught(emulator):
    from test_sns import client as service, queue
    _, endpoint, _ = emulator(); api = client(endpoint); sqs = service(endpoint, 'sqs')
    url, _ = queue(sqs, 'jsonata-heartbeat')
    arn = jsonata_machine(api, {
        'Work': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage.waitForTaskToken',
            'Arguments': {'QueueUrl': url, 'MessageBody': 'never sent'},
            'TimeoutSeconds': '{% 1 + 1 %}', 'HeartbeatSeconds': '{% 2 + 1 %}',
            'Catch': [{'ErrorEquals': ['States.QueryEvaluationError'], 'Next': 'Done'}], 'End': True},
        'Done': {'Type': 'Succeed', 'Output': '{% $states.input.Error %}'},
    })
    assert json.loads(finished(api, start(api, arn))['output']) == 'States.QueryEvaluationError'
    assert sqs.receive_message(QueueUrl=url, WaitTimeSeconds=0).get('Messages', []) == []


@pytest.mark.parametrize('field,value', [('Items', {}), ('MaxConcurrency', -1), ('MaxConcurrency', 1.5)])
def test_jsonata_invalid_map_fields_can_be_caught(emulator, field, value):
    _, endpoint, _ = emulator(); api = client(endpoint)
    arn = jsonata_machine(api, {
        'Map': {'Type': 'Map', 'Items': [1, 2], field: '{% $states.input.value %}',
            'ItemProcessor': {'StartAt': 'Done', 'States': {'Done': {'Type': 'Succeed'}}},
            'Catch': [{'ErrorEquals': ['States.QueryEvaluationError'], 'Next': 'Done'}], 'End': True},
        'Done': {'Type': 'Succeed', 'Output': '{% $states.input.Error %}'},
    })
    assert json.loads(finished(api, start(api, arn, {'value': value}))['output']) == 'States.QueryEvaluationError'


@pytest.mark.parametrize('task_fails', [False, True])
def test_jsonata_catch_output_failure_does_not_retry_the_original_task(emulator, task_fails):
    from test_stepfunctions import history
    from test_sns import client as service, queue, messages
    _, endpoint, _ = emulator(); api = client(endpoint); sqs = service(endpoint, 'sqs')
    url, _ = queue(sqs, 'jsonata-catch-output')
    if task_fails: sqs.delete_queue(QueueUrl=url)
    retry = [{'ErrorEquals': ['States.QueryEvaluationError'], 'IntervalSeconds': 1, 'MaxAttempts': 1}] if task_fails else []
    arn = jsonata_machine(api, {
        'Send': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage',
            'Arguments': {'QueueUrl': url, 'MessageBody': 'once'}, 'Output': '{% $states.result.absent %}',
            'Retry': retry,
            'Catch': [{'ErrorEquals': ['States.ALL'], 'Output': '{% $states.errorOutput.absent %}', 'Next': 'Done'}], 'End': True},
        'Done': {'Type': 'Succeed'},
    })
    execution = start(api, arn)
    assert finished(api, execution, 'FAILED')['error'] == 'States.QueryEvaluationError'
    assert [e['type'] for e in history(api, execution)].count('TaskFailed' if task_fails else 'TaskSucceeded') == 1
    if not task_fails: assert len(messages(sqs, url, wait=5)) == 1


def test_jsonata_map_selector_failure_closes_pending_callbacks(emulator):
    from test_sns import client as service, queue
    from test_stepfunctions_callbacks import receive
    _, endpoint, _ = emulator(); api = client(endpoint); sqs = service(endpoint, 'sqs')
    url, _ = queue(sqs, 'jsonata-map-cancel')
    arn = jsonata_machine(api, {
        'Map': {'Type': 'Map', 'Items': [0, 1, 2], 'MaxConcurrency': 2,
            'ItemSelector': '{% $states.context.Map.Item.Index = 2 ? $error("bad item") : $states.context.Map.Item.Value %}',
            'ItemProcessor': {'StartAt': 'Work', 'States': {'Work': {'Type': 'Task',
                'Resource': 'arn:aws:states:::sqs:sendMessage.waitForTaskToken', 'Arguments': {
                    'QueueUrl': url, 'MessageBody': '{% $string({"token": $states.context.Task.Token, "value": $states.input}) %}'}, 'End': True}}},
            'Catch': [{'ErrorEquals': ['States.QueryEvaluationError'], 'Next': 'Done'}], 'End': True},
        'Done': {'Type': 'Succeed', 'Output': '{% $states.input.Error %}'},
    })
    execution = start(api, arn)
    jobs = receive(sqs, url, count=2)
    assert sorted(job['value'] for job in jobs) == [0, 1]
    api.send_task_success(taskToken=jobs[0]['token'], output='true')
    assert json.loads(finished(api, execution)['output']) == 'States.QueryEvaluationError'
    with pytest.raises(ClientError, match='TaskTimedOut'):
        api.send_task_success(taskToken=jobs[1]['token'], output='true')


def test_jsonata_native_lambda_arguments_and_result(emulator, name):
    import shutil
    from test_lambda_native import native_create
    from test_lambda_runtime import client as functions
    if not shutil.which('python3.12'): pytest.skip('Requires native Python 3.12')
    _, endpoint, _ = emulator('--docker', '/nonexistent/docker'); api = client(endpoint); fn = functions(endpoint)
    function = native_create(fn, name, 'def handler(event, context):\n return {"doubled": event["value"] * 2, "invocation": context.aws_request_id}\n')['FunctionArn']
    arn = jsonata_machine(api, {'Work': {'Type': 'Task', 'Resource': 'arn:aws:states:::lambda:invoke',
        'Arguments': {'FunctionName': function, 'Payload': {'value': '{% $states.input.value + 1 %}'}},
        'Output': {'original': '{% $states.input.value %}', 'doubled': '{% $states.result.Payload.doubled %}',
            'invocation': '{% $states.result.Payload.invocation %}'}, 'End': True}})
    output = json.loads(finished(api, start(api, arn, {'value': 20}), timeout=20)['output'])
    assert output['original'] == 20 and output['doubled'] == 42 and output['invocation']
