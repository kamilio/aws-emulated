"""AWS SDK regressions for cleanup retries, catchers, and redrive budgets."""
import json

import pytest
from botocore.exceptions import ClientError

from test_stepfunctions import client, finished, history, machine, start
from test_stepfunctions_test_state import call


def cleanup(**options):
    return dict(Type='Task', Resource='arn:aws:states:::ecs:runTask.sync', End=True, **options)


@pytest.mark.parametrize('retries,options,expected', [
    (0, {}, 1),
    (3, {}, 8),
    (27, {}, 134217728),  # No implicit maximum when MaxDelaySeconds is absent.
    (3, {'IntervalSeconds': 3, 'BackoffRate': 2, 'MaxDelaySeconds': 5}, 5),
    (3, {'IntervalSeconds': 3, 'BackoffRate': 1}, 3),
])
def test_backoff_defaults_and_explicit_cap(emulator, retries, options, expected):
    _, endpoint, _ = emulator()
    state = cleanup(Retry=[dict(ErrorEquals=['CleanupBusy'], MaxAttempts=30, **options)])
    result = call(client(endpoint), state, mock={'errorOutput': {'error': 'CleanupBusy'}},
                  stateConfiguration={'retrierRetryCount': retries}, inspectionLevel='DEBUG')
    assert result['status'] == 'RETRIABLE'
    assert result['inspectionData']['errorDetails'] == {
        'retryIndex': 0, 'retryBackoffIntervalSeconds': expected}


@pytest.mark.parametrize('maximum', [0, 31622401, 99999999, 1.5])
def test_max_delay_validation_matches_aws_bound(emulator, maximum):
    _, endpoint, _ = emulator()
    state = cleanup(Retry=[{'ErrorEquals': ['States.ALL'], 'MaxDelaySeconds': maximum}])
    with pytest.raises(ClientError, match='InvalidDefinition'):
        machine(client(endpoint), {'Cleanup': state})


def test_max_delay_upper_bound_and_full_jitter(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    state = cleanup(Retry=[{'ErrorEquals': ['States.ALL'], 'MaxDelaySeconds': 31622400}])
    machine(api, {'Cleanup': state})
    state['Retry'][0].update(IntervalSeconds=10, MaxDelaySeconds=3, JitterStrategy='FULL')
    for _ in range(5):
        result = call(api, state, mock={'errorOutput': {'error': 'CleanupBusy'}}, inspectionLevel='DEBUG')
        assert result['status'] == 'RETRIABLE'
        assert 0 <= result['inspectionData']['errorDetails']['retryBackoffIntervalSeconds'] <= 3


def test_first_matching_exhausted_retrier_goes_to_first_matching_catcher(emulator):
    _, endpoint, _ = emulator()
    state = cleanup(
        Retry=[{'ErrorEquals': ['CleanupBusy'], 'MaxAttempts': 0},
               {'ErrorEquals': ['States.ALL'], 'MaxAttempts': 10}],
        Catch=[{'ErrorEquals': ['CleanupBusy'], 'ResultPath': '$.failure', 'Next': 'Alert'},
               {'ErrorEquals': ['States.ALL'], 'Next': 'Fallback'}])
    result = call(client(endpoint), state, {'job': 42},
                  mock={'errorOutput': {'error': 'CleanupBusy', 'cause': 'locked'}}, inspectionLevel='DEBUG')
    assert result['status'] == 'CAUGHT_ERROR' and result['nextState'] == 'Alert'
    assert result['inspectionData']['errorDetails'] == {'catchIndex': 0}
    assert json.loads(result['output']) == {'job': 42, 'failure': {'Error': 'CleanupBusy', 'Cause': 'locked'}}


def test_redrive_resets_task_retry_budget_and_preserves_completed_work(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    activity = api.create_activity(name='cleanup-worker')['activityArn']
    arn = machine(api, {
        'Prepared': {'Type': 'Pass', 'Next': 'Cleanup'},
        'Cleanup': {'Type': 'Task', 'Resource': activity, 'End': True,
                    'Parameters': {'job.$': '$.job', 'attempt.$': '$$.State.RetryCount'},
                    'Retry': [{'ErrorEquals': ['CleanupBusy'], 'MaxAttempts': 1, 'IntervalSeconds': 1}]},
    })['stateMachineArn']
    execution = start(api, arn, {'job': 42})
    tokens = []
    for attempt in [0, 1]:
        job = api.get_activity_task(activityArn=activity)
        tokens.append(job['taskToken'])
        assert json.loads(job['input']) == {'job': 42, 'attempt': attempt}
        api.send_task_failure(taskToken=job['taskToken'], error='CleanupBusy', cause='locked')
    finished(api, execution, 'FAILED')
    before = history(api, execution)
    api.redrive_execution(executionArn=execution)
    for attempt in [0, 1]:
        job = api.get_activity_task(activityArn=activity)
        tokens.append(job['taskToken'])
        assert json.loads(job['input']) == {'job': 42, 'attempt': attempt}
        if attempt == 0:
            api.send_task_failure(taskToken=job['taskToken'], error='CleanupBusy', cause='locked')
        else:
            api.send_task_success(taskToken=job['taskToken'], output='{"cleaned":true}')
    result = finished(api, execution)
    assert result['redriveCount'] == 1 and json.loads(result['output']) == {'cleaned': True}
    assert len(set(tokens)) == 4
    after = history(api, execution)
    assert after[:len(before)] == before
    assert sum(event['type'] == 'PassStateEntered' for event in after) == 1
    assert sum(event['type'] == 'ActivityScheduled' for event in after) == 4
