"""Universal RunTask launches installed processes without Docker or a guest VM."""
import json
import sys
from datetime import datetime, timezone

import pytest

from test_discovered_logs import services
from test_scheduler import config, describe, error, execution_role, records, wait
from test_sns import client, messages, queue


TARGET = 'arn:aws:scheduler:::aws-sdk:ecs:runTask'


def native(emulator, tmp_path, standalone=None):
    script = tmp_path / 'worker.py'
    script.write_text('''import json, os, sys
from pathlib import Path
Path('result.json').write_text(json.dumps({
    'arguments': sys.argv[1:],
    'context': {key: os.environ[key] for key in ['SCHEDULE', 'TIME', 'ATTEMPT', 'EXECUTION']},
}))
''')
    images = tmp_path / 'images.json'
    images.write_text(json.dumps({'scheduler:local': {
        'entryPoint': [sys.executable, str(script)], 'workingDirectory': str(tmp_path),
    }}))
    args = ('--ecs-local', str(images), '--docker', '/nonexistent/docker')
    if standalone:
        _, iam, _ = standalone('iam')
        standalone('sts')
        execution_role(iam)
        _, tasks, _ = standalone('ecs', *args)
        _, endpoint, database = standalone('scheduler')
    else:
        _, endpoint, database = emulator(*args)
        execution_role(endpoint)
        tasks = endpoint
    ecs = client(tasks, 'ecs')
    ecs.create_cluster(clusterName='jobs')
    definition = ecs.register_task_definition(family='scheduled', networkMode='none',
        containerDefinitions=[{'name': 'worker', 'image': 'scheduler:local', 'memory': 64}]
    )['taskDefinition']['taskDefinitionArn']
    return endpoint, database, ecs, definition


def universal(name, definition, **fields):
    request = config(name, target=TARGET)
    request['Target']['Input'] = json.dumps({'Cluster': 'jobs', 'TaskDefinition': definition, **fields})
    return request


@pytest.mark.parametrize('standalone', [False, True], ids=['combined', 'standalone'])
def test_universal_ecs_native_process_receives_context_and_overrides(emulator, tmp_path, services, standalone):
    endpoint, database, ecs, definition = native(emulator, tmp_path, services if standalone else None)
    scheduler = client(endpoint, 'scheduler')
    environment = [{'Name': key, 'Value': '<aws.scheduler.' + token + '>'} for key, token in [
        ('SCHEDULE', 'schedule-arn'), ('TIME', 'scheduled-time'),
        ('ATTEMPT', 'attempt-number'), ('EXECUTION', 'execution-id'),
    ]]
    request = universal('native', definition, Count=1, Group='scheduled-workers',
        StartedBy='scheduler-test', Tags=[{'Key': 'source', 'Value': 'universal'}],
        Overrides={'ContainerOverrides': [{'Name': 'worker',
            'Command': ['literal argument', 'attempt-<aws.scheduler.attempt-number>'],
            'Environment': environment}]})
    arn = scheduler.create_schedule(**request)['ScheduleArn']
    stopped = wait(lambda: ecs.list_tasks(cluster='jobs', desiredStatus='STOPPED')['taskArns'])
    assert len(stopped) == 1
    task = ecs.describe_tasks(cluster='jobs', tasks=stopped, include=['TAGS'])['tasks'][0]
    assert task['containers'][0]['exitCode'] == 0
    assert task['group'] == 'scheduled-workers' and task['startedBy'] == 'scheduler-test'
    assert task['tags'] == [{'key': 'source', 'value': 'universal'}]
    result = json.loads((tmp_path / 'result.json').read_text())
    assert result['arguments'] == ['literal argument', 'attempt-1']
    context = result['context']
    assert context['SCHEDULE'] == arn and context['ATTEMPT'] == '1'
    assert len(context['EXECUTION']) == 16
    scheduled = datetime.strptime(context['TIME'], '%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=timezone.utc)
    assert scheduled <= datetime.now(timezone.utc)
    assert task['overrides']['containerOverrides'][0]['environment'] == [
        {'name': key, 'value': value} for key, value in context.items()]
    assert scheduler.get_schedule(Name='native')['Target']['Input'] == request['Target']['Input']
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))


def test_universal_ecs_validation_preserves_existing_schedule(emulator, tmp_path):
    endpoint, _, _, definition = native(emulator, tmp_path)
    scheduler = client(endpoint, 'scheduler')
    request = universal('existing', definition)
    request['State'] = 'DISABLED'
    scheduler.create_schedule(**request)
    original = describe(scheduler, Name='existing')
    invalid = [None, [], {}, {'TaskDefinition': 3}, {'taskDefinition': definition},
        {'TaskDefinition': definition, 'Unknown': True},
        {'TaskDefinition': definition, 'ClientToken': 'with space'},
        {'TaskDefinition': definition, 'Count': 0},
        {'TaskDefinition': definition, 'Count': '1'},
        {'TaskDefinition': definition, 'Overrides': []},
        {'TaskDefinition': definition, 'Overrides': {'ContainerOverrides': [
            {'Name': 'worker', 'Environment': [{'Name': 'SETTING', 'Value': 3}]}]}},
    ]
    for payload in invalid:
        bad = dict(request, Target=dict(request['Target'], Input=json.dumps(payload)))
        error('ValidationException', scheduler.update_schedule, **bad)
        assert describe(scheduler, Name='existing') == original
    missing = dict(request, Target=dict(request['Target']))
    missing['Target'].pop('Input')
    error('ValidationException', scheduler.update_schedule, **missing)
    assert describe(scheduler, Name='existing') == original


def test_universal_ecs_failed_admission_retries_and_dead_letters_resolved_request(emulator, tmp_path):
    endpoint, database, ecs, _ = native(emulator, tmp_path)
    scheduler, sqs = client(endpoint, 'scheduler'), client(endpoint, 'sqs')
    dead, dead_arn = queue(sqs, 'ecs-dead')
    request = universal('missing', 'absent:1', Group='attempt-<aws.scheduler.attempt-number>',
        Overrides={'ContainerOverrides': [{'Name': 'worker', 'Environment': [
            {'Name': 'SCHEDULE', 'Value': '<aws.scheduler.schedule-arn>'}]}]})
    request['Target'].update(DeadLetterConfig={'Arn': dead_arn}, RetryPolicy={'MaximumRetryAttempts': 1})
    arn = scheduler.create_schedule(**request)['ScheduleArn']
    result = messages(sqs, dead, wait=10)[0]
    payload = json.loads(result['Body'])
    assert payload['cluster'] == 'jobs' and payload['taskDefinition'] == 'absent:1'
    assert payload['group'] == 'attempt-2'
    assert payload['overrides']['containerOverrides'][0]['environment'] == [
        {'name': 'SCHEDULE', 'value': arn}]
    attrs = {key: value['StringValue'] for key, value in result['MessageAttributes'].items()}
    assert attrs['TARGET_ARN'] == TARGET and attrs['RETRY_ATTEMPTS'] == '1'
    assert attrs['EXHAUSTED_RETRY_CONDITION'] == 'MaximumRetryAttempts'
    assert not ecs.list_tasks(cluster='jobs')['taskArns']
    assert not ecs.list_tasks(cluster='jobs', desiredStatus='STOPPED')['taskArns']
    assert not (tmp_path / 'result.json').exists()
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
