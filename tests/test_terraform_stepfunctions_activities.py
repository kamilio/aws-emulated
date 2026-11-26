import json
import os
import shutil
import subprocess
from pathlib import Path

from test_stepfunctions import start, finished, history
from test_stepfunctions_activities import client


def test_terraform_activity_workers_versions_import_restart_destroy(emulator, tmp_path):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint)
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/stepfunctions-activities', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    variables = ['-var=endpoint=' + endpoint]
    def run(*args, variables=variables):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *variables, *args[1:]],
            cwd=work, capture_output=True, text=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout
    def output():
        return {key: value['value'] for key, value in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    run('init', '-lockfile=readonly', variables=[])
    run('apply', '-auto-approve')
    resources = output()
    assert 'No changes' in run('plan', '-detailed-exitcode')
    def verify(execution, environment):
        for expected in [1, 2, 3]:
            job = api.get_activity_task(activityArn=resources['activity'], workerName='terraform-test')
            value = json.loads(job['input'])
            assert value == {'value': expected, 'environment': environment}
            api.send_task_heartbeat(taskToken=job['taskToken'])
            api.send_task_success(taskToken=job['taskToken'], output=json.dumps(dict(value, doubled=expected*2)))
        assert json.loads(finished(api, execution)['output']) == [dict(value=i, environment=environment, doubled=i*2) for i in [1, 2, 3]]
    verify(start(api, resources['alias'], [1, 2, 3]), 'development')
    for address, identity in [('aws_sfn_activity.work', resources['activity']), ('aws_sfn_state_machine.workflow', resources['machine']), ('aws_sfn_alias.live', resources['alias'])]:
        subprocess.run([terraform, 'state', 'rm', address], cwd=work, check=True, capture_output=True)
        run('import', address, identity)
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables.append('-var=environment=staging')
    run('apply', '-auto-approve')
    updated = output()
    assert updated['activity'] == resources['activity'] and updated['alias'] == resources['alias']
    assert updated['version'] != resources['version']
    assert {tag['key']: tag['value'] for tag in api.list_tags_for_resource(resourceArn=resources['activity'])['tags']} == {'Environment': 'local', 'Team': 'staging'}
    verify(start(api, resources['version'], [1, 2, 3]), 'development')
    execution = start(api, resources['alias'], [9])
    job = api.get_activity_task(activityArn=resources['activity'])
    assert json.loads(job['input']) == {'value': 9, 'environment': 'staging'}
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    api.send_task_heartbeat(taskToken=job['taskToken'])
    api.send_task_success(taskToken=job['taskToken'], output='"after restart"')
    assert json.loads(finished(api, execution)['output']) == ['after restart']
    assert [event['type'] for event in history(api, execution)].count('ActivityStarted') == 1
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert output() == updated
    run('destroy', '-auto-approve')
    assert api.list_state_machines()['stateMachines'] == []
    assert api.list_activities()['activities'] == []
