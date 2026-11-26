import json
import os
import shutil
import subprocess
from pathlib import Path

from test_stepfunctions import client, start, finished
from test_stepfunctions_callbacks import receive
from test_sns import client as service, messages


def test_terraform_callback_worker_versions_import_restart_destroy(emulator, tmp_path):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_TERRAFORM_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/stepfunctions-callbacks', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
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
    def work_item(execution, environment):
        item = receive(sqs, resources['queue'])[0]
        assert item['environment'] == environment and item['value'] == {'order': 42}
        api.send_task_heartbeat(taskToken=item['token'])
        api.send_task_success(taskToken=item['token'], output='{"accepted":true}')
        assert json.loads(finished(api, execution)['output']) == {'order': 42, 'result': {'accepted': True}}
    work_item(start(api, resources['alias'], {'order': 42}), 'development')
    for address, identity in [('aws_sfn_state_machine.workflow', resources['machine']), ('aws_sfn_alias.live', resources['alias'])]:
        subprocess.run([terraform, 'state', 'rm', address], cwd=work, check=True, capture_output=True)
        run('import', address, identity)
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables.extend(['-var=environment=staging', '-var=heartbeat=20'])
    run('apply', '-auto-approve')
    updated = output()
    assert updated['machine'] == resources['machine'] and updated['alias'] == resources['alias']
    assert updated['version'] != resources['version']
    work_item(start(api, resources['version'], {'order': 42}), 'development')
    execution = start(api, resources['alias'], {'order': 42})
    item = receive(sqs, resources['queue'])[0]
    assert item['environment'] == 'staging'
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    api.send_task_heartbeat(taskToken=item['token'])
    api.send_task_success(taskToken=item['token'], output='["after restart"]')
    assert json.loads(finished(api, execution)['output']) == {'order': 42, 'result': ['after restart']}
    assert messages(sqs, resources['queue'], wait=1) == []
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert output() == updated
    run('destroy', '-auto-approve')
    assert api.list_state_machines()['stateMachines'] == []
    assert sqs.list_queues().get('QueueUrls', []) == []
