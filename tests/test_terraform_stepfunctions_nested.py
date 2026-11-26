import json
import os
import shutil
import subprocess
from pathlib import Path

from test_stepfunctions import client, start, finished, wait_for_history
from test_sns import client as service, messages


def test_terraform_nested_versions_import_update_restart_destroy(emulator, tmp_path):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_TERRAFORM_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/stepfunctions-nested', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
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
    def verify(execution, environment, count=3):
        expected = [dict(value=value, environment=environment) for value in [42, 77, 91][:count]]
        assert json.loads(finished(api, execution)['output']) == expected
        received = messages(sqs, resources['queue'], count=count, wait=5)
        assert sorted((json.loads(message['Body']) for message in received), key=lambda item: item['value']) == expected
        assert messages(sqs, resources['queue'], wait=1) == []
    verify(start(api, resources['parent_version'], [42, 77, 91]), 'development')
    for address, identity in [('aws_sfn_state_machine.child', resources['child']),
                              ('aws_sfn_state_machine.parent', resources['parent']), ('aws_sfn_alias.child', resources['child_alias'])]:
        subprocess.run([terraform, 'state', 'rm', address], cwd=work, check=True, capture_output=True)
        run('import', address, identity)
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables.append('-var=environment=staging')
    run('apply', '-auto-approve')
    updated = output()
    assert updated['parent'] == resources['parent'] and updated['child_alias'] == resources['child_alias']
    assert updated['child_version'] != resources['child_version']
    old = start(api, resources['child_version'], 42)
    assert json.loads(finished(api, old)['output']) == {'value': 42, 'environment': 'development'}
    assert json.loads(messages(sqs, resources['queue'], wait=3)[0]['Body']) == {'value': 42, 'environment': 'development'}
    execution = start(api, resources['parent_version'], [42, 77, 91])
    wait_for_history(api, execution, 'TaskSubmitted')
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    verify(execution, 'staging')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert output() == updated
    run('destroy', '-auto-approve')
    assert api.list_state_machines()['stateMachines'] == []
    assert sqs.list_queues().get('QueueUrls', []) == []
