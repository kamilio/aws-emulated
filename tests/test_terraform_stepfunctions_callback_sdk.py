import json
import os
import shutil
import subprocess
from pathlib import Path

from test_stepfunctions import client, start, finished, wait_for_history


def test_terraform_callback_sdk_versions_import_restart_destroy(emulator, tmp_path):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint)
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/stepfunctions-callback-sdk', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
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
        assert json.loads(finished(api, execution)['output']) == {'value': {'order': 42}, 'environment': environment}
    verify(start(api, resources['alias'], {'order': 42}), 'development')
    for address, identity in [('aws_sfn_state_machine.worker', resources['worker']), ('aws_sfn_state_machine.parent', resources['parent']), ('aws_sfn_alias.live', resources['alias'])]:
        subprocess.run([terraform, 'state', 'rm', address], cwd=work, check=True, capture_output=True)
        run('import', address, identity)
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables.append('-var=environment=staging')
    run('apply', '-auto-approve')
    updated = output()
    assert updated['parent'] == resources['parent'] and updated['alias'] == resources['alias']
    assert updated['version'] != resources['version']
    verify(start(api, resources['version'], {'order': 42}), 'development')
    execution = start(api, resources['alias'], {'order': 42})
    wait_for_history(api, execution, 'TaskSubmitted')
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    verify(execution, 'staging')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert output() == updated
    run('destroy', '-auto-approve')
    assert api.list_state_machines()['stateMachines'] == []
