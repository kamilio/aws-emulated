import json
import os
import shutil
import subprocess
from pathlib import Path

from test_stepfunctions import client, start, finished, wait_for_history
from test_stepfunctions_express import sync


def test_terraform_express_sync_async_versions_import_restart_destroy(emulator, tmp_path):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint)
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/stepfunctions-express', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    variables = ['-var=endpoint=' + endpoint]
    def run(*args, variables=variables):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *variables, *args[1:]],
            cwd=work, capture_output=True, text=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout
    def output():
        return {key: value['value'] for key, value in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    def expected(environment):
        return [{'value': n, 'environment': environment} for n in [1, 2, 3]]
    run('init', '-lockfile=readonly', variables=[])
    run('apply', '-auto-approve')
    resources = output()
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert api.describe_state_machine(stateMachineArn=resources['machine'])['type'] == 'EXPRESS'
    assert json.loads(sync(api, resources['alias'], {'values': [1, 2, 3]})['output']) == expected('development')
    assert json.loads(finished(api, start(api, resources['parent'], [1, 2, 3]))['output']) == expected('development')
    assert json.loads(finished(api, start(api, resources['sync_parent'], [1, 2, 3]))['output']) == {'values': expected('development'), 'childStatus': 'SUCCEEDED'}
    for address, identity in [('aws_sfn_state_machine.sync_parent', resources['sync_parent']), ('aws_sfn_state_machine.workflow', resources['machine']), ('aws_sfn_state_machine.parent', resources['parent']), ('aws_sfn_alias.live', resources['alias'])]:
        subprocess.run([terraform, 'state', 'rm', address], cwd=work, check=True, capture_output=True)
        run('import', address, identity)
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables.append('-var=environment=staging')
    run('apply', '-auto-approve')
    updated = output()
    assert updated['machine'] == resources['machine'] and updated['alias'] == resources['alias']
    assert updated['version'] != resources['version']
    assert {tag['key']: tag['value'] for tag in api.list_tags_for_resource(resourceArn=resources['machine'])['tags']} == {'Environment': 'local', 'Team': 'staging'}
    assert json.loads(sync(api, resources['version'], {'values': [1, 2, 3]})['output']) == expected('development')
    assert json.loads(sync(api, resources['alias'], {'values': [1, 2, 3]})['output']) == expected('staging')
    execution = start(api, resources['parent'], [1, 2, 3])
    wait_for_history(api, execution, 'TaskSubmitted')
    process.kill(); process.wait(timeout=15); process, _, _ = emulator(executable=binary)
    assert json.loads(finished(api, execution)['output']) == expected('staging')
    execution = start(api, resources['sync_parent'], [1, 2, 3])
    wait_for_history(api, execution, 'TaskStarted')
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    assert json.loads(finished(api, execution)['output']) == {'values': expected('staging'), 'childStatus': 'SUCCEEDED'}
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert output() == updated
    run('destroy', '-auto-approve')
    assert api.list_state_machines()['stateMachines'] == []
