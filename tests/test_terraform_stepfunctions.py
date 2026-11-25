import json
import shutil
import subprocess
from pathlib import Path

import pytest
from test_stepfunctions import client, start, finished
from test_sns import client as service, messages


def test_terraform_workflow_versions_aliases_import_update_restart_and_destroy(emulator, tmp_path):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    process, endpoint, _ = emulator(); api, sqs = client(endpoint), service(endpoint, 'sqs')
    work = tmp_path / 'terraform'; shutil.copytree('tests/terraform/stepfunctions', work)
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color'], cwd=work, text=True, capture_output=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    run('init', '-lockfile=readonly'); variables = ['-var=endpoint=' + endpoint]
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    outputs = {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    finished(api, start(api, outputs['alias_arn'], {'order': 1}))
    assert json.loads(messages(sqs, outputs['queue_url'], wait=5)[0]['Body']) == {'input': {'order': 1}, 'environment': 'development'}
    for resource, identity in [('aws_sfn_state_machine.workflow', outputs['machine_arn']), ('aws_sfn_alias.live', outputs['alias_arn'])]:
        subprocess.run([terraform, 'state', 'rm', resource], cwd=work, check=True, capture_output=True, timeout=30)
        result = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, resource, identity], cwd=work, text=True, capture_output=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
    # The provider's import defaults its local-only publish flag to false.
    # One apply restores publish=true; DescribeStateMachine cannot supply it.
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    variables += ['-var=environment=staging']
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    finished(api, start(api, outputs['alias_arn'], {'order': 2}))
    assert json.loads(messages(sqs, outputs['queue_url'], wait=5)[0]['Body']) == {'input': {'order': 2}, 'environment': 'staging'}
    assert {tag['key']: tag['value'] for tag in api.list_tags_for_resource(resourceArn=outputs['machine_arn'])['tags']} == {'ManagedBy': 'Terraform', 'Environment': 'staging'}
    process.kill(); process.wait(timeout=10); emulator()
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    assert messages(sqs, outputs['queue_url'], wait=1) == []
    run('destroy', '-auto-approve', *variables)
    assert api.list_state_machines()['stateMachines'] == []
