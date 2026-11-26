import json
import os
import shutil
import subprocess
from pathlib import Path

from test_stepfunctions import client, start, finished, wait_for_history
from test_sns import client as service, messages


def test_terraform_map_parallel_versions_import_update_restart_destroy(emulator, tmp_path):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_TERRAFORM_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/stepfunctions-branches', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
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
        result = json.loads(finished(api, execution)['output'])
        expected = [dict(index=i, order=value, environment=environment) for i, value in enumerate([42, 77, 91])]
        assert result['summary'] == {'environment': environment}
        assert [{key: value for key, value in item.items() if key != 'delivery'} for item in result['orders']] == expected
        assert all(item['delivery']['id'] for item in result['orders'])
        received = messages(sqs, resources['queue'], count=3, wait=5)
        assert sorted((json.loads(message['Body']) for message in received), key=lambda item: item['index']) == expected
        assert messages(sqs, resources['queue'], wait=1) == []
    verify(start(api, resources['alias'], {'orders': [42, 77, 91]}), 'development')
    for address, identity in [('aws_sfn_state_machine.workflow', resources['machine']), ('aws_sfn_alias.live', resources['alias'])]:
        subprocess.run([terraform, 'state', 'rm', address], cwd=work, check=True, capture_output=True)
        run('import', address, identity)
    run('apply', '-auto-approve')  # Restore the provider's local publish flag after import.
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables.extend(['-var=environment=staging', '-var=concurrency=1'])
    run('apply', '-auto-approve')
    updated = output()
    assert updated['machine'] == resources['machine'] and updated['alias'] == resources['alias']
    assert updated['version'] != resources['version']
    verify(start(api, resources['version'], {'orders': [42, 77, 91]}), 'development')
    execution = start(api, resources['alias'], {'orders': [42, 77, 91]})
    wait_for_history(api, execution, 'WaitStateEntered')
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    verify(execution, 'staging')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert output() == updated
    run('destroy', '-auto-approve')
    assert api.list_state_machines()['stateMachines'] == []
    assert sqs.list_queues().get('QueueUrls', []) == []
