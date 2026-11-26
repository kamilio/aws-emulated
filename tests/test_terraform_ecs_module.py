import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_ecs import client, start
from test_ecs_runtime import runtime, docker, empty
from test_ecs_services import settled
from test_ecs_logs import events, until
from test_logs import client as logs_client

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Set AWS_MOCK_TEST_ECS=1 with a reachable Docker daemon')


def test_published_ecs_module_native_service_update_import_restart_destroy(runtime, emulator, tmp_path):
    process, endpoint, database, owner = runtime
    # Module-created task roles need an endpoint reachable from Docker.
    if not os.environ.get('AWS_MOCK_TEST_ECS_HOST'):
        pytest.skip('Set AWS_MOCK_TEST_ECS_HOST to the emulator address reachable from Docker')
    process.kill(); process.wait(timeout=15)
    process, _, _ = emulator('--endpoint', endpoint.replace('127.0.0.1', os.environ['AWS_MOCK_TEST_ECS_HOST']))
    api = client(endpoint)
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/ecs-module', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    variables = ['-var=endpoint=' + endpoint]
    def run(*args):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *args[1:]], cwd=work, text=True, capture_output=True, timeout=240)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout
    def output():
        return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    def task():
        arns = api.list_tasks(cluster='local-module', serviceName='app')['taskArns']
        tasks = api.describe_tasks(cluster='local-module', tasks=arns, include=['TAGS'])['tasks']
        assert len(tasks) == 1
        return tasks[0]
    run('init', '-lockfile=readonly')
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    first = output(); original = task()
    assert original['healthStatus'] == 'HEALTHY'
    assert docker('exec', original['containers'][0]['runtimeId'], 'python3', '-c', "import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8080').status)").strip() == '200'
    variables += ['-var=environment=staging']
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    updated = task(); after = output()
    assert after['service_arn'] == first['service_arn']
    assert updated['taskArn'] != original['taskArn']
    assert updated['taskDefinitionArn'] == after['definition_arn']
    assert updated['healthStatus'] == 'HEALTHY'
    assert docker('exec', updated['containers'][0]['runtimeId'], 'printenv', 'ENVIRONMENT').strip() == 'staging'
    tags = {v['key']: v['value'] for v in updated['tags']}
    assert tags['aws:ecs:clusterName'] == 'local-module'
    assert tags['aws:ecs:serviceName'] == 'app'
    assert tags['Environment'] == 'staging'
    logs = logs_client(endpoint); group = '/aws/ecs/app/app'
    until(lambda: any(v['message'].strip() == 'staging' for v in events(logs, group)))
    records = events(logs, group)
    process.kill(); process.wait(timeout=15); start(emulator)
    settled(api, 'app', cluster='local-module')
    assert task()['containers'][0]['runtimeId'] == updated['containers'][0]['runtimeId']
    assert task()['tags'] == updated['tags']
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    address = 'module.service.aws_ecs_service.this[0]'
    subprocess.run([terraform, 'state', 'rm', address], cwd=work, check=True, capture_output=True)
    run('import', *variables, address, 'local-module/app')
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    # The published module defaults force_new_deployment=true; restoring this
    # provider-only value after import intentionally rolls the service.
    imported = task()
    assert imported['taskArn'] != updated['taskArn']
    assert imported['taskDefinitionArn'] == updated['taskDefinitionArn']
    assert imported['healthStatus'] == 'HEALTHY'
    assert {v['key']: v['value'] for v in imported['tags']} == tags
    assert docker('exec', imported['containers'][0]['runtimeId'], 'printenv', 'ENVIRONMENT').strip() == 'staging'
    assert {v['eventId'] for v in records} <= {v['eventId'] for v in events(logs, group)}
    run('destroy', '-auto-approve', *variables)
    empty(owner)
    assert not api.list_clusters()['clusterArns']
    assert not logs.describe_log_groups()['logGroups']
