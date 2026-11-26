import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

from test_ecs_runtime import runtime, docker, empty, wait as task_status
from test_ecs import client, start
from test_scheduler import wait

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Requires Docker and the official Lambda Python image')


@pytest.mark.parametrize('version', ['5.100.0', '6.70.0'])
def test_terraform_task_execution_overrides_replay_restart_and_cleanup(runtime, emulator, tmp_path, version):
    process, endpoint, _, owner = runtime
    ecs = client(endpoint)
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/ecs-task-execution', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if version != '6.70.0':
        main = work / 'main.tf'
        main.write_text(main.read_text().replace('= 6.70.0', '= ' + version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility') / (version + '.lock.hcl'), work / '.terraform.lock.hcl')
    variables = ['-var=endpoint=' + endpoint]

    def run(*args, variables=variables):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *variables, *args[1:]], cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    def task(environment):
        arns = json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work))['tasks']['value']
        assert len(arns) == 1
        doc = task_status(ecs, arns[0], 'RUNNING')
        native = doc['containers'][0]['runtimeId']
        assert doc['cpu'] == '256' and doc['memory'] == '128'
        limits = json.loads(docker('inspect', native))[0]['HostConfig']
        assert limits['Memory'] == 64*1024*1024 and limits['MemoryReservation'] == 32*1024*1024
        assert limits['NanoCpus'] == 250000000 and limits['CpuShares'] == 128
        assert wait(lambda: docker('logs', native).splitlines(), timeout=30)[0] == environment
        assert {v['key']: v['value'] for v in doc['tags']} == {'Component': 'standalone-job', 'Environment': environment}
        return arns[0], native

    run('init', '-lockfile=readonly', variables=[])
    run('apply', '-auto-approve')
    original, native = task('development')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert ecs.list_tasks(cluster='app')['taskArns'] == [original]
    process.kill(); process.wait(timeout=15); start(emulator)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert task('development') == (original, native)
    variables.append('-var=environment=staging')
    run('apply', '-auto-approve')
    updated, _ = task('staging')
    assert updated != original
    assert set(ecs.list_tasks(cluster='app')['taskArns']) == {original, updated}
    assert 'No changes' in run('plan', '-detailed-exitcode')
    for arn in [original, updated]: ecs.stop_task(cluster='app', task=arn)
    for arn in [original, updated]: task_status(ecs, arn, 'STOPPED')
    empty(owner)
    run('destroy', '-auto-approve')
    assert not ecs.list_clusters()['clusterArns']
