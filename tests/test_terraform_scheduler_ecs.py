import json
import os
import shutil
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

import pytest

from test_ecs_runtime import runtime, docker, empty, wait as task_status
from test_scheduler import boot, wait
from test_sns import client

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Requires Docker and the official Lambda Python image')


def test_terraform_scheduler_ecs_runs_tasks_imports_updates_restarts_and_destroys(runtime, emulator, tmp_path):
    process, endpoint, _, owner = runtime
    ecs, api = client(endpoint, 'ecs'), client(endpoint, 'scheduler')
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/scheduler-ecs', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    variables = ['-var=endpoint=' + endpoint]

    def run(*args, variables=variables):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *variables, *args[1:]], cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    def jobs(expected):
        arns = wait(lambda: (v if len(v := ecs.list_tasks(cluster='app')['taskArns']) == expected else None), timeout=30)
        result = {}
        for arn in arns:
            doc = task_status(ecs, arn, 'RUNNING')
            native = doc['containers'][0]['runtimeId']
            tags = {v['key']: v['value'] for v in doc['tags']}
            assert tags['Component'] == 'scheduled-job' and doc['group'] == 'scheduled-jobs'
            assert wait(lambda: docker('logs', native).splitlines(), timeout=30)[0] == tags['Environment']
            assert docker('exec', native, 'python3', '-c', "import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8080').status)").strip() == '200'
            result[arn] = native
        return result

    run('init', '-lockfile=readonly', variables=[])
    run('apply', '-auto-approve')
    assert not ecs.list_tasks(cluster='app')['taskArns']
    subprocess.run([terraform, 'state', 'rm', 'aws_scheduler_schedule.job'], cwd=work, capture_output=True, check=True)
    run('import', 'aws_scheduler_schedule.job', 'default/ecs-job')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables.append('-var=enabled=true')
    run('apply', '-auto-approve')
    first = jobs(2)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    process.kill(); process.wait(timeout=15); boot(emulator)
    assert jobs(2) == first
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables.append('-var=environment=staging')
    start = datetime.fromtimestamp(int(time.time()) + 10, timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    variables.append('-var=start_date=' + start)
    run('apply', '-auto-approve')
    all_jobs = jobs(4)
    assert first.items() <= all_jobs.items()
    assert 'No changes' in run('plan', '-detailed-exitcode')
    for arn in all_jobs: ecs.stop_task(cluster='app', task=arn)
    for arn in all_jobs: task_status(ecs, arn, 'STOPPED')
    empty(owner)
    run('destroy', '-auto-approve')
    assert not api.list_schedules()['Schedules'] and not ecs.list_clusters()['clusterArns']
