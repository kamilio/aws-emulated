import json
import shutil
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

from test_scheduler import boot, describe
from test_sns import client, messages


def test_terraform_scheduler_import_update_delivery_restart_destroy(emulator, tmp_path):
    process, endpoint, _ = boot(emulator)
    api, sqs = client(endpoint, 'scheduler'), client(endpoint, 'sqs')
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/scheduler', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    variables = ['-var=endpoint=' + endpoint]

    def run(*args, variables=variables):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *variables, *args[1:]], cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    def output():
        return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}

    run('init', '-lockfile=readonly', variables=[])
    run('apply', '-auto-approve')
    resources = output()
    assert 'No changes' in run('plan', '-detailed-exitcode')
    for address, identity in [('aws_scheduler_schedule_group.jobs', 'scheduled-jobs'), ('aws_scheduler_schedule.work', 'scheduled-jobs/hourly-work')]:
        subprocess.run([terraform, 'state', 'rm', address], cwd=work, capture_output=True, check=True)
        run('import', address, identity)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=enabled=true', '-var=environment=staging']
    run('apply', '-auto-approve')
    body = json.loads(messages(sqs, resources['queue'], wait=5)[0]['Body'])
    assert body == {'environment': 'staging', 'schedule': resources['schedule'], 'attempt': '1'}
    assert 'No changes' in run('plan', '-detailed-exitcode')
    before = describe(api, Name='hourly-work', GroupName='scheduled-jobs')
    process.kill(); process.wait(timeout=15); boot(emulator)
    assert describe(api, Name='hourly-work', GroupName='scheduled-jobs') == before
    assert output() == resources and 'No changes' in run('plan', '-detailed-exitcode')
    assert not sqs.receive_message(QueueUrl=resources['queue']).get('Messages')
    start = datetime.fromtimestamp(int(time.time()) + 10, timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    variables.append('-var=start_date=' + start)
    run('apply', '-auto-approve')
    assert json.loads(messages(sqs, resources['queue'], wait=15)[0]['Body']) == body
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert not api.list_schedules()['Schedules']
    assert [v['Name'] for v in api.list_schedule_groups()['ScheduleGroups']] == ['default']
    assert not sqs.list_queues().get('QueueUrls')
