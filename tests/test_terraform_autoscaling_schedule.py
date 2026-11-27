import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_autoscaling import client
from test_instances import ec2_client
from test_autoscaling_schedules import actions


@pytest.mark.parametrize('version', ['5.100.0', '6.70.0', '6.74.0'])
def test_terraform_schedule_import_update_restart_destroy(emulator, tmp_path, version):
    binary = os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint)
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/autoscaling-schedule', work)
    if version != '6.70.0':
        path = work / 'main.tf'; path.write_text(path.read_text().replace('= 6.70.0', '= ' + version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility') / (version + '.lock.hcl'), work / '.terraform.lock.hcl')
    variables = ['-var=endpoint=' + endpoint]
    def run(*args, configured=True):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *(variables if configured else []), *args[1:]], cwd=work, text=True, capture_output=True, timeout=300)
        assert result.returncode == 0, (result.stdout + result.stderr)[-12000:]
        return result.stdout
    def output():
        return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    run('init', '-lockfile=readonly', configured=False)
    run('apply', '-auto-approve')
    values = output()
    assert values['arn'] == actions(api)[0]['ScheduledActionARN']
    assert 'No changes' in run('plan', '-detailed-exitcode')
    subprocess.run([terraform, 'state', 'rm', 'aws_autoscaling_schedule.workday'], cwd=work, check=True, capture_output=True)
    run('import', 'aws_autoscaling_schedule.workday', values['group'] + '/' + values['name'])
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=capacity=2', '-var=maximum=-1', '-var=zone=Asia/Tokyo', '-var=recurrence=0 9 * * MON-FRI']
    run('apply', '-auto-approve')
    assert output() == values
    row = actions(api)[0]
    assert row['DesiredCapacity'] == 2 and row['TimeZone'] == 'Asia/Tokyo'
    assert 'MaxSize' not in row and row['Recurrence'] == '0 9 * * MON-FRI'
    assert 'No changes' in run('plan', '-detailed-exitcode')
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    api = client(endpoint)
    assert actions(api)[0] == row
    assert 'No changes' in run('plan', '-detailed-exitcode')
    api.delete_scheduled_action(AutoScalingGroupName=values['group'], ScheduledActionName=values['name'])
    run('apply', '-auto-approve')
    assert actions(api)[0]['ScheduledActionARN'] != values['arn']
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert not actions(api) and not api.describe_auto_scaling_groups()['AutoScalingGroups']
    assert not ec2_client(endpoint).describe_vpcs(Filters=[{'Name':'is-default','Values':['false']}])['Vpcs']
