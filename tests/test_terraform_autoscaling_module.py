import json
import shutil
import subprocess
from pathlib import Path

from test_autoscaling import client, wait_for
from test_autoscaling_refresh import start
from test_instances import AMI, ec2_client, vm_tools, wait_application


def test_published_module_defaults_rolling_refresh_scale_import_restart_destroy(emulator, vm_tools, tmp_path):
    qemu, qemu_img, image = vm_tools
    process, endpoint, database = start(emulator, '--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}')
    ec2, api = ec2_client(endpoint), client(endpoint)
    work = tmp_path / 'terraform'; shutil.copytree('tests/terraform/autoscaling-module', work)
    terraform = str(Path('.tools/terraform').resolve())
    variables = ['-var=endpoint=' + endpoint]
    def run(*args):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *args[1:]], cwd=work, text=True, capture_output=True, timeout=240)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout
    def output(): return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    def members(n):
        return wait_for(lambda: api.describe_auto_scaling_groups(AutoScalingGroupNames=['local-module-workers'])['AutoScalingGroups'][0]['Instances'], lambda rows: len(rows) == n and all(m['LifecycleState'] == 'InService' for m in rows), timeout=180)
    def application(iid):
        instance = ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]
        assert instance['Monitoring']['State'] == 'enabled'  # Published module default.
        assert instance['MetadataOptions']['HttpTokens'] == 'required'
        assert instance['IamInstanceProfile']['Arn'].startswith('arn:aws:iam::000000000000:instance-profile/')
        return wait_application(instance['PublicIpAddress'], ec2, iid).strip()
    run('init', '-lockfile=readonly'); run('apply', '-auto-approve', *variables)
    first = output(); original = members(1)[0]['InstanceId']
    assert application(original) == 'original'
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    variables += ['-var=greeting=replacement', '-var=capacity=2']
    run('apply', '-auto-approve', *variables)
    changed = output(); assert changed['template_id'] == first['template_id'] and changed['version'] == first['version'] + 1
    def refreshes(): return api.describe_instance_refreshes(AutoScalingGroupName=changed['group_name'])['InstanceRefreshes']
    wait_for(refreshes, lambda rows: rows and rows[0]['Status'] == 'Successful', timeout=180)
    current = members(2); ids = {m['InstanceId'] for m in current}
    assert original not in ids
    for iid in ids: assert application(iid) == 'replacement'
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    process.kill(); process.wait(timeout=10); start(emulator)
    assert {m['InstanceId'] for m in members(2)} == ids
    for iid in ids: assert application(iid) == 'replacement'
    assert refreshes()[0]['Status'] == 'Successful'
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    address = 'module.workers.aws_autoscaling_group.this[0]'
    subprocess.run([terraform, 'state', 'rm', address], cwd=work, check=True, capture_output=True)
    run('import', *variables, address, changed['group_name'])
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    assert {m['InstanceId'] for m in members(2)} == ids
    variables[-1] = '-var=capacity=1'
    run('apply', '-auto-approve', *variables)
    remaining = members(1)[0]['InstanceId']; assert remaining in ids and application(remaining) == 'replacement'
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    run('destroy', '-auto-approve', *variables)
    assert not api.describe_auto_scaling_groups()['AutoScalingGroups']
    assert not ec2.describe_volumes()['Volumes'] and not ec2.describe_network_interfaces()['NetworkInterfaces']
    assert not list(database.with_suffix('.ec2').iterdir())
