import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import requests

from test_autoscaling import wait_for
from test_cloudwatch_metrics import client as cloudwatch
from test_ec2_metrics import binary, points, ready, sample
from test_instances import AMI, ec2_client, vm_tools
from test_discovered_logs import services


@pytest.mark.parametrize('independent', [False, True], ids=['combined', 'independent'])
@pytest.mark.parametrize('version', ['5.100.0', '6.70.0', '6.74.0'])
def test_terraform_monitoring_update_import_restart_destroy(emulator, vm_tools, tmp_path, version, independent, services):
    qemu, qemu_img, image = vm_tools
    selected = binary()
    arguments = ()
    if independent:
        cp, ce, _ = services('cloudwatch')
        selected = os.environ.get('AWS_MOCK_EC2_BINARY')
        if not selected: pytest.skip('Set AWS_MOCK_EC2_BINARY')
        arguments = ('--service-endpoints', str(tmp_path / 'endpoints.json'))
    process, endpoint, database = emulator('--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}', *arguments, executable=selected)
    ec2, cw = ec2_client(endpoint), cloudwatch(ce if independent else endpoint)
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/ec2-metrics', work)
    if version != '6.70.0':
        path = work / 'main.tf'; path.write_text(path.read_text().replace('= 6.70.0', '= ' + version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility') / (version + '.lock.hcl'), work / '.terraform.lock.hcl')
    terraform = str(Path('.tools/terraform').resolve())
    variables = ['-var=endpoint=' + endpoint]
    def run(*args, configured=True):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *(variables if configured else []), *args[1:]], cwd=work, capture_output=True, text=True, timeout=300)
        assert result.returncode == 0, (result.stdout + result.stderr)[-12000:]
        return result.stdout
    def output():
        return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    run('init', '-lockfile=readonly', configured=False)
    run('apply', '-auto-approve')
    original = output(); iid = original['instance_id']
    instance = ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]
    assert instance['Monitoring']['State'] == 'disabled'
    session = requests.Session(); session.trust_env = False
    first = ready(session, instance)
    wait_for(lambda: sample(database, iid), lambda v: v and v['period'] == 300)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables.append('-var=monitoring=true')
    run('apply', '-auto-approve')
    assert output() == original
    assert ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]['Monitoring']['State'] == 'enabled'
    wait_for(lambda: sample(database, iid), lambda v: v and v['period'] == 60)
    wait_for(lambda: points(cw, iid, 'CPUUtilization'), bool, timeout=100)
    assert ready(session, instance)['boot'] == first['boot']  # Monitoring changes do not reboot.
    assert 'No changes' in run('plan', '-detailed-exitcode')
    subprocess.run([terraform, 'state', 'rm', 'aws_instance.app'], cwd=work, check=True, capture_output=True)
    run('import', 'aws_instance.app', iid)
    # This is provider-only configuration and cannot be recovered from EC2 import.
    run('plan', '-out=import.tfplan')
    planned = json.loads(subprocess.check_output([terraform, 'show', '-json', 'import.tfplan'], cwd=work))
    changes = [r for r in planned['resource_changes'] if r['change']['actions'] != ['no-op']]
    for resource in changes:
        change = resource['change']
        assert resource['address'] == 'aws_instance.app' and change['actions'] == ['update'], resource
        assert change['after']['user_data_replace_on_change'] is False
        assert {k for k in change['before'] if change['before'][k] != change['after'].get(k)} <= {'user_data_replace_on_change'}, change
    if changes: run('apply', '-auto-approve')
    assert output() == original
    assert ready(session, instance)['boot'] == first['boot']
    assert 'No changes' in run('plan', '-detailed-exitcode')
    process.kill(); process.wait(timeout=10); emulator(executable=selected)
    if independent:
        cp.kill(); cp.wait(timeout=10); services('cloudwatch')
    second = ready(session, instance)
    assert second['boot'] != first['boot']
    wait_for(lambda: sample(database, iid), lambda v: v and v['boot'] == second['boot'] and v['period'] == 60)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables[-1] = '-var=monitoring=false'
    run('apply', '-auto-approve')
    assert output() == original
    wait_for(lambda: sample(database, iid), lambda v: v and v['period'] == 300)
    assert ready(session, instance)['boot'] == second['boot']
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert not ec2.describe_volumes()['Volumes'] and not ec2.describe_network_interfaces()['NetworkInterfaces']
    assert not list(database.with_suffix('.ec2').iterdir())
    session.close()
