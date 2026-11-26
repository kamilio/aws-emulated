import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import requests
from test_instances import AMI, ec2_client, vm_tools, wait_application
from test_ebs_attachments import guest_disks, guest_request


def test_terraform_inline_ebs_import_root_growth_restart_and_destroy(emulator, vm_tools, tmp_path):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    qemu, qemu_img, image = vm_tools
    binary = os.environ.get('AWS_MOCK_EC2_BINARY')
    process, endpoint, database = emulator('--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}', executable=binary)
    api = ec2_client(endpoint)
    work = tmp_path/'ebs-inline'
    shutil.copytree('tests/terraform/ebs-inline', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    (tmp_path/'ebs-attachment').mkdir()
    shutil.copyfile('tests/terraform/ebs-attachment/user-data.sh', tmp_path/'ebs-attachment/user-data.sh')
    variables = ['-var=endpoint='+endpoint]
    def run(*args, variable=True):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color', *(variables if variable else [])], cwd=work, text=True, capture_output=True, timeout=240)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    def outputs():
        return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    run('init', '-lockfile=readonly', variable=False); run('apply', '-auto-approve')
    first = outputs(); iid, address = first['instance_id'], first['public_ip']; volumes = first['data_volumes']
    assert set(volumes) == {'/dev/sdf', '/dev/sdg'}
    session = requests.Session(); session.trust_env = False
    wait_application(address, api, iid)
    guest_disks(session, address, {volumes['/dev/sdf']: 10*1024**3, volumes['/dev/sdg']: 1024**3})
    for volume in volumes.values():
        guest_request(session, address, volume, 'format'); guest_request(session, address, volume, 'mount')
        guest_request(session, address, volume, 'write', value='inline Terraform volume '+volume)
        guest_request(session, address, volume, 'unmount')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    subprocess.run([terraform, 'state', 'rm', 'aws_instance.app'], cwd=work, check=True, capture_output=True)
    result = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, 'aws_instance.app', iid], cwd=work, text=True, capture_output=True, timeout=120)
    assert result.returncode == 0, result.stdout + result.stderr
    # The provider imports all root tags before it can distinguish default tags,
    # and user_data_replace_on_change is a Terraform preference absent from EC2.
    run('plan', '-out=import.tfplan')
    planned = json.loads(subprocess.check_output([terraform, 'show', '-json', 'import.tfplan'], cwd=work))
    for resource in planned['resource_changes']:
        change = resource['change']
        if change['actions'] == ['no-op']: continue
        assert resource['address'] == 'aws_instance.app' and change['actions'] == ['update'], resource
        before, after = change['before'], change['after']
        assert {key for key in before if before[key] != after.get(key)} <= {'root_block_device', 'user_data_replace_on_change'}, change
        assert after['user_data_replace_on_change'] is False
        previous, desired = before['root_block_device'][0], after['root_block_device'][0]
        assert {k: v for k, v in previous.items() if k != 'tags'} == {k: v for k, v in desired.items() if k != 'tags'}
        assert previous['tags'] == {'Environment': 'local'} and desired['tags'] == {}
    run('apply', '-auto-approve')
    assert outputs() == first
    root_tags = {v['Key']: v['Value'] for v in api.describe_volumes(VolumeIds=[first['volume_id']])['Volumes'][0]['Tags']}
    # Provider 6.70 sends DeleteTags for this imported default tag. EC2 must
    # honor it; the following plan is stable without an explicit root tag.
    assert root_tags == {}
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=root_size=9']
    run('apply', '-auto-approve'); assert outputs() == first
    assert api.describe_volumes(VolumeIds=[first['volume_id']])['Volumes'][0]['Size'] == 9
    guest_disks(session, address, {volumes['/dev/sdf']: 10*1024**3, volumes['/dev/sdg']: 1024**3})
    assert 'No changes' in run('plan', '-detailed-exitcode')
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    wait_application(address, api, iid)
    for volume in volumes.values():
        guest_request(session, address, volume, 'mount')
        assert guest_request(session, address, volume, 'read')['value'] == 'inline Terraform volume '+volume
        guest_request(session, address, volume, 'unmount')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert not api.describe_volumes()['Volumes']
    assert not list(database.with_suffix('.ec2').iterdir())
