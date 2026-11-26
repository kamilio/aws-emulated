import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import requests
from test_instances import AMI, ec2_client, vm_tools, wait_application
from test_ebs_attachments import guest_disks, guest_request


def test_terraform_volume_attachment_import_resize_replace_restart_destroy(emulator, vm_tools, tmp_path):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    qemu, qemu_img, image = vm_tools
    binary = os.environ.get('AWS_MOCK_EC2_BINARY')
    process, endpoint, database = emulator('--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}', executable=binary)
    api = ec2_client(endpoint)
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/ebs-attachment', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    variables = ['-var=endpoint=' + endpoint]
    def run(*args, variable=True):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color', *(variables if variable else [])], cwd=work, text=True, capture_output=True, timeout=240)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    def outputs():
        return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    run('init', '-lockfile=readonly', variable=False)
    run('apply', '-auto-approve')
    first = outputs(); volume = first['data_volume_id']; iid = first['instance_id']; address = first['public_ip']
    session = requests.Session(); session.trust_env = False
    wait_application(address, api, iid)
    guest_disks(session, address, {volume: 1024**3})
    guest_request(session, address, volume, 'format')
    guest_request(session, address, volume, 'mount')
    guest_request(session, address, volume, 'write', value='Terraform persistent application data')
    guest_request(session, address, volume, 'unmount')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    subprocess.run([terraform, 'state', 'rm', 'aws_volume_attachment.data'], cwd=work, capture_output=True, check=True)
    result = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, 'aws_volume_attachment.data', f'/dev/sdf:{volume}:{iid}'], cwd=work, text=True, capture_output=True, timeout=120)
    assert result.returncode == 0, result.stdout + result.stderr
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=volume_size=2', '-var=device=/dev/sdg']
    run('apply', '-auto-approve')
    assert outputs() == first
    guest_disks(session, address, {volume: 2*1024**3})
    assert api.describe_volumes(VolumeIds=[volume])['Volumes'][0]['Attachments'][0]['Device'] == '/dev/sdg'
    guest_request(session, address, volume, 'mount')
    assert guest_request(session, address, volume, 'read')['value'] == 'Terraform persistent application data'
    guest_request(session, address, volume, 'unmount')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    wait_application(address, api, iid)
    guest_disks(session, address, {volume: 2*1024**3})
    guest_request(session, address, volume, 'mount')
    assert guest_request(session, address, volume, 'read')['value'] == 'Terraform persistent application data'
    guest_request(session, address, volume, 'unmount')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert not api.describe_volumes()['Volumes']
    assert not list(database.with_suffix('.ec2').iterdir())
