import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_instances import ec2_client, vm_tools, wait_application
from test_sns import client


@pytest.mark.parametrize('version', ['5.100.0', '6.70.0', '6.74.0'])
def test_terraform_image_copy_across_regions_boot_update_restart_destroy(emulator, vm_tools, tmp_path, version):
    qemu, qemu_img, image = vm_tools
    binary = os.environ.get('AWS_MOCK_EC2_BINARY')
    process, endpoint, database = emulator('--qemu', qemu, '--qemu-img', qemu_img, executable=binary)
    east, west = ec2_client(endpoint), client(endpoint, 'ec2', region='us-west-2')
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/ami-copy', work)
    if version != '6.70.0':
        path = work / 'main.tf'; path.write_text(path.read_text().replace('= 6.70.0', '= ' + version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility') / (version + '.lock.hcl'), work / '.terraform.lock.hcl')
    variables = ['-var=endpoint=' + endpoint]
    def run(*args, configured=True):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *args[1:], *(variables if configured else [])], cwd=work, text=True, capture_output=True, timeout=300)
        assert result.returncode == 0, (result.stdout + result.stderr)[-12000:]
        return result.stdout
    def outputs():
        return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    run('init', '-lockfile=readonly', configured=False)
    run('apply', '-auto-approve', '-target=aws_ebs_volume.source')
    root = database.with_suffix('.ec2')
    target = root / outputs()['source'] / 'volume.qcow2'
    target.unlink()
    subprocess.run([qemu_img, 'convert', '-f', 'qcow2', '-O', 'qcow2', str(image), str(target)], check=True, capture_output=True)
    subprocess.run([qemu_img, 'resize', str(target), '8G'], check=True, capture_output=True)
    run('apply', '-auto-approve')
    values = outputs()
    assert values['images'] == [values['image']]
    source = east.describe_images()['Images'][0]
    copied = west.describe_images(ImageIds=[values['image']])['Images'][0]
    assert copied['SourceImageId'] == source['ImageId'] and copied['SourceImageRegion'] == 'us-east-1'
    assert copied['BlockDeviceMappings'][0]['Ebs']['SnapshotId'] != source['BlockDeviceMappings'][0]['Ebs']['SnapshotId']
    payload = wait_application(values['address'], west, values['instance'])
    assert payload.startswith('Terraform launched a real Linux application')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=label=updated']
    run('apply', '-auto-approve')
    assert outputs() == values
    copied = west.describe_images(ImageIds=[values['image']])['Images'][0]
    assert copied['Description'] == 'updated'
    assert {t['Key']: t['Value'] for t in copied['Tags']} == {'Name': 'updated', 'Environment': 'local'}
    assert 'No changes' in run('plan', '-detailed-exitcode')
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    east, west = ec2_client(endpoint), client(endpoint, 'ec2', region='us-west-2')
    assert wait_application(values['address'], west, values['instance']) == payload
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    for api in [east, west]:
        assert not api.describe_images()['Images'] and not api.describe_snapshots()['Snapshots'] and not api.describe_volumes()['Volumes']
    assert not list(root.iterdir())
