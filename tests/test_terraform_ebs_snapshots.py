import json
import shutil
import subprocess
from pathlib import Path

import pytest
from test_instances import ec2_client, vm_tools
from test_ebs_snapshots import start
from test_ebs_volumes import disk_io, image_info
from test_sns import client


@pytest.mark.parametrize('version', ['5.100.0', '6.70.0', '6.74.0'])
def test_terraform_snapshots_copy_import_update_restore_restart_destroy(emulator, vm_tools, tmp_path, version):
    _, qemu_img, _ = vm_tools
    process, endpoint, database = start(emulator, qemu_img)
    api, west = ec2_client(endpoint), client(endpoint, 'ec2', region='us-west-2')
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/ebs-snapshots', work)
    if version != '6.70.0':
        path = work / 'main.tf'; path.write_text(path.read_text().replace('= 6.70.0', '= ' + version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility') / (version + '.lock.hcl'), work / '.terraform.lock.hcl')
    variables = ['-var=endpoint=' + endpoint]
    def run(*args, configured=True):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *args[1:], *(variables if configured else [])], cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, (result.stdout + result.stderr)[-10000:]
        return result.stdout
    def outputs():
        return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    run('init', '-lockfile=readonly', configured=False)
    run('apply', '-auto-approve', '-target=aws_ebs_volume.source')
    root = database.with_suffix('.ec2')
    source = outputs()['source']
    disk_io(qemu_img, root / source / 'volume.qcow2', 'write -P 0x6a 4096 4096')
    run('apply', '-auto-approve')
    values = outputs()
    assert values['source'] == source
    restored = root / values['restored'] / 'volume.qcow2'
    disk_io(qemu_img, restored, 'read -P 0x6a 4096 4096')
    disk_io(qemu_img, root / source / 'volume.qcow2', 'write -P 0x11 4096 4096')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    for resource, key in [('aws_ebs_snapshot.source', 'snapshot'), ('aws_ebs_volume.restored', 'restored')]:
        subprocess.run([terraform, 'state', 'rm', resource], cwd=work, check=True, capture_output=True)
        result = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, resource, values[key]], cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=label=updated', '-var=size=2']
    run('apply', '-auto-approve')
    assert outputs() == values
    for svc, sid in [(api, values['snapshot']), (west, values['copy'])]:
        assert {t['Key']: t['Value'] for t in svc.describe_snapshots(SnapshotIds=[sid])['Snapshots'][0]['Tags']} == {'Name': 'updated', 'Environment': 'local'}
    assert image_info(qemu_img, restored)['virtual-size'] == 2 * 1024**3
    disk_io(qemu_img, restored, 'read -P 0x6a 4096 4096')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    process.kill(); process.wait(timeout=10); start(emulator, qemu_img)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    disk_io(qemu_img, restored, 'read -P 0x6a 4096 4096')
    run('destroy', '-auto-approve')
    assert not api.describe_snapshots()['Snapshots'] and not west.describe_snapshots()['Snapshots']
    assert not api.describe_volumes()['Volumes'] and not west.describe_volumes()['Volumes']
    assert not list(root.iterdir())
