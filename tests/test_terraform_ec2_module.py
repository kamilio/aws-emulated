import json
import os
import shutil
import sqlite3
import subprocess
from pathlib import Path

import pytest
import requests
from test_instances import AMI, vm_tools, ec2_client, wait_application
from test_sns import client


@pytest.mark.parametrize("provider_version", ["6.70.0", "6.74.0"])
@pytest.mark.parametrize("image_source", ["private", "public"])
def test_published_ec2_module_real_guest_import_update_restart_destroy(emulator, vm_tools, tmp_path, provider_version, image_source):
    qemu, qemu_img, image = vm_tools
    image_id = AMI
    if image_source == 'public':
        image = Path(os.environ.get('AWS_MOCK_TEST_AMAZON_LINUX_IMAGE', '.tools/images/al2023-kvm-2023.12.20261127.0-kernel-6.1-x86_64.xfs.gpt.qcow2')).resolve()
        if not image.is_file(): pytest.skip('Public AMI guest check requires AWS_MOCK_TEST_AMAZON_LINUX_IMAGE')
        image_id = 'ami-0a202300000000001'
    binary = os.environ.get('AWS_MOCK_EC2_MODULE_BINARY')
    process, endpoint, database = emulator('--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{image_id}={image}', executable=binary)
    if binary:
        assert set(requests.get(endpoint + '/health', timeout=5).json()['services']) == {'ec2', 'iam', 'ssm', 'sts'}
    ec2 = ec2_client(endpoint)
    iam = client(endpoint, 'iam')
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/ec2-module', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if provider_version != "6.70.0":
        main = work / "main.tf"
        main.write_text(main.read_text().replace("= 6.70.0", "= " + provider_version))
        shutil.copyfile(Path("tests/terraform/provider-compatibility") / (provider_version + ".lock.hcl"), work / ".terraform.lock.hcl")
    script = Path('tests/terraform/instance-profile/user-data.sh').read_text().replace('cat > /etc/systemd', 'cat /proc/sys/kernel/random/uuid >> /srv/app/index.html\ncat > /etc/systemd')
    if image_source == 'public':
        config = work / 'main.tf'
        text = config.read_text()
        text = text.replace('resource "aws_ssm_parameter" "ami" {\n  name  = "/local/images/debian"\n  type  = "String"\n  value = "ami-00000000000000001"\n}\n', '')
        text = text.replace('  ami_ssm_parameter           = aws_ssm_parameter.ami.id\n', '')
        assert 'aws_ssm_parameter' not in text and 'ami_ssm_parameter' not in text
        config.write_text(text)
        script = script.replace('cat > /etc/systemd', 'cp /etc/os-release /srv/app/os-release\ncat > /etc/systemd')
    (work / 'user-data.sh').write_text(script)
    variables = ['-var=endpoint=' + endpoint]
    root_size = 25 if image_source == 'public' else 8
    variables += [f'-var=root_size={root_size}']
    def run(*args):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *args[1:]], cwd=work, text=True, capture_output=True, timeout=240)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout
    def output():
        return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    def instance(iid):
        return ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]
    run('init', '-lockfile=readonly')
    run('apply', '-auto-approve', *variables)
    first = output(); iid = first['instance_id']; volume = first['volume_id']
    response = wait_application(first['public_ip'], ec2, iid)
    assert response.startswith('Terraform launched a real Linux application\n')
    assert len(response.splitlines()[1]) == 36
    http = requests.Session(); http.trust_env = False
    identity = http.get('http://' + first['public_ip'] + ':8080/identity.json', timeout=5).json()
    assert identity['instanceId'] == iid
    assert instance(iid)['ImageId'] == image_id
    if image_source == 'public':
        release = http.get('http://' + first['public_ip'] + ':8080/os-release', timeout=5).text
        assert 'ID="amzn"' in release and 'VERSION_ID="2023"' in release
        assert client(endpoint,'ssm').describe_parameters()['Parameters'] == []
    assert instance(iid)['EnclaveOptions'] == {'Enabled': False}
    assert instance(iid)['IamInstanceProfile']['Arn'] == first['profile_arn']
    assert iam.list_attached_role_policies(RoleName=first['role_name'])['AttachedPolicies'][0]['PolicyArn'] == 'arn:aws:iam::aws:policy/AmazonS3ReadOnlyAccess'
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    variables += ['-var=environment=staging', f'-var=root_size={root_size+1}', '-var=tokens=optional']
    run('apply', '-auto-approve', *variables)
    updated = output()
    assert updated['instance_id'] == iid and updated['volume_id'] == volume
    assert instance(iid)['MetadataOptions']['HttpTokens'] == 'optional'
    assert {t['Key']: t['Value'] for t in instance(iid)['Tags']}['Environment'] == 'staging'
    disk = ec2.describe_volumes(VolumeIds=[volume])['Volumes'][0]
    assert disk['Size'] == root_size+1
    assert {t['Key']: t['Value'] for t in disk['Tags']}['Environment'] == 'staging'
    assert wait_application(first['public_ip'], ec2, iid) == response
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    process.kill(); process.wait(timeout=15)
    # Existing databases predate this default response field.
    with sqlite3.connect(database) as db:
        db.execute("UPDATE ec2_resources SET document=json_remove(document,'$.enclaveOptions') WHERE kind='instance' AND id=?", (iid,))
    emulator(executable=binary)
    assert instance(iid)['EnclaveOptions'] == {'Enabled': False}
    assert wait_application(first['public_ip'], ec2, iid) == response
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    address = 'module.instance.aws_instance.this[0]'
    subprocess.run([terraform, 'state', 'rm', address], cwd=work, check=True, capture_output=True)
    run('import', *variables, address, iid)
    # Provider-only volume tagging defaults need reconciliation after import.
    run('apply', '-auto-approve', *variables)
    assert output()['instance_id'] == iid
    assert wait_application(first['public_ip'], ec2, iid) == response
    # Providers 6.70 and 6.74 apply volume_tags before clearing imported root-device
    # tags, deleting those same tags. Verify the one remaining change, then
    # apply that saved plan and require steady state.
    run('plan', '-out=import-tags.plan', *variables)
    plan = json.loads(subprocess.check_output([terraform, 'show', '-json', 'import-tags.plan'], cwd=work))
    changes = [r for r in plan['resource_changes'] if r['change']['actions'] != ['no-op']]
    assert len(changes) == 1 and changes[0]['address'] == address
    change = changes[0]['change']
    assert change['actions'] == ['update']
    assert {k for k in change['before'] if change['before'][k] != change['after'].get(k)} == {'volume_tags'}
    assert change['before']['volume_tags'] == {}
    assert change['after']['volume_tags'] == {'Environment': 'staging', 'Name': 'local-module-instance'}
    run('apply', 'import-tags.plan')
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    run('destroy', '-auto-approve', *variables)
    assert instance(iid)['State']['Name'] == 'terminated'
    assert not ec2.describe_volumes()['Volumes']
    assert not ec2.describe_network_interfaces()['NetworkInterfaces']
    assert not iam.list_instance_profiles()['InstanceProfiles']
    assert not list(database.with_suffix('.ec2').iterdir())
