import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ed25519
from test_ec2_keypairs import public_key
from test_ec2_keypair_guests import ssh, wait_ssh
from test_instances import AMI, ec2_client, vm_tools


@pytest.mark.parametrize('version', ['6.70.0', '5.100.0', '6.74.0'])
def test_terraform_key_pair_import_replacement_rotation_ssh_and_restart(emulator, vm_tools, tmp_path, version):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file() or not shutil.which('ssh'): pytest.skip('Terraform and OpenSSH are required')
    qemu, qemu_img, image = vm_tools
    binary = os.environ.get('AWS_MOCK_EC2_BINARY')
    process, endpoint, _ = emulator('--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}', executable=binary)
    api = ec2_client(endpoint)
    work = tmp_path/'terraform'
    shutil.copytree('tests/terraform/key-pair', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if version != '6.70.0':
        main = work/'main.tf'; main.write_text(main.read_text().replace('= 6.70.0', '= '+version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    key = ed25519.Ed25519PrivateKey.generate()
    private = tmp_path/'identity'; private.write_bytes(key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.OpenSSH, serialization.NoEncryption())); private.chmod(0o600)
    variables = {'endpoint':endpoint, 'public_key':public_key(key).decode()}
    def run(*args, variable=True):
        (work/'local.tfvars.json').write_text(json.dumps(variables))
        result = subprocess.run([terraform,*args,'-input=false','-no-color',*(['-var-file=local.tfvars.json'] if variable else [])], cwd=work, capture_output=True, text=True, timeout=240)
        assert result.returncode == 0, result.stdout+result.stderr
        return result.stdout+result.stderr
    def outputs():
        return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly',variable=False); run('apply','-auto-approve')
    first = outputs()
    assert first['public_key'].encode() == public_key(key)
    wait_ssh(private,first['public_ip'],api,first['instance_id'])
    assert 'No changes' in run('plan','-detailed-exitcode')
    api.delete_tags(Resources=[first['key_pair_id']])
    assert api.describe_key_pairs(KeyPairIds=[first['key_pair_id']])['KeyPairs'][0]['Tags'] == []
    run('plan','-out=tag-repair.tfplan')
    tag_plan = json.loads(subprocess.check_output([terraform,'show','-json','tag-repair.tfplan'],cwd=work))
    tag_change = next(r['change'] for r in tag_plan['resource_changes'] if r['address']=='aws_key_pair.login')
    assert tag_change['actions'] == ['update']
    run('apply','-auto-approve'); repaired = outputs()
    assert repaired == first
    assert {tag['Key']:tag['Value'] for tag in api.describe_key_pairs(KeyPairIds=[first['key_pair_id']])['KeyPairs'][0]['Tags']} == {'Environment':'local','Name':'initial'}
    assert 'No changes' in run('plan','-detailed-exitcode')
    # Trigger guest replacement only when the key-pair ID changes.
    variables['label'] = 'updated'; run('apply','-auto-approve'); tagged = outputs()
    assert tagged['key_pair_id'] == first['key_pair_id']
    assert tagged['instance_id'] == first['instance_id']
    wait_ssh(private,tagged['public_ip'],api,tagged['instance_id'])
    assert 'No changes' in run('plan','-detailed-exitcode')
    subprocess.run([terraform,'state','rm','aws_key_pair.login'],cwd=work,check=True,capture_output=True)
    result = subprocess.run([terraform,'import','-input=false','-no-color','-var-file=local.tfvars.json','aws_key_pair.login','terraform-guest-login'],cwd=work,capture_output=True,text=True,timeout=120)
    assert result.returncode == 0, result.stdout+result.stderr
    run('plan','-out=import.tfplan')
    planned = json.loads(subprocess.check_output([terraform,'show','-json','import.tfplan'],cwd=work))
    imported = next(r['change'] for r in planned['resource_changes'] if r['address']=='aws_key_pair.login')
    assert imported['actions'] == ['delete','create']
    assert imported['replace_paths'] == [['public_key']]
    assert not imported['before']['public_key'] and imported['after']['public_key'] == variables['public_key']
    run('apply','-auto-approve'); adopted = outputs()
    assert adopted['key_pair_id'] != tagged['key_pair_id'] and adopted['instance_id'] != tagged['instance_id']
    wait_ssh(private,adopted['public_ip'],api,adopted['instance_id'])
    assert 'No changes' in run('plan','-detailed-exitcode')
    replacement = ed25519.Ed25519PrivateKey.generate()
    alternate = tmp_path/'replacement'; alternate.write_bytes(replacement.private_bytes(serialization.Encoding.PEM,serialization.PrivateFormat.OpenSSH,serialization.NoEncryption())); alternate.chmod(0o600)
    variables['public_key'] = public_key(replacement).decode()
    run('apply','-auto-approve'); rotated = outputs()
    assert rotated['key_pair_id'] != adopted['key_pair_id'] and rotated['instance_id'] != adopted['instance_id']
    assert rotated['public_key'] == variables['public_key']
    wait_ssh(alternate,rotated['public_ip'],api,rotated['instance_id'])
    assert ssh(private,rotated['public_ip'],'true',check=False).returncode != 0
    assert 'No changes' in run('plan','-detailed-exitcode')
    ssh(alternate,rotated['public_ip'],'sudo sync')
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    wait_ssh(alternate,rotated['public_ip'],api,rotated['instance_id'])
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert not api.describe_key_pairs()['KeyPairs'] and not api.describe_volumes()['Volumes']
