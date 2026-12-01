import base64
import json
import os
import shlex
import shutil
import subprocess
import time
from pathlib import Path

import pytest
from botocore.exceptions import ClientError
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ed25519
from test_ec2_keypairs import public_key
from test_instances import AMI, ec2_client, vm_tools


def ssh(private, address, command, *, check=True):
    result = subprocess.run(['ssh', '-p', '2222', '-o', 'BatchMode=yes', '-o', 'IdentitiesOnly=yes', '-o', 'PasswordAuthentication=no', '-o', 'StrictHostKeyChecking=accept-new', '-o', 'UserKnownHostsFile='+str(private.parent/'known_hosts'), '-o', 'ConnectTimeout=2', '-i', str(private), 'debian@'+address, command], text=True, capture_output=True, timeout=15)
    if check: assert result.returncode == 0, result.stdout+result.stderr
    return result


def wait_ssh(private, address, api, iid):
    deadline = time.monotonic()+180
    while time.monotonic() < deadline:
        result = ssh(private, address, 'test -f /var/lib/cloud/instance/boot-finished && printf ready', check=False)
        if result.returncode == 0:
            assert result.stdout == 'ready'; return
        time.sleep(1)
    raise AssertionError((result.stderr, api.get_console_output(InstanceId=iid)))


@pytest.mark.parametrize('template,key_type,key_format', [(False,'rsa','pem'), (True,'ed25519','pem'), (False,'rsa','ppk'), (False,'ed25519','ppk')])
def test_key_pair_guest_login_metadata_snapshot_and_restart(emulator, vm_tools, tmp_path, template, key_type, key_format):
    if not shutil.which('ssh'): pytest.skip('OpenSSH client is required')
    puttygen = os.environ.get('AWS_MOCK_PUTTYGEN') or shutil.which('puttygen') or str(Path('.tools/putty/usr/bin/puttygen').resolve())
    if key_format == 'ppk' and not Path(puttygen).is_file(): pytest.skip('PuTTYgen is required')
    qemu, qemu_img, image = vm_tools
    binary = os.environ.get('AWS_MOCK_EC2_BINARY')
    process, endpoint, _ = emulator('--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}', executable=binary)
    api = ec2_client(endpoint)
    private = tmp_path/'identity'
    if template:
        key = ed25519.Ed25519PrivateKey.generate()
        public = public_key(key)
        api.import_key_pair(KeyName='guest-login', PublicKeyMaterial=public)
        private.write_bytes(key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.OpenSSH, serialization.NoEncryption()))
    else:
        created = api.create_key_pair(KeyName='guest-login', KeyType=key_type, KeyFormat=key_format)
        if key_format == 'ppk':
            ppk = tmp_path/'identity.ppk'; ppk.write_text(created['KeyMaterial']); ppk.chmod(0o600)
            converted = subprocess.run([puttygen,str(ppk),'-O','private-openssh-new','-o',str(private)],capture_output=True,text=True,timeout=10)
            assert converted.returncode == 0, converted.stderr
        else:
            private.write_text(created['KeyMaterial'])
        public = api.describe_key_pairs(KeyNames=['guest-login'], IncludePublicKey=True)['KeyPairs'][0]['PublicKey'].encode()
    private.chmod(0o600)
    vpc = api.create_vpc(CidrBlock='10.112.0.0/16')['Vpc']['VpcId']
    subnet = api.create_subnet(VpcId=vpc, CidrBlock='10.112.0.0/24')['Subnet']['SubnetId']
    api.modify_subnet_attribute(SubnetId=subnet, MapPublicIpOnLaunch={'Value':True})
    group = api.create_security_group(GroupName='ssh-guest', Description='SSH login', VpcId=vpc)['GroupId']
    api.authorize_security_group_ingress(GroupId=group, IpPermissions=[{'IpProtocol':'tcp','FromPort':2222,'ToPort':2222,'IpRanges':[{'CidrIp':'127.0.0.0/8'}]}])
    user_data = '#!/bin/sh\nset -eu\nprintf \"Port 2222\\n\" > /etc/ssh/sshd_config.d/local-test-port.conf\nsystemctl restart ssh\n'
    arguments = dict(UserData=user_data, ImageId=AMI, InstanceType='t3.micro', SubnetId=subnet, SecurityGroupIds=[group], KeyName='guest-login', MetadataOptions={'HttpTokens':'required'})
    with pytest.raises(ClientError) as error: api.run_instances(**{**arguments,'KeyName':'absent'}, MinCount=1, MaxCount=1)
    assert error.value.response['Error']['Code'] == 'InvalidKeyPair.NotFound'
    assert not api.describe_instances()['Reservations'] and not api.describe_volumes()['Volumes']
    assert not api.describe_network_interfaces()['NetworkInterfaces']
    if template:
        data = {k:v for k,v in arguments.items() if k not in ('SubnetId', 'SecurityGroupIds')}
        data['UserData'] = base64.b64encode(user_data.encode()).decode()
        data['NetworkInterfaces'] = [{'DeviceIndex':0, 'SubnetId':subnet, 'Groups':[group], 'AssociatePublicIpAddress':True}]
        launch = api.create_launch_template(LaunchTemplateName='ssh-template', LaunchTemplateData=data)['LaunchTemplate']
        launch_id = launch['LaunchTemplateId']
        assert api.describe_launch_template_versions(LaunchTemplateId=launch_id)['LaunchTemplateVersions'][0]['LaunchTemplateData']['KeyName'] == 'guest-login'
        arguments = {'LaunchTemplate':{'LaunchTemplateId':launch_id,'Version':'1'}}
    instance = api.run_instances(**arguments, MinCount=1, MaxCount=1, ClientToken='ssh-launch')['Instances'][0]
    iid, address = instance['InstanceId'], instance['PublicIpAddress']
    assert instance['KeyName'] == 'guest-login'
    replacement = ed25519.Ed25519PrivateKey.generate()
    alternate = tmp_path/'replacement'; alternate.write_bytes(replacement.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.OpenSSH, serialization.NoEncryption())); alternate.chmod(0o600)
    def replace_pair():
        api.delete_key_pair(KeyName='guest-login')
        api.import_key_pair(KeyName='guest-login', PublicKeyMaterial=public_key(replacement))
    if template: replace_pair()
    wait_ssh(private, address, api, iid)
    metadata_code = '''import json,urllib.request
base='http://169.254.169.254/latest/'
opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
token=opener.open(urllib.request.Request(base+'api/token',method='PUT',headers={'X-aws-ec2-metadata-token-ttl-seconds':'60'})).read().decode()
paths=['meta-data/public-keys','meta-data/public-keys/0','meta-data/public-keys/0/openssh-key']
print(json.dumps({p:opener.open(urllib.request.Request(base+p,headers={'X-aws-ec2-metadata-token':token})).read().decode() for p in paths}))'''
    def verify():
        values = json.loads(ssh(private, address, 'python3 -c '+shlex.quote(metadata_code)).stdout)
        assert values['meta-data/public-keys'] == '0=guest-login'
        assert values['meta-data/public-keys/0'] == 'openssh-key'
        assert values['meta-data/public-keys/0/openssh-key'].encode() == public
    verify()
    if not template: replace_pair()
    assert api.run_instances(**arguments, MinCount=1, MaxCount=1, ClientToken='ssh-launch')['Instances'][0]['InstanceId'] == iid
    assert ssh(alternate, address, 'true', check=False).returncode != 0
    ssh(private, address, 'sudo sync')
    api.stop_instances(InstanceIds=[iid]); api.start_instances(InstanceIds=[iid])
    wait_ssh(private, address, api, iid); verify()
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    wait_ssh(private, address, api, iid); verify()
    assert ssh(alternate, address, 'true', check=False).returncode != 0
    api.terminate_instances(InstanceIds=[iid], Force=True)
    assert len(api.describe_key_pairs()['KeyPairs']) == 1
    api.delete_key_pair(KeyName='guest-login')
    if template: api.delete_launch_template(LaunchTemplateId=launch_id)
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)
