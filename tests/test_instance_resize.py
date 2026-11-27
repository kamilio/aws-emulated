import json
import os
import sqlite3
from pathlib import Path

import pytest

from test_ebs_attachments import network
from test_instances import AMI, ec2_client, vm_tools, wait_application
from test_launch_templates import error


@pytest.mark.parametrize('initial,target', [
    ('t3.micro','t2.small'),
    ('t3a.small','c6i.xlarge'),
    ('m5.large','r6i.large'),
    ('t3a.nano','t3a.small'),
])
def test_stopped_instance_resize_changes_real_guest_and_preserves_disk(emulator, vm_tools, initial, target):
    qemu, qemu_img, image = vm_tools
    binary = os.environ.get('AWS_MOCK_EC2_BINARY')
    process, endpoint, database = emulator('--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}', executable=binary)
    api = ec2_client(endpoint)
    sizes={r['InstanceType']:r for r in api.describe_instance_types(InstanceTypes=[initial,target])['InstanceTypes']}
    def check_guest(body, kind):
        info=sizes[kind];cpu=info['VCpuInfo'];memory=info['MemoryInfo']['SizeInMiB']*1024
        assert body['cpus']==cpu['DefaultVCpus'] and body['cores']==cpu['DefaultCores']
        assert int(memory*.85)<body['memory']<memory and body['kind']==kind
    vpc, subnet, group = network(api)
    api.modify_subnet_attribute(SubnetId=subnet, MapPublicIpOnLaunch={'Value': True})
    script = Path('tests/terraform/instance/user-data.sh').read_text().replace('ExecStart=/usr/bin/python3 -m http.server 8080 --bind 0.0.0.0 --directory /srv/app', 'ExecStart=/usr/bin/python3 /srv/app/server.py')
    application = """import http.server, json, os, pathlib, urllib.request
class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        data = json.dumps(dict(cpus=os.cpu_count(), cores=len({p.read_text() for p in pathlib.Path("/sys/devices/system/cpu").glob("cpu[0-9]*/topology/core_id")}), memory=int(pathlib.Path('/proc/meminfo').read_text().splitlines()[0].split()[1]), disk=pathlib.Path('/srv/app/identity').read_text(), kind=urllib.request.urlopen('http://169.254.169.254/latest/meta-data/instance-type').read().decode())).encode()
        self.send_response(200); self.end_headers(); self.wfile.write(data)
os.sync()  # Publish startup files before the test deliberately forces a stop.
http.server.HTTPServer(('0.0.0.0', 8080), Handler).serve_forever()
"""
    script = script.replace('cat > /etc/systemd', "cat /proc/sys/kernel/random/uuid > /srv/app/identity\ncat > /srv/app/server.py <<'PYTHON'\n" + application + "PYTHON\nsync\ncat > /etc/systemd")
    iid = api.run_instances(ImageId=AMI, InstanceType=initial, MinCount=1, MaxCount=1, SubnetId=subnet, SecurityGroupIds=[group], UserData=script)['Instances'][0]['InstanceId']
    def instance(): return api.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]
    try:
        error('IncorrectInstanceState', api.modify_instance_attribute, InstanceId=iid, InstanceType={'Value': target})
        original = instance(); address = original['PublicIpAddress']
        before = json.loads(wait_application(address, api, iid))
        check_guest(before, initial)
        api.stop_instances(InstanceIds=[iid], Force=True)
        error('NotImplemented', api.modify_instance_attribute, InstanceId=iid, InstanceType={'Value': 't4g.medium'})
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER reject_resize BEFORE UPDATE ON ec2_resources WHEN NEW.kind='instance' BEGIN SELECT RAISE(FAIL,'resize write failed'); END")
        error('InternalError', api.modify_instance_attribute, InstanceId=iid, InstanceType={'Value': target})
        assert instance()['InstanceType'] == initial
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_resize')
        api.modify_instance_attribute(InstanceId=iid, InstanceType={'Value': target})
        assert api.describe_instance_attribute(InstanceId=iid, Attribute='instanceType')['InstanceType']['Value'] == target
        assert instance()['CpuOptions'] == {'CoreCount': sizes[target]['VCpuInfo']['DefaultCores'], 'ThreadsPerCore': sizes[target]['VCpuInfo']['DefaultThreadsPerCore']}
        process.kill(); process.wait(timeout=10); emulator(executable=binary)
        assert instance()['State']['Name'] == 'stopped' and instance()['InstanceType'] == target
        api.start_instances(InstanceIds=[iid])
        after = json.loads(wait_application(address, api, iid))
        check_guest(after, target)
        assert after['disk'] == before['disk']
        changed = instance()
        for field in ['InstanceId', 'PrivateIpAddress', 'PublicIpAddress', 'BlockDeviceMappings', 'SubnetId', 'VpcId']:
            assert changed[field] == original[field]
        api.terminate_instances(InstanceIds=[iid], Force=True)
        error('IncorrectInstanceState', api.modify_instance_attribute, InstanceId=iid, InstanceType={'Value': 't3.micro'})
    finally:
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER IF EXISTS reject_resize')
        api.terminate_instances(InstanceIds=[iid], Force=True)
        api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)
    assert not api.describe_volumes()['Volumes'] and not api.describe_network_interfaces()['NetworkInterfaces']
    assert not list(database.with_suffix('.ec2').iterdir())
