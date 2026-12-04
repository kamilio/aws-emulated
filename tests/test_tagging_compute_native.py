"""Tags on native guests, disks, snapshots and images remain owner-authoritative."""
import boto3
import pytest
from botocore.config import Config

from test_discovered_logs import services
from test_instances import vm_tools, AMI, wait_application
from test_tagging_compute import compute, ec2_arn, owner_tags, network
from test_discovered_credentials import ACCOUNT
from test_resourcegroupstaggingapi import mappings
from test_ebs_snapshots import snapshot
from test_ec2_images import registration
from test_ebs_volumes import disk_io


@pytest.fixture(autouse=True)
def guest_runtime(vm_tools, monkeypatch):
    qemu, qemu_img, image = vm_tools
    monkeypatch.setenv('AWS_MOCK_QEMU',qemu)
    monkeypatch.setenv('AWS_MOCK_QEMU_IMG',qemu_img)
    monkeypatch.setenv('AWS_MOCK_EC2_IMAGE',f'{AMI}={image}')


def test_native_guest_metadata_and_storage_tags(compute, vm_tools):
    ec2 = boto3.client('ec2',endpoint_url=compute['processes']['ec2'][1],region_name='us-east-1',
        aws_access_key_id=ACCOUNT,aws_secret_access_key='local',config=Config(read_timeout=120,retries={'max_attempts':0}))
    tagging = compute['client']('resourcegroupstaggingapi')
    vpc,subnets = network(ec2)
    ec2.modify_subnet_attribute(SubnetId=subnets[0],MapPublicIpOnLaunch={'Value':True})
    group = ec2.create_security_group(VpcId=vpc,GroupName='metadata-tags',Description='Metadata tag validation')['GroupId']
    ec2.authorize_security_group_ingress(GroupId=group,IpPermissions=[{'IpProtocol':'tcp','FromPort':8080,'ToPort':8080,'IpRanges':[{'CidrIp':'127.0.0.0/8'}]}])
    script = '''#!/bin/sh
set -eu
mkdir -p /srv/app
cat > /srv/app/app.py <<'APP'
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.request import Request, urlopen
class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        root='http://169.254.169.254/latest/'
        token=urlopen(Request(root+'api/token',method='PUT',headers={'X-aws-ec2-metadata-token-ttl-seconds':'60'}),timeout=3).read().decode()
        body=urlopen(Request(root+'meta-data/tags/instance/Name',headers={'X-aws-ec2-metadata-token':token}),timeout=3).read()
        self.send_response(200);self.end_headers();self.wfile.write(body)
HTTPServer(('0.0.0.0',8080),Handler).serve_forever()
APP
cat > /etc/systemd/system/app.service <<'UNIT'
[Unit]
After=network-online.target aws-emulated-imds.service
[Service]
ExecStart=/usr/bin/python3 /srv/app/app.py
Restart=always
[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable app.service
sync
systemctl start app.service
'''
    instance = ec2.run_instances(ImageId=AMI,MinCount=1,MaxCount=1,InstanceType='t3.micro',SubnetId=subnets[0],SecurityGroupIds=[group],UserData=script,
        MetadataOptions={'HttpTokens':'required','InstanceMetadataTags':'enabled'},
        TagSpecifications=[{'ResourceType':'instance','Tags':[{'Key':'Name','Value':'before'}]}])['Instances'][0]
    identifier = instance['InstanceId']; arn = ec2_arn('instance',identifier)
    try:
        assert wait_application(instance['PublicIpAddress'],ec2,identifier) == 'before'
        assert tagging.tag_resources(ResourceARNList=[arn],Tags={'Name':'after'})['FailedResourcesMap'] == {}
        assert wait_application(instance['PublicIpAddress'],ec2,identifier) == 'after'
        for key in ['invalid/key','bad key','.', '..', '_index']:
            assert arn in tagging.tag_resources(ResourceARNList=[arn],Tags={key:'no','Name':'rejected'})['FailedResourcesMap']
            assert owner_tags(ec2,identifier) == {'Name':'after'}
        root_volume = instance['BlockDeviceMappings'][0]['Ebs']['VolumeId']
        assert tagging.tag_resources(ResourceARNList=[ec2_arn('volume',root_volume)],Tags={'Disk':'root'})['FailedResourcesMap'] == {}
        assert ec2.describe_volumes(VolumeIds=[root_volume])['Volumes'][0]['Tags'] == [{'Key':'Disk','Value':'root'}]
        compute['restart']('ec2')
        assert wait_application(instance['PublicIpAddress'],ec2,identifier) == 'after'
        assert mappings(tagging,ResourceARNList=[arn])[arn] == {'Name':'after'}
    finally:
        ec2.terminate_instances(InstanceIds=[identifier])
    volume = ec2.create_volume(AvailabilityZone='us-east-1a',Size=1,TagSpecifications=[{'ResourceType':'volume','Tags':[{'Key':'Storage','Value':'source'}]}])['VolumeId']
    directory = compute['processes']['ec2'][2].with_suffix('.ec2')
    disk_io(vm_tools[1],directory/volume/'volume.qcow2','write -P 0x5a 4096 4096')
    sid = snapshot(ec2,VolumeId=volume,TagSpecifications=[{'ResourceType':'snapshot','Tags':[{'Key':'Storage','Value':'snapshot'}]}])['SnapshotId']
    image = ec2.register_image(**registration(sid,TagSpecifications=[{'ResourceType':'image','Tags':[{'Key':'Storage','Value':'image'}]}]))['ImageId']
    arns = [ec2_arn(kind,id) for kind,id in [('volume',volume),('snapshot',sid),('image',image)]]
    assert mappings(tagging,ResourceARNList=arns) == {a:{'Storage':v} for a,v in zip(arns,['source','snapshot','image'])}
    assert tagging.tag_resources(ResourceARNList=arns,Tags={'Shared':'yes'})['FailedResourcesMap'] == {}
    assert tagging.untag_resources(ResourceARNList=arns,TagKeys=['Storage'])['FailedResourcesMap'] == {}
    compute['restart']('ec2')
    assert mappings(tagging,ResourceARNList=arns) == {a:{'Shared':'yes'} for a in arns}
    disk_io(vm_tools[1],directory/sid/'snapshot.qcow2','read -P 0x5a 4096 4096')
    ec2.deregister_image(ImageId=image)
    assert mappings(tagging,ResourceARNList=[arns[2]]) == {}
    assert arns[2] in tagging.tag_resources(ResourceARNList=[arns[2]],Tags={'Ghost':'no'})['FailedResourcesMap']
    ec2.delete_snapshot(SnapshotId=sid); ec2.delete_volume(VolumeId=volume)
    assert mappings(tagging,ResourceARNList=arns) == {}
