import base64
import os

from test_ebs_attachments import network
from test_instances import AMI, ec2_client, vm_tools


def test_absent_and_cleared_instance_user_data_have_no_value(emulator, vm_tools):
    qemu, qemu_img, image = vm_tools
    _, endpoint, _ = emulator('--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}', executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    iid = api.run_instances(ImageId=AMI, InstanceType='t3.micro', MinCount=1, MaxCount=1, SubnetId=subnet, SecurityGroupIds=[group])['Instances'][0]['InstanceId']
    assert api.describe_instance_attribute(InstanceId=iid, Attribute='userData')['UserData'] == {}
    api.stop_instances(InstanceIds=[iid], Force=True)
    script = b'#!/bin/sh\necho configured'
    api.modify_instance_attribute(InstanceId=iid, UserData={'Value': script})
    assert api.describe_instance_attribute(InstanceId=iid, Attribute='userData')['UserData'] == {'Value': base64.b64encode(script).decode()}
    api.modify_instance_attribute(InstanceId=iid, UserData={'Value': ''})
    assert api.describe_instance_attribute(InstanceId=iid, Attribute='userData')['UserData'] == {}
    api.terminate_instances(InstanceIds=[iid], Force=True)
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)
