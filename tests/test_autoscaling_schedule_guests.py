import base64
import os
from pathlib import Path

from test_autoscaling_schedules import setup, future, group, actions, cleanup
from test_autoscaling import client, wait_for
from test_instances import AMI, ec2_client, vm_tools, wait_application


def test_pending_schedule_survives_crash_then_launches_and_terminates_real_guest(emulator, vm_tools):
    qemu, qemu_img, image = vm_tools
    process, endpoint, database, api, ec2, resources = setup(emulator, '--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}')
    vpc, subnet, template = resources
    security = ec2.create_security_group(GroupName='scheduled-http', Description='Scheduled guest', VpcId=vpc)['GroupId']
    ec2.authorize_security_group_ingress(GroupId=security, IpPermissions=[{'IpProtocol': 'tcp', 'FromPort': 8080, 'ToPort': 8080, 'IpRanges': [{'CidrIp': '127.0.0.0/8'}]}])
    script = Path('tests/terraform/ami-copy/user-data.sh').read_text()
    ec2.create_launch_template_version(LaunchTemplateId=template, SourceVersion='1', LaunchTemplateData={'UserData': base64.b64encode(script.encode()).decode(), 'NetworkInterfaces': [{'DeviceIndex': 0, 'AssociatePublicIpAddress': True, 'DeleteOnTermination': True, 'Groups': [security]}]})
    ec2.modify_launch_template(LaunchTemplateId=template, DefaultVersion='2')
    api.resume_processes(AutoScalingGroupName='first', ScalingProcesses=['Launch'])
    api.put_scheduled_update_group_action(AutoScalingGroupName='first', ScheduledActionName='start-app', StartTime=future(4), MinSize=1, MaxSize=1, DesiredCapacity=1)
    process.kill(); process.wait(timeout=10)
    emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    api, ec2 = client(endpoint), ec2_client(endpoint)
    members = wait_for(lambda: group(api)['Instances'], lambda rows: len(rows) == 1 and rows[0]['LifecycleState'] == 'InService', timeout=180)
    iid = members[0]['InstanceId']
    guest = ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]
    assert wait_application(guest['PublicIpAddress'], ec2, iid).startswith('Terraform launched a real Linux application')
    assert not actions(api)
    api.put_scheduled_update_group_action(AutoScalingGroupName='first', ScheduledActionName='stop-app', StartTime=future(3), MinSize=0, DesiredCapacity=0)
    wait_for(lambda: group(api), lambda row: not row['Instances'] and row['DesiredCapacity'] == 0, timeout=180)
    assert ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]['State']['Name'] == 'terminated'
    assert not ec2.describe_volumes()['Volumes'] and not ec2.describe_network_interfaces()['NetworkInterfaces']
    activities = api.describe_scaling_activities(AutoScalingGroupName='first')['Activities']
    assert len(activities) == 4 and all(a['StatusCode'] == 'Successful' for a in activities)
    ec2.delete_security_group(GroupId=security)
    cleanup(api, ec2, resources)
    assert not list(database.with_suffix('.ec2').iterdir())
