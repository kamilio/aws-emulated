import base64
import os

import pytest
import time

import requests

from test_autoscaling import client as scaling, wait_for
from test_autoscaling_elbv2 import SCRIPT, delete_subnet, delete_target_group
from test_autoscaling_refresh import record, refresh, start
from test_elbv2 import client, free_port, network
from test_instances import AMI, ec2_client, vm_tools
from test_discovered_logs import services


@pytest.mark.parametrize('independent',[False,True,'services'],ids=['combined','independent-ec2','independent-services'])
def test_refresh_waits_for_real_target_health_before_draining_old_guest(emulator, vm_tools, services, tmp_path, independent):
    qemu, qemu_img, image = vm_tools
    args = ('--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}')
    if independent:
        binary = os.environ.get('AWS_MOCK_AUTOSCALING_BINARY' if independent=='services' else 'AWS_MOCK_AUTOSCALING_ELBV2_BINARY')
        if not binary: pytest.skip('Set AWS_MOCK_AUTOSCALING_ELBV2_BINARY to cli,autoscaling,elbv2')
        _, ec2_endpoint, _ = services('ec2', *args)
        if independent=='services': _, elb_endpoint, _ = services('elasticloadbalancing')
        _, endpoint, _ = emulator('--service-endpoints', str(tmp_path/'endpoints.json'), executable=binary)
    else:
        _, endpoint, _ = start(emulator, *args)
        ec2_endpoint = endpoint
    ec2, api, asg = ec2_client(ec2_endpoint), client(elb_endpoint if independent=='services' else endpoint), scaling(endpoint)
    vpc, subnets = network(ec2)
    lb = api.create_load_balancer(Name='refresh', Subnets=subnets)['LoadBalancers'][0]
    tg = api.create_target_group(Name='refresh', Protocol='HTTP', Port=8080, VpcId=vpc, HealthCheckPath='/health', HealthCheckIntervalSeconds=5, HealthCheckTimeoutSeconds=2, HealthyThresholdCount=2, UnhealthyThresholdCount=2)['TargetGroups'][0]['TargetGroupArn']
    api.modify_target_group_attributes(TargetGroupArn=tg, Attributes=[{'Key': 'deregistration_delay.timeout_seconds', 'Value': '2'}])
    port = free_port()
    api.create_listener(LoadBalancerArn=lb['LoadBalancerArn'], Protocol='HTTP', Port=port, DefaultActions=[{'Type': 'forward', 'TargetGroupArn': tg}])
    template = ec2.create_launch_template(LaunchTemplateName='refresh', LaunchTemplateData={'ImageId': AMI, 'InstanceType': 't3.micro', 'UserData': base64.b64encode(SCRIPT.encode()).decode()})['LaunchTemplate']['LaunchTemplateId']
    asg.create_auto_scaling_group(AutoScalingGroupName='workers', MinSize=1, MaxSize=1, DesiredCapacity=1, VPCZoneIdentifier=','.join(subnets), LaunchTemplate={'LaunchTemplateId': template, 'Version': '1'}, TargetGroupARNs=[tg], HealthCheckType='ELB', HealthCheckGracePeriod=240)
    session = requests.Session(); session.trust_env = False
    url = f'http://{lb["DNSName"]}:{port}'
    def targets(): return api.describe_target_health(TargetGroupArn=tg)['TargetHealthDescriptions']
    def members(): return asg.describe_auto_scaling_groups(AutoScalingGroupNames=['workers'])['AutoScalingGroups'][0]['Instances']
    try:
        old = wait_for(targets, lambda rows: len(rows) == 1 and rows[0]['TargetHealth']['State'] == 'healthy', timeout=180)[0]['Target']['Id']
        assert session.get(url, timeout=5).json()['instance'] == old
        script = SCRIPT.replace('import json,urllib.request', 'import json,urllib.request,time').replace('    healthy=True', '    healthy=True\n    ready_at=time.monotonic()+30').replace("self.path=='/health' and not Handler.healthy", "self.path=='/health' and (not Handler.healthy or time.monotonic()<Handler.ready_at)")
        version = str(ec2.create_launch_template_version(LaunchTemplateId=template, SourceVersion='1', LaunchTemplateData={'UserData': base64.b64encode(script.encode()).decode()})['LaunchTemplateVersion']['VersionNumber'])
        rid = refresh(asg, DesiredConfiguration={'LaunchTemplate': {'LaunchTemplateId': template, 'Version': version}}, Preferences={'MinHealthyPercentage': 100, 'InstanceWarmup': 0})
        saw_unready = False
        # Allow native boot, the deliberate 30-second application delay and
        # health probes to finish inside the group's configured health grace.
        deadline = time.monotonic() + 240
        while record(asg, rid)['Status'] != 'Successful':
            assert time.monotonic() < deadline, record(asg, rid)
            rows = members(); health = targets()
            assert len(rows) >= 1
            new_unready = [h for h in health if h['Target']['Id'] != old and h['TargetHealth']['State'] in ['initial', 'unhealthy']]
            if new_unready:
                saw_unready = True
                assert any(m['InstanceId'] == old and m['LifecycleState'] == 'InService' for m in rows)
            response = session.get(url, timeout=5)
            assert response.status_code == 200, response.text
            time.sleep(.2)
        assert saw_unready
        new = members()[0]['InstanceId']; assert new != old and len(members()) == 1
        assert session.get(url, timeout=5).json()['instance'] == new
        assert ec2.describe_instances(InstanceIds=[old])['Reservations'][0]['Instances'][0]['State']['Name'] == 'terminated'
    finally:
        api.modify_target_group_attributes(TargetGroupArn=tg, Attributes=[{'Key': 'deregistration_delay.timeout_seconds', 'Value': '0'}])
        asg.delete_auto_scaling_group(AutoScalingGroupName='workers', ForceDelete=True)
        wait_for(lambda: asg.describe_auto_scaling_groups()['AutoScalingGroups'], lambda rows: not rows, timeout=180)
        api.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn']); wait_for(lambda:delete_target_group(api,tg),bool)
        ec2.delete_launch_template(LaunchTemplateId=template)
        for subnet in subnets: wait_for(lambda: delete_subnet(ec2,subnet), bool)
        ec2.delete_vpc(VpcId=vpc)
        session.close()
    assert not ec2.describe_volumes()['Volumes'] and not ec2.describe_network_interfaces()['NetworkInterfaces']
