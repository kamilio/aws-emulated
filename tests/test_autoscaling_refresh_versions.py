import base64
import os
import sqlite3
import time
from pathlib import Path

import pytest

from test_autoscaling import client, network, wait_for
from test_autoscaling_refresh import start, refresh, record
from test_instances import AMI, ec2_client, vm_tools, wait_application
from test_launch_templates import error
from test_discovered_logs import services


@pytest.fixture(params=['combined', 'independent'])
def guests(emulator, vm_tools, services, tmp_path, monkeypatch, request):
    qemu, qemu_img, image = vm_tools
    args = ('--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}')
    if request.param == 'independent':
        binary = os.environ.get('AWS_MOCK_AUTOSCALING_BINARY')
        if not binary: pytest.skip('Set AWS_MOCK_AUTOSCALING_BINARY to cli,autoscaling')
        monkeypatch.setenv('AWS_MOCK_AUTOSCALING_ONLY_BINARY', binary)
        _, ec2_endpoint, ec2_database = services('ec2', *args)
        process, endpoint, database = start(emulator, '--service-endpoints', str(tmp_path/'endpoints.json'))
    else:
        process, endpoint, database = start(emulator, *args)
        ec2_endpoint, ec2_database = endpoint, database
    ec2, api = ec2_client(ec2_endpoint), client(endpoint)
    vpc, subnet, template = network(ec2)
    ec2.modify_subnet_attribute(SubnetId=subnet, MapPublicIpOnLaunch={'Value': True})
    security = ec2.create_security_group(GroupName='refresh-versions', Description='Guest application', VpcId=vpc)['GroupId']
    ec2.authorize_security_group_ingress(GroupId=security, IpPermissions=[{'IpProtocol': 'tcp', 'FromPort': 8080, 'ToPort': 8080, 'IpRanges': [{'CidrIp': '127.0.0.0/8'}]}])
    def version(greeting):
        data = Path('tests/terraform/autoscaling/user-data.sh').read_text().replace('Terraform launched a real Linux application', greeting)
        return str(ec2.create_launch_template_version(LaunchTemplateId=template, SourceVersion='1', LaunchTemplateData={'UserData': base64.b64encode(data.encode()).decode(), 'SecurityGroupIds': [security]})['LaunchTemplateVersion']['VersionNumber'])
    def application(iid):
        instance = ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]
        return wait_application(instance['PublicIpAddress'], ec2, iid).strip()
    original = version('original')
    api.create_auto_scaling_group(AutoScalingGroupName='workers', MinSize=1, MaxSize=1, DesiredCapacity=1, VPCZoneIdentifier=subnet, LaunchTemplate={'LaunchTemplateId': template, 'Version': original})
    try:
        rows = wait_for(lambda: api.describe_auto_scaling_groups()['AutoScalingGroups'][0]['Instances'], lambda rows: len(rows) == 1, timeout=180)
        assert application(rows[0]['InstanceId']) == 'original'
        yield process, ec2, api, database, template, version, application
    finally:
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER IF EXISTS reject_version_ack')
        api.delete_auto_scaling_group(AutoScalingGroupName='workers', ForceDelete=True)
        wait_for(lambda: api.describe_auto_scaling_groups()['AutoScalingGroups'], lambda rows: not rows, timeout=180)
        ec2.delete_launch_template(LaunchTemplateId=template); ec2.delete_security_group(GroupId=security)
        ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)
    assert not ec2.describe_volumes()['Volumes'] and not ec2.describe_network_interfaces()['NetworkInterfaces']
    assert not list(ec2_database.with_suffix('.ec2').iterdir())


@pytest.mark.parametrize('selector', ['$Latest', '$Default', 'numeric'], ids=['latest', 'default', 'numeric'])
def test_symbolic_desired_version_changes_revisit_completed_replacements(guests, emulator, selector):
    process, ec2, api, database, template, version, application = guests
    def group(): return api.describe_auto_scaling_groups()['AutoScalingGroups'][0]
    original = group()['Instances'][0]['InstanceId']
    second = version('second')
    ec2.modify_launch_template(LaunchTemplateId=template, DefaultVersion=second)
    requested = second if selector == 'numeric' else selector
    rid = refresh(api, DesiredConfiguration={'LaunchTemplate': {'LaunchTemplateId': template, 'Version': requested}}, Preferences={'MinHealthyPercentage': 100, 'InstanceWarmup': 0, 'SkipMatching': True, 'BakeTime': 600})
    wait_for(lambda: record(api, rid), lambda r: r['Status'] == 'Baking', timeout=180)
    replaced = group()['Instances'][0]['InstanceId']; assert replaced != original
    assert application(replaced) == 'second'
    process.kill(); process.wait(timeout=10); start(emulator)
    assert record(api, rid)['Status'] == 'Baking'
    assert group()['Instances'][0]['InstanceId'] == replaced
    third = version('third')
    if selector == '$Default':
        time.sleep(1)
        assert record(api, rid)['Status'] == 'Baking'  # Creating a version does not move $Default.
        assert group()['Instances'][0]['InstanceId'] == replaced
        ec2.modify_launch_template(LaunchTemplateId=template, DefaultVersion=third)
    if selector != 'numeric':
        wait_for(lambda: group()['Instances'], lambda rows: any(m['LaunchTemplate']['Version'] == third for m in rows), timeout=20)
        wait_for(lambda: record(api, rid), lambda r: r['Status'] == 'Baking', timeout=180)
        current = group()['Instances'][0]
        assert current['InstanceId'] != replaced and current['LaunchTemplate']['Version'] == third
        assert application(current['InstanceId']) == 'third'
    else:
        time.sleep(1)
        assert record(api, rid)['Status'] == 'Baking'
        assert group()['Instances'][0]['InstanceId'] == replaced
        assert application(replaced) == 'second'
    # Shorten only the explicitly long bake deadline; every replacement and guest
    # response above is real, including the second rollout after the pointer moves.
    with sqlite3.connect(database) as db:
        db.execute("UPDATE autoscaling_refreshes SET internal=json_set(internal,'$.bakeUntil',0) WHERE id=?", (rid,))
    result = wait_for(lambda: record(api, rid), lambda r: r['Status'] == 'Successful')
    assert result['PercentageComplete'] == 100 and result['InstancesToUpdate'] == 0
    assert group()['LaunchTemplate']['Version'] == requested
    assert result['DesiredConfiguration']['LaunchTemplate']['Version'] == requested


@pytest.mark.parametrize('wait', [True, False], ids=['wait-for-launch', 'cancel-immediately'])
def test_cancelling_unacknowledged_native_launch_preserves_ownership_after_restart(guests, emulator, wait):
    process, ec2, api, database, template, version, application = guests
    def group(): return api.describe_auto_scaling_groups()['AutoScalingGroups'][0]
    original = group()['Instances'][0]['InstanceId']; initial = group()['LaunchTemplate']['Version']
    target = version('cancelled-launch')
    api.suspend_processes(AutoScalingGroupName='workers', ScalingProcesses=['Terminate'])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_version_ack BEFORE UPDATE ON autoscaling_refreshes WHEN json_extract(NEW.internal,'$.current.new') IS NOT NULL BEGIN SELECT RAISE(FAIL,'version ack failed'); END")
    rid = refresh(api, DesiredConfiguration={'LaunchTemplate': {'LaunchTemplateId': template, 'Version': target}}, Preferences={'MinHealthyPercentage': 100})
    wait_for(lambda: database.with_name('server.log').read_text(), lambda s: 'version ack failed' in s, timeout=180)
    running = {i['InstanceId'] for r in ec2.describe_instances()['Reservations'] for i in r['Instances'] if i['State']['Name'] == 'running'}
    assert len(running) == 2 and original in running
    replacement = (running - {original}).pop()
    api.cancel_instance_refresh(AutoScalingGroupName='workers', WaitForTransitioningInstances=wait)
    assert record(api, rid)['Status'] == ('Cancelling' if wait else 'Cancelled')
    if wait:
        error('InstanceRefreshInProgress', api.start_instance_refresh, AutoScalingGroupName='workers')
    else:
        other = refresh(api, Preferences={'SkipMatching': True})
        api.cancel_instance_refresh(AutoScalingGroupName='workers')
        assert record(api, other)['Status'] == 'Cancelled'
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_version_ack')
    start(emulator)
    wait_for(lambda: record(api, rid), lambda r: r['Status'] == 'Cancelled')
    wait_for(lambda: group()['Instances'], lambda rows: {m['InstanceId'] for m in rows} == running)
    assert group()['LaunchTemplate']['Version'] == initial
    assert application(original) == 'original' and application(replacement) == 'cancelled-launch'
    if not wait: assert record(api, other)['Status'] == 'Cancelled'
    api.resume_processes(AutoScalingGroupName='workers', ScalingProcesses=['Terminate'])
    wait_for(lambda: group()['Instances'], lambda rows: len(rows) == 1, timeout=120)
    assert group()['Instances'][0]['InstanceId'] == replacement
    followup = refresh(api, DesiredConfiguration={'LaunchTemplate': {'LaunchTemplateId': template, 'Version': target}}, Preferences={'SkipMatching': True})
    wait_for(lambda: record(api, followup), lambda r: r['Status'] == 'Successful')
    assert group()['Instances'][0]['InstanceId'] == replacement
    assert group()['LaunchTemplate']['Version'] == target
    if wait:
        # The ordinary API default (90%, omitted maximum) can terminate first.
        default = refresh(api)
        wait_for(lambda: record(api, default), lambda r: r['Status'] == 'Successful', timeout=180)
        last = group()['Instances'][0]['InstanceId']; assert last != replacement
        assert application(last) == 'cancelled-launch'
        activities = api.describe_scaling_activities(AutoScalingGroupName='workers')['Activities']
        terminated = next(a for a in activities if a['Description'] == 'Terminating EC2 instance: ' + replacement)
        launched = next(a for a in activities if a['Description'] == 'Launching a new EC2 instance: ' + last)
        assert launched['StartTime'] >= terminated['EndTime']


def test_deleted_symbolic_desired_template_fails_without_changing_group(emulator):
    _, endpoint, _ = start(emulator)
    ec2, api = ec2_client(endpoint), client(endpoint)
    vpc, subnet, template = network(ec2)
    desired = ec2.create_launch_template(LaunchTemplateName='desired', LaunchTemplateData={'ImageId': AMI, 'InstanceType': 't3.micro'})['LaunchTemplate']['LaunchTemplateId']
    api.create_auto_scaling_group(AutoScalingGroupName='workers', MinSize=0, MaxSize=0, DesiredCapacity=0, VPCZoneIdentifier=subnet, LaunchTemplate={'LaunchTemplateId': template, 'Version': '1'})
    rid = refresh(api, DesiredConfiguration={'LaunchTemplate': {'LaunchTemplateId': desired, 'Version': '$Latest'}}, Preferences={'BakeTime': 600})
    wait_for(lambda: record(api, rid), lambda r: r['Status'] == 'Baking')
    ec2.delete_launch_template(LaunchTemplateId=desired)
    failed = wait_for(lambda: record(api, rid), lambda r: r['Status'] == 'Failed')
    assert desired in failed['StatusReason'] and 'does not exist' in failed['StatusReason']
    group = api.describe_auto_scaling_groups()['AutoScalingGroups'][0]
    assert group['LaunchTemplate']['LaunchTemplateId'] == template and group['LaunchTemplate']['Version'] == '1'
    restored = refresh(api, Preferences={'SkipMatching': True})
    wait_for(lambda: record(api, restored), lambda r: r['Status'] == 'Successful')
    api.delete_auto_scaling_group(AutoScalingGroupName='workers')
    wait_for(lambda: api.describe_auto_scaling_groups()['AutoScalingGroups'], lambda rows: not rows)
    ec2.delete_launch_template(LaunchTemplateId=template); ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)


def test_skip_matching_replaces_member_whose_instance_type_was_changed(guests):
    _, ec2, api, _, _, _, application = guests
    def group(): return api.describe_auto_scaling_groups()['AutoScalingGroups'][0]
    original = group()['Instances'][0]['InstanceId']
    api.suspend_processes(AutoScalingGroupName='workers', ScalingProcesses=['ReplaceUnhealthy'])
    ec2.stop_instances(InstanceIds=[original], Force=True)
    ec2.modify_instance_attribute(InstanceId=original, InstanceType={'Value': 't2.small'})
    wait_for(lambda: group()['Instances'][0]['InstanceType'], lambda kind: kind == 't2.small')
    ec2.start_instances(InstanceIds=[original])
    assert application(original) == 'original'
    api.set_instance_health(InstanceId=original, HealthStatus='Healthy', ShouldRespectGracePeriod=False)
    rid = refresh(api, Preferences={'SkipMatching': True, 'MinHealthyPercentage': 100})
    wait_for(lambda: record(api, rid), lambda r: r['Status'] == 'Successful', timeout=180)
    member = group()['Instances'][0]
    assert member['InstanceId'] != original and member['InstanceType'] == 't3.micro'
    assert member['LaunchTemplate']['Version'] == group()['LaunchTemplate']['Version']
    assert application(member['InstanceId']) == 'original'
