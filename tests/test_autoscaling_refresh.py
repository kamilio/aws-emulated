import base64
import os
import sqlite3
from pathlib import Path

import pytest

from test_autoscaling import client, network, wait_for
from test_launch_templates import error
from test_instances import AMI, ec2_client, vm_tools, wait_application


def start(emulator, *args):
    return emulator(*args, executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))


def refresh(api, name='workers', **kwargs):
    return api.start_instance_refresh(AutoScalingGroupName=name, **kwargs)['InstanceRefreshId']


def record(api, id, name='workers'):
    return api.describe_instance_refreshes(AutoScalingGroupName=name, InstanceRefreshIds=[id])['InstanceRefreshes'][0]


def test_refresh_validation_history_scope_atomicity_and_restart(emulator):
    process, endpoint, database = start(emulator)
    ec2, api = ec2_client(endpoint), client(endpoint)
    vpc, subnet, template = network(ec2)
    api.create_auto_scaling_group(AutoScalingGroupName='workers', MinSize=0, MaxSize=2, DesiredCapacity=0, DefaultInstanceWarmup=7, VPCZoneIdentifier=subnet, LaunchTemplate={'LaunchTemplateId': template})
    api.suspend_processes(AutoScalingGroupName='workers', ScalingProcesses=['InstanceRefresh'])
    for config in [dict(Preferences={'MinHealthyPercentage': 101}), dict(Preferences={'MaxHealthyPercentage': 150}), dict(Preferences={'MinHealthyPercentage': 0, 'MaxHealthyPercentage': 200}), dict(Preferences={'InstanceWarmup': 172801}), dict(Preferences={'ScaleInProtectedInstances': 'invalid'})]:
        error('ValidationError', api.start_instance_refresh, AutoScalingGroupName='workers', **config)
    error('ValidationError', api.start_instance_refresh, AutoScalingGroupName='workers', Preferences={'AutoRollback': True})
    error('NotImplemented', api.start_instance_refresh, AutoScalingGroupName='workers', Preferences={'CheckpointPercentages': [50, 100]})
    error('NotImplemented', api.start_instance_refresh, AutoScalingGroupName='workers', DesiredConfiguration={'MixedInstancesPolicy': {'LaunchTemplate': {'LaunchTemplateSpecification': {'LaunchTemplateId': template}}}})
    assert not api.describe_instance_refreshes(AutoScalingGroupName='workers')['InstanceRefreshes']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_refresh BEFORE INSERT ON autoscaling_refreshes BEGIN SELECT RAISE(FAIL, 'refresh write failed'); END")
    error('InternalError', api.start_instance_refresh, AutoScalingGroupName='workers')
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_refresh')
    second_version = str(ec2.create_launch_template_version(LaunchTemplateId=template, SourceVersion='1', LaunchTemplateData={'InstanceType': 't3.small'})['LaunchTemplateVersion']['VersionNumber'])
    first = refresh(api, DesiredConfiguration={'LaunchTemplate': {'LaunchTemplateId': template, 'Version': second_version}}, Preferences={'SkipMatching': True})
    error('ValidationError', api.update_auto_scaling_group, AutoScalingGroupName='workers', LaunchTemplate={'LaunchTemplateId': template, 'Version': second_version})
    api.update_auto_scaling_group(AutoScalingGroupName='workers', MaxSize=3)
    initial = record(api, first)
    assert initial['Preferences']['InstanceWarmup'] == 7
    assert initial['Status'] == 'Pending'
    error('InstanceRefreshInProgress', api.start_instance_refresh, AutoScalingGroupName='workers')
    for other in [client(endpoint, region='eu-west-1'), client(endpoint, key='111111111111')]:
        error('ValidationError', other.describe_instance_refreshes, AutoScalingGroupName='workers')
    process.kill(); process.wait(timeout=10); start(emulator)
    assert record(api, first)['StartTime'] == initial['StartTime']
    assert api.cancel_instance_refresh(AutoScalingGroupName='workers')['InstanceRefreshId'] == first
    assert record(api, first)['Status'] == 'Cancelled'
    error('ActiveInstanceRefreshNotFound', api.cancel_instance_refresh, AutoScalingGroupName='workers')
    second = refresh(api, Preferences={'BakeTime': 3600})
    api.resume_processes(AutoScalingGroupName='workers', ScalingProcesses=['InstanceRefresh'])
    wait_for(lambda: record(api, second), lambda r: r['Status'] == 'Baking')
    with sqlite3.connect(database) as db:
        db.execute("UPDATE autoscaling_refreshes SET internal=json_set(internal,'$.bakeUntil',0) WHERE id=?", (second,))
    final = wait_for(lambda: record(api, second), lambda r: r['Status'] == 'Successful')
    assert final['PercentageComplete'] == 100 and final['InstancesToUpdate'] == 0 and final['EndTime'] >= final['StartTime']
    page = api.describe_instance_refreshes(AutoScalingGroupName='workers', MaxRecords=1)
    assert page['InstanceRefreshes'][0]['InstanceRefreshId'] == second
    assert api.describe_instance_refreshes(AutoScalingGroupName='workers', MaxRecords=1, NextToken=page['NextToken'])['InstanceRefreshes'][0]['InstanceRefreshId'] == first
    error('ValidationError', api.describe_instance_refreshes, AutoScalingGroupName='workers', InstanceRefreshIds=[first], NextToken=page['NextToken'])
    api.delete_auto_scaling_group(AutoScalingGroupName='workers')
    wait_for(lambda: api.describe_auto_scaling_groups()['AutoScalingGroups'], lambda rows: not rows)
    with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM autoscaling_refreshes').fetchone()[0] == 0
    ec2.delete_launch_template(LaunchTemplateId=template); ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)


@pytest.mark.parametrize('unhealthy', [False, True], ids=['replay', 'unhealthy-replacement'])
def test_real_rolling_refresh_keeps_capacity_replays_failed_ack_and_survives_restart(emulator, vm_tools, unhealthy):
    qemu, qemu_img, image = vm_tools
    process, endpoint, database = start(emulator, '--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}')
    ec2, api = ec2_client(endpoint), client(endpoint)
    vpc, subnet, template = network(ec2)
    ec2.modify_subnet_attribute(SubnetId=subnet, MapPublicIpOnLaunch={'Value': True})
    security = ec2.create_security_group(GroupName='refresh', Description='Guest application', VpcId=vpc)['GroupId']
    ec2.authorize_security_group_ingress(GroupId=security, IpPermissions=[{'IpProtocol': 'tcp', 'FromPort': 8080, 'ToPort': 8080, 'IpRanges': [{'CidrIp': '127.0.0.0/8'}]}])
    def version(greeting):
        data = Path('tests/terraform/autoscaling/user-data.sh').read_text().replace('Terraform launched a real Linux application', greeting)
        return str(ec2.create_launch_template_version(LaunchTemplateId=template, SourceVersion='1', LaunchTemplateData={'UserData': base64.b64encode(data.encode()).decode(), 'SecurityGroupIds': [security]})['LaunchTemplateVersion']['VersionNumber'])
    old_version = version('old-generation')
    api.create_auto_scaling_group(AutoScalingGroupName='workers', MinSize=2, MaxSize=2, DesiredCapacity=2, VPCZoneIdentifier=subnet, LaunchTemplate={'LaunchTemplateId': template, 'Version': old_version})
    def group(): return api.describe_auto_scaling_groups(AutoScalingGroupNames=['workers'])['AutoScalingGroups'][0]
    def members(n): return wait_for(lambda: group()['Instances'], lambda rows: len(rows) == n and all(m['LifecycleState'] == 'InService' for m in rows), timeout=180)
    def application(iid):
        info = ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]
        return wait_application(info['PublicIpAddress'], ec2, iid).strip()
    try:
        original = {m['InstanceId'] for m in members(2)}
        for iid in original: assert application(iid) == 'old-generation'
        target = version('new-generation')
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER reject_ack BEFORE UPDATE ON autoscaling_refreshes WHEN json_extract(NEW.internal,'$.current.new') IS NOT NULL BEGIN SELECT RAISE(FAIL,'refresh ack failed'); END")
        rid = refresh(api, DesiredConfiguration={'LaunchTemplate': {'LaunchTemplateId': template, 'Version': target}}, Preferences={'MinHealthyPercentage': 100, 'InstanceWarmup': 10, 'SkipMatching': True})
        wait_for(lambda: database.with_name('server.log').read_text(), lambda s: 'refresh ack failed' in s, timeout=180)
        assert {m['InstanceId'] for m in group()['Instances']} == original
        instances = [i for r in ec2.describe_instances()['Reservations'] for i in r['Instances'] if i['State']['Name'] == 'running']
        assert len(instances) == 3
        replacement = ({i['InstanceId'] for i in instances} - original).pop()
        process.kill(); process.wait(timeout=10)
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_ack')
        process, _, _ = start(emulator)
        wait_for(lambda: group()['Instances'], lambda rows: any(m['InstanceId'] == replacement for m in rows))
        if unhealthy:
            api.set_instance_protection(AutoScalingGroupName='workers', InstanceIds=list(original), ProtectedFromScaleIn=True)
            api.set_instance_health(InstanceId=replacement, HealthStatus='Unhealthy', ShouldRespectGracePeriod=False)
            wait_for(lambda: ec2.describe_instances(InstanceIds=[replacement])['Reservations'][0]['Instances'][0]['State']['Name'], lambda state: state == 'terminated', timeout=120)
            wait_for(lambda: {m['InstanceId'] for m in group()['Instances']}, lambda ids: ids == original)
            wait_for(lambda: record(api, rid), lambda r: 'protection' in r['StatusReason'])
            api.set_instance_protection(AutoScalingGroupName='workers', InstanceIds=list(original), ProtectedFromScaleIn=False)
        def progress():
            rows = group()['Instances']
            assert len(rows) >= 2
            assert len([r for r in rows if r['LifecycleState'].startswith('Terminating')]) <= 1
            return record(api, rid)
        completed = wait_for(progress, lambda r: r['Status'] == 'Successful', timeout=180)
        assert completed['PercentageComplete'] == 100 and completed['InstancesToUpdate'] == 0
        current = members(2); ids = {m['InstanceId'] for m in current}
        assert original.isdisjoint(ids)
        assert (replacement in ids) is not unhealthy
        assert all(m['LaunchTemplate']['Version'] == target for m in current)
        assert group()['LaunchTemplate']['Version'] == target
        for iid in ids: assert application(iid) == 'new-generation'
        skipped = refresh(api, Preferences={'SkipMatching': True})
        wait_for(lambda: record(api, skipped), lambda r: r['Status'] == 'Successful')
        assert {m['InstanceId'] for m in members(2)} == ids
        api.set_instance_protection(AutoScalingGroupName='workers', InstanceIds=list(ids), ProtectedFromScaleIn=True)
        blocked = refresh(api)
        wait_for(lambda: record(api, blocked), lambda r: 'protection' in r['StatusReason'])
        api.cancel_instance_refresh(AutoScalingGroupName='workers')
        assert record(api, blocked)['Status'] == 'Cancelled'
        ignored = refresh(api, Preferences={'ScaleInProtectedInstances': 'Ignore'})
        wait_for(lambda: record(api, ignored), lambda r: r['Status'] == 'Successful')
        assert {m['InstanceId'] for m in members(2)} == ids
        blocked = refresh(api)
        wait_for(lambda: record(api, blocked), lambda r: 'protection' in r['StatusReason'])
        with sqlite3.connect(database) as db:
            db.execute("UPDATE autoscaling_refreshes SET internal=json_set(internal,'$.blockedSince',0) WHERE id=?", (blocked,))
        assert wait_for(lambda: record(api, blocked), lambda r: r['Status'] == 'Failed')['InstancesToUpdate'] == 2
        bad = str(ec2.create_launch_template_version(LaunchTemplateId=template, SourceVersion=target, LaunchTemplateData={'ImageId': 'ami-fffffffffffffffff'})['LaunchTemplateVersion']['VersionNumber'])
        failed = refresh(api, DesiredConfiguration={'LaunchTemplate': {'LaunchTemplateId': template, 'Version': bad}}, Preferences={'MinHealthyPercentage': 100, 'ScaleInProtectedInstances': 'Refresh'})
        failure = wait_for(lambda: record(api, failed), lambda r: r['Status'] == 'Failed')
        assert 'AMI' in failure['StatusReason']
        assert group()['LaunchTemplate']['Version'] == target
        assert {m['InstanceId'] for m in members(2)} == ids
        if unhealthy:
            api.set_instance_protection(AutoScalingGroupName='workers', InstanceIds=list(ids), ProtectedFromScaleIn=False)
            api.suspend_processes(AutoScalingGroupName='workers', ScalingProcesses=['InstanceRefresh'])
            repair = refresh(api, Preferences={'MinHealthyPercentage': 100, 'InstanceWarmup': 0})
            # The second queued member is unhealthy. Waiting on the healthy first
            # member would deadlock its healthy-capacity floor instead of repairing it.
            sick = group()['Instances'][-1]['InstanceId']
            api.set_instance_health(InstanceId=sick, HealthStatus='Unhealthy', ShouldRespectGracePeriod=False)
            api.resume_processes(AutoScalingGroupName='workers', ScalingProcesses=['InstanceRefresh'])
            wait_for(lambda: record(api, repair), lambda r: r['Status'] == 'Successful', timeout=180)
            repaired = {m['InstanceId'] for m in members(2)}
            assert ids.isdisjoint(repaired)
            for iid in repaired: assert application(iid) == 'new-generation'
    finally:
        api.delete_auto_scaling_group(AutoScalingGroupName='workers', ForceDelete=True)
        wait_for(lambda: api.describe_auto_scaling_groups()['AutoScalingGroups'], lambda rows: not rows, timeout=180)
        ec2.delete_launch_template(LaunchTemplateId=template); ec2.delete_security_group(GroupId=security)
        ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)
    assert not ec2.describe_volumes()['Volumes'] and not ec2.describe_network_interfaces()['NetworkInterfaces']
    assert not list(database.with_suffix('.ec2').iterdir())
