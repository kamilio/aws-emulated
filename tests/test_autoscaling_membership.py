"""Membership against seeded EC2 inventory; launches remain suspended throughout."""
import json
import os
import sqlite3
import time
import uuid

import pytest

from test_autoscaling import client, network
from test_autoscaling_schedules import group
from test_instances import ec2_client
from test_launch_templates import error


@pytest.fixture
def stack(emulator):
    process, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    api, ec2 = client(endpoint), ec2_client(endpoint)
    resources = network(ec2)
    for name in ['first', 'second']:
        api.create_auto_scaling_group(AutoScalingGroupName=name, MinSize=0, MaxSize=3,
            DesiredCapacity=0, VPCZoneIdentifier=resources[1],
            LaunchTemplate={'LaunchTemplateId': resources[2]},
            Tags=[{'Key': 'Environment', 'Value': 'local', 'PropagateAtLaunch': True}])
        api.suspend_processes(AutoScalingGroupName=name, ScalingProcesses=['Launch'])
    return process, endpoint, database, api, ec2, resources


def seed(stack, state='running', zone='us-east-1a', vpc=None):
    _, _, database, _, _, resources = stack
    iid = 'i-' + uuid.uuid4().hex[:17]
    with sqlite3.connect(database) as db:
        account, region = db.execute("SELECT account,region FROM autoscaling_groups WHERE name='first'").fetchone()
        instance = {'instanceId': iid, 'instanceType': 't3.micro',
            'instanceState': {'code': 16 if state == 'running' else 80, 'name': state},
            'placement': {'availabilityZone': zone}, 'subnetId': resources[1],
            'vpcId': vpc or resources[0], 'tagSet': [{'key': 'Environment', 'value': 'old'}],
            'blockDeviceMapping': [], 'networkInterfaceSet': []}
        # Use the externally managed EC2 inventory path. These records have no
        # root disk and must never trigger a guest boot during emulator recovery.
        db.execute("INSERT INTO ec2_resources(account,region,kind,id,document,attributes) VALUES(?,?,'instance',?,?,?)",
            (account, region, iid, json.dumps(instance), json.dumps({'runtime': 'eks'})))
    return iid


def inventory(database, iid):
    with sqlite3.connect(database) as db:
        document, attributes = db.execute("SELECT document,attributes FROM ec2_resources WHERE kind='instance' AND id=?", (iid,)).fetchone()
        return json.loads(document), json.loads(attributes)


def test_attach_detach_ownership_tags_and_restart(stack, emulator):
    process, _, database, api, _, _ = stack
    iid = seed(stack)
    api.attach_instances(AutoScalingGroupName='first', InstanceIds=[iid])
    attached = group(api)
    assert attached['DesiredCapacity'] == 1
    assert attached['Instances'][0]['InstanceId'] == iid
    assert attached['Instances'][0]['LifecycleState'] == 'InService'
    document, attributes = inventory(database, iid)
    assert attributes['autoScalingOwner'] == attached['AutoScalingGroupARN']
    assert {tag['key']: tag['value'] for tag in document['tagSet']} == {
        'Environment': 'local', 'aws:autoscaling:groupName': 'first'}
    error('ValidationError', api.attach_instances, AutoScalingGroupName='second', InstanceIds=[iid])
    process.kill(); process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    assert group(api)['Instances'] == attached['Instances']
    activities = api.detach_instances(AutoScalingGroupName='first', InstanceIds=[iid],
        ShouldDecrementDesiredCapacity=True)['Activities']
    assert len(activities) == 1 and activities[0]['StatusCode'] == 'Successful'
    assert group(api)['DesiredCapacity'] == 0 and group(api)['Instances'] == []
    document, attributes = inventory(database, iid)
    assert document['instanceState']['name'] == 'running'
    assert 'autoScalingOwner' not in attributes
    assert document['tagSet'] == [{'key': 'Environment', 'value': 'local'}]
    api.attach_instances(AutoScalingGroupName='second', InstanceIds=[iid])
    assert inventory(database, iid)[1]['autoScalingOwner'].endswith(':autoScalingGroupName/second')


@pytest.mark.parametrize('decrement', [True, False])
def test_standby_capacity_health_and_restart(stack, emulator, decrement):
    process, _, database, api, _, _ = stack
    ids = [seed(stack), seed(stack)]
    api.attach_instances(AutoScalingGroupName='first', InstanceIds=ids)
    api.enter_standby(AutoScalingGroupName='first', InstanceIds=[ids[0]],
        ShouldDecrementDesiredCapacity=decrement)
    assert group(api)['DesiredCapacity'] == (1 if decrement else 2)
    # A stopped standby instance must retain health; capacity accounting must not
    # terminate the other InService member when desired excludes standby.
    with sqlite3.connect(database) as db:
        db.execute("UPDATE ec2_resources SET document=json_set(document,'$.instanceState.name','stopped','$.instanceState.code',80) WHERE id=?", (ids[0],))
    process.kill(); process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    time.sleep(1)
    members = {m['InstanceId']: m for m in group(api)['Instances']}
    assert set(members) == set(ids)
    assert members[ids[0]]['LifecycleState'] == 'Standby'
    assert members[ids[0]]['HealthStatus'] == 'Healthy'
    assert members[ids[1]]['LifecycleState'] == 'InService'
    error('ValidationError', api.exit_standby, AutoScalingGroupName='first', InstanceIds=[ids[0]])
    with sqlite3.connect(database) as db:
        db.execute("UPDATE ec2_resources SET document=json_set(document,'$.instanceState.name','running','$.instanceState.code',16) WHERE id=?", (ids[0],))
    api.exit_standby(AutoScalingGroupName='first', InstanceIds=[ids[0]])
    assert group(api)['DesiredCapacity'] == (2 if decrement else 3)
    assert all(m['LifecycleState'] == 'InService' for m in group(api)['Instances'])
    api.detach_instances(AutoScalingGroupName='first', InstanceIds=[ids[0]], ShouldDecrementDesiredCapacity=False)
    assert group(api)['DesiredCapacity'] == (2 if decrement else 3)
    assert inventory(database, ids[0])[0]['instanceState']['name'] == 'running'


def test_membership_validation_is_atomic(stack):
    _, endpoint, database, api, _, _ = stack
    iid = seed(stack)
    invalid_ids = [seed(stack, state='stopped'), seed(stack, zone='us-east-1b'),
        seed(stack, vpc='vpc-00000000000000000'), 'i-00000000000000000']
    for invalid in invalid_ids:
        error('ValidationError', api.attach_instances, AutoScalingGroupName='first', InstanceIds=[iid, invalid])
        assert group(api)['Instances'] == [] and group(api)['DesiredCapacity'] == 0
        assert 'autoScalingOwner' not in inventory(database, iid)[1]
    error('ValidationError', api.attach_instances, AutoScalingGroupName='first', InstanceIds=[iid, iid])
    error('ValidationError', client(endpoint, region='us-west-2').attach_instances,
        AutoScalingGroupName='first', InstanceIds=[iid])
    error('ValidationError', client(endpoint, key='111111111111').attach_instances,
        AutoScalingGroupName='first', InstanceIds=[iid])
    api.attach_instances(AutoScalingGroupName='first', InstanceIds=[iid])
    error('ValidationError', api.exit_standby, AutoScalingGroupName='first', InstanceIds=[iid])
    error('ValidationError', api.detach_instances, AutoScalingGroupName='first',
        InstanceIds=[iid, invalid_ids[0]], ShouldDecrementDesiredCapacity=False)
    assert len(group(api)['Instances']) == 1
    api.update_auto_scaling_group(AutoScalingGroupName='first', MinSize=1)
    error('ValidationError', api.enter_standby, AutoScalingGroupName='first',
        InstanceIds=[iid], ShouldDecrementDesiredCapacity=True)
    error('ValidationError', api.detach_instances, AutoScalingGroupName='first',
        InstanceIds=[iid], ShouldDecrementDesiredCapacity=True)
    api.update_auto_scaling_group(AutoScalingGroupName='first', MaxSize=1)
    error('ValidationError', api.attach_instances, AutoScalingGroupName='first', InstanceIds=[seed(stack)])
    api.enter_standby(AutoScalingGroupName='first', InstanceIds=[iid], ShouldDecrementDesiredCapacity=False)
    error('ValidationError', api.enter_standby, AutoScalingGroupName='first', InstanceIds=[iid], ShouldDecrementDesiredCapacity=False)
    error('ValidationError', api.exit_standby, AutoScalingGroupName='first', InstanceIds=[iid])
    assert group(api)['Instances'][0]['LifecycleState'] == 'Standby'


def test_failed_checkpoint_rolls_back_ec2_and_membership(stack):
    _, _, database, api, _, _ = stack
    iid = seed(stack)
    before = inventory(database, iid)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_membership BEFORE UPDATE ON autoscaling_groups BEGIN SELECT RAISE(ABORT,'injected membership failure'); END")
    try:
        error('InternalError', api.attach_instances, AutoScalingGroupName='first', InstanceIds=[iid])
    finally:
        with sqlite3.connect(database) as db:
            db.execute('DROP TRIGGER reject_membership')
    assert group(api)['Instances'] == [] and group(api)['DesiredCapacity'] == 0
    assert inventory(database, iid) == before
    assert api.describe_scaling_activities(AutoScalingGroupName='first')['Activities'] == []
