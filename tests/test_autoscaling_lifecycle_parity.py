"""Explicit termination against synthetic EC2 acknowledgements; no guest launch."""
import sqlite3

import pytest

from test_autoscaling import client, wait_for
from test_autoscaling_lifecycle import TERMINATE, complete, internal, put, seed_launch, stack
from test_autoscaling_schedules import group
from test_launch_templates import error


@pytest.mark.parametrize('decrement', [True, False])
def test_explicit_termination_capacity_activity_and_lifecycle(stack, decrement):
    _, _, database, api, ec2, _ = stack
    iid = seed_launch(stack)
    api.set_instance_protection(AutoScalingGroupName='first', InstanceIds=[iid],
        ProtectedFromScaleIn=True)
    put(api, 'terminate', transition=TERMINATE)
    activity = api.terminate_instance_in_auto_scaling_group(InstanceId=iid,
        ShouldDecrementDesiredCapacity=decrement)['Activity']
    assert activity['StatusCode'] == 'InProgress'
    assert activity['AutoScalingGroupName'] == 'first'
    assert activity['Progress'] == 0
    assert group(api)['DesiredCapacity'] == (0 if decrement else 1)
    assert group(api)['Instances'][0]['LifecycleState'] == 'Terminating:Wait'
    assert internal(database)['task']['id'] == activity['ActivityId']
    assert ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]['State']['Name'] == 'running'
    error('ResourceContention', api.terminate_instance_in_auto_scaling_group,
        InstanceId=iid, ShouldDecrementDesiredCapacity=decrement)
    complete(api, 'terminate', InstanceId=iid)
    wait_for(lambda: group(api)['Instances'], lambda rows: not rows)
    finished = wait_for(lambda: api.describe_scaling_activities(
        AutoScalingGroupName='first', ActivityIds=[activity['ActivityId']])['Activities'][0],
        lambda row: row['StatusCode'] == 'Successful')
    assert finished['Progress'] == 100 and finished['EndTime'] >= finished['StartTime']
    assert group(api)['DesiredCapacity'] == (0 if decrement else 1)
    assert ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]['State']['Name'] == 'terminated'
    if not decrement:
        # Resume the reconciler with an unavailable synthetic AMI. A failed launch
        # activity proves replacement was attempted without starting any compute.
        api.resume_processes(AutoScalingGroupName='first', ScalingProcesses=['Launch'])
        wait_for(lambda: api.describe_scaling_activities(AutoScalingGroupName='first')['Activities'],
            lambda rows: any(r['StatusCode'] == 'Failed' and 'Launching' in r['Description'] for r in rows))


def test_explicit_termination_validation_scope_and_atomicity(stack):
    _, endpoint, database, api, _, _ = stack
    iid = seed_launch(stack)
    api.update_auto_scaling_group(AutoScalingGroupName='first', MinSize=1)
    before = group(api)
    error('ValidationError', api.terminate_instance_in_auto_scaling_group,
        InstanceId=iid, ShouldDecrementDesiredCapacity=True)
    assert group(api) == before
    for other in [client(endpoint, region='eu-west-1'), client(endpoint, key='111111111111')]:
        error('ValidationError', other.terminate_instance_in_auto_scaling_group,
            InstanceId=iid, ShouldDecrementDesiredCapacity=False)
    error('ValidationError', api.terminate_instance_in_auto_scaling_group,
        InstanceId='i-00000000000000000', ShouldDecrementDesiredCapacity=False)
    put(api, 'terminate', transition=TERMINATE)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_termination BEFORE INSERT ON autoscaling_activities BEGIN SELECT RAISE(FAIL, 'activity failed'); END")
    error('InternalError', api.terminate_instance_in_auto_scaling_group,
        InstanceId=iid, ShouldDecrementDesiredCapacity=False)
    assert group(api) == before
    assert not internal(database).get('task')
    assert not internal(database).get('lifecycleActions')
