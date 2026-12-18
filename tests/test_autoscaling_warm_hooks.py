"""Warm pool lifecycle hooks gate loopback guest transitions through the SDK."""

from test_autoscaling import wait_for
from test_autoscaling_warm_runtime import (
    create, delete, group, guests, independent, members, pool, services,
)


def test_warm_launch_promotion_and_scale_in_reuse_hooks(guests):
    s, instances, calls = guests
    api, *_ = create(s, desired=0)
    args = {'AutoScalingGroupName': 'workers'}
    for name, transition in [('launch', 'LAUNCHING'), ('terminate', 'TERMINATING')]:
        api.put_lifecycle_hook(**args, LifecycleHookName=name,
                               LifecycleTransition=f'autoscaling:EC2_INSTANCE_{transition}')
    api.put_warm_pool(**args, PoolState='Stopped', MaxGroupPreparedCapacity=1,
                      InstanceReusePolicy={'ReuseOnScaleIn': True})
    iid = pool(api, 1, 'Pending:Wait')[0]['InstanceId']
    assert group(api)['Instances'] == []
    assert instances[iid]['instanceState']['name'] == 'running'
    assert not any(task['kind'] == 'stop' for task in calls)
    api.complete_lifecycle_action(**args, LifecycleHookName='launch', InstanceId=iid,
                                  LifecycleActionResult='CONTINUE')
    assert pool(api, 1, 'Stopped')[0]['InstanceId'] == iid

    api.set_desired_capacity(**args, DesiredCapacity=1)
    pending = wait_for(lambda: group(api)['Instances'],
                       lambda rows: len(rows) == 1 and rows[0]['LifecycleState'] == 'Pending:Wait')
    assert pending[0]['InstanceId'] == iid
    pool(api, 0, 'Stopped')
    assert instances[iid]['instanceState']['name'] == 'running'
    api.complete_lifecycle_action(**args, LifecycleHookName='launch', InstanceId=iid,
                                  LifecycleActionResult='CONTINUE')
    assert members(api, 1)[0]['InstanceId'] == iid

    api.set_desired_capacity(**args, DesiredCapacity=0)
    assert pool(api, 1, 'Pending:Wait')[0]['InstanceId'] == iid
    assert group(api)['Instances'] == []
    assert instances[iid]['instanceState']['name'] == 'running'
    api.complete_lifecycle_action(**args, LifecycleHookName='terminate', InstanceId=iid,
                                  LifecycleActionResult='CONTINUE')
    assert pool(api, 1, 'Stopped')[0]['InstanceId'] == iid
    assert len(instances) == 1
    for name in ['launch', 'terminate']:
        api.delete_lifecycle_hook(**args, LifecycleHookName=name)
    delete(api, instances)


def test_warm_launch_heartbeat_and_restart_preserve_wait(guests, emulator):
    s, instances, calls = guests
    api, *_ = create(s, desired=0)
    args = {'AutoScalingGroupName': 'workers'}
    api.put_lifecycle_hook(**args, LifecycleHookName='launch', HeartbeatTimeout=60,
                           LifecycleTransition='autoscaling:EC2_INSTANCE_LAUNCHING')
    api.put_warm_pool(**args, MaxGroupPreparedCapacity=1)
    iid = pool(api, 1, 'Pending:Wait')[0]['InstanceId']
    api.record_lifecycle_action_heartbeat(**args, LifecycleHookName='launch', InstanceId=iid)
    assert pool(api, 1, 'Pending:Wait')[0]['InstanceId'] == iid
    s.process.kill()
    s.process.wait(timeout=10)
    s.process, _, _ = emulator(*s.args, executable=s.binary)
    assert pool(api, 1, 'Pending:Wait')[0]['InstanceId'] == iid
    api.record_lifecycle_action_heartbeat(**args, LifecycleHookName='launch', InstanceId=iid)
    api.complete_lifecycle_action(**args, LifecycleHookName='launch', InstanceId=iid,
                                  LifecycleActionResult='CONTINUE')
    assert pool(api, 1, 'Stopped')[0]['InstanceId'] == iid
    assert len([task for task in calls if task['kind'] == 'launch']) == 1
    api.delete_lifecycle_hook(**args, LifecycleHookName='launch')
    delete(api, instances)


def test_pool_shrink_waits_for_termination_hook(guests):
    s, instances, calls = guests
    api, *_ = create(s, desired=0)
    args = {'AutoScalingGroupName': 'workers'}
    api.put_warm_pool(**args, PoolState='Running', MaxGroupPreparedCapacity=1)
    iid = pool(api, 1, 'Running')[0]['InstanceId']
    api.put_lifecycle_hook(**args, LifecycleHookName='terminate',
                           LifecycleTransition='autoscaling:EC2_INSTANCE_TERMINATING')
    api.put_warm_pool(**args, PoolState='Running', MaxGroupPreparedCapacity=0)
    assert pool(api, 1, 'Terminating:Wait')[0]['InstanceId'] == iid
    assert instances[iid]['instanceState']['name'] == 'running'
    assert not any(task['kind'] == 'terminate' for task in calls)
    api.record_lifecycle_action_heartbeat(**args, LifecycleHookName='terminate', InstanceId=iid)
    api.complete_lifecycle_action(**args, LifecycleHookName='terminate', InstanceId=iid,
                                  LifecycleActionResult='CONTINUE')
    pool(api, 0, 'Running')
    wait_for(lambda: instances[iid]['instanceState']['name'], lambda state: state == 'terminated')
    api.delete_lifecycle_hook(**args, LifecycleHookName='terminate')
    delete(api, instances)


def test_abandoned_warm_launch_is_terminated_and_replaced(guests):
    s, instances, _ = guests
    api, *_ = create(s, desired=0)
    args = {'AutoScalingGroupName': 'workers'}
    api.put_lifecycle_hook(**args, LifecycleHookName='launch',
                           LifecycleTransition='autoscaling:EC2_INSTANCE_LAUNCHING')
    api.put_warm_pool(**args, MaxGroupPreparedCapacity=1)
    abandoned = pool(api, 1, 'Pending:Wait')[0]['InstanceId']
    api.complete_lifecycle_action(**args, LifecycleHookName='launch', InstanceId=abandoned,
                                  LifecycleActionResult='ABANDON')
    replacement = wait_for(
        lambda: api.describe_warm_pool(**args)['Instances'],
        lambda rows: len(rows) == 1 and rows[0]['InstanceId'] != abandoned
        and rows[0]['LifecycleState'] == 'Warmed:Pending:Wait',
    )[0]['InstanceId']
    assert instances[abandoned]['instanceState']['name'] == 'terminated'
    assert group(api)['Instances'] == []
    api.complete_lifecycle_action(**args, LifecycleHookName='launch', InstanceId=replacement,
                                  LifecycleActionResult='CONTINUE')
    assert pool(api, 1, 'Stopped')[0]['InstanceId'] == replacement
    assert len(instances) == 2
    api.delete_lifecycle_hook(**args, LifecycleHookName='launch')
    delete(api, instances)


def test_warm_hook_sqs_origins_and_tokens(request, monkeypatch):
    import os
    import pytest
    from test_sns import client, queue
    from test_lambda_sqs import receive

    binary = os.environ.get('AWS_MOCK_AUTOSCALING_SQS_BINARY')
    if not binary:
        pytest.skip('Set AWS_MOCK_AUTOSCALING_SQS_BINARY to cli,autoscaling,sqs')
    monkeypatch.setenv('AWS_MOCK_AUTOSCALING_BINARY', binary)
    s, instances, _ = request.getfixturevalue('guests')
    api, *_ = create(s, desired=0)
    sqs = client(s.endpoint, 'sqs', account='000000000000')
    url, arn = queue(sqs, 'warm-events')
    args = {'AutoScalingGroupName': 'workers'}
    for hook in ['LAUNCHING', 'TERMINATING']:
        api.put_lifecycle_hook(**args, LifecycleHookName=hook,
                               LifecycleTransition='autoscaling:EC2_INSTANCE_' + hook,
                               RoleARN='arn:aws:iam::000000000000:role/local',
                               NotificationTargetARN=arn)
        assert receive(sqs, url)['Event'] == 'autoscaling:TEST_NOTIFICATION'

    def acknowledge(origin, destination, hook):
        detail = receive(sqs, url, timeout=15)
        assert (detail['Origin'], detail['Destination']) == (origin, destination)
        assert detail['LifecycleHookName'] == hook
        api.complete_lifecycle_action(**args, LifecycleHookName=hook,
                                      LifecycleActionToken=detail['LifecycleActionToken'],
                                      LifecycleActionResult='CONTINUE')
        return detail['EC2InstanceId']

    api.put_warm_pool(**args, MaxGroupPreparedCapacity=1, InstanceReusePolicy={'ReuseOnScaleIn': True})
    iid = acknowledge('EC2', 'WarmPool', 'LAUNCHING')
    pool(api, 1, 'Stopped')
    api.set_desired_capacity(**args, DesiredCapacity=1)
    assert acknowledge('WarmPool', 'AutoScalingGroup', 'LAUNCHING') == iid
    members(api, 1)
    api.set_desired_capacity(**args, DesiredCapacity=0)
    assert acknowledge('AutoScalingGroup', 'WarmPool', 'TERMINATING') == iid
    pool(api, 1, 'Stopped')
    api.put_warm_pool(**args, MaxGroupPreparedCapacity=0)
    assert acknowledge('WarmPool', 'EC2', 'TERMINATING') == iid
    pool(api, 0, 'Stopped')
    delete(api, instances)


def test_force_delete_cancels_outstanding_warm_action(guests):
    from test_launch_templates import error

    s, instances, _ = guests
    api, *_ = create(s, desired=0)
    args = {'AutoScalingGroupName': 'workers'}
    api.put_lifecycle_hook(**args, LifecycleHookName='launch',
                           LifecycleTransition='autoscaling:EC2_INSTANCE_LAUNCHING')
    api.put_warm_pool(**args, MaxGroupPreparedCapacity=1)
    iid = pool(api, 1, 'Pending:Wait')[0]['InstanceId']
    api.delete_warm_pool(**args, ForceDelete=True)
    wait_for(lambda: group(api), lambda g: 'WarmPoolConfiguration' not in g)
    error('ValidationError', api.complete_lifecycle_action, **args, InstanceId=iid,
          LifecycleHookName='launch', LifecycleActionResult='CONTINUE')
    assert instances[iid]['instanceState']['name'] == 'terminated'
    delete(api, instances)


def test_warm_hook_timeout_waits_for_last_action(guests):
    from test_launch_templates import error

    s, instances, calls = guests
    api, *_ = create(s, desired=0)
    args = {'AutoScalingGroupName': 'workers'}
    for hook in ['manual', 'expire']:
        api.put_lifecycle_hook(**args, LifecycleHookName=hook, HeartbeatTimeout=30,
                               LifecycleTransition='autoscaling:EC2_INSTANCE_LAUNCHING',
                               DefaultResult='CONTINUE')
    api.put_warm_pool(**args, MaxGroupPreparedCapacity=1)
    iid = pool(api, 1, 'Pending:Wait')[0]['InstanceId']
    api.complete_lifecycle_action(**args, LifecycleHookName='manual', InstanceId=iid,
                                  LifecycleActionResult='CONTINUE')
    assert pool(api, 1, 'Pending:Wait')[0]['InstanceId'] == iid
    api.record_lifecycle_action_heartbeat(**args, LifecycleHookName='expire', InstanceId=iid)
    wait_for(lambda: api.describe_warm_pool(**args)['Instances'],
             lambda rows: rows[0]['LifecycleState'] == 'Warmed:Stopped', timeout=45)
    assert [task['kind'] for task in calls] == ['launch', 'stop']
    error('ValidationError', api.record_lifecycle_action_heartbeat,
          **args, LifecycleHookName='expire', InstanceId=iid)
    assert api.describe_scaling_activities(**args)['Activities'][-1]['StatusCode'] == 'Successful'
    delete(api, instances)


def test_abandoned_scale_in_terminates_instead_of_reusing_instance(guests):
    s, instances, _ = guests
    api, *_ = create(s, desired=1)
    args = {'AutoScalingGroupName': 'workers'}
    iid = members(api, 1)[0]['InstanceId']
    api.put_warm_pool(**args, MaxGroupPreparedCapacity=1, InstanceReusePolicy={'ReuseOnScaleIn': True})
    api.put_lifecycle_hook(**args, LifecycleHookName='terminate',
                           LifecycleTransition='autoscaling:EC2_INSTANCE_TERMINATING')
    api.set_desired_capacity(**args, DesiredCapacity=0)
    assert pool(api, 1, 'Pending:Wait')[0]['InstanceId'] == iid
    api.complete_lifecycle_action(**args, LifecycleHookName='terminate', InstanceId=iid,
                                  LifecycleActionResult='ABANDON')
    assert pool(api, 1, 'Stopped')[0]['InstanceId'] != iid
    assert instances[iid]['instanceState']['name'] == 'terminated'
    delete(api, instances)
