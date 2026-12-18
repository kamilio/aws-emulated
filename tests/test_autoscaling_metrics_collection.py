"""Group metrics reflect persisted state and survive local/discovered delivery restarts."""
import os
import sqlite3
from datetime import datetime, timedelta, timezone

from test_autoscaling import client
from test_autoscaling_schedules import setup, group, cleanup
from test_instances import ec2_client
from test_launch_templates import error
from test_cloudwatch_metrics import client as cloudwatch
from test_discovered_logs import services, until


def points(cw, metric):
    now = datetime.now(timezone.utc)
    result = cw.get_metric_statistics(Namespace='AWS/AutoScaling', MetricName=metric,
        Dimensions=[{'Name':'AutoScalingGroupName','Value':'first'}], StartTime=now-timedelta(minutes=10),
        EndTime=now+timedelta(minutes=1), Period=60, Statistics=['Average','SampleCount'], Unit='Count')['Datapoints']
    return sorted(result, key=lambda p:p['Timestamp'])


def test_metric_configuration_validation_and_real_minute_samples(emulator):
    process, endpoint, database, api, ec2, resources = setup(emulator)
    cw = cloudwatch(endpoint)
    catalog = api.describe_metric_collection_types()
    supported = {m['Metric'] for m in catalog['Metrics']}
    assert len(supported) == 20 and catalog['Granularities'] == [{'Granularity':'1Minute'}]
    assert sum('WarmPool' in m for m in supported) == 7
    error('ValidationError', api.enable_metrics_collection, AutoScalingGroupName='first', Granularity='5Minute')
    error('ValidationError', api.enable_metrics_collection, AutoScalingGroupName='first', Granularity='1Minute', Metrics=['made-up'])
    error('ValidationError', api.enable_metrics_collection, AutoScalingGroupName='missing', Granularity='1Minute')
    assert group(api)['EnabledMetrics'] == []
    api.set_desired_capacity(AutoScalingGroupName='first', DesiredCapacity=2)
    api.enable_metrics_collection(AutoScalingGroupName='first', Granularity='1Minute')
    until(lambda: points(cw,'GroupDesiredCapacity'))
    assert {m['Metric'] for m in group(api)['EnabledMetrics']} == supported
    for metric, expected in [('GroupDesiredCapacity',2),('GroupMinSize',0),('GroupMaxSize',4),('GroupPendingInstances',0),('GroupTotalCapacity',0)]:
        assert until(lambda: points(cw,metric))[-1]['Average'] == expected
    before = points(cw,'GroupDesiredCapacity')[-1]['Timestamp']
    # Restart inside a publication window: every minute keeps one observation.
    process.kill(); process.wait(timeout=10)
    emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    api, ec2, cw = client(endpoint), ec2_client(endpoint), cloudwatch(endpoint)
    assert {m['Metric'] for m in group(api)['EnabledMetrics']} == supported
    assert all(p['SampleCount'] == 1 for p in points(cw,'GroupDesiredCapacity'))
    api.disable_metrics_collection(AutoScalingGroupName='first', Metrics=['GroupTotalInstances'])
    api.set_desired_capacity(AutoScalingGroupName='first', DesiredCapacity=3)
    updated = until(lambda: (p if (p:=points(cw,'GroupDesiredCapacity')) and p[-1]['Timestamp'] > before and p[-1]['Average'] == 3 else None), timeout=70)
    assert all(p['SampleCount'] == 1 for p in updated)
    assert points(cw,'GroupTotalInstances')[-1]['Timestamp'] < updated[-1]['Timestamp']
    # Enabling a subset is additive and duplicate names don't duplicate observations.
    api.enable_metrics_collection(AutoScalingGroupName='first', Granularity='1Minute', Metrics=['GroupTotalInstances','GroupTotalInstances'])
    assert len(group(api)['EnabledMetrics']) == len(supported)
    error('ValidationError', api.disable_metrics_collection, AutoScalingGroupName='first', Metrics=['invalid'])
    assert len(group(api)['EnabledMetrics']) == len(supported)
    api.disable_metrics_collection(AutoScalingGroupName='first')
    assert group(api)['EnabledMetrics'] == []
    assert not cloudwatch(endpoint, region='eu-west-1').list_metrics(Namespace='AWS/AutoScaling')['Metrics']
    cleanup(api, ec2, resources)


def test_discovered_metric_receipt_replays_after_source_restart(emulator, services, tmp_path, monkeypatch):
    import pytest
    binary = os.environ.get('AWS_MOCK_AUTOSCALING_NO_CLOUDWATCH_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_AUTOSCALING_NO_CLOUDWATCH_BINARY')
    monkeypatch.setenv('AWS_MOCK_AUTOSCALING_ONLY_BINARY',binary)
    _, cw_endpoint, cw_database = services('cloudwatch')
    process, endpoint, database, api, ec2, resources = setup(emulator,'--service-endpoints',str(tmp_path/'endpoints.json'))
    cw = cloudwatch(cw_endpoint)
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='cloudwatch_metrics'").fetchall()
        db.execute("CREATE TRIGGER fail_metric_ack BEFORE DELETE ON service_metric_pending BEGIN SELECT RAISE(ABORT,'metric acknowledgement lost'); END")
    api.set_desired_capacity(AutoScalingGroupName='first',DesiredCapacity=2)
    api.enable_metrics_collection(AutoScalingGroupName='first',Granularity='1Minute',Metrics=['GroupDesiredCapacity','GroupInServiceInstances'])
    until(lambda: points(cw,'GroupDesiredCapacity'))
    assert points(cw,'GroupDesiredCapacity')[-1]['Average'] == 2
    assert points(cw,'GroupInServiceInstances')[-1]['Average'] == 0
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM service_metric_pending').fetchone()[0] >= 1
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_metric_ack')
    emulator(executable=binary)
    def delivered():
        with sqlite3.connect(database) as db:return db.execute('SELECT count(*) FROM service_metric_pending').fetchone()[0] == 0
    until(delivered)
    assert all(p['SampleCount'] == 1 for p in points(cw,'GroupDesiredCapacity'))
    with sqlite3.connect(cw_database) as db:
        assert db.execute('SELECT count(*) FROM cloudwatch_metric_receipts').fetchone()[0] >= 1
    api,ec2 = client(endpoint),ec2_client(endpoint)
    assert len(group(api)['EnabledMetrics']) == 2
    api.disable_metrics_collection(AutoScalingGroupName='first')
    cleanup(api,ec2,resources)


def test_failed_metric_enqueue_does_not_block_scheduled_capacity(emulator):
    from test_autoscaling_schedules import future
    _, endpoint, database, api, ec2, resources = setup(emulator)
    cw = cloudwatch(endpoint)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_metric_queue BEFORE INSERT ON service_metric_pending BEGIN SELECT RAISE(ABORT,'metric queue unavailable'); END")
    api.enable_metrics_collection(AutoScalingGroupName='first', Granularity='1Minute', Metrics=['GroupDesiredCapacity'])
    api.put_scheduled_update_group_action(AutoScalingGroupName='first', ScheduledActionName='still-runs', StartTime=future(3), DesiredCapacity=2)
    until(lambda: group(api)['DesiredCapacity'] == 2)
    assert not points(cw,'GroupDesiredCapacity')
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT json_extract(internal,'$.metricMinute') FROM autoscaling_groups WHERE name='first'").fetchone()[0] is None
        db.execute('DROP TRIGGER fail_metric_queue')
    assert until(lambda: points(cw,'GroupDesiredCapacity'))[-1]['Average'] == 2
    api.disable_metrics_collection(AutoScalingGroupName='first')
    cleanup(api,ec2,resources)


def test_warm_capacity_metrics_and_configuration_validation(emulator):
    _, endpoint, _, api, ec2, resources = setup(emulator)
    cw = cloudwatch(endpoint)
    args = {'AutoScalingGroupName': 'first'}
    api.set_desired_capacity(**args, DesiredCapacity=2)
    api.put_warm_pool(**args, MinSize=3, MaxGroupPreparedCapacity=1)
    saved = api.describe_warm_pool(**args)['WarmPoolConfiguration']
    import boto3
    from botocore.config import Config
    unchecked = boto3.client('autoscaling', region_name='us-east-1', endpoint_url=endpoint,
                             aws_access_key_id='test', aws_secret_access_key='test',
                             config=Config(parameter_validation=False))
    for changes in [{'PoolState': 'Invalid'}, {'MinSize': -1}, {'MaxGroupPreparedCapacity': -2}]:
        error('ValidationError', unchecked.put_warm_pool, **args, **changes)
    error('NotImplemented', api.put_warm_pool, **args, PoolState='Hibernated')
    assert api.describe_warm_pool(**args)['WarmPoolConfiguration'] == saved
    assert 'WarmPoolConfiguration' not in group(api, 'second')
    expected = {'WarmPoolDesiredCapacity': 3, 'WarmPoolPendingCapacity': 0,
                'WarmPoolWarmedCapacity': 0, 'WarmPoolTerminatingCapacity': 0,
                'WarmPoolTotalCapacity': 0, 'GroupAndWarmPoolDesiredCapacity': 5,
                'GroupAndWarmPoolTotalCapacity': 0}
    api.enable_metrics_collection(**args, Granularity='1Minute', Metrics=list(expected))
    for metric, value in expected.items():
        assert until(lambda: points(cw, metric))[-1]['Average'] == value
    api.delete_warm_pool(**args)
    until(lambda: 'WarmPoolConfiguration' not in group(api))
    assert api.describe_warm_pool(**args)['Instances'] == []
    cleanup(api, ec2, resources)


def test_warm_launch_failure_preserves_active_group_and_leaks_no_instances(emulator):
    _, _, _, api, ec2, resources = setup(emulator)
    args = {'AutoScalingGroupName': 'first'}
    api.put_warm_pool(**args, MaxGroupPreparedCapacity=1)
    api.resume_processes(**args, ScalingProcesses=['Launch'])
    def failure():
        rows = api.describe_scaling_activities(**args)['Activities']
        return next((row for row in rows if row['StatusCode'] == 'Failed'), None)
    assert 'AMI' in until(failure)['StatusMessage']
    assert api.describe_warm_pool(**args)['Instances'] == []
    assert group(api)['WarmPoolSize'] == 0
    assert group(api)['DesiredCapacity'] == 0
    assert ec2.describe_instances()['Reservations'] == []
    assert ec2.describe_network_interfaces()['NetworkInterfaces'] == []
    cleanup(api, ec2, resources)
