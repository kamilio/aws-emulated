import datetime as dt
import os
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from test_applicationautoscaling_policy import repeat
from test_iam_service_linked import client, error
from test_msk_configuration_updates import broker_state
from test_msk_lifecycle import wait_active


def scope(arn):
    return dict(ServiceNamespace='kafka', ResourceId=arn, ScalableDimension='kafka:broker-storage:VolumeSize')


def start(emulator, size=1):
    process, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_MSK_SCALING_BINARY'))
    ec2, kafka = client(endpoint, 'ec2'), client(endpoint, 'kafka')
    vpc = ec2.create_vpc(CidrBlock='10.84.0.0/16')['Vpc']['VpcId']
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock='10.84.1.0/24')['Subnet']['SubnetId']
    arn = kafka.create_cluster(ClusterName='storage-scaling', KafkaVersion='3.9.x', NumberOfBrokerNodes=1,
        BrokerNodeGroupInfo={'ClientSubnets': [subnet], 'InstanceType': 'kafka.t3.small', 'StorageInfo': {'EbsStorageInfo': {'VolumeSize': size}}},
        ClientAuthentication={'Unauthenticated': {'Enabled': True}},
        EncryptionInfo={'EncryptionInTransit': {'ClientBroker': 'PLAINTEXT', 'InCluster': True}})['ClusterArn']
    wait_active(kafka, arn)
    return process, endpoint, database, kafka, arn, client(endpoint, 'application-autoscaling'), client(endpoint, 'cloudwatch')


def volume(kafka, arn):
    return kafka.describe_cluster(ClusterArn=arn)['ClusterInfo']['BrokerNodeGroupInfo']['StorageInfo']['EbsStorageInfo']['VolumeSize']


def tracking(api, arn, name='storage', **configuration):
    config = {'TargetValue': 10, 'PredefinedMetricSpecification': {'PredefinedMetricType': 'KafkaBrokerStorageUtilization'}}
    config.update(configuration)
    return api.put_scaling_policy(**scope(arn), PolicyName=name, PolicyType='TargetTrackingScaling', TargetTrackingScalingPolicyConfiguration=config)


def wait(predicate, seconds=20):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if predicate(): return
        time.sleep(.2)
    assert predicate()


def points(cw, value=10000):
    cw.put_metric_data(Namespace='AWS/Kafka', MetricData=[{'MetricName': 'KafkaDataLogsDiskUsed',
        'Dimensions': [{'Name': 'Cluster Name', 'Value': 'storage-scaling'}], 'Value': value, 'Unit': 'Percent',
        'Timestamp': dt.datetime.fromtimestamp(int(time.time() // 60) * 60 - 60, dt.timezone.utc)}])


def activities(api, arn, skipped=False):
    return api.describe_scaling_activities(**scope(arn), IncludeNotScaledActivities=skipped)['ScalingActivities']


def test_targets_policies_validation_scope_tags_and_atomic_updates(emulator):
    process, endpoint, database, kafka, arn, api, cw = start(emulator, size=10)
    for minimum, maximum in [(0, 20), (1, 9), (10, 16385), (20, 10)]:
        error('ValidationException', api.register_scalable_target, **scope(arn), MinCapacity=minimum, MaxCapacity=maximum)
    assert api.describe_scalable_targets(ServiceNamespace='kafka')['ScalableTargets'] == []
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_target BEFORE INSERT ON application_scaling_targets BEGIN SELECT RAISE(ABORT,'injected target failure'); END")
    error('InternalError', api.register_scalable_target, **scope(arn), MinCapacity=12, MaxCapacity=30)
    assert volume(kafka, arn) == 10 and kafka.list_cluster_operations(ClusterArn=arn)['ClusterOperationInfoList'] == []
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_target')
    target = api.register_scalable_target(**scope(arn), MinCapacity=1, MaxCapacity=30, Tags={'Environment': 'local'})['ScalableTargetARN']
    assert api.list_tags_for_resource(ResourceARN=target)['Tags'] == {'Environment': 'local'}
    api.tag_resource(ResourceARN=target, Tags={'Owner': 'dev'})
    api.untag_resource(ResourceARN=target, TagKeys=['Environment'])
    assert api.list_tags_for_resource(ResourceARN=target)['Tags'] == {'Owner': 'dev'}
    assert api.describe_scalable_targets(ServiceNamespace='ecs')['ScalableTargets'] == []
    policy = tracking(api, arn)
    alarm = cw.describe_alarms()['MetricAlarms'][0]
    assert len(policy['Alarms']) == 1 and alarm['Period'] == 60 and alarm['EvaluationPeriods'] == 1
    assert alarm['ComparisonOperator'] == 'GreaterThanOrEqualToThreshold'
    assert alarm['Namespace'] == 'AWS/Kafka' and alarm['MetricName'] == 'KafkaDataLogsDiskUsed'
    assert alarm['Dimensions'] == [{'Name': 'Cluster Name', 'Value': 'storage-scaling'}]
    original = api.describe_scaling_policies(**scope(arn))['ScalingPolicies']
    assert original[0]['TargetTrackingScalingPolicyConfiguration']['DisableScaleIn'] is False
    for configuration in [{'TargetValue': 9}, {'TargetValue': 81},
        {'PredefinedMetricSpecification': {'PredefinedMetricType': 'ECSServiceAverageCPUUtilization'}},
        {'PredefinedMetricSpecification': {'PredefinedMetricType': 'KafkaBrokerStorageUtilization', 'ResourceLabel': 'wrong'}},
        {'CustomizedMetricSpecification': {'Namespace': 'Other', 'MetricName': 'Disk', 'Statistic': 'Average'}}]:
        with pytest.raises(ClientError): tracking(api, arn, **configuration)
        assert api.describe_scaling_policies(**scope(arn))['ScalingPolicies'] == original
    error('ValidationException', lambda: tracking(api, arn, name='duplicate'))
    error('ValidationException', api.put_scaling_policy, **scope(arn), PolicyName='step', PolicyType='StepScaling',
          StepScalingPolicyConfiguration={'AdjustmentType': 'ChangeInCapacity', 'StepAdjustments': [{'MetricIntervalLowerBound': 0, 'ScalingAdjustment': 10}]})
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_alarm BEFORE UPDATE ON cloudwatch_alarms BEGIN SELECT RAISE(ABORT,'injected alarm failure'); END")
    error('InternalError', lambda: tracking(api, arn, TargetValue=20))
    assert api.describe_scaling_policies(**scope(arn))['ScalingPolicies'] == original
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_alarm')
    for other in [client(endpoint, 'application-autoscaling', account='111111111111'), client(endpoint, 'application-autoscaling', region='eu-west-1')]:
        assert other.describe_scalable_targets(ServiceNamespace='kafka')['ScalableTargets'] == []
        assert other.describe_scaling_policies(ServiceNamespace='kafka')['ScalingPolicies'] == []
        error('ValidationException', other.register_scalable_target, **scope(arn), MinCapacity=1, MaxCapacity=30)
    assert api.describe_scaling_policies(ServiceNamespace='ecs')['ScalingPolicies'] == []
    process.kill(); process.wait(timeout=15); emulator(executable=os.environ.get('AWS_MOCK_MSK_SCALING_BINARY'))
    wait_active(kafka, arn)
    assert api.describe_scaling_policies(**scope(arn))['ScalingPolicies'] == original
    assert tracking(api, arn, TargetValue=20)['PolicyARN'] == policy['PolicyARN']
    assert cw.describe_alarms()['MetricAlarms'][0]['Threshold'] == 20
    api.register_scalable_target(**scope(arn), MinCapacity=12)
    assert volume(kafka, arn) == 12
    points(cw)
    wait(lambda: any('six-hour' in a.get('StatusMessage', '') for a in activities(api, arn, True)))
    assert volume(kafka, arn) == 12
    api.deregister_scalable_target(**scope(arn))
    assert cw.describe_alarms()['MetricAlarms'] == []
    assert api.describe_scaling_policies(**scope(arn))['ScalingPolicies'] == []
    kafka.delete_cluster(ClusterArn=arn)


def test_real_kafka_disk_usage_grows_storage_without_broker_restart(emulator):
    _, endpoint, database, kafka, arn, api, cw = start(emulator)
    api.register_scalable_target(**scope(arn), MinCapacity=1, MaxCapacity=25)
    tracking(api, arn)
    brokers = kafka.get_bootstrap_brokers(ClusterArn=arn)['BootstrapBrokerString']
    config = {'bootstrap.servers': brokers}
    admin = AdminClient(config)
    admin.create_topics([NewTopic('disk-growth', num_partitions=1, replication_factor=1)])['disk-growth'].result(15)
    before = broker_state(database)
    producer = Producer(dict(config, **{'compression.type': 'none', 'acks': 'all'}))
    failures = []
    payload = os.urandom(512 * 1024)
    for _ in range(256):
        producer.produce('disk-growth', value=payload, on_delivery=lambda error, _: failures.append(error) if error else None)
        producer.poll(0)
    assert producer.flush(45) == 0 and failures == []
    # Only disk measurements from real broker writes drive this first expansion.
    wait(lambda: volume(kafka, arn) == 11, seconds=150)
    assert broker_state(database) == before
    assert kafka.get_bootstrap_brokers(ClusterArn=arn)['BootstrapBrokerString'] == brokers
    assert len(activities(api, arn)) == 1
    operation = kafka.list_cluster_operations(ClusterArn=arn)['ClusterOperationInfoList'][0]
    assert operation['OperationType'] == 'UPDATE_BROKER_STORAGE'
    assert operation['OperationState'] == 'UPDATE_COMPLETE'
    consumer = Consumer(dict(config, **{'group.id': 'disk-growth', 'enable.auto.commit': False}))
    try:
        consumer.assign([TopicPartition('disk-growth', 0, 0)])
        message = consumer.poll(15)
        assert message is not None and not message.error() and message.value() == payload
    finally: consumer.close()
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM msk_metric_checkpoints WHERE cluster=?', (arn,)).fetchone()[0] == 1
    api.deregister_scalable_target(**scope(arn))
    kafka.delete_cluster(ClusterArn=arn)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM msk_metric_checkpoints').fetchone()[0] == 0


@pytest.mark.parametrize('initial,grown,maximum', [(1, 11, 12), (200, 220, 222)])
def test_storage_cooldown_suspension_maximum_and_failed_scaling_are_persistent(emulator, initial, grown, maximum):
    process, endpoint, database, kafka, arn, api, cw = start(emulator, size=initial)
    api.register_scalable_target(**scope(arn), MinCapacity=1, MaxCapacity=maximum,
                                 SuspendedState={'DynamicScalingOutSuspended': True})
    tracking(api, arn)
    points(cw)
    wait(lambda: len(activities(api, arn, True)) > 0)
    assert volume(kafka, arn) == initial
    assert activities(api, arn, True)[0]['NotScaledReasons'][0]['Code'] == 'TargetServicePutResourceAsUnscalable'
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_growth BEFORE UPDATE ON msk_clusters BEGIN SELECT RAISE(ABORT,'injected growth failure'); END")
    api.register_scalable_target(**scope(arn), SuspendedState={'DynamicScalingOutSuspended': False})
    repeat(database)
    def failed():
        with sqlite3.connect(database) as db:
            return db.execute("SELECT count(*) FROM cloudwatch_alarm_actions WHERE attempts > 0").fetchone()[0] > 0
    wait(failed)
    assert volume(kafka, arn) == initial and kafka.list_cluster_operations(ClusterArn=arn)['ClusterOperationInfoList'] == []
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_growth')
    repeat(database); points(cw)
    wait(lambda: volume(kafka, arn) == grown)
    process.kill(); process.wait(timeout=15); emulator(executable=os.environ.get('AWS_MOCK_MSK_SCALING_BINARY'))
    wait_active(kafka, arn)
    repeat(database); points(cw)
    wait(lambda: any('six-hour' in a.get('StatusMessage', '') for a in activities(api, arn, True)))
    assert volume(kafka, arn) == grown and len(activities(api, arn)) == 1
    with sqlite3.connect(database) as db:
        db.execute("UPDATE msk_operations SET info=json_set(info,'$.endTime',?)", ((dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=7)).isoformat(),))
    repeat(database); points(cw)
    wait(lambda: volume(kafka, arn) == maximum)
    repeat(database)
    wait(lambda: any(a.get('NotScaledReasons', [{}])[0].get('Code') == 'AlreadyAtMaxCapacity' for a in activities(api, arn, True)))
    assert len(activities(api, arn)) == 2
    # A low reading cannot shrink broker storage, even when DisableScaleIn is false.
    cw.set_alarm_state(AlarmName=cw.describe_alarms()['MetricAlarms'][0]['AlarmName'], StateValue='OK', StateReason='Low utilization')
    assert volume(kafka, arn) == maximum
    api.deregister_scalable_target(**scope(arn)); kafka.delete_cluster(ClusterArn=arn)


def test_kafka_scaling_role_dependencies_are_separate_from_ecs(emulator):
    if os.environ.get('AWS_MOCK_MSK_SCALING_NO_IAM') == '1':
        pytest.skip('IAM omitted from this modular build')
    from test_iam_service_linked import delete
    _, endpoint, _, kafka, arn, api, _ = start(emulator)
    iam = client(endpoint)
    target = api.register_scalable_target(**scope(arn), MinCapacity=1, MaxCapacity=30)['ScalableTargetARN']
    role = 'AWSServiceRoleForApplicationAutoScaling_KafkaCluster'
    assert iam.list_attached_role_policies(RoleName=role)['AttachedPolicies'][0]['PolicyName'] == 'AWSApplicationAutoscalingKafkaClusterPolicy'
    _, result = delete(iam, role)
    assert result['Status'] == 'FAILED' and result['Reason']['RoleUsageList'] == [{'Region': 'us-east-1', 'Resources': [target]}]
    unrelated = iam.create_service_linked_role(AWSServiceName='ecs.application-autoscaling.amazonaws.com')['Role']['RoleName']
    assert delete(iam, unrelated)[1]['Status'] == 'SUCCEEDED'
    api.deregister_scalable_target(**scope(arn))
    assert delete(iam, role)[1]['Status'] == 'SUCCEEDED'
    # The broker's own service role still depends on the running cluster.
    assert delete(iam, 'AWSServiceRoleForKafka')[1]['Status'] == 'FAILED'
    kafka.delete_cluster(ClusterArn=arn)
    assert delete(iam, 'AWSServiceRoleForKafka')[1]['Status'] == 'SUCCEEDED'


def test_disk_metrics_rollback_checkpoint_and_restart_without_duplicates(emulator):
    process, endpoint, database, kafka, arn, api, cw = start(emulator, size=10)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_checkpoint BEFORE INSERT ON msk_metric_checkpoints BEGIN SELECT RAISE(ABORT,'injected metric checkpoint failure'); END")
        db.execute('DELETE FROM msk_metric_checkpoints')
        db.execute('DELETE FROM cloudwatch_samples')
    # A failed checkpoint must also roll back the associated metric sample.
    wait(lambda: 'injected metric checkpoint failure' in (database.parent / 'server.log').read_text())
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM cloudwatch_samples').fetchone()[0] == 0
        assert db.execute('SELECT count(*) FROM msk_metric_checkpoints').fetchone()[0] == 0
        db.execute('DROP TRIGGER fail_checkpoint')
    def sampled():
        with sqlite3.connect(database) as db:
            return db.execute('SELECT count(*) FROM msk_metric_checkpoints WHERE slot>=0').fetchone()[0] == 1
    wait(sampled)
    process.kill(); process.wait(timeout=15); emulator(executable=os.environ.get('AWS_MOCK_MSK_SCALING_BINARY'))
    wait_active(kafka, arn)
    # Every recorded minute appears once, including the minute of crash recovery.
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM cloudwatch_samples').fetchone()[0] > 0
        assert db.execute('SELECT count(*) FROM (SELECT metric,timestamp FROM cloudwatch_samples GROUP BY metric,timestamp HAVING count(*)>1)').fetchone()[0] == 0
    kafka.delete_cluster(ClusterArn=arn)


@pytest.mark.parametrize('omitted,variable', [
    ('cloudwatch', 'AWS_MOCK_MSK_SCALING_NO_CLOUDWATCH_BINARY'),
    ('application-autoscaling', 'AWS_MOCK_MSK_ONLY_BINARY'),
])
def test_module_removal_retains_brokers_state_and_policy_cleanup(emulator, omitted, variable):
    reduced = os.environ.get(variable)
    if not reduced: pytest.skip('Set ' + variable + ' for module removal checks')
    from test_msk_configuration_updates import send
    process, endpoint, database, kafka, arn, api, cw = start(emulator)
    api.register_scalable_target(**scope(arn), MinCapacity=1, MaxCapacity=30)
    policy = tracking(api, arn)['PolicyARN']
    original = api.describe_scaling_policies(**scope(arn))['ScalingPolicies']
    config = {'bootstrap.servers': kafka.get_bootstrap_brokers(ClusterArn=arn)['BootstrapBrokerString']}
    admin = AdminClient(config)
    admin.create_topics([NewTopic('module-persistence', num_partitions=1, replication_factor=1)])['module-persistence'].result(15)
    producer = send(config, 'module-persistence', b'before removal')
    before = broker_state(database)
    process.kill(); process.wait(timeout=15)
    process, _, _ = emulator(executable=reduced)
    wait_active(kafka, arn)
    assert broker_state(database)[0] == before[0]
    send(config, 'module-persistence', b'while module absent', producer=producer)
    if omitted == 'cloudwatch':
        with pytest.raises(ClientError): cw.describe_alarms()
        assert api.describe_scaling_policies(**scope(arn))['ScalingPolicies'] == original
        with pytest.raises(ClientError): tracking(api, arn, TargetValue=20)
        assert api.describe_scaling_policies(**scope(arn))['ScalingPolicies'] == original
        api.delete_scaling_policy(**scope(arn), PolicyName='storage')
    else:
        with pytest.raises(ClientError): api.describe_scaling_policies(**scope(arn))
    assert volume(kafka, arn) == 1
    process.kill(); process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_MSK_SCALING_BINARY'))
    wait_active(kafka, arn)
    assert broker_state(database)[0] == before[0]
    send(config, 'module-persistence', b'after restoration', producer=producer)
    consumer = Consumer(dict(config, **{'group.id': 'module-persistence', 'enable.auto.commit': False}))
    try:
        consumer.assign([TopicPartition('module-persistence', 0, 0)])
        message = consumer.poll(15)
        assert message is not None and not message.error() and message.value() == b'before removal'
    finally: consumer.close()
    if omitted == 'cloudwatch':
        assert api.describe_scaling_policies(**scope(arn))['ScalingPolicies'] == []
        assert cw.describe_alarms()['MetricAlarms'] == []
        assert tracking(api, arn)['PolicyARN'] != policy
    else:
        assert api.describe_scaling_policies(**scope(arn))['ScalingPolicies'] == original
    points(cw)
    wait(lambda: volume(kafka, arn) == 11)
    api.deregister_scalable_target(**scope(arn)); kafka.delete_cluster(ClusterArn=arn)


def test_serverless_and_missing_clusters_cannot_register_storage_targets(emulator):
    from test_msk_serverless import active, create, network
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_MSK_SCALING_BINARY'))
    ec2, vpc, subnets, group = network(endpoint)
    kafka, api = client(endpoint, 'kafka'), client(endpoint, 'application-autoscaling')
    arn = create(kafka, [{'SubnetIds': subnets, 'SecurityGroupIds': [group]}])
    active(kafka, arn)
    error('ValidationException', api.register_scalable_target, **scope(arn), MinCapacity=1, MaxCapacity=30)
    error('ValidationException', api.register_scalable_target,
          **scope('arn:aws:kafka:us-east-1:000000000000:cluster/missing/123-1'), MinCapacity=1, MaxCapacity=30)
    assert api.describe_scalable_targets(ServiceNamespace='kafka')['ScalableTargets'] == []
    kafka.delete_cluster(ClusterArn=arn)
    ec2.delete_security_group(GroupId=group)
    for subnet in subnets: ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_vpc(VpcId=vpc)
