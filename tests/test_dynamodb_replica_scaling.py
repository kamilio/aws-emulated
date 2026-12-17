import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from test_dynamodb import client


def create(ddb):
    ddb.create_table(TableName='scaling', KeySchema=[{'AttributeName': 'pk', 'KeyType': 'HASH'}], AttributeDefinitions=[{'AttributeName': 'pk', 'AttributeType': 'S'}, {'AttributeName': 'g', 'AttributeType': 'S'}], ProvisionedThroughput={'ReadCapacityUnits': 2, 'WriteCapacityUnits': 2}, GlobalSecondaryIndexes=[{'IndexName': 'by_group', 'KeySchema': [{'AttributeName': 'g', 'KeyType': 'HASH'}], 'Projection': {'ProjectionType': 'ALL'}, 'ProvisionedThroughput': {'ReadCapacityUnits': 2, 'WriteCapacityUnits': 2}}])
    ddb.update_table(TableName='scaling', ReplicaUpdates=[{'Create': {'RegionName': 'us-west-2'}}])


def policy(**config):
    return {'MinimumUnits': 1, 'MaximumUnits': 10, 'AutoScalingDisabled': False, 'ScalingPolicyUpdate': {'PolicyName': 'tracking', 'TargetTrackingScalingPolicyConfiguration': {'TargetValue': 50.0, 'ScaleInCooldown': 300, 'ScaleOutCooldown': 300, **config}}}


def previous_minute(database):
    with sqlite3.connect(database) as db:
        db.execute('UPDATE dynamodb_scaling_usage SET minute=?', (int(time.time() // 60) - 1,))


def test_real_capacity_observations_scale_replicas_and_indexes_with_restart_cooldown(emulator):
    process, endpoint, database = emulator()
    east, west = client(endpoint), client(endpoint, region='us-west-2')
    create(east)
    result = east.update_table_replica_auto_scaling(TableName='scaling', ProvisionedWriteCapacityAutoScalingUpdate=policy(), GlobalSecondaryIndexUpdates=[{'IndexName': 'by_group', 'ProvisionedWriteCapacityAutoScalingUpdate': policy()}], ReplicaUpdates=[{'RegionName': 'us-west-2', 'ReplicaProvisionedReadCapacityAutoScalingUpdate': policy()}])
    assert len(result['TableAutoScalingDescription']['Replicas']) == 2
    for n in range(150):
        east.put_item(TableName='scaling', Item={'pk': {'S': str(n)}, 'g': {'S': 'group'}})
    previous_minute(database)
    for ddb in [east, west]:
        desc = ddb.describe_table(TableName='scaling')['Table']
        assert desc['ProvisionedThroughput']['WriteCapacityUnits'] == 5
        assert desc['GlobalSecondaryIndexes'][0]['ProvisionedThroughput']['WriteCapacityUnits'] == 5
        assert desc['ProvisionedThroughput']['ReadCapacityUnits'] == 2
    process.kill(); process.wait(timeout=10); emulator()
    # Real low-usage bucket after restart must not bypass the retained cooldown.
    with sqlite3.connect(database) as db:
        db.execute('DELETE FROM dynamodb_scaling_usage')
    east.put_item(TableName='scaling', Item={'pk': {'S': 'later'}, 'g': {'S': 'group'}})
    previous_minute(database)
    assert west.describe_table(TableName='scaling')['Table']['ProvisionedThroughput']['WriteCapacityUnits'] == 5
    with sqlite3.connect(database) as db:
        db.execute('UPDATE dynamodb_replica_scaling SET last_scaled=0')
    # The prior bucket was consumed; missing data cannot trigger a scale-in.
    assert west.describe_table(TableName='scaling')['Table']['ProvisionedThroughput']['WriteCapacityUnits'] == 5
    east.put_item(TableName='scaling', Item={'pk': {'S': 'low'}, 'g': {'S': 'group'}})
    previous_minute(database)
    assert west.describe_table(TableName='scaling')['Table']['ProvisionedThroughput']['WriteCapacityUnits'] == 1
    east.put_item(TableName='scaling', Item={'pk': {'S': 'retention'}, 'g': {'S': 'group'}})
    with sqlite3.connect(database) as db:
        db.execute('UPDATE dynamodb_scaling_usage SET minute=?', (int(time.time() // 60) - 10,))
    east.describe_table_replica_auto_scaling(TableName='scaling')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM dynamodb_scaling_usage').fetchone()[0] == 0


def test_disabled_and_invalid_settings_preserve_capacity_and_rollback(emulator):
    _, endpoint, _ = emulator()
    east, west = client(endpoint), client(endpoint, region='us-west-2')
    create(east)
    disabled = {'MinimumUnits': 10, 'MaximumUnits': 20, 'AutoScalingDisabled': True}
    east.update_table_replica_auto_scaling(TableName='scaling', ProvisionedWriteCapacityAutoScalingUpdate=disabled)
    assert west.describe_table(TableName='scaling')['Table']['ProvisionedThroughput']['WriteCapacityUnits'] == 2
    with pytest.raises(ClientError):
        east.update_table_replica_auto_scaling(TableName='scaling', ProvisionedWriteCapacityAutoScalingUpdate=policy(), ReplicaUpdates=[{'RegionName': 'eu-west-1', 'ReplicaProvisionedReadCapacityAutoScalingUpdate': policy()}])
    for replica in east.describe_table_replica_auto_scaling(TableName='scaling')['TableAutoScalingDescription']['Replicas']:
        assert replica['ReplicaProvisionedWriteCapacityAutoScalingSettings']['AutoScalingDisabled'] is True
    for settings in [policy(TargetValue=101), {'MinimumUnits': 30, 'MaximumUnits': 10, 'AutoScalingDisabled': True}, {'MinimumUnits': 1, 'MaximumUnits': 5, 'AutoScalingDisabled': False}]:
        with pytest.raises(ClientError):
            east.update_table_replica_auto_scaling(TableName='scaling', ReplicaUpdates=[{'RegionName': 'us-west-2', 'ReplicaProvisionedReadCapacityAutoScalingUpdate': settings}])
    with pytest.raises(ClientError):
        client(endpoint, account='111111111111').describe_table_replica_auto_scaling(TableName='scaling')
    east.update_table(TableName='scaling', ReplicaUpdates=[{'Delete': {'RegionName': 'us-west-2'}}])
    assert len(east.describe_table_replica_auto_scaling(TableName='scaling')['TableAutoScalingDescription']['Replicas']) == 1


def test_regional_read_tracking_and_disable_scale_in(emulator):
    _, endpoint, database = emulator()
    east, west = client(endpoint), client(endpoint, region='us-west-2')
    create(east)
    east.put_item(TableName='scaling', Item={'pk': {'S': 'item'}, 'g': {'S': 'group'}})
    east.update_table_replica_auto_scaling(TableName='scaling', ReplicaUpdates=[{'RegionName': 'us-west-2', 'ReplicaProvisionedReadCapacityAutoScalingUpdate': policy(DisableScaleIn=True, ScaleInCooldown=0, ScaleOutCooldown=0), 'ReplicaGlobalSecondaryIndexUpdates': [{'IndexName': 'by_group', 'ProvisionedReadCapacityAutoScalingUpdate': policy(DisableScaleIn=True, ScaleInCooldown=0, ScaleOutCooldown=0)}]}])
    for _ in range(150):
        west.get_item(TableName='scaling', Key={'pk': {'S': 'item'}}, ConsistentRead=True)
        west.query(TableName='scaling', IndexName='by_group', KeyConditionExpression='g = :g', ExpressionAttributeValues={':g': {'S': 'group'}})
    previous_minute(database)
    desc = west.describe_table(TableName='scaling')['Table']
    assert desc['ProvisionedThroughput']['ReadCapacityUnits'] == 5
    assert desc['GlobalSecondaryIndexes'][0]['ProvisionedThroughput']['ReadCapacityUnits'] == 3
    assert east.describe_table(TableName='scaling')['Table']['ProvisionedThroughput']['ReadCapacityUnits'] == 2
    with sqlite3.connect(database) as db:
        db.execute('DELETE FROM dynamodb_scaling_usage')
    west.get_item(TableName='scaling', Key={'pk': {'S': 'item'}}, ConsistentRead=True)
    previous_minute(database)
    assert west.describe_table(TableName='scaling')['Table']['ProvisionedThroughput']['ReadCapacityUnits'] == 5


def test_added_replica_inherits_global_write_tracking_without_usage_history(emulator):
    _, endpoint, database = emulator()
    east = client(endpoint)
    create(east)
    east.update_table_replica_auto_scaling(
        TableName='scaling', ProvisionedWriteCapacityAutoScalingUpdate=policy(),
        GlobalSecondaryIndexUpdates=[{'IndexName': 'by_group', 'ProvisionedWriteCapacityAutoScalingUpdate': policy()}])
    east.put_item(TableName='scaling', Item={'pk': {'S': 'seed'}, 'g': {'S': 'group'}})
    east.update_table(TableName='scaling', ReplicaUpdates=[{'Create': {'RegionName': 'eu-west-1'}}])
    eu = client(endpoint, region='eu-west-1')
    replicas = eu.describe_table_replica_auto_scaling(TableName='scaling')['TableAutoScalingDescription']['Replicas']
    assert len(replicas) == 3
    for replica in replicas:
        assert replica['ReplicaProvisionedWriteCapacityAutoScalingSettings']['MaximumUnits'] == 10
        assert replica['GlobalSecondaryIndexes'][0]['ProvisionedWriteCapacityAutoScalingSettings']['MaximumUnits'] == 10
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT 1 FROM dynamodb_scaling_usage u JOIN dynamodb_tables t ON t.id=u.table_id WHERE t.region='eu-west-1'").fetchall()
    eu.put_item(TableName='scaling', Item={'pk': {'S': 'new'}, 'g': {'S': 'group'}, 'body': {'S': 'x'*130000}})
    previous_minute(database)
    for region in ['us-east-1', 'us-west-2', 'eu-west-1']:
        desc = client(endpoint, region=region).describe_table(TableName='scaling')['Table']
        assert desc['ProvisionedThroughput']['WriteCapacityUnits'] == 5
        assert desc['GlobalSecondaryIndexes'][0]['ProvisionedThroughput']['WriteCapacityUnits'] == 5
