"""SDK coverage for persisted Limitless control-plane lifecycle."""
import json
import os
import sqlite3

import pytest
from test_rds import client, error
from test_rds_instances import postgres


def cluster(database, name='limitless', **changes):
    doc = dict(DBClusterIdentifier=name, Engine='aurora-postgresql', EngineVersion='16.6',
               EngineMode='provisioned', ClusterScalabilityType='limitless', Status='available',
               Endpoint='127.0.0.1', DBClusterMembers=[], Tags={})
    doc.update(changes)
    with sqlite3.connect(database) as db:
        db.execute('INSERT OR REPLACE INTO rds_resources VALUES(?,?,?,?,?)',
                   ('000000000000', 'us-east-1', 'cluster', name, json.dumps(doc)))


def create(api, name='shards', parent='limitless', **changes):
    request = dict(DBShardGroupIdentifier=name, DBClusterIdentifier=parent, MaxACU=64)
    request.update(changes)
    return api.create_db_shard_group(**request)


def describe(api, name='shards'):
    return api.describe_db_shard_groups(DBShardGroupIdentifier=name)['DBShardGroups'][0]


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')
def test_shard_lifecycle_tags_scope_and_persistence(emulator, postgres):
    process, endpoint, _ = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    parent = api.create_db_cluster(DBClusterIdentifier='limitless', Engine='aurora-postgresql',
        MasterUsername='developer', MasterUserPassword='local-password', BackupRetentionPeriod=0,
        ClusterScalabilityType='limitless')['DBCluster']
    first = create(api, Tags=[{'Key': 'purpose', 'Value': 'test'}], ComputeRedundancy=2)
    assert first['Status'] == 'available'
    assert first['ComputeRedundancy'] == 2 and first['MaxACU'] == 64
    assert first['Endpoint'] == parent['Endpoint']
    assert describe(api, 'SHARDS')['DBShardGroupResourceId'] == first['DBShardGroupResourceId']
    error('DBShardGroupAlreadyExistsFault', create, api=api)
    error('MaxDBShardGroupLimitReached', create, api=api, name='second')
    for other in [client(endpoint, region='us-west-2'), client(endpoint, account='222222222222')]:
        assert other.describe_db_shard_groups()['DBShardGroups'] == []
        error('DBShardGroupNotFoundFault', describe, api=other)
    api.add_tags_to_resource(ResourceName=first['DBShardGroupArn'], Tags=[{'Key': 'purpose', 'Value': 'updated'}])
    assert describe(api)['TagList'] == [{'Key': 'purpose', 'Value': 'updated'}]
    api.modify_db_shard_group(DBShardGroupIdentifier='shards', MinACU=32, MaxACU=128, ComputeRedundancy=1)
    updated = describe(api)
    assert updated['MinACU'] == 32 and updated['MaxACU'] == 128 and updated['ComputeRedundancy'] == 1
    process.terminate(); process.wait(timeout=20); emulator()
    assert describe(api) == updated
    assert api.reboot_db_shard_group(DBShardGroupIdentifier='shards')['DBShardGroupResourceId'] == first['DBShardGroupResourceId']
    assert api.delete_db_shard_group(DBShardGroupIdentifier='shards')['Status'] == 'deleting'
    error('DBShardGroupNotFoundFault', describe, api=api)
    assert create(api)['DBShardGroupResourceId'] != first['DBShardGroupResourceId']
    api.delete_db_shard_group(DBShardGroupIdentifier='shards')
    api.delete_db_cluster(DBClusterIdentifier='limitless', SkipFinalSnapshot=True)


def test_shard_validation_dependencies_filters_and_pagination(emulator):
    _, endpoint, database = emulator()
    api = client(endpoint)
    error('DBClusterNotFoundFault', create, api=api)
    for changes, code in [(dict(Engine='aurora-mysql'), 'UnsupportedDBEngineVersionFault'),
                          (dict(EngineVersion='16.3'), 'UnsupportedDBEngineVersionFault'),
                          (dict(EngineMode='serverless'), 'UnsupportedDBEngineVersionFault'),
                          (dict(ClusterScalabilityType='standard'), 'InvalidDBClusterStateFault'),
                          (dict(Status='stopped'), 'InvalidDBClusterStateFault')]:
        cluster(database, **changes)
        error(code, create, api=api)
    cluster(database)
    for changes in [dict(MaxACU=15), dict(MaxACU=6145), dict(MinACU=65), dict(ComputeRedundancy=3), dict(DBShardGroupIdentifier='bad--name')]:
        error('InvalidParameterValue', create, api=api, **changes)
    create(api)
    before = describe(api)
    error('InvalidParameterValue', api.modify_db_shard_group, DBShardGroupIdentifier='shards', MinACU=128, ComputeRedundancy=1)
    assert describe(api) == before
    for index in range(20):
        cluster(database, name=f'cluster-{index}')
        create(api, name=f'shards-{index}', parent=f'cluster-{index}')
    page = api.describe_db_shard_groups(MaxRecords=20)
    assert len(page['DBShardGroups']) == 20 and page['Marker']
    assert len(api.describe_db_shard_groups(MaxRecords=20, Marker=page['Marker'])['DBShardGroups']) == 1
    filtered = api.describe_db_shard_groups(Filters=[{'Name': 'db-cluster-id', 'Values': ['limitless']}])
    assert filtered['DBShardGroups'] == [before]
    error('InvalidParameterValue', api.describe_db_shard_groups, Filters=[{'Name': 'unknown', 'Values': ['x']}])
    error('InvalidParameterValue', api.describe_db_shard_groups, Marker='invalid')
    cluster(database, Status='stopped')
    error('InvalidDBClusterStateFault', api.modify_db_shard_group, DBShardGroupIdentifier='shards', MaxACU=128)
    error('InvalidDBClusterStateFault', api.delete_db_shard_group, DBShardGroupIdentifier='shards')


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')
def test_native_limitless_cluster_dependency(emulator, postgres):
    _, endpoint, _ = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    doc = api.create_db_cluster(DBClusterIdentifier='limitless', Engine='aurora-postgresql',
        MasterUsername='developer', MasterUserPassword='local-password', BackupRetentionPeriod=0,
        ClusterScalabilityType='limitless')['DBCluster']
    assert doc['ClusterScalabilityType'] == 'limitless'
    create(api)
    error('InvalidDBClusterStateFault', api.create_db_instance, DBInstanceIdentifier='member', DBClusterIdentifier='limitless', Engine='aurora-postgresql', DBInstanceClass='db.t3.medium')
    error('InvalidDBClusterStateFault', api.delete_db_cluster, DBClusterIdentifier='limitless', SkipFinalSnapshot=True)
    error('InvalidDBClusterStateFault', api.stop_db_cluster, DBClusterIdentifier='limitless')
    api.delete_db_shard_group(DBShardGroupIdentifier='shards')
    api.delete_db_cluster(DBClusterIdentifier='limitless', SkipFinalSnapshot=True)
