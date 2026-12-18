"""Aurora cluster groups persist membership without combining native databases."""
import os

import pytest

from test_rds import client, error
from test_rds_clusters import services, postgres, sql


def create(api, name='fleet', **kwargs):
    return api.create_db_cluster_group(DBClusterGroupIdentifier=name,
        Engine='aurora-postgresql', **kwargs)['DBClusterGroup']


def describe(api, name='fleet'):
    return api.describe_db_cluster_groups(DBClusterGroupIdentifier=name)['DBClusterGroups'][0]


def cluster(api, name):
    return api.create_db_cluster(DBClusterIdentifier=name, Engine='aurora-postgresql',
        EngineVersion='16', MasterUsername='developer', MasterUserPassword="local'pass\\word1",
        DatabaseName='app', BackupRetentionPeriod=1)['DBCluster']


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')
def test_cluster_group_membership_waves_tags_restart_and_independent_sql(services, postgres):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    group = create(api, 'Fleet', EnableRouting=False, Tags=[{'Key': 'purpose', 'Value': 'test'}])
    assert group['DBClusterGroupIdentifier'] == 'fleet'
    assert group['Status'] == 'available' and group['RoutingEnabled'] is False
    assert group['BackupRetentionPeriod'] == 1 and group['DBClusterGroupMembers'] == []
    assert 'RoutingEndpointConfigurationInfo' not in group
    assert group['DBClusterGroupResourceId'] and group['DBClusterGroupCreateTime']
    arn = group['DBClusterGroupArn']
    clusters = [cluster(api, name) for name in ['first', 'second']]
    for index, member in enumerate(clusters):
        name = member['DBClusterIdentifier']
        sql(postgres, member, state, f'CREATE TABLE saved(value integer); INSERT INTO saved VALUES ({index})')
        response = api.add_db_cluster_to_db_cluster_group(DBClusterGroupIdentifier='fleet',
            DBClusterIdentifier=name, **({'DBClusterGroupUpgradeWave': 10} if index else {}))
        assert response['ResponseMetadata']['HTTPStatusCode'] == 200
        saved = api.describe_db_clusters(DBClusterIdentifier=name)['DBClusters'][0]
        assert saved['DBClusterGroupIdentifier'] == 'fleet'
        assert saved['DBClusterGroupUpgradeWave'] == (10 if index else 1)
        assert (saved['Endpoint'], saved['ReaderEndpoint'], saved['Port']) == (member['Endpoint'], member['ReaderEndpoint'], member['Port'])
    assert {m['DBClusterArn'] for m in describe(api)['DBClusterGroupMembers']} == {c['DBClusterArn'] for c in clusters}
    changed = api.modify_db_cluster(DBClusterIdentifier='first', DBClusterGroupUpgradeWave=3,
        ApplyImmediately=True)['DBCluster']
    assert changed['DBClusterGroupUpgradeWave'] == 3
    api.add_tags_to_resource(ResourceName=arn, Tags=[{'Key': 'purpose', 'Value': 'updated'}, {'Key': 'remove', 'Value': 'yes'}])
    api.remove_tags_from_resource(ResourceName=arn, TagKeys=['remove'])
    assert api.list_tags_for_resource(ResourceName=arn)['TagList'] == [{'Key': 'purpose', 'Value': 'updated'}]
    modified = api.modify_db_cluster_group(DBClusterGroupIdentifier='fleet', CopyTagsToSnapshot=True,
        PreferredBackupWindow='02:00-02:30', PreferredMaintenanceWindow='sun:03:00-sun:03:30',
        ApplyImmediately=True)['DBClusterGroup']
    assert modified['MinEngineVersion'] == modified['MaxEngineVersion'] == clusters[0]['EngineVersion']
    assert modified['CopyTagsToSnapshot'] is True
    assert modified['PreferredBackupWindow'] == '02:00-02:30'
    assert modified['PreferredMaintenanceWindow'] == 'sun:03:00-sun:03:30'
    process.terminate(); process.wait(timeout=20)
    _, endpoint, _ = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    restored = describe(api, 'FLEET')
    for key in ['DBClusterGroupResourceId', 'DBClusterGroupArn', 'DBClusterGroupCreateTime', 'DBClusterGroupMembers', 'TagList']:
        assert restored[key] == modified[key]
    for index, member in enumerate(clusters):
        name = member['DBClusterIdentifier']
        saved = api.describe_db_clusters(DBClusterIdentifier=name)['DBClusters'][0]
        assert saved['DBClusterGroupUpgradeWave'] == (10 if index else 3)
        assert sql(postgres, saved, state, 'SELECT value FROM saved') == str(index)
        api.remove_db_cluster_from_db_cluster_group(DBClusterGroupIdentifier='fleet', DBClusterIdentifier=name)
        detached = api.describe_db_clusters(DBClusterIdentifier=name)['DBClusters'][0]
        assert 'DBClusterGroupIdentifier' not in detached and 'DBClusterGroupUpgradeWave' not in detached
        assert sql(postgres, detached, state, 'SELECT value FROM saved') == str(index)
    assert describe(api)['DBClusterGroupMembers'] == []
    assert api.delete_db_cluster_group(DBClusterGroupIdentifier='fleet')['DBClusterGroup']['Status'] == 'deleting'
    error('DBClusterGroupNotFound', describe, api=api)
    for index, member in enumerate(clusters):
        assert sql(postgres, member, state, 'SELECT value FROM saved') == str(index)
        api.delete_db_cluster(DBClusterIdentifier=member['DBClusterIdentifier'], SkipFinalSnapshot=True)


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')
def test_cluster_group_membership_errors_leave_native_cluster_unchanged(services, postgres):
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    create(api)
    create(api, 'other')
    api.create_db_cluster_group(DBClusterGroupIdentifier='mysql', Engine='aurora-mysql')
    create(api, 'retained', BackupRetentionPeriod=7)
    member = cluster(api, 'application')
    request = dict(DBClusterGroupIdentifier='fleet', DBClusterIdentifier='application')
    error('InvalidDBClusterStateFault', api.modify_db_cluster,
        DBClusterIdentifier='application', DBClusterGroupUpgradeWave=2)
    error('DBClusterGroupNotFound', api.add_db_cluster_to_db_cluster_group,
        DBClusterGroupIdentifier='missing', DBClusterIdentifier='application')
    error('DBClusterNotFoundFault', api.add_db_cluster_to_db_cluster_group,
        DBClusterGroupIdentifier='fleet', DBClusterIdentifier='missing')
    error('InvalidDBClusterStateFault', api.remove_db_cluster_from_db_cluster_group, **request)
    # Disable SDK validation so the service must enforce the upgrade wave range.
    from botocore.config import Config
    import boto3
    unchecked = boto3.client('rds', endpoint_url=endpoint, region_name='us-east-1',
        aws_access_key_id='test', aws_secret_access_key='test',
        config=Config(parameter_validation=False, retries={'max_attempts': 0}))
    for wave in [0, 11]:
        error('InvalidParameterValue', unchecked.add_db_cluster_to_db_cluster_group,
            **request, DBClusterGroupUpgradeWave=wave)
    assert describe(api)['DBClusterGroupMembers'] == []
    for name in ['mysql', 'retained']:
        error('InvalidDBClusterStateFault', api.add_db_cluster_to_db_cluster_group,
            DBClusterGroupIdentifier=name, DBClusterIdentifier='application')
    api.add_db_cluster_to_db_cluster_group(**request)
    error('InvalidDBClusterStateFault', api.add_db_cluster_to_db_cluster_group, **request)
    error('InvalidDBClusterStateFault', api.add_db_cluster_to_db_cluster_group,
        DBClusterGroupIdentifier='other', DBClusterIdentifier='application')
    error('InvalidDBClusterStateFault', api.remove_db_cluster_from_db_cluster_group,
        DBClusterGroupIdentifier='other', DBClusterIdentifier='application')
    error('InvalidDBClusterGroupState', api.delete_db_cluster_group, DBClusterGroupIdentifier='fleet')
    error('InvalidDBClusterStateFault', api.delete_db_cluster,
        DBClusterIdentifier='application', SkipFinalSnapshot=True)
    error('InvalidDBClusterStateFault', api.modify_db_cluster,
        DBClusterIdentifier='application', BackupRetentionPeriod=0)
    error('InvalidParameterValue', api.create_db_instance, DBInstanceIdentifier='burst',
        DBClusterIdentifier='application', Engine='aurora-postgresql', DBInstanceClass='db.t3.medium')
    for wave in [0, 11]:
        error('InvalidParameterValue', unchecked.modify_db_cluster,
            DBClusterIdentifier='application', DBClusterGroupUpgradeWave=wave)
    assert api.describe_db_clusters(DBClusterIdentifier='application')['DBClusters'][0]['DBClusterGroupUpgradeWave'] == 1
    assert sql(postgres, member, state, 'SELECT 42') == '42'
    api.remove_db_cluster_from_db_cluster_group(**request)
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
    for name in ['fleet', 'other', 'mysql', 'retained']:
        api.delete_db_cluster_group(DBClusterGroupIdentifier=name)


def test_cluster_group_validation_scope_quota_and_deletion_protection(services):
    _, endpoint, _ = services('rds')
    api = client(endpoint)
    assert api.describe_db_cluster_groups()['DBClusterGroups'] == []
    for operation in [api.describe_db_cluster_groups, api.modify_db_cluster_group, api.delete_db_cluster_group]:
        error('DBClusterGroupNotFound', operation, DBClusterGroupIdentifier='missing')
    for name in ['bad--name', 'bad-', '1bad', 'bad_name']:
        error('InvalidParameterValue', create, api=api, name=name)
    for retention in [0, 36]:
        error('InvalidParameterValue', create, api=api, BackupRetentionPeriod=retention)
    error('InvalidParameterValue', api.create_db_cluster_group,
        DBClusterGroupIdentifier='invalid', Engine='postgres')
    protected = create(api, DeletionProtection=True)
    error('DBClusterGroupAlreadyExists', create, api=api, name='FLEET')
    error('InvalidDBClusterGroupState', api.delete_db_cluster_group, DBClusterGroupIdentifier='fleet')
    error('InvalidParameterValue', api.modify_db_cluster_group,
        DBClusterGroupIdentifier='fleet', BackupRetentionPeriod=36, DeletionProtection=False)
    assert describe(api) == protected
    for other in [client(endpoint, region='eu-west-1'), client(endpoint, account='111122223333')]:
        assert other.describe_db_cluster_groups()['DBClusterGroups'] == []
        error('DBClusterGroupNotFound', describe, api=other)
    for index in range(4):
        create(api, f'group-{index}')
    error('DBClusterGroupQuotaExceeded', create, api=api, name='overflow')
    page = api.describe_db_cluster_groups(MaxRecords=20)
    assert len(page['DBClusterGroups']) == 5 and 'Marker' not in page
    error('InvalidParameterValue', api.describe_db_cluster_groups, MaxRecords=19)
    error('InvalidParameterValue', api.describe_db_cluster_groups, Marker='invalid')
    api.modify_db_cluster_group(DBClusterGroupIdentifier='fleet', DeletionProtection=False,
        BackupRetentionPeriod=7)
    assert describe(api)['BackupRetentionPeriod'] == 7
    for group in page['DBClusterGroups']:
        api.delete_db_cluster_group(DBClusterGroupIdentifier=group['DBClusterGroupIdentifier'])
    assert api.describe_db_cluster_groups()['DBClusterGroups'] == []
