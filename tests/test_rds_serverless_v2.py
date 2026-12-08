"""Serverless v2 AWS configuration runs the same native Aurora SQL data plane."""
import os

import pytest

from test_discovered_logs import services
from test_rds import client, error
from test_rds_clusters import create as cluster
from test_rds_instances import postgres, sql
from test_rds_members import create as member

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


def test_serverless_v2_configuration_sql_partial_updates_and_restart(services, postgres):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    scaling = dict(MinCapacity=0, MaxCapacity=2.5, SecondsUntilAutoPause=600)
    doc = cluster(api, ServerlessV2ScalingConfiguration=scaling)
    assert doc['EngineMode'] == 'provisioned' and doc['ServerlessV2ScalingConfiguration'] == scaling
    writer = member(api, DBInstanceClass='db.serverless')
    sql(postgres, writer, state, 'CREATE TABLE saved(value int); INSERT INTO saved VALUES(42)')
    reader = member(api, 'reader', DBInstanceClass='db.serverless')
    assert sql(postgres, reader, state, 'SELECT pg_is_in_recovery(), value FROM saved') == 't|42'
    def change(**values):
        return api.modify_db_cluster(DBClusterIdentifier='application', ServerlessV2ScalingConfiguration=values,
                                     ApplyImmediately=True)['DBCluster']['ServerlessV2ScalingConfiguration']
    scaling['MaxCapacity'] = 8.5
    assert change(MaxCapacity=8.5) == scaling
    scaling = dict(MinCapacity=1, MaxCapacity=8.5)
    assert change(MinCapacity=1) == scaling
    error('InvalidParameterValue', api.modify_db_cluster, DBClusterIdentifier='application',
          EnableHttpEndpoint=True, ServerlessV2ScalingConfiguration=dict(MaxCapacity=.75), ApplyImmediately=True)
    doc = api.describe_db_clusters()['DBClusters'][0]
    assert doc['ServerlessV2ScalingConfiguration'] == scaling and not doc['HttpEndpointEnabled']
    assert change(MinCapacity=0) == dict(MinCapacity=0, MaxCapacity=8.5, SecondsUntilAutoPause=300)
    process.terminate(); process.wait(timeout=30)
    services('rds', '--postgres-bin', str(postgres))
    assert api.describe_db_clusters()['DBClusters'][0]['ServerlessV2ScalingConfiguration']['SecondsUntilAutoPause'] == 300
    assert sql(postgres, reader, state, 'SELECT value FROM saved') == '42'
    for name in ['reader', 'writer']:
        api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


def test_serverless_v2_validation_and_member_class_admission(services, postgres):
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    for config in [dict(MinCapacity=-.5, MaxCapacity=2), dict(MinCapacity=.1, MaxCapacity=2),
                   dict(MinCapacity=0, MaxCapacity=257), dict(MinCapacity=0, MaxCapacity=.5),
                   dict(MinCapacity=0, MaxCapacity=float('inf')),
                   dict(MinCapacity=0, MaxCapacity=2, SecondsUntilAutoPause=299),
                   dict(MinCapacity=0, MaxCapacity=2, SecondsUntilAutoPause=86401)]:
        error('InvalidParameterValue', cluster, api=api, ServerlessV2ScalingConfiguration=config)
    for config in [dict(MinCapacity=0), dict(MaxCapacity=2), dict(MinCapacity=3, MaxCapacity=2)]:
        error('InvalidParameterCombination', cluster, api=api, ServerlessV2ScalingConfiguration=config)
    assert api.describe_db_clusters()['DBClusters'] == []
    cluster(api)
    error('InvalidParameterCombination', member, api=api, DBInstanceClass='db.serverless')
    writer = member(api)
    error('InvalidParameterCombination', api.modify_db_instance, DBInstanceIdentifier='writer', DBInstanceClass='db.serverless')
    api.modify_db_cluster(DBClusterIdentifier='application', ServerlessV2ScalingConfiguration=dict(MinCapacity=.5, MaxCapacity=1))
    changed = api.modify_db_instance(DBInstanceIdentifier='writer', DBInstanceClass='db.serverless')['DBInstance']
    assert changed['DBInstanceClass'] == 'db.serverless' and changed['Endpoint'] == writer['Endpoint']
    assert sql(postgres, changed, state, 'SELECT 42') == '42'
    api.delete_db_instance(DBInstanceIdentifier='writer')
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


def test_serverless_v2_snapshot_restore_accepts_native_scaling_configuration(services, postgres):
    from test_rds_cluster_snapshots import snapshot, restore
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    scaling = dict(MinCapacity=.5, MaxCapacity=4)
    cluster(api, ServerlessV2ScalingConfiguration=scaling)
    writer = member(api, DBInstanceClass='db.serverless')
    sql(postgres, writer, state, 'CREATE TABLE saved(id int); INSERT INTO saved VALUES(42)')
    snapshot(api)
    restored = restore(api, ServerlessV2ScalingConfiguration=scaling)
    assert restored['ServerlessV2ScalingConfiguration'] == scaling
    copied = member(api, 'copy', cluster='restored', DBInstanceClass='db.serverless')
    assert sql(postgres, copied, state, 'SELECT id FROM saved') == '42'
    for name in ['writer', 'copy']:
        api.delete_db_instance(DBInstanceIdentifier=name)
    for name in ['application', 'restored']:
        api.delete_db_cluster(DBClusterIdentifier=name, SkipFinalSnapshot=True)
    api.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier='backup')
