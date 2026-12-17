"""Aurora v1 control-plane capacity over native PostgreSQL and MySQL."""
import os

import pytest
from botocore.exceptions import ClientError

from test_rds import client, error
from test_rds_instances import postgres
from test_rds_clusters import create, sql
from test_rds_mysql import mysql, sql as mysql_sql

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native database tools')


def test_postgres_capacity_config_changes_restart_and_sql(emulator, postgres):
    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    cluster = create(api, EngineMode='serverless', ScalingConfiguration={'MinCapacity': 2, 'MaxCapacity': 64, 'AutoPause': False})
    assert cluster['EngineMode'] == 'serverless' and cluster['Capacity'] == 2
    assert cluster['ScalingConfigurationInfo']['AutoPause'] is False
    sql(postgres, cluster, state, 'CREATE TABLE capacity_data(value int); INSERT INTO capacity_data VALUES(42)')
    response = api.modify_current_db_cluster_capacity(DBClusterIdentifier='APPLICATION', Capacity=32, SecondsBeforeTimeout=10, TimeoutAction='RollbackCapacityChange')
    assert response['CurrentCapacity'] == 32 and 'PendingCapacity' not in response
    assert response['TimeoutAction'] == 'RollbackCapacityChange' and response['SecondsBeforeTimeout'] == 10
    assert api.describe_db_clusters()['DBClusters'][0]['Capacity'] == 32
    assert sql(postgres, cluster, state, 'SELECT value FROM capacity_data') == '42'
    response = api.modify_db_cluster(DBClusterIdentifier='application', ScalingConfiguration={'MaxCapacity': 16}, ApplyImmediately=True)['DBCluster']
    assert response['Capacity'] == 16 and response['ScalingConfigurationInfo']['MinCapacity'] == 2
    response = api.modify_current_db_cluster_capacity(DBClusterIdentifier='application')
    assert response['CurrentCapacity'] == 16 and response['TimeoutAction'] == 'ForceApplyCapacityChange'
    for capacity in [1, 3, 128, 192]:
        error('InvalidParameterValue', api.modify_current_db_cluster_capacity, DBClusterIdentifier='application', Capacity=capacity)
    assert api.describe_db_clusters()['DBClusters'][0]['Capacity'] == 16
    for change in [{'MinCapacity': 32}, {'MaxCapacity': 128}, {'SecondsBeforeTimeout': 10}, {'SecondsUntilAutoPause': 299}]:
        with pytest.raises(ClientError) as caught:
            api.modify_db_cluster(DBClusterIdentifier='application', ScalingConfiguration=change)
        assert 'InvalidParameter' in str(caught.value)
    error('InvalidParameterCombination', api.modify_db_cluster, DBClusterIdentifier='application', ServerlessV2ScalingConfiguration={'MinCapacity': 1, 'MaxCapacity': 4})
    error('InvalidDBClusterStateFault', api.create_db_instance, DBInstanceIdentifier='member', DBClusterIdentifier='application', Engine='aurora-postgresql', DBInstanceClass='db.r5.large')
    process.terminate(); process.wait(timeout=20); emulator()
    restored = api.describe_db_clusters()['DBClusters'][0]
    assert restored['Capacity'] == 16 and restored['ScalingConfigurationInfo']['MaxCapacity'] == 16
    assert sql(postgres, restored, state, 'SELECT value FROM capacity_data') == '42'
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


def test_capacity_rejects_provisioned_scope_and_invalid_create(emulator, postgres):
    _, endpoint, _ = emulator('--postgres-bin', str(postgres)); api = client(endpoint)
    for options in [{'ScalingConfiguration': {'MinCapacity': 2}}, {'EngineMode': 'serverless', 'ScalingConfiguration': {'MinCapacity': 1}}, {'EngineMode': 'serverless', 'ServerlessV2ScalingConfiguration': {'MinCapacity': 1, 'MaxCapacity': 4}}]:
        with pytest.raises(ClientError) as caught:
            create(api, **options)
        assert 'InvalidParameter' in str(caught.value)
    assert api.describe_db_clusters()['DBClusters'] == []
    create(api)
    error('InvalidDBClusterStateFault', api.modify_current_db_cluster_capacity, DBClusterIdentifier='application', Capacity=2)
    error('DBClusterNotFoundFault', api.modify_current_db_cluster_capacity, DBClusterIdentifier='missing', Capacity=2)
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


def test_mysql_capacity_uses_mysql_acu_set(emulator, mysql):
    _, endpoint, state = emulator('--mysql-server', mysql[0], '--mysql-client', mysql[1]); api = client(endpoint)
    cluster = api.create_db_cluster(DBClusterIdentifier='mysql-capacity', Engine='aurora-mysql', EngineMode='serverless', MasterUsername='developer', MasterUserPassword='NativePassword123!', DatabaseName='app', BackupRetentionPeriod=0, ScalingConfiguration={'MinCapacity': 1, 'MaxCapacity': 256, 'AutoPause': False})['DBCluster']
    assert cluster['Capacity'] == 1
    address = {'Address': cluster['Endpoint'], 'Port': cluster['Port']}
    mysql_sql(mysql, state, address, 'CREATE TABLE capacity_data(value int); INSERT INTO capacity_data VALUES (42)', password='NativePassword123!')
    for capacity in [1, 128, 256]:
        assert api.modify_current_db_cluster_capacity(DBClusterIdentifier='mysql-capacity', Capacity=capacity)['CurrentCapacity'] == capacity
    assert mysql_sql(mysql, state, address, 'SELECT value FROM capacity_data', password='NativePassword123!') == '42'
    error('InvalidParameterValue', api.modify_current_db_cluster_capacity, DBClusterIdentifier='mysql-capacity', Capacity=192)
    error('InvalidParameterValue', api.modify_current_db_cluster_capacity, DBClusterIdentifier='mysql-capacity', Capacity=2, SecondsBeforeTimeout=9)
    error('InvalidParameterValue', api.modify_current_db_cluster_capacity, DBClusterIdentifier='mysql-capacity', Capacity=2, TimeoutAction='invalid')
    assert api.describe_db_clusters()['DBClusters'][0]['Capacity'] == 256
    api.delete_db_cluster(DBClusterIdentifier='mysql-capacity', SkipFinalSnapshot=True)
