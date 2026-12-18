"""Native RDS role metadata round trips through the boto3 Query protocol."""
import os

import pytest

from test_rds import client, error
from test_rds_mysql import mysql
from test_rds_clusters import create as create_cluster
from test_rds_instances import create as create_instance, postgres

native_postgres = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


@native_postgres
@pytest.mark.parametrize('kind', ['cluster', 'instance'])
def test_associated_role_round_trip_errors_scope_and_restart(emulator, postgres, kind):
    process, endpoint, _ = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    cluster = kind == 'cluster'
    identifier = 'DBClusterIdentifier' if cluster else 'DBInstanceIdentifier'
    prefix = 'DBCluster' if cluster else 'DBInstance'
    create = create_cluster if cluster else create_instance
    create(api)
    add = api.add_role_to_db_cluster if cluster else api.add_role_to_db_instance
    remove = api.remove_role_from_db_cluster if cluster else api.remove_role_from_db_instance
    describe = api.describe_db_clusters if cluster else api.describe_db_instances
    result_key = 'DBClusters' if cluster else 'DBInstances'
    request = {identifier: 'application', 'RoleArn': 'arn:aws:iam::000000000000:role/database-import',
               'FeatureName': 's3Import'}
    second = dict(request, RoleArn='arn:aws:iam::000000000000:role/database-export', FeatureName='s3Export')

    def roles():
        return describe(**{identifier: 'application'})[result_key][0].get('AssociatedRoles', [])

    assert roles() == []
    response = add(**request)
    assert response['ResponseMetadata']['HTTPStatusCode'] == 200
    assert set(response) == {'ResponseMetadata'}
    expected = [{'RoleArn': request['RoleArn'], 'FeatureName': 's3Import', 'Status': 'ACTIVE'}]
    assert roles() == expected
    error(prefix + 'RoleAlreadyExists', add, **request)
    missing = error(prefix + 'RoleNotFound', remove, **second)
    assert missing['ResponseMetadata']['HTTPStatusCode'] == 404
    error('InvalidParameterValue', add, **dict(request, RoleArn='not-a-role-arn-despite-length'))
    assert roles() == expected
    missing_code = 'DBClusterNotFoundFault' if cluster else 'DBInstanceNotFound'
    for operation in [add, remove]:
        error(missing_code, operation, **dict(request, **{identifier: 'missing'}))
    for scoped in [client(endpoint, region='eu-west-1'), client(endpoint, account='123456789012')]:
        scoped_add = scoped.add_role_to_db_cluster if cluster else scoped.add_role_to_db_instance
        error(missing_code, scoped_add, **request)
    stop = api.stop_db_cluster if cluster else api.stop_db_instance
    start = api.start_db_cluster if cluster else api.start_db_instance
    stop(**{identifier: 'application'})
    state_error = 'InvalidDBClusterStateFault' if cluster else 'InvalidDBInstanceState'
    error(state_error, add, **second)
    error(state_error, remove, **request)
    start(**{identifier: 'application'})
    assert roles() == expected
    add(**second)
    expected.append({'RoleArn': second['RoleArn'], 'FeatureName': 's3Export', 'Status': 'ACTIVE'})
    assert sorted(roles(), key=lambda role: role['RoleArn']) == sorted(expected, key=lambda role: role['RoleArn'])
    process.terminate()
    process.wait(timeout=30)
    process, _, _ = emulator()
    assert sorted(roles(), key=lambda role: role['RoleArn']) == sorted(expected, key=lambda role: role['RoleArn'])
    response = remove(**request)
    assert response['ResponseMetadata']['HTTPStatusCode'] == 200
    assert set(response) == {'ResponseMetadata'}
    assert roles() == expected[1:]
    error(prefix + 'RoleNotFound', remove, **request)
    process.terminate()
    process.wait(timeout=30)
    emulator()
    assert roles() == expected[1:]
    remove(**second)
    assert roles() == []
    delete = api.delete_db_cluster if cluster else api.delete_db_instance
    delete(**{identifier: 'application'}, SkipFinalSnapshot=True)


@native_postgres
def test_cluster_role_without_optional_feature_name(emulator, postgres):
    _, endpoint, _ = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    create_cluster(api)
    request = dict(DBClusterIdentifier='application', RoleArn='arn:aws:iam::000000000000:role/database')
    api.add_role_to_db_cluster(**request)
    roles = api.describe_db_clusters(DBClusterIdentifier='application')['DBClusters'][0]['AssociatedRoles']
    assert roles == [{'RoleArn': request['RoleArn'], 'Status': 'ACTIVE'}]
    error('DBClusterRoleAlreadyExists', api.add_role_to_db_cluster, **request)
    api.remove_role_from_db_cluster(**request)
    assert api.describe_db_clusters(DBClusterIdentifier='application')['DBClusters'][0].get('AssociatedRoles', []) == []
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_MYSQL') != '1', reason='Requires native MySQL')
def test_aurora_mysql_role_limit_and_removal(emulator, mysql):
    _, endpoint, _ = emulator('--mysql-server', mysql[0], '--mysql-client', mysql[1])
    api = client(endpoint)
    api.create_db_cluster(DBClusterIdentifier='imports', Engine='aurora-mysql',
                          MasterUsername='developer', MasterUserPassword='local-pass-123', BackupRetentionPeriod=0)
    requests = [dict(DBClusterIdentifier='imports', RoleArn=f'arn:aws:iam::000000000000:role/import-{i}')
                for i in range(6)]
    for request in requests[:5]:
        api.add_role_to_db_cluster(**request)
    error('DBClusterRoleQuotaExceeded', api.add_role_to_db_cluster, **requests[5])
    api.remove_role_from_db_cluster(**requests[0])
    api.add_role_to_db_cluster(**requests[5])
    cluster = api.describe_db_clusters(DBClusterIdentifier='imports')['DBClusters'][0]
    assert {r['RoleArn'] for r in cluster['AssociatedRoles']} == {r['RoleArn'] for r in requests[1:]}
    api.delete_db_cluster(DBClusterIdentifier='imports', SkipFinalSnapshot=True)
