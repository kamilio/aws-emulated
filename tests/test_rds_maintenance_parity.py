"""User parameter changes do not create provider maintenance notices."""
import os

import pytest

from test_rds import client, error
from test_rds_instances import postgres, sql as postgres_sql
from test_rds_mysql import client as mysql_client, mysql, sql as mysql_sql


@pytest.mark.parametrize('engine', ['postgres', 'mysql', 'aurora-postgresql', 'aurora-mysql'])
def test_native_maintenance_is_separate_from_pending_parameters(emulator, request, engine):
    is_mysql = 'mysql' in engine
    flag = 'AWS_MOCK_TEST_MYSQL' if is_mysql else 'AWS_MOCK_TEST_RDS'
    if os.environ.get(flag) != '1':
        pytest.skip(f'Set {flag}=1 for native integration')
    binaries = request.getfixturevalue('mysql' if is_mysql else 'postgres')
    arguments = ('--mysql-server', binaries[0], '--mysql-client', binaries[1]) if is_mysql else ('--postgres-bin', str(binaries))
    process, endpoint, state = emulator(*arguments)
    api = mysql_client(endpoint) if is_mysql else client(endpoint)
    cluster = engine.startswith('aurora-')
    name = 'maintenance-parity'
    version = api.describe_db_engine_versions(Engine=engine)['DBEngineVersions'][0]
    group_fields = dict(DBParameterGroupFamily=version['DBParameterGroupFamily'], Description='Pending user changes')
    credentials = dict(MasterUsername='developer', MasterUserPassword="local'pass\\word1", BackupRetentionPeriod=0)
    if cluster:
        api.create_db_cluster_parameter_group(DBClusterParameterGroupName=name, **group_fields)
        resource = api.create_db_cluster(DBClusterIdentifier=name, Engine=engine, EngineVersion=version['EngineVersion'],
            DBClusterParameterGroupName=name, DatabaseName='app', **credentials)['DBCluster']
        member = api.create_db_instance(DBInstanceIdentifier=name, DBClusterIdentifier=name, Engine=engine, DBInstanceClass='db.r6g.large')['DBInstance']
        arn = resource['DBClusterArn']
        address = dict(Address=resource['Endpoint'], Port=resource['Port'])
    else:
        api.create_db_parameter_group(DBParameterGroupName=name, **group_fields)
        resource = api.create_db_instance(DBInstanceIdentifier=name, Engine=engine, EngineVersion=version['EngineVersion'],
            DBParameterGroupName=name, DBName='app', DBInstanceClass='db.t3.micro', AllocatedStorage=20, **credentials)['DBInstance']
        arn = resource['DBInstanceArn']
        address = resource['Endpoint']

    arns = [arn, member['DBInstanceArn']] if cluster else [arn]

    def sql(statement):
        if is_mysql:
            return mysql_sql(binaries, state, address, statement)
        return postgres_sql(binaries, {'Endpoint': address}, state, statement)

    try:
        sql('CREATE TABLE maintenance_probe (value integer); INSERT INTO maintenance_probe VALUES (42)')
        change = [dict(ParameterName='max_connections', ParameterValue='120', ApplyMethod='pending-reboot')]
        if cluster:
            api.modify_db_cluster_parameter_group(DBClusterParameterGroupName=name, Parameters=change)
        else:
            api.modify_db_parameter_group(DBParameterGroupName=name, Parameters=change)
        before = api.describe_db_instances(DBInstanceIdentifier=name)['DBInstances'][0]
        cluster_before = api.describe_db_clusters(DBClusterIdentifier=name)['DBClusters'][0] if cluster else None
        if cluster:
            assert cluster_before['DBClusterMembers'][0]['DBClusterParameterGroupStatus'] == 'pending-reboot'
        else:
            assert before['DBParameterGroups'][0]['ParameterApplyStatus'] == 'pending-reboot'
        pages = list(api.get_paginator('describe_pending_maintenance_actions').paginate(
            PaginationConfig={'PageSize': 20}))
        assert len(pages) == 1 and pages[0]['PendingMaintenanceActions'] == []
        assert 'Marker' not in pages[0]
        for resource_arn in arns:
            kind = 'db-cluster-id' if ':cluster:' in resource_arn else 'db-instance-id'
            for filters in [[], [{'Name': kind, 'Values': [name, resource_arn]}],
                            [{'Name': 'db-instance-id', 'Values': ['absent']}, {'Name': 'db-cluster-id', 'Values': ['absent']}]]:
                result = api.describe_pending_maintenance_actions(ResourceIdentifier=resource_arn, Filters=filters, MaxRecords=20)
                assert result['PendingMaintenanceActions'] == [] and 'Marker' not in result
            for action in ['ca-certificate-rotation', 'db-upgrade', 'hardware-maintenance', 'os-upgrade', 'system-update']:
                for opt in ['immediate', 'next-maintenance', 'undo-opt-in']:
                    error('InvalidParameterValue', api.apply_pending_maintenance_action,
                          ResourceIdentifier=resource_arn, ApplyAction=action, OptInType=opt)
        assert api.describe_db_instances(DBInstanceIdentifier=name)['DBInstances'][0] == before
        if cluster:
            assert api.describe_db_clusters(DBClusterIdentifier=name)['DBClusters'][0] == cluster_before
        assert sql('SELECT value FROM maintenance_probe') == '42'
        for scoped in [client(endpoint, region='eu-west-1'), client(endpoint, account='111111111111')]:
            for operation in [scoped.describe_pending_maintenance_actions, scoped.apply_pending_maintenance_action]:
                kwargs = {} if operation.__name__.startswith('describe') else dict(ApplyAction='db-upgrade', OptInType='immediate')
                for resource_arn in arns:
                    response = error('ResourceNotFoundFault', operation, ResourceIdentifier=resource_arn, **kwargs)
                    assert response['ResponseMetadata']['HTTPStatusCode'] == 404
        process.terminate()
        process.wait(timeout=20)
        emulator()
        for resource_arn in arns:
            assert api.describe_pending_maintenance_actions(ResourceIdentifier=resource_arn)['PendingMaintenanceActions'] == []
            error('InvalidParameterValue', api.apply_pending_maintenance_action,
                  ResourceIdentifier=resource_arn, ApplyAction='db-upgrade', OptInType='immediate')
        current = api.describe_db_instances(DBInstanceIdentifier=name)['DBInstances'][0]
        if cluster:
            assert api.describe_db_clusters(DBClusterIdentifier=name)['DBClusters'][0]['DBClusterMembers'][0]['DBClusterParameterGroupStatus'] == 'pending-reboot'
        else:
            assert current['DBParameterGroups'][0]['ParameterApplyStatus'] == 'pending-reboot'
        assert sql('SELECT value FROM maintenance_probe') == '42'
        api.reboot_db_instance(DBInstanceIdentifier=name)
        if cluster:
            assert api.describe_db_clusters(DBClusterIdentifier=name)['DBClusters'][0]['DBClusterMembers'][0]['DBClusterParameterGroupStatus'] == 'in-sync'
        else:
            assert api.describe_db_instances(DBInstanceIdentifier=name)['DBInstances'][0]['DBParameterGroups'][0]['ParameterApplyStatus'] == 'in-sync'
        assert sql('SELECT @@max_connections' if is_mysql else 'SHOW max_connections') == '120'
        assert sql('SELECT value FROM maintenance_probe') == '42'
        for resource_arn in arns:
            assert api.describe_pending_maintenance_actions(ResourceIdentifier=resource_arn)['PendingMaintenanceActions'] == []
    finally:
        api.delete_db_instance(DBInstanceIdentifier=name, SkipFinalSnapshot=True)
        if cluster:
            api.delete_db_cluster(DBClusterIdentifier=name, SkipFinalSnapshot=True)
            api.delete_db_cluster_parameter_group(DBClusterParameterGroupName=name)
        else:
            api.delete_db_parameter_group(DBParameterGroupName=name)
    for operation in [api.describe_pending_maintenance_actions, api.apply_pending_maintenance_action]:
        kwargs = {} if operation.__name__.startswith('describe') else dict(ApplyAction='db-upgrade', OptInType='immediate')
        for resource_arn in arns:
            error('ResourceNotFoundFault', operation, ResourceIdentifier=resource_arn, **kwargs)
