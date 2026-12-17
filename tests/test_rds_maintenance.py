"""Pending user changes must never masquerade as AWS-managed maintenance."""
import os
from pathlib import Path

import pytest

from test_rds import client, error


def test_maintenance_empty_catalog_and_request_validation(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    assert api.describe_pending_maintenance_actions()['PendingMaintenanceActions'] == []
    for name in ['db-instance-id', 'db-cluster-id']:
        result = api.describe_pending_maintenance_actions(Filters=[{'Name': name, 'Values': ['not-created']}], MaxRecords=20)
        assert result['PendingMaintenanceActions'] == [] and 'Marker' not in result
    for kwargs in [dict(MaxRecords=19), dict(MaxRecords=101), dict(Marker='invalid'), dict(Filters=[{'Name': 'engine', 'Values': ['postgres']}]), dict(Filters=[{'Name': 'db-instance-id', 'Values': []}]), dict(ResourceIdentifier='not-an-arn')]:
        error('InvalidParameterValue', api.describe_pending_maintenance_actions, **kwargs)
    missing = 'arn:aws:rds:us-east-1:000000000000:db:not-created'
    error('ResourceNotFoundFault', api.describe_pending_maintenance_actions, ResourceIdentifier=missing)
    error('ResourceNotFoundFault', api.apply_pending_maintenance_action, ResourceIdentifier=missing, ApplyAction='db-upgrade', OptInType='immediate')
    for action, opt in [('invented-action', 'immediate'), ('db-upgrade', 'later')]:
        error('InvalidParameterValue', api.apply_pending_maintenance_action, ResourceIdentifier=missing, ApplyAction=action, OptInType=opt)


def test_native_pending_parameter_change_is_not_managed_maintenance(emulator):
    binaries = Path(os.environ.get('AWS_MOCK_POSTGRES_BIN', '.tools/postgres/bin')).resolve()
    if not (binaries / 'postgres').is_file(): pytest.skip('Set AWS_MOCK_POSTGRES_BIN to installed PostgreSQL binaries')
    process, endpoint, _ = emulator('--postgres-bin', str(binaries))
    api = client(endpoint)
    engine = api.describe_db_engine_versions(Engine='postgres')['DBEngineVersions'][0]
    group = api.create_db_parameter_group(DBParameterGroupName='maintenance', DBParameterGroupFamily=engine['DBParameterGroupFamily'], Description='Local pending changes')['DBParameterGroup']
    instance = api.create_db_instance(DBInstanceIdentifier='maintenance', DBInstanceClass='db.t3.micro', Engine='postgres', EngineVersion=engine['EngineVersion'], MasterUsername='developer', MasterUserPassword='local-password-123', AllocatedStorage=20, BackupRetentionPeriod=0, DBParameterGroupName=group['DBParameterGroupName'])['DBInstance']
    arn = instance['DBInstanceArn']
    try:
        assert engine['ValidUpgradeTarget'] == []
        api.modify_db_parameter_group(DBParameterGroupName='maintenance', Parameters=[{'ParameterName': 'max_connections', 'ParameterValue': '120', 'ApplyMethod': 'pending-reboot'}])
        current = api.describe_db_instances(DBInstanceIdentifier='maintenance')['DBInstances'][0]
        assert current['DBParameterGroups'][0]['ParameterApplyStatus'] == 'pending-reboot'
        assert api.describe_pending_maintenance_actions(ResourceIdentifier=arn)['PendingMaintenanceActions'] == []
        assert api.describe_pending_maintenance_actions(Filters=[{'Name': 'db-instance-id', 'Values': ['maintenance', arn]}])['PendingMaintenanceActions'] == []
        for opt in ['immediate', 'next-maintenance', 'undo-opt-in']:
            error('InvalidParameterValue', api.apply_pending_maintenance_action, ResourceIdentifier=arn, ApplyAction='db-upgrade', OptInType=opt)
        assert api.describe_db_instances(DBInstanceIdentifier='maintenance')['DBInstances'][0] == current
        for other in [client(endpoint, region='eu-west-1'), client(endpoint, account='111111111111')]:
            error('ResourceNotFoundFault', other.describe_pending_maintenance_actions, ResourceIdentifier=arn)
        process.kill(); process.wait(timeout=10); emulator()
        assert api.describe_pending_maintenance_actions(ResourceIdentifier=arn)['PendingMaintenanceActions'] == []
        assert api.describe_db_instances(DBInstanceIdentifier='maintenance')['DBInstances'][0]['DBParameterGroups'][0]['ParameterApplyStatus'] == 'pending-reboot'
        api.reboot_db_instance(DBInstanceIdentifier='maintenance')
        assert api.describe_db_instances(DBInstanceIdentifier='maintenance')['DBInstances'][0]['DBParameterGroups'][0]['ParameterApplyStatus'] == 'in-sync'
        assert api.describe_pending_maintenance_actions(ResourceIdentifier=arn)['PendingMaintenanceActions'] == []
    finally:
        api.delete_db_instance(DBInstanceIdentifier='maintenance', SkipFinalSnapshot=True)
        api.delete_db_parameter_group(DBParameterGroupName='maintenance')
    error('ResourceNotFoundFault', api.describe_pending_maintenance_actions, ResourceIdentifier=arn)
