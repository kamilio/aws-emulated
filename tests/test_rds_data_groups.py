"""Aurora data groups own native PostgreSQL tablespaces and movable endpoints."""
import os
import socket

import pytest

from test_discovered_logs import services, until
from test_rds import client, error
from test_rds_clusters import create as create_cluster, sql
from test_rds_instances import postgres
from test_rds_members import create as create_member

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


def ready(api, identifier, status='active'):
    until(lambda: api.describe_data_groups(DataGroupIdentifier=identifier)['DataGroups'][0]['Status'] == status)
    return api.describe_data_groups(DataGroupIdentifier=identifier)['DataGroups'][0]


def test_data_group_sql_tags_endpoints_and_restart(services, postgres):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    cluster = create_cluster(api, StorageType='aurora-iopt1')
    create_member(api)
    group = api.create_data_group(DBClusterIdentifier='application', DataGroupName='Tenant42',
        EnableEndpoint=True, DataGroupEndpointName='tenant42', Tags=[{'Key': 'tenant', 'Value': '42'}])['DataGroup']
    identifier, arn = group['DataGroupIdentifier'], group['DataGroupArn']
    group = ready(api, identifier)
    assert group['DataGroupName'] == 'tenant42' and group['Status'] == 'active'
    assert group['DBClusterIdentifier'] == 'application'
    assert group['TagList'] == [{'Key': 'tenant', 'Value': '42'}]
    assert group['DataGroupCreateTime']
    assert 'Local' not in group
    assert api.describe_data_groups(DataGroupIdentifier=arn)['DataGroups'] == [group]
    for name, value in [('datagroup-id', identifier), ('datagroup-name', 'tenant42'),
                        ('db-cluster-id', cluster['DBClusterArn']), ('datagroup-status', 'active')]:
        assert api.describe_data_groups(Filters=[{'Name': name, 'Values': [value]}])['DataGroups'] == [group]
    assert api.describe_data_groups(Filters=[{'Name': 'datagroup-name', 'Values': ['absent']}])['DataGroups'] == []
    sql(postgres, cluster, state, 'CREATE DATABASE orders TABLESPACE tenant42')
    sql(postgres, dict(cluster, Endpoint=group['Endpoint']), state,
        "CREATE TABLE saved(value text); INSERT INTO saved VALUES ('tenant42')", database='orders')
    assert sql(postgres, cluster, state,
        "SELECT t.spcname FROM pg_database d JOIN pg_tablespace t ON t.oid=d.dattablespace WHERE d.datname='orders'") == 'tenant42'
    error('InvalidDataGroupStateFault', api.delete_data_group, DataGroupIdentifier=identifier)
    api.add_tags_to_resource(ResourceName=arn, Tags=[{'Key': 'tenant', 'Value': 'updated'}, {'Key': 'remove', 'Value': 'yes'}])
    api.remove_tags_from_resource(ResourceName=arn, TagKeys=['remove'])
    assert api.list_tags_for_resource(ResourceName=arn)['TagList'] == [{'Key': 'tenant', 'Value': 'updated'}]
    process.kill(); process.wait(timeout=10)
    services('rds', '--postgres-bin', str(postgres))
    restored = api.describe_data_groups(DataGroupIdentifier=identifier)['DataGroups'][0]
    for key in ['DataGroupIdentifier', 'DataGroupArn', 'DataGroupCreateTime', 'Endpoint', 'ReaderEndpoint']:
        assert restored[key] == group[key]
    assert restored['TagList'] == [{'Key': 'tenant', 'Value': 'updated'}]
    for host in [restored['Endpoint'], restored['ReaderEndpoint']]:
        assert sql(postgres, dict(cluster, Endpoint=host), state, 'SELECT value FROM saved', database='orders') == 'tenant42'
    disabled = api.modify_data_group(DataGroupIdentifier=arn, EnableEndpoint=False)['DataGroup']
    disabled = ready(api, identifier)
    assert not disabled.get('Endpoint') and not disabled.get('ReaderEndpoint')
    with pytest.raises(OSError): socket.create_connection((group['Endpoint'], cluster['Port']), timeout=1)
    enabled = api.modify_data_group(DataGroupIdentifier=identifier, EnableEndpoint=True,
        DataGroupEndpointName='tenant42-new')['DataGroup']
    enabled = ready(api, identifier)
    assert sql(postgres, dict(cluster, Endpoint=enabled['Endpoint']), state, 'SELECT value FROM saved', database='orders') == 'tenant42'
    renamed = api.modify_data_group(DataGroupIdentifier=identifier, DataGroupEndpointName='tenant42-renamed')['DataGroup']
    renamed = ready(api, identifier)
    assert sql(postgres, dict(cluster, Endpoint=renamed['Endpoint']), state, 'SELECT value FROM saved', database='orders') == 'tenant42'
    sql(postgres, cluster, state, 'DROP DATABASE orders')
    api.delete_data_group(DataGroupIdentifier=arn)
    until(lambda: api.describe_data_groups()['DataGroups'] == [])
    error('DataGroupNotFoundFault', api.describe_data_groups, DataGroupIdentifier=identifier)
    assert api.describe_data_groups(DBClusterIdentifier='application')['DataGroups'] == []
    assert sql(postgres, cluster, state, "SELECT count(*) FROM pg_tablespace WHERE spcname='tenant42'") == '0'
    api.delete_db_instance(DBInstanceIdentifier='writer')
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


def test_empty_data_group_move_preserves_endpoint_and_port(services, postgres):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    source = create_cluster(api, 'source', StorageType='aurora-iopt1', Port=15432)
    target = create_cluster(api, 'target', StorageType='aurora-iopt1', Port=15432)
    assert source['DataGroupDomainIdentifier'] == target['DataGroupDomainIdentifier']
    for name, cluster in [('source', source), ('target', target)]:
        create_member(api, name + '-writer', cluster=name)
        sql(postgres, cluster, state, "CREATE TABLE location(value text); INSERT INTO location VALUES ('" + name + "')")
    group = api.create_data_group(DBClusterIdentifier='source', DataGroupName='tenant42',
        EnableEndpoint=True, DataGroupEndpointName='tenant42')['DataGroup']
    identifier = group['DataGroupIdentifier']
    group = ready(api, identifier)
    address = dict(source, Endpoint=group['Endpoint'])
    assert sql(postgres, address, state, 'SELECT value FROM location') == 'source'
    request = dict(DataGroupIdentifier=identifier, TargetDBClusterIdentifier='target')
    prepared = api.move_data_group(**request, MoveOperation='prepare-move')['DataGroup']
    prepared = ready(api, identifier, 'ready-to-move')
    assert prepared['Status'] == 'ready-to-move' and prepared['TargetDBClusterIdentifier'] == 'target'
    assert api.describe_data_groups(Filters=[{'Name': 'target-db-cluster-id', 'Values': [target['DBClusterArn']]}])['DataGroups'] == [prepared]
    cancelled = api.move_data_group(DataGroupIdentifier=identifier, MoveOperation='cancel-move')['DataGroup']
    cancelled = ready(api, identifier)
    assert cancelled['Status'] == 'active' and not cancelled.get('TargetDBClusterIdentifier')
    assert cancelled['DBClusterIdentifier'] == 'source'
    assert sql(postgres, address, state, 'SELECT value FROM location') == 'source'
    api.move_data_group(**request, MoveOperation='prepare-move')
    ready(api, group['DataGroupIdentifier'], 'ready-to-move')
    api.move_data_group(**request, MoveOperation='execute-move')
    moved = ready(api, group['DataGroupIdentifier'])
    assert moved['Status'] == 'active' and moved['DBClusterIdentifier'] == 'target'
    history = api.describe_events(SourceType='data-group', SourceIdentifier=identifier)['Events']
    assert [event['Message'] for event in history] == [
        'Data group created',
        'Started data group prepare-move from source to target',
        'Data group ready for move (prepare complete)',
        'Data group prepare-move from source to target was cancelled',
        'Started data group prepare-move from source to target',
        'Data group ready for move (prepare complete)',
        'Data group move complete - execute done',
    ]
    assert not moved.get('TargetDBClusterIdentifier')
    for key in ['DataGroupIdentifier', 'DataGroupArn', 'Endpoint', 'ReaderEndpoint']:
        assert moved[key] == group[key]
    assert sql(postgres, address, state, 'SELECT value FROM location') == 'target'
    assert sql(postgres, source, state, "SELECT count(*) FROM pg_tablespace WHERE spcname='tenant42'") == '0'
    assert sql(postgres, target, state, "SELECT count(*) FROM pg_tablespace WHERE spcname='tenant42'") == '1'
    process.kill(); process.wait(timeout=10)
    services('rds', '--postgres-bin', str(postgres))
    assert sql(postgres, address, state, 'SELECT value FROM location') == 'target'
    assert api.describe_data_groups(DBClusterIdentifier='source')['DataGroups'] == []
    assert api.describe_data_groups(DBClusterIdentifier='target')['DataGroups'][0]['DataGroupIdentifier'] == identifier
    api.delete_data_group(DataGroupIdentifier=identifier)
    until(lambda: api.describe_data_groups()['DataGroups'] == [])
    for name in ['source', 'target']:
        api.delete_db_instance(DBInstanceIdentifier=name + '-writer')
        api.delete_db_cluster(DBClusterIdentifier=name, SkipFinalSnapshot=True)


def test_populated_data_group_move_preserves_database(services, postgres):
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    source = create_cluster(api, 'source', StorageType='aurora-iopt1')
    target = create_cluster(api, 'target', StorageType='aurora-iopt1')
    for name in ['source', 'target']:
        create_member(api, name + '-writer', cluster=name)
    group = api.create_data_group(DBClusterIdentifier='source', DataGroupName='tenant42',
        EnableEndpoint=True, DataGroupEndpointName='tenant42')['DataGroup']
    group = ready(api, group['DataGroupIdentifier'])
    sql(postgres, source, state, 'CREATE DATABASE tenantdb TABLESPACE tenant42')
    sql(postgres, source, state, 'CREATE TABLE orders(id integer PRIMARY KEY); INSERT INTO orders VALUES (42)', database='tenantdb')
    request = dict(DataGroupIdentifier=group['DataGroupIdentifier'], TargetDBClusterIdentifier='target')
    api.move_data_group(**request, MoveOperation='prepare-move')
    ready(api, group['DataGroupIdentifier'], 'ready-to-move')
    sql(postgres, target, state, 'CREATE DATABASE tenantdb')
    error('InvalidParameterValue', api.move_data_group, **request, MoveOperation='execute-move')
    assert sql(postgres, source, state, 'SELECT id FROM orders', database='tenantdb') == '42'
    sql(postgres, target, state, 'DROP DATABASE tenantdb')
    api.move_data_group(**request, MoveOperation='execute-move')
    moved = ready(api, group['DataGroupIdentifier'])
    assert moved['Status'] == 'active' and moved['DBClusterIdentifier'] == 'target'
    assert moved['Endpoint'] == group['Endpoint']
    assert sql(postgres, target, state, 'SELECT id FROM orders', database='tenantdb') == '42'
    assert sql(postgres, dict(target, Endpoint=group['Endpoint']), state,
        'SELECT id FROM orders', database='tenantdb') == '42'
    assert sql(postgres, source, state, "SELECT count(*) FROM pg_database WHERE datname='tenantdb'") == '0'
    error('InvalidDataGroupStateFault', api.delete_data_group, DataGroupIdentifier=group['DataGroupIdentifier'])
    failures = api.describe_events(SourceType='data-group', SourceIdentifier=group['DataGroupIdentifier'],
        EventCategories=['failure'])['Events']
    assert len(failures) == 2
    assert 'RDS-EVENT-0534' in failures[0]['Message'] and 'tenantdb' in failures[0]['Message']
    assert failures[1]['Message'] == 'Data group not empty and cannot be deleted'
    sql(postgres, target, state, 'DROP DATABASE tenantdb')
    api.delete_data_group(DataGroupIdentifier=group['DataGroupIdentifier'])
    until(lambda: api.describe_data_groups()['DataGroups'] == [])
    for name in ['source', 'target']:
        api.delete_db_instance(DBInstanceIdentifier=name + '-writer')
        api.delete_db_cluster(DBClusterIdentifier=name, SkipFinalSnapshot=True)


def test_data_group_validation_and_scope(services, postgres):
    _, endpoint, _ = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    create_cluster(api, StorageType='aurora-iopt1')
    error('InvalidDBClusterStateFault', api.create_data_group, DBClusterIdentifier='application', DataGroupName='noWriter')
    create_member(api)
    for name in ['1tenant', 'tenant-42', 'tenant_42', 'a' * 37]:
        error('InvalidParameterValue', api.create_data_group, DBClusterIdentifier='application', DataGroupName=name)
    error('DBClusterNotFoundFault', api.create_data_group, DBClusterIdentifier='missing', DataGroupName='tenant42')
    error('DataGroupEndpointNameRequiredFault', api.create_data_group, DBClusterIdentifier='application', DataGroupName='tenant42', EnableEndpoint=True)
    group = api.create_data_group(DBClusterIdentifier='application', DataGroupName='tenant42')['DataGroup']
    identifier = group['DataGroupIdentifier']
    group = ready(api, identifier)
    assert not group.get('Endpoint') and not group.get('ReaderEndpoint')
    error('DataGroupNameInUseFault', api.create_data_group, DBClusterIdentifier='application', DataGroupName='Tenant42')
    error('DataGroupEndpointNameRequiredFault', api.modify_data_group, DataGroupIdentifier=identifier, EnableEndpoint=True)
    error('InvalidParameterValue', api.describe_data_groups, MaxRecords=19)
    error('InvalidParameterValue', api.describe_data_groups, Filters=[{'Name': 'unknown', 'Values': ['x']}])
    error('InvalidParameterValue', api.move_data_group, DataGroupIdentifier=identifier, MoveOperation='unknown')
    error('InvalidDataGroupStateFault', api.move_data_group, DataGroupIdentifier=identifier, MoveOperation='cancel-move')
    error('InvalidDataGroupStateFault', api.move_data_group, DataGroupIdentifier=identifier, MoveOperation='execute-move', TargetDBClusterIdentifier='application')
    for foreign in [client(endpoint, region='eu-west-1'), client(endpoint, account='111122223333')]:
        assert foreign.describe_data_groups()['DataGroups'] == []
        error('DataGroupNotFoundFault', foreign.describe_data_groups, DataGroupIdentifier=identifier)
    api.delete_data_group(DataGroupIdentifier=identifier)
    until(lambda: api.describe_data_groups()['DataGroups'] == [])
    api.delete_db_instance(DBInstanceIdentifier='writer')
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


def test_snapshot_and_automated_backup_group_history(services, postgres):
    from test_rds_cluster_snapshots import snapshot, restore
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    cluster = api.create_db_cluster(DBClusterIdentifier='application', Engine='aurora-postgresql',
        EngineVersion='16', MasterUsername='developer', MasterUserPassword="local'pass\\word1",
        DatabaseName='app', BackupRetentionPeriod=1, StorageType='aurora-iopt1')['DBCluster']
    create_member(api)
    group = api.create_data_group(DBClusterIdentifier='application', DataGroupName='tenant42')['DataGroup']
    identifier = group['DataGroupIdentifier']
    ready(api, identifier)
    sql(postgres, cluster, state, 'CREATE DATABASE orders TABLESPACE tenant42')
    sql(postgres, cluster, state, 'CREATE TABLE saved(id integer); INSERT INTO saved VALUES (42)', database='orders')
    api.add_tags_to_resource(ResourceName=group['DataGroupArn'], Tags=[{'Key': 'tenant', 'Value': '42'}])
    snapshot(api)
    error('InvalidDBClusterSnapshotStateFault', api.copy_db_cluster_snapshot,
        SourceDBClusterSnapshotIdentifier='backup', TargetDBClusterSnapshotIdentifier='duplicate')
    error('InvalidDBClusterSnapshotStateFault', api.modify_db_cluster_snapshot_attribute,
        DBClusterSnapshotIdentifier='backup', AttributeName='restore', ValuesToAdd=['111122223333'])
    rows = api.describe_db_cluster_snapshot_data_groups(DBClusterSnapshotIdentifier='backup')['DBClusterSnapshotDataGroups']
    assert [row['DataGroupIdentifier'] for row in rows] == [identifier]
    sql(postgres, cluster, state, 'DROP DATABASE orders')
    api.delete_data_group(DataGroupIdentifier=identifier)
    until(lambda: not api.describe_data_groups()['DataGroups'])
    assert api.describe_db_cluster_snapshot_data_groups(DataGroupIdentifier=identifier)['DBClusterSnapshotDataGroups'] == rows
    restored = restore(api)
    create_member(api, 'restored-writer', cluster='restored')
    assert sql(postgres, restored, state, 'SELECT id FROM saved', database='orders') == '42'
    copy, = api.describe_data_groups(DBClusterIdentifier='restored')['DataGroups']
    assert copy['TagList'] == [{'Key': 'tenant', 'Value': '42'}]
    assert copy['DataGroupName'] == 'tenant42' and copy['DataGroupIdentifier'] != identifier
    window, = api.describe_data_group_restore_windows(DataGroupIdentifier=identifier)['DataGroupRestoreWindows']
    assert window['RestoreWindow']['EarliestTime'] <= rows[0]['DBClusterSnapshotCreateTime'] <= window['RestoreWindow']['LatestTime']
    assert api.describe_data_group_restore_windows(DBClusterAutomatedBackupsArn=window['DBClusterAutomatedBackupsArn'],
        RestoreToTime=rows[0]['DBClusterSnapshotCreateTime'])['DataGroupRestoreWindows'] == [window]
    from test_rds_cluster_backups import restore as point_restore
    historical = point_restore(api, 'historical', SourceDBClusterIdentifier='application',
        RestoreToTime=rows[0]['DBClusterSnapshotCreateTime'])
    create_member(api, 'history-writer', cluster='historical')
    assert sql(postgres, historical, state, 'SELECT id FROM saved', database='orders') == '42'
    historical_group, = api.describe_data_groups(DBClusterIdentifier='historical')['DataGroups']
    assert historical_group['DataGroupName'] == 'tenant42'
    assert historical_group['DataGroupIdentifier'] not in (identifier, copy['DataGroupIdentifier'])
