"""AWS-managed maintenance actions and windows on native MySQL resources."""
import json
import os
import sqlite3
from datetime import datetime, timedelta, timezone

import pytest

from test_rds import client, error
from test_rds_mysql import PASSWORD, client as mysql_client, mysql, sql


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_MYSQL') != '1',
    reason='Requires native MySQL 8 and client tools')
@pytest.mark.parametrize('engine', ['mysql', 'aurora-mysql'])
def test_native_maintenance_actions_and_windows(emulator, mysql, engine):
    process, endpoint, state = emulator('--mysql-server', mysql[0], '--mysql-client', mysql[1])
    api = mysql_client(endpoint)
    cluster = engine.startswith('aurora-')
    name = 'maintenance-actions'
    version = api.describe_db_engine_versions(Engine=engine)['DBEngineVersions'][0]['EngineVersion']
    credentials = dict(Engine=engine, EngineVersion=version, MasterUsername='developer',
        MasterUserPassword=PASSWORD, BackupRetentionPeriod=0)
    if cluster:
        create = api.create_db_cluster
        modify = api.modify_db_cluster
        identity = dict(DBClusterIdentifier=name)
        arguments = dict(DatabaseName='app', **identity, **credentials)
        response_key, arn_key, kind = 'DBCluster', 'DBClusterArn', 'cluster'
    else:
        create = api.create_db_instance
        modify = api.modify_db_instance
        identity = dict(DBInstanceIdentifier=name)
        arguments = dict(DBName='app', DBInstanceClass='db.t3.micro', AllocatedStorage=20,
            **identity, **credentials)
        response_key, arn_key, kind = 'DBInstance', 'DBInstanceArn', 'db'

    invalid_windows = [
        ('bad', '03:00-03:30'),
        ('mon:25:00-mon:25:30', '03:00-03:30'),
        ('mon:01:00-mon:01:29', '03:00-03:30'),
        ('mon:01:00-mon:01:30', 'bad'),
        ('mon:01:00-mon:01:30', '25:00-25:30'),
        ('mon:01:00-mon:01:30', '03:00-03:29'),
        ('mon:01:00-mon:02:00', '01:30-02:30'),
        ('sun:23:45-mon:00:15', '00:00-00:30'),
        ('mon:00:00-mon:00:30', '23:45-00:15'),
    ]
    for maintenance, backup in invalid_windows:
        error('InvalidParameterValue', create, **arguments,
            PreferredMaintenanceWindow=maintenance, PreferredBackupWindow=backup)

    windows = dict(PreferredMaintenanceWindow='sun:23:45-mon:00:15', PreferredBackupWindow='02:00-02:30')
    resource = create(**arguments, **windows)[response_key]
    for key, value in windows.items():
        assert resource[key] == value
    if cluster:
        member = dict(DBInstanceIdentifier=name, DBClusterIdentifier=name,
                      Engine=engine, DBInstanceClass='db.r6g.large')
        error('InvalidParameterValue', api.create_db_instance, **member,
              PreferredMaintenanceWindow='tue:02:00-tue:02:30')
        api.create_db_instance(**member)
        error('InvalidParameterValue', api.modify_db_instance, DBInstanceIdentifier=name,
              PreferredMaintenanceWindow='tue:01:59-tue:02:00')
        address = dict(Address=resource['Endpoint'], Port=resource['Port'])
    else:
        address = resource['Endpoint']
    arn = resource[arn_key]

    def describe():
        return api.describe_pending_maintenance_actions(ResourceIdentifier=arn)['PendingMaintenanceActions']

    try:
        sql(mysql, state, address, 'CREATE TABLE maintenance_probe (value integer); INSERT INTO maintenance_probe VALUES (42)')
        for maintenance, backup in invalid_windows:
            error('InvalidParameterValue', modify, **identity, ApplyImmediately=True,
                PreferredMaintenanceWindow=maintenance, PreferredBackupWindow=backup)
        current = (api.describe_db_clusters(**identity)['DBClusters'][0] if cluster
            else api.describe_db_instances(**identity)['DBInstances'][0])
        for key, value in windows.items():
            assert current[key] == value
        windows = dict(PreferredMaintenanceWindow='tue:02:00-tue:02:30', PreferredBackupWindow='23:45-00:15')
        current = modify(**identity, ApplyImmediately=True, **windows)[response_key]
        for key, value in windows.items():
            assert current[key] == value

        auto_date = (datetime.now(timezone.utc) + timedelta(days=30)).replace(microsecond=0)
        first_window = auto_date.replace(hour=2, minute=0, second=0) + timedelta(days=(1-auto_date.weekday()) % 7)
        if first_window <= auto_date:
            first_window += timedelta(days=7)
        actions = [dict(Action=action, Description=description, AutoAppliedAfterDate=auto_date.isoformat())
            for action, description in [('system-update', 'Synthetic system maintenance'),
                                        ('db-upgrade', 'Synthetic database maintenance')]]
        with sqlite3.connect(state) as db:
            updated = db.execute("UPDATE rds_resources SET document=json_set(document,'$.Local.PendingMaintenanceActions',json(?)) WHERE kind=? AND name=?",
                (json.dumps(actions), kind, name))
            assert updated.rowcount == 1
        pending = describe()
        assert len(pending) == 1 and pending[0]['ResourceIdentifier'] == arn
        details = pending[0]['PendingMaintenanceActionDetails']
        assert {item['Action'] for item in details} == {'system-update', 'db-upgrade'}
        for item in details:
            assert item['AutoAppliedAfterDate'] == auto_date
            assert item['CurrentApplyDate'] == first_window
            assert 'OptInStatus' not in item
            assert item['Description'] == next(action['Description'] for action in actions if action['Action'] == item['Action'])
        filter_name = 'db-cluster-id' if cluster else 'db-instance-id'
        for value in [name, arn]:
            assert api.describe_pending_maintenance_actions(Filters=[dict(Name=filter_name, Values=[value])])['PendingMaintenanceActions'] == pending
        assert api.describe_pending_maintenance_actions(Filters=[dict(Name=filter_name, Values=['absent'])])['PendingMaintenanceActions'] == []

        process.terminate()
        process.wait(timeout=20)
        process, _, _ = emulator()
        assert describe() == pending
        applied = api.apply_pending_maintenance_action(ResourceIdentifier=arn,
            ApplyAction='system-update', OptInType='next-maintenance')['ResourcePendingMaintenanceActions']
        scheduled = next(item for item in applied['PendingMaintenanceActionDetails'] if item['Action'] == 'system-update')
        assert scheduled['OptInStatus'] == 'next-maintenance'
        assert datetime.now(timezone.utc) < scheduled['CurrentApplyDate'] < auto_date
        assert scheduled['CurrentApplyDate'].weekday() == 1
        assert (scheduled['CurrentApplyDate'].hour, scheduled['CurrentApplyDate'].minute) == (2, 0)
        assert describe() == [applied]
        process.terminate()
        process.wait(timeout=20)
        emulator()
        assert describe() == [applied]

        undone = api.apply_pending_maintenance_action(ResourceIdentifier=arn,
            ApplyAction='system-update', OptInType='undo-opt-in')['ResourcePendingMaintenanceActions']
        restored = next(item for item in undone['PendingMaintenanceActionDetails'] if item['Action'] == 'system-update')
        assert 'OptInStatus' not in restored
        assert restored['CurrentApplyDate'] == first_window
        assert describe() == pending
        immediate = api.apply_pending_maintenance_action(ResourceIdentifier=arn,
            ApplyAction='system-update', OptInType='immediate')['ResourcePendingMaintenanceActions']
        assert next(item for item in immediate['PendingMaintenanceActionDetails'] if item['Action'] == 'system-update')['OptInStatus'] == 'immediate'
        remaining = describe()
        assert len(remaining) == 1
        assert remaining[0]['PendingMaintenanceActionDetails'] == [item for item in details if item['Action'] == 'db-upgrade']
        error('InvalidParameterValue', api.apply_pending_maintenance_action,
            ResourceIdentifier=arn, ApplyAction='system-update', OptInType='immediate')
        api.apply_pending_maintenance_action(ResourceIdentifier=arn, ApplyAction='db-upgrade', OptInType='immediate')
        assert describe() == []
        source = 'db-cluster' if cluster else 'db-instance'
        events = api.describe_events(SourceType=source, SourceIdentifier=name, EventCategories=['maintenance'])['Events']
        assert len(events) == 2 and all(row['SourceArn'] == arn for row in events)
        assert sql(mysql, state, address, 'SELECT value FROM maintenance_probe') == '42'
    finally:
        api.delete_db_instance(DBInstanceIdentifier=name, SkipFinalSnapshot=True)
        if cluster:
            api.delete_db_cluster(DBClusterIdentifier=name, SkipFinalSnapshot=True)


def test_forced_maintenance_pagination_and_scope(emulator):
    from test_discovered_logs import until

    _, endpoint, state = emulator()
    api = client(endpoint)
    prefix = 'arn:aws:rds:us-east-1:000000000000:db:'
    past = (datetime.now(timezone.utc) - timedelta(days=1)).isoformat()
    with sqlite3.connect(state) as db:
        for i in range(22):
            name = f'maintenance-{i:02}'
            item = {'Action': 'system-update', 'Description': 'Local notice'}
            if i == 0:
                item['ForcedApplyDate'] = past
            doc = {'DBInstanceIdentifier': name, 'DBInstanceArn': prefix + name, 'DBInstanceStatus': 'available',
                   'Local': {'PendingMaintenanceActions': [item]}}
            db.execute('INSERT INTO rds_resources(account,region,kind,name,document) VALUES(?,?,?,?,?)',
                       ('000000000000', 'us-east-1', 'db', name, json.dumps(doc)))
    # The monitor must finish due work even without polling maintenance APIs.
    def events():
        return api.describe_events(SourceType='db-instance', SourceIdentifier='maintenance-00',
                                   EventCategories=['maintenance'])['Events']
    until(lambda: len(events()) == 1)
    first = api.describe_pending_maintenance_actions(MaxRecords=20)
    second = api.describe_pending_maintenance_actions(MaxRecords=20, Marker=first['Marker'])
    rows = first['PendingMaintenanceActions'] + second['PendingMaintenanceActions']
    assert [row['ResourceIdentifier'] for row in rows] == [prefix + f'maintenance-{i:02}' for i in range(1, 22)]
    assert 'Marker' not in second
    assert all('CurrentApplyDate' not in row['PendingMaintenanceActionDetails'][0] for row in rows)
    other = client(endpoint, region='us-west-2')
    assert other.describe_pending_maintenance_actions()['PendingMaintenanceActions'] == []
    error('InvalidParameterValue', other.describe_pending_maintenance_actions, Marker=first['Marker'])
    foreign = prefix.replace('us-east-1', 'us-west-2') + 'maintenance-01'
    assert api.describe_pending_maintenance_actions(Filters=[{'Name': 'db-instance-id', 'Values': [foreign]}])['PendingMaintenanceActions'] == []
    assert len(events()) == 1


@pytest.mark.parametrize('kind,status_key,code', [
    ('db', 'DBInstanceStatus', 'InvalidDBInstanceState'),
    ('cluster', 'Status', 'InvalidDBClusterStateFault'),
])
def test_stopped_resource_defers_forced_maintenance(emulator, kind, status_key, code):
    _, endpoint, state = emulator()
    api = client(endpoint)
    name = 'stopped-maintenance'
    arn = f'arn:aws:rds:us-east-1:000000000000:{kind}:{name}'
    past = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(hours=1)
    item = {'Action': 'hardware-maintenance', 'ForcedApplyDate': past.isoformat()}
    prefix = 'DBInstance' if kind == 'db' else 'DBCluster'
    doc = {prefix + 'Identifier': name, prefix + 'Arn': arn, status_key: 'stopped',
           'Local': {'PendingMaintenanceActions': [item]}}
    with sqlite3.connect(state) as db:
        db.execute('INSERT INTO rds_resources(account,region,kind,name,document) VALUES(?,?,?,?,?)',
                   ('000000000000', 'us-east-1', kind, name, json.dumps(doc)))
    error(code, api.apply_pending_maintenance_action, ResourceIdentifier=arn,
          ApplyAction=item['Action'], OptInType='immediate')
    pending = api.describe_pending_maintenance_actions(ResourceIdentifier=arn)['PendingMaintenanceActions']
    assert pending[0]['PendingMaintenanceActionDetails'][0]['CurrentApplyDate'] == past
    doc[status_key] = 'available'
    with sqlite3.connect(state) as db:
        db.execute('UPDATE rds_resources SET document=? WHERE kind=? AND name=?', (json.dumps(doc), kind, name))
    assert api.describe_pending_maintenance_actions(ResourceIdentifier=arn)['PendingMaintenanceActions'] == []
    events = api.describe_events(EventCategories=['maintenance'])['Events']
    assert [event['SourceArn'] for event in events] == [arn]
