"""Snapshot restore grants control real native backups, including copies and restarts."""
import os
import time

import pytest

from test_rds import client, error
from test_rds_instances import postgres, create, sql
from test_rds_snapshots import start, update, archive
from test_rds_restore import restore
from test_rds_mysql import mysql

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


def available(api, name):
    deadline = time.monotonic() + 30
    while True:
        doc = api.describe_db_snapshots(DBSnapshotIdentifier=name)['DBSnapshots'][0]
        if doc['Status'] == 'available':
            return doc
        assert doc['Status'] != 'failed' and time.monotonic() < deadline, doc
        time.sleep(.05)


def attributes(api, name='backup', **kwargs):
    if kwargs:
        result = api.modify_db_snapshot_attribute(DBSnapshotIdentifier=name, AttributeName='restore', **kwargs)
    else:
        result = api.describe_db_snapshot_attributes(DBSnapshotIdentifier=name)
    return result['DBSnapshotAttributesResult']['DBSnapshotAttributes'][0]['AttributeValues']


def test_shared_snapshot_copy_restore_revocation_and_restart(emulator, postgres):
    process, endpoint, state = start(emulator, postgres)
    owner, recipient, stranger = client(endpoint), client(endpoint, account='111122223333'), client(endpoint, account='444455556666')
    instance = create(owner)
    sql(postgres, instance, state, "CREATE TABLE saved(value text); INSERT INTO saved VALUES('snapshot data')")
    backup = owner.create_db_snapshot(DBInstanceIdentifier='application', DBSnapshotIdentifier='backup')['DBSnapshot']
    arn = backup['DBSnapshotArn']
    error('DBSnapshotNotFound', recipient.describe_db_snapshots, DBSnapshotIdentifier=arn)
    assert attributes(owner, ValuesToAdd=['111122223333', '111122223333']) == ['111122223333']
    assert recipient.describe_db_snapshots()['DBSnapshots'] == []
    shared = recipient.describe_db_snapshots(IncludeShared=True)['DBSnapshots']
    assert len(shared) == 1 and shared[0]['SnapshotType'] == 'shared'
    assert recipient.describe_db_snapshots(SnapshotType='shared')['DBSnapshots'] == shared
    assert stranger.describe_db_snapshots(IncludeShared=True, IncludePublic=True)['DBSnapshots'] == []
    restored = restore(recipient, snapshot=arn)
    assert sql(postgres, restored, state, 'SELECT value FROM saved') == 'snapshot data'
    recipient.copy_db_snapshot(SourceDBSnapshotIdentifier=arn, TargetDBSnapshotIdentifier='owned-copy')
    available(recipient, 'owned-copy')
    assert attributes(recipient, 'owned-copy') == []
    assert attributes(owner, ValuesToRemove=['111122223333']) == []
    error('DBSnapshotNotFound', recipient.describe_db_snapshots, DBSnapshotIdentifier=arn)
    copied = restore(recipient, name='from-copy', snapshot='owned-copy')
    assert sql(postgres, copied, state, 'SELECT value FROM saved') == 'snapshot data'
    process.kill(); process.wait(timeout=10); emulator()
    assert attributes(owner) == [] and attributes(recipient, 'owned-copy') == []
    assert sql(postgres, restored, state, 'SELECT value FROM saved') == 'snapshot data'
    assert attributes(owner, ValuesToAdd=['all']) == ['all']
    assert stranger.describe_db_snapshots(IncludePublic=True)['DBSnapshots'][0]['SnapshotType'] == 'public'
    assert stranger.describe_db_snapshots(SnapshotType='public')['DBSnapshots'][0]['DBSnapshotArn'] == arn


def test_snapshot_attribute_validation_is_atomic_and_persistent(emulator, postgres):
    _, endpoint, state = start(emulator, postgres)
    api = client(endpoint)
    create(api)
    api.create_db_snapshot(DBInstanceIdentifier='application', DBSnapshotIdentifier='backup')
    attributes(api, ValuesToAdd=['111122223333'])
    error('InvalidParameterValue', attributes, api=api, ValuesToRemove=['111122223333'], ValuesToAdd=['invalid'])
    assert attributes(api) == ['111122223333']
    error('InvalidParameterValue', api.modify_db_snapshot_attribute, DBSnapshotIdentifier='backup', AttributeName='unknown', ValuesToAdd=['all'])
    error('SharedSnapshotQuotaExceeded', attributes, api=api, ValuesToAdd=[f'{i:012}' for i in range(21)])
    assert attributes(api) == ['111122223333']
    update(state, 'backup', lambda doc: doc.update(Encrypted=True))
    error('InvalidParameterValue', attributes, api=api, ValuesToAdd=['all'])
    recipient = client(endpoint, account='111122223333')
    arn = api.describe_db_snapshots(DBSnapshotIdentifier='backup')['DBSnapshots'][0]['DBSnapshotArn']
    error('NotImplemented', recipient.copy_db_snapshot, SourceDBSnapshotIdentifier=arn, TargetDBSnapshotIdentifier='encrypted-copy')
    error('NotImplemented', recipient.restore_db_instance_from_db_snapshot, DBInstanceIdentifier='encrypted-restore', DBSnapshotIdentifier=arn)
    assert api.describe_db_snapshots(DBSnapshotIdentifier='backup')['DBSnapshots'][0]['Encrypted']


def test_modify_snapshot_patch_upgrade_verifies_backup_and_restores_sql(emulator, postgres):
    _, endpoint, state = start(emulator, postgres)
    api = client(endpoint)
    source = create(api)
    sql(postgres, source, state, 'CREATE TABLE preserved(value integer); INSERT INTO preserved VALUES(42)')
    original = api.create_db_snapshot(DBInstanceIdentifier='application', DBSnapshotIdentifier='backup')['DBSnapshot']
    version = original['EngineVersion']
    assert api.modify_db_snapshot(DBSnapshotIdentifier='backup', EngineVersion=version)['DBSnapshot']['Status'] == 'available'
    error('NotImplemented', api.modify_db_snapshot, DBSnapshotIdentifier='backup', EngineVersion='17.1')
    error('NotImplemented', api.modify_db_snapshot, DBSnapshotIdentifier='backup', OptionGroupName='oracle-only')
    attributes(api, ValuesToAdd=['111122223333'])
    error('InvalidDBSnapshotState', api.modify_db_snapshot, DBSnapshotIdentifier='backup', EngineVersion=version)
    attributes(api, ValuesToRemove=['111122223333'])
    # Compatible patch backups need no physical data rewrite. Model a backup from
    # the earlier patch while retaining the real native archive and verify it.
    update(state, 'backup', lambda doc: doc.update(EngineVersion='16.0'))
    pending = api.modify_db_snapshot(DBSnapshotIdentifier='backup', EngineVersion=version)['DBSnapshot']
    assert pending['Status'] == 'modifying' and pending['EngineVersion'] == '16.0'
    assert available(api, 'backup')['EngineVersion'] == version
    restored = restore(api)
    assert sql(postgres, restored, state, 'SELECT value FROM preserved') == '42'
    update(state, 'backup', lambda doc: doc.update(EngineVersion='16.0'))
    (archive(state, 'backup') / 'backup_manifest').write_text('invalid backup')
    api.modify_db_snapshot(DBSnapshotIdentifier='backup', EngineVersion=version)
    deadline = time.monotonic() + 10
    while True:
        failed = api.describe_db_snapshots(DBSnapshotIdentifier='backup')['DBSnapshots'][0]
        if failed['Status'] == 'failed': break
        assert time.monotonic() < deadline, failed
        time.sleep(.05)
    assert failed['EngineVersion'] == '16.0'


def test_shared_cluster_snapshot_native_copy_and_restore(emulator, postgres):
    from test_rds_clusters import create as create_cluster, sql as cluster_sql
    from test_rds_cluster_snapshots import snapshot, available as cluster_available, restore as cluster_restore
    _, endpoint, state = start(emulator, postgres)
    owner, recipient = client(endpoint), client(endpoint, account='111122223333')
    source = create_cluster(owner)
    cluster_sql(postgres, source, state, 'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(73)')
    backup = snapshot(owner)
    result = owner.modify_db_cluster_snapshot_attribute(DBClusterSnapshotIdentifier='backup', AttributeName='restore', ValuesToAdd=['111122223333'])
    assert result['DBClusterSnapshotAttributesResult']['DBClusterSnapshotAttributes'] == [{'AttributeName':'restore','AttributeValues':['111122223333']}]
    assert recipient.describe_db_cluster_snapshots(SnapshotType='shared')['DBClusterSnapshots'][0]['DBClusterSnapshotArn'] == backup['DBClusterSnapshotArn']
    restored = cluster_restore(recipient, source=backup['DBClusterSnapshotArn'])
    assert cluster_sql(postgres, restored, state, 'SELECT value FROM saved') == '73'
    recipient.copy_db_cluster_snapshot(SourceDBClusterSnapshotIdentifier=backup['DBClusterSnapshotArn'], TargetDBClusterSnapshotIdentifier='copy')
    cluster_available(recipient, 'copy')
    assert recipient.describe_db_cluster_snapshot_attributes(DBClusterSnapshotIdentifier='copy')['DBClusterSnapshotAttributesResult']['DBClusterSnapshotAttributes'] == [{'AttributeName':'restore','AttributeValues':[]}]
    owner.modify_db_cluster_snapshot_attribute(DBClusterSnapshotIdentifier='backup', AttributeName='restore', ValuesToRemove=['111122223333'])
    error('DBClusterSnapshotNotFoundFault', recipient.describe_db_cluster_snapshots, DBClusterSnapshotIdentifier=backup['DBClusterSnapshotArn'])
    copied = cluster_restore(recipient, name='from-copy', source='copy')
    assert cluster_sql(postgres, copied, state, 'SELECT value FROM saved') == '73'


def test_snapshot_modification_recovers_committed_transition_on_restart(emulator, postgres):
    process, endpoint, state = start(emulator, postgres)
    api = client(endpoint)
    create(api)
    original = api.create_db_snapshot(DBInstanceIdentifier='application', DBSnapshotIdentifier='backup')['DBSnapshot']
    process.kill(); process.wait(timeout=10)
    def pending(doc):
        doc['EngineVersion'] = '16.0'
        doc['Status'] = 'modifying'
        doc['Local']['TargetEngineVersion'] = original['EngineVersion']
    update(state, 'backup', pending)
    emulator()
    assert available(api, 'backup')['EngineVersion'] == original['EngineVersion']
    assert restore(api)['DBInstanceStatus'] == 'available'


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_MYSQL') != '1', reason='Requires native MySQL')
def test_mysql_shared_snapshot_patch_update_and_native_restore(emulator, mysql):
    from test_rds_mysql import create as mysql_create, sql as mysql_sql
    _, endpoint, state = emulator('--mysql-server', mysql[0], '--mysql-client', mysql[1])
    owner, recipient = client(endpoint), client(endpoint, account='111122223333')
    source = mysql_create(owner)
    mysql_sql(mysql, state, source['Endpoint'], "CREATE TABLE saved(value int); INSERT INTO saved VALUES(91)")
    backup = owner.create_db_snapshot(DBInstanceIdentifier='application', DBSnapshotIdentifier='backup')['DBSnapshot']
    version = backup['EngineVersion']
    earlier = '.'.join(version.split('.')[:2]) + '.0'
    update(state, 'backup', lambda doc: doc.update(EngineVersion=earlier))
    assert owner.modify_db_snapshot(DBSnapshotIdentifier='backup', EngineVersion=version)['DBSnapshot']['Status'] == 'modifying'
    assert available(owner, 'backup')['EngineVersion'] == version
    attributes(owner, ValuesToAdd=['111122223333'])
    restored = restore(recipient, snapshot=backup['DBSnapshotArn'])
    assert mysql_sql(mysql, state, restored['Endpoint'], 'SELECT value FROM saved') == '91'
    recipient.copy_db_snapshot(SourceDBSnapshotIdentifier=backup['DBSnapshotArn'], TargetDBSnapshotIdentifier='copy')
    available(recipient, 'copy')
    assert attributes(recipient, 'copy') == []
    attributes(owner, ValuesToRemove=['111122223333'])
    copied = restore(recipient, name='from-copy', snapshot='copy')
    assert mysql_sql(mysql, state, copied['Endpoint'], 'SELECT value FROM saved') == '91'
