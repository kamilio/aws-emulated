"""Selective Aurora restores recover only requested native PostgreSQL data groups."""
import os

import pytest

from test_discovered_logs import services
from test_rds import client, error
from test_rds_cluster_backups import create, restore as point_restore
from test_rds_cluster_snapshots import snapshot, restore as snapshot_restore
from test_rds_clusters import sql
from test_rds_data_groups import ready
from test_rds_instances import postgres
from test_rds_members import create as create_member

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


@pytest.mark.parametrize('kind', ['snapshot', 'point-in-time'])
def test_selective_data_group_restore_preserves_sql_and_restart(services, postgres, kind):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    source = create(api, StorageType='aurora-iopt1', BackupRetentionPeriod=1)
    create_member(api)
    groups = []
    for name in ['tenant42', 'tenant99']:
        group = api.create_data_group(DBClusterIdentifier='application', DataGroupName=name,
            Tags=[{'Key': 'tenant', 'Value': name}])['DataGroup']
        groups.append(ready(api, group['DataGroupIdentifier']))
        sql(postgres, source, state, 'CREATE DATABASE ' + name + 'db TABLESPACE ' + name)
        sql(postgres, source, state,
            "CREATE TABLE saved(value text); INSERT INTO saved VALUES ('" + name + "')", database=name + 'db')
    sql(postgres, source, state, "CREATE TABLE saved(value text); INSERT INTO saved VALUES ('default')")
    backup = snapshot(api)
    selected = [{'DataGroupIdentifier': groups[0]['DataGroupIdentifier']}]
    if kind == 'snapshot':
        restored = snapshot_restore(api, DataGroupRestoreConfigurations=selected)
    else:
        restored = point_restore(api, SourceDBClusterIdentifier='application',
            RestoreToTime=backup['SnapshotCreateTime'], DataGroupRestoreConfigurations=selected)
    create_member(api, 'restored-writer', cluster='restored')
    copy, = api.describe_data_groups(DBClusterIdentifier='restored')['DataGroups']
    copy = ready(api, copy['DataGroupIdentifier'])
    assert copy['DataGroupName'] == 'tenant42'
    assert copy['DBClusterIdentifier'] == 'restored'
    assert copy['DataGroupIdentifier'] not in [group['DataGroupIdentifier'] for group in groups]
    assert copy['DataGroupArn'] not in [group['DataGroupArn'] for group in groups]
    assert copy['TagList'] == groups[0]['TagList']
    assert api.list_tags_for_resource(ResourceName=copy['DataGroupArn'])['TagList'] == groups[0]['TagList']
    assert sql(postgres, restored, state,
        "SELECT d.datname,t.spcname FROM pg_database d JOIN pg_tablespace t ON t.oid=d.dattablespace "
        "WHERE d.datname IN ('app','tenant42db','tenant99db') ORDER BY d.datname") == 'app|pg_default\ntenant42db|tenant42'
    assert sql(postgres, restored, state,
        "SELECT spcname FROM pg_tablespace WHERE spcname IN ('tenant42','tenant99') ORDER BY spcname") == 'tenant42'
    assert sql(postgres, restored, state, 'SELECT value FROM saved', database='tenant42db') == 'tenant42'
    assert sql(postgres, restored, state, 'SELECT value FROM saved') == 'default'
    sql(postgres, restored, state, "INSERT INTO saved VALUES ('restored write')", database='tenant42db')
    process.kill(); process.wait(timeout=10)
    services('rds', '--postgres-bin', str(postgres))
    assert sql(postgres, restored, state, 'SELECT value FROM saved ORDER BY value', database='tenant42db') == 'restored write\ntenant42'
    assert sql(postgres, restored, state, 'SELECT value FROM saved') == 'default'
    assert api.describe_data_groups(DBClusterIdentifier='restored')['DataGroups'] == [copy]
    assert {group['DataGroupIdentifier'] for group in api.describe_data_groups(DBClusterIdentifier='application')['DataGroups']} == {
        group['DataGroupIdentifier'] for group in groups}
    for name in ['tenant42', 'tenant99']:
        assert sql(postgres, source, state, 'SELECT value FROM saved', database=name + 'db') == name
    assert sql(postgres, source, state, 'SELECT value FROM saved') == 'default'
    assert sql(postgres, source, state,
        "SELECT spcname FROM pg_tablespace WHERE spcname IN ('tenant42','tenant99') ORDER BY spcname") == 'tenant42\ntenant99'
    api.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier='backup')
    for name, member in [('application', 'writer'), ('restored', 'restored-writer')]:
        api.delete_db_instance(DBInstanceIdentifier=member)
        api.delete_db_cluster(DBClusterIdentifier=name, SkipFinalSnapshot=True)


@pytest.mark.parametrize('kind', ['snapshot', 'point-in-time'])
def test_selective_data_group_restore_validation(services, postgres, kind):
    _, endpoint, _ = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    create(api, StorageType='aurora-iopt1', BackupRetentionPeriod=1)
    create_member(api)
    group = api.create_data_group(DBClusterIdentifier='application', DataGroupName='tenant42')['DataGroup']
    ready(api, group['DataGroupIdentifier'])
    snapshot(api)
    if kind == 'snapshot':
        restore = api.restore_db_cluster_from_snapshot
        request = dict(DBClusterIdentifier='invalid', SnapshotIdentifier='backup', Engine='aurora-postgresql')
    else:
        restore = api.restore_db_cluster_to_point_in_time
        request = dict(DBClusterIdentifier='invalid', SourceDBClusterIdentifier='application', UseLatestRestorableTime=True)
    selected = {'DataGroupIdentifier': group['DataGroupIdentifier']}
    error('InvalidParameterValue', restore, **request, DataGroupRestoreConfigurations=[selected, selected])
    error('InvalidParameterValue', restore, **request,
        DataGroupRestoreConfigurations=[{'DataGroupIdentifier': 'dg-missing'}])
    error('NotImplemented', restore, **request,
        DataGroupRestoreConfigurations=[dict(selected, KmsKeyId='alias/tenant-key')])
    if kind == 'point-in-time':
        error('InvalidParameterCombination', restore, **request, RestoreType='copy-on-write',
            DataGroupRestoreConfigurations=[selected])
    assert [cluster['DBClusterIdentifier'] for cluster in api.describe_db_clusters()['DBClusters']] == ['application']
    assert api.describe_data_groups(DBClusterIdentifier='application')['DataGroups'][0]['DataGroupIdentifier'] == group['DataGroupIdentifier']
    api.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier='backup')
    api.delete_db_instance(DBInstanceIdentifier='writer')
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


def test_empty_data_group_selection_restores_default_database_only(services, postgres):
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    source = create(api, StorageType='aurora-iopt1')
    create_member(api)
    group = api.create_data_group(DBClusterIdentifier='application', DataGroupName='tenant42')['DataGroup']
    ready(api, group['DataGroupIdentifier'])
    sql(postgres, source, state, 'CREATE DATABASE orders TABLESPACE tenant42')
    sql(postgres, source, state, 'CREATE TABLE saved(id integer); INSERT INTO saved VALUES (42)', database='orders')
    sql(postgres, source, state, 'CREATE TABLE saved(id integer); INSERT INTO saved VALUES (7)')
    snapshot(api)
    restored = snapshot_restore(api, DataGroupRestoreConfigurations=[])
    create_member(api, 'restored-writer', cluster='restored')
    assert api.describe_data_groups(DBClusterIdentifier='restored')['DataGroups'] == []
    assert sql(postgres, restored, state, 'SELECT id FROM saved') == '7'
    assert sql(postgres, restored, state, "SELECT count(*) FROM pg_database WHERE datname='orders'") == '0'
    assert sql(postgres, restored, state, "SELECT count(*) FROM pg_tablespace WHERE spcname='tenant42'") == '0'
    assert sql(postgres, source, state, 'SELECT id FROM saved', database='orders') == '42'
    api.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier='backup')
    for name, member in [('application', 'writer'), ('restored', 'restored-writer')]:
        api.delete_db_instance(DBInstanceIdentifier=member)
        api.delete_db_cluster(DBClusterIdentifier=name, SkipFinalSnapshot=True)


def test_interrupted_selection_completes_before_publishing_cluster(services, postgres, tmp_path):
    import shlex
    from test_discovered_logs import until
    tools = tmp_path / 'tools'
    tools.mkdir()
    for path in postgres.iterdir():
        wrapper = tools / path.name
        wrapper.write_text('#!/bin/sh\nexec ' + shlex.quote(str(path)) + ' "$@"\n')
        wrapper.chmod(0o755)
    process, endpoint, state = services('rds', '--postgres-bin', str(tools))
    api = client(endpoint)
    source = create(api, StorageType='aurora-iopt1', BackupRetentionPeriod=0)
    create_member(api)
    group = api.create_data_group(DBClusterIdentifier='application', DataGroupName='tenant42')['DataGroup']
    ready(api, group['DataGroupIdentifier'])
    sql(postgres, source, state, 'CREATE DATABASE orders TABLESPACE tenant42')
    sql(postgres, source, state, 'CREATE TABLE saved(id int); INSERT INTO saved VALUES(42)')
    snapshot(api)
    # Stop between native filtering and acknowledgement of the bootstrap script.
    marker = tmp_path / 'filtered'
    (tools / 'psql').write_text(f'''#!/bin/sh
input={shlex.quote(str(tmp_path / 'input'))}.$$
trap 'rm -f "$input"' EXIT
cat > "$input"
{shlex.quote(str(postgres / 'psql'))} "$@" < "$input" || exit 1
if grep -q 'DROP TABLESPACE IF EXISTS' "$input"; then
    touch {shlex.quote(str(marker))}
    while kill -0 {process.pid} 2>/dev/null; do sleep 0.05; done
fi
''')
    restored = api.restore_db_cluster_from_snapshot(DBClusterIdentifier='restored',
        SnapshotIdentifier='backup', Engine='aurora-postgresql', DataGroupRestoreConfigurations=[])['DBCluster']
    until(marker.exists)
    assert api.describe_db_clusters(DBClusterIdentifier='restored')['DBClusters'][0]['Status'] == 'creating'
    sql(postgres, restored, state, 'SELECT 1', success=False)
    process.kill()
    process.wait(timeout=10)
    services('rds', '--postgres-bin', str(postgres))
    assert sql(postgres, restored, state, 'SELECT id FROM saved') == '42'
    assert sql(postgres, restored, state, "SELECT count(*) FROM pg_database WHERE datname='orders'") == '0'
    assert sql(postgres, source, state, 'SELECT 1', database='orders') == '1'
