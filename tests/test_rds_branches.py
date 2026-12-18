"""Native Aurora PostgreSQL branch copies, discovery and independent lifetimes."""
import json
import os
import socket
import subprocess
import sqlite3

import pytest

from test_discovered_logs import services, until
from test_rds import client, error
from test_rds_clusters import sql
from test_rds_instances import postgres
from test_rds_members import create as member

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


def create(api, postgres):
    version = subprocess.check_output([str(postgres / 'postgres'), '--version'], text=True)
    major = version.split()[2].split('.')[0]
    if int(major) < 17:
        pytest.skip('Aurora branches require native PostgreSQL 17 or newer')
    api.create_db_cluster_parameter_group(DBClusterParameterGroupName='shared',
        DBParameterGroupFamily='aurora-postgresql' + major, Description='Branch settings')
    cluster = api.create_db_cluster(DBClusterParameterGroupName='shared', DBClusterIdentifier='application', Engine='aurora-postgresql', EngineVersion=major,
        MasterUsername='developer', MasterUserPassword="local'pass\\word1", DatabaseName='app', BackupRetentionPeriod=0)['DBCluster']
    member(api, 'writer', cluster='application')
    return cluster


def available(api, name, cluster='application'):
    def ready():
        branch = api.describe_branches(DBClusterIdentifier=cluster, BranchName=name)['Branches'][0]
        assert branch['Status'] not in ['failed', 'insufficient-capacity', 'incompatible-network'], branch
        return branch if branch['Status'] == 'available' else None
    return until(ready, timeout=60)


def test_branch_sql_copies_child_discovery_restart_and_deletion(services, postgres):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint, region='us-east-2')
    cluster = create(api, postgres)
    sql(postgres, cluster, state, "CREATE TABLE saved(id integer PRIMARY KEY, value text); INSERT INTO saved VALUES(1, 'root')")
    tags = [{'Key': 'Environment', 'Value': 'branch'}]
    scaling = {'MaxCapacity': 2.5, 'SecondsUntilAutoPause': 600}
    created = api.create_branch(BranchName='Feature', SourceDBClusterIdentifier=cluster['DBClusterArn'],
        Tags=tags, TtlSeconds=7200, ScalingConfiguration=scaling)['Branch']
    assert created['Status'] == 'creating'
    branch = available(api, 'Feature')
    assert branch['BranchName'] == 'Feature'
    assert branch['SourceArn'] == branch['RootArn'] == cluster['DBClusterArn']
    assert branch['Engine'] == 'aurora-postgresql' and branch['EngineVersion'] == cluster['EngineVersion']
    assert branch['TagList'] == tags and branch['ScalingConfiguration'] == scaling
    assert branch['TtlSeconds'] == 7200
    api.add_tags_to_resource(ResourceName=branch['BranchArn'], Tags=[{'Key':'team','Value':'local'}])
    assert len(api.list_tags_for_resource(ResourceName=branch['BranchArn'])['TagList']) == 2
    api.remove_tags_from_resource(ResourceName=branch['BranchArn'], TagKeys=['team'])
    assert (branch['BranchExpiryTime'] - branch['BranchCreateTime']).total_seconds() == 7200
    assert 'Local' not in json.dumps(branch, default=str) and 'MasterUserPassword' not in branch
    assert sql(postgres, branch, state, 'SELECT current_user, current_database(), value FROM saved') == 'developer|app|root'
    sql(postgres, branch, state, "UPDATE saved SET value='feature'; INSERT INTO saved VALUES(2, 'branch-only')")
    sql(postgres, cluster, state, "UPDATE saved SET value='changed-root'; INSERT INTO saved VALUES(3, 'root-only')")
    assert sql(postgres, branch, state, 'SELECT id, value FROM saved ORDER BY id') == '1|feature\n2|branch-only'
    api.create_branch(BranchName='child', SourceDBClusterIdentifier='application', SourceBranchName=branch['BranchArn'])
    child = available(api, 'child')
    error('InvalidBranchState', api.delete_branch, DBClusterIdentifier='application', BranchName='Feature')
    api.modify_db_cluster_parameter_group(DBClusterParameterGroupName='shared',
        Parameters=[dict(ParameterName='statement_timeout', ParameterValue='700', ApplyMethod='immediate')])
    for db in (cluster, branch, child):
        assert sql(postgres, db, state, 'SHOW statement_timeout') == '700ms'
    assert child['RootArn'] == cluster['DBClusterArn'] and child['SourceArn'] == branch['BranchArn']
    assert child['BranchExpiryTime'] == branch['BranchExpiryTime']
    assert len({item['Endpoint'] for item in [cluster, branch, child]}) == 3
    assert sql(postgres, child, state, 'SELECT id, value FROM saved ORDER BY id') == '1|feature\n2|branch-only'
    sql(postgres, child, state, "UPDATE saved SET value='child' WHERE id=1")
    assert sql(postgres, branch, state, 'SELECT value FROM saved WHERE id=1') == 'feature'
    assert sql(postgres, cluster, state, 'SELECT id, value FROM saved ORDER BY id') == '1|changed-root\n3|root-only'
    assert api.describe_branches(BranchName=branch['BranchArn'])['Branches'] == [branch]
    assert api.describe_branches(DBClusterIdentifier='application', BranchName='feature')['Branches'] == [branch]
    assert api.describe_branches(Filters=[dict(Name='source-branch', Values=[branch['BranchArn']])])['Branches'] == [child]
    assert len(api.describe_branches(Filters=[dict(Name='root-db-cluster-identifier', Values=[cluster['DBClusterArn']])])['Branches']) == 2
    assert api.describe_branches(Filters=[dict(Name='status', Values=['failed'])])['Branches'] == []
    for scoped in [client(endpoint, account='111122223333', region='us-east-2'), client(endpoint, region='eu-west-1')]:
        assert scoped.describe_branches()['Branches'] == []
    api.delete_db_instance(DBInstanceIdentifier='writer')
    error('InvalidDBClusterStateFault', api.delete_db_cluster, DBClusterIdentifier='application', SkipFinalSnapshot=True)
    process.kill(); process.wait(timeout=15)
    _, endpoint, _ = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint, region='us-east-2')
    for original, value in [(branch, 'feature'), (child, 'child')]:
        restored = available(api, original['BranchName'])
        for key in ['BranchArn', 'BranchResourceId', 'Endpoint', 'Port', 'BranchExpiryTime', 'SourceArn', 'RootArn']:
            assert restored[key] == original[key]
        assert sql(postgres, restored, state, 'SELECT value FROM saved WHERE id=1') == value
    for original in [child, branch]:
        deleted = api.delete_branch(DBClusterIdentifier=cluster['DBClusterArn'], BranchName=original['BranchArn'])['Branch']
        assert deleted['Status'] == 'deleting'
        until(lambda: all(item['BranchName'] != original['BranchName'] for item in api.describe_branches()['Branches']), timeout=60)
        with pytest.raises(OSError): socket.create_connection((original['Endpoint'], original['Port']), timeout=1)
        error('BranchNotFound', api.describe_branches, DBClusterIdentifier='application', BranchName=original['BranchName'])
        assert sql(postgres, cluster, state, 'SELECT value FROM saved WHERE id=1') == 'changed-root'
    assert len(list(state.with_suffix('.rds').glob('*/pgdata'))) == 1
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
    assert not list(state.with_suffix('.rds').glob('*/pgdata'))


def test_branch_rejects_invalid_sources_and_options_without_allocating_data(services, postgres):
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint, region='us-east-2')
    cluster = create(api, postgres)
    error('DBClusterNotFoundFault', api.create_branch, BranchName='missing', SourceDBClusterIdentifier='missing')
    error('BranchNotFound', api.create_branch, BranchName='missing', SourceDBClusterIdentifier='application', SourceBranchName='missing')
    error('BranchNotFound', api.delete_branch, DBClusterIdentifier='application', BranchName='missing')
    for kwargs in [dict(BranchName='1-invalid'), dict(TtlSeconds=3599), dict(TtlSeconds=7776001),
            dict(ScalingConfiguration={'MaxCapacity': 1.1}), dict(ScalingConfiguration={'SecondsUntilAutoPause': 299})]:
        error('InvalidParameterValue', api.create_branch, **(dict(BranchName='invalid', SourceDBClusterIdentifier='application') | kwargs))
    assert api.describe_branches()['Branches'] == []
    assert len(list(state.with_suffix('.rds').glob('*/pgdata'))) == 1
    api.stop_db_cluster(DBClusterIdentifier='application')
    error('InvalidDBClusterStateFault', api.create_branch, BranchName='stopped', SourceDBClusterIdentifier='application')
    api.start_db_cluster(DBClusterIdentifier='application')
    api.create_branch(BranchName='Feature', SourceDBClusterIdentifier='application', TtlSeconds=7200)
    branch = available(api, 'Feature')
    error('BranchAlreadyExists', api.create_branch, BranchName='feature', SourceDBClusterIdentifier='application')
    error('InvalidParameterCombination', api.create_branch, BranchName='invalid', SourceDBClusterIdentifier='application',
        SourceBranchName='Feature', TtlSeconds=7200)
    api.create_branch(BranchName='child', SourceDBClusterIdentifier='application', SourceBranchName='Feature')
    available(api, 'child')
    error('InvalidBranchSource', api.create_branch, BranchName='grandchild', SourceDBClusterIdentifier='application', SourceBranchName='child')
    error('InvalidParameterValue', api.describe_branches, MaxRecords=101)
    error('InvalidParameterValue', api.describe_branches, Marker='invalid')
    error('InvalidParameterValue', api.describe_branches, Filters=[dict(Name='unknown', Values=['x'])])
    assert {item['BranchName'] for item in api.describe_branches(MaxRecords=20)['Branches']} == {'Feature', 'child'}
    assert sql(postgres, cluster, state, 'SELECT 42') == sql(postgres, branch, state, 'SELECT 42') == '42'
    for name in ['child', 'Feature']:
        api.delete_branch(DBClusterIdentifier='application', BranchName=name)
        until(lambda: all(item['BranchName'] != name for item in api.describe_branches()['Branches']), timeout=60)
    api.delete_db_instance(DBInstanceIdentifier='writer')
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


def test_expired_parent_and_child_release_native_databases(services, postgres):
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint, region='us-east-2')
    cluster = create(api, postgres)
    sql(postgres, cluster, state, 'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(42)')
    api.create_branch(BranchName='parent', SourceDBClusterIdentifier='application', TtlSeconds=7200)
    parent = available(api, 'parent')
    api.create_branch(BranchName='child', SourceDBClusterIdentifier='application', SourceBranchName='parent')
    child = available(api, 'child')
    assert child['BranchExpiryTime'] == parent['BranchExpiryTime']
    with sqlite3.connect(state) as db:
        db.execute("UPDATE rds_resources SET document=json_set(document, '$.BranchExpiryTime', '2000-01-01T00:00:00Z') WHERE kind='branch'")
    until(lambda: api.describe_branches()['Branches'] == [], timeout=60)
    for branch in [parent, child]:
        with pytest.raises(OSError): socket.create_connection((branch['Endpoint'], branch['Port']), timeout=1)
    assert sql(postgres, cluster, state, 'SELECT value FROM saved') == '42'
    assert len(list(state.with_suffix('.rds').glob('*/pgdata'))) == 1
    api.delete_db_instance(DBInstanceIdentifier='writer')
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


def test_branch_defaults_minimum_remaining_time_and_writer_requirement(services, postgres):
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint, region='eu-central-1')
    cluster = create(api, postgres)
    api.create_branch(BranchName='DefaultSettings', SourceDBClusterIdentifier='application')
    branch = available(api, 'DefaultSettings')
    assert branch['TtlSeconds'] == 86400
    assert branch['ScalingConfiguration'] == {'MaxCapacity': 16, 'SecondsUntilAutoPause': 300}
    error('InvalidParameterValue', api.describe_branches, BranchName='DefaultSettings')
    with sqlite3.connect(state) as db:
        db.execute("""UPDATE rds_resources
                      SET document=json_set(document, '$.BranchExpiryTime',
                                            strftime('%Y-%m-%dT%H:%M:%SZ', 'now', '+59 minutes'))
                      WHERE kind='branch'""")
    error('InvalidBranchState', api.create_branch, BranchName='child', SourceBranchName='DefaultSettings',
          SourceDBClusterIdentifier='application')
    api.delete_db_instance(DBInstanceIdentifier='writer')
    error('InvalidDBClusterStateFault', api.create_branch, BranchName='missing-writer',
          SourceDBClusterIdentifier='application')
    assert sql(postgres, branch, state, 'SELECT 1') == '1'
    api.delete_branch(DBClusterIdentifier='application', BranchName='defaultsettings')
    until(lambda: not api.describe_branches()['Branches'])
    api.delete_db_cluster(DBClusterIdentifier=cluster['DBClusterIdentifier'], SkipFinalSnapshot=True)


def test_branch_pagination_and_root_quota(services, postgres):
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint, region='ap-south-1')
    cluster = create(api, postgres)
    # Seed failed branch records to exercise the quota without running 50 postmasters.
    with sqlite3.connect(state) as db:
        for index in range(50):
            key = f"{cluster['DbClusterResourceId']}/br-{index:017d}"
            doc = dict(BranchArn=cluster['DBClusterArn'].split(':cluster:')[0] + ':branch:' + key,
                       RootArn=cluster['DBClusterArn'], SourceArn=cluster['DBClusterArn'],
                       BranchName=f'feature-{index}', Status='failed', Tags={},
                       BranchExpiryTime='2099-01-01T00:00:00Z')
            db.execute("INSERT INTO rds_resources(account,region,kind,name,document) VALUES(?,?,'branch',?,?)",
                       (cluster['DBClusterArn'].split(':')[4], 'ap-south-1', key, json.dumps(doc)))
    error('BranchQuotaExceeded', api.create_branch, BranchName='overflow', SourceDBClusterIdentifier='application')
    first = api.describe_branches(DBClusterIdentifier='application', MaxRecords=20)
    error('InvalidParameterValue', api.describe_branches, Marker=first['Marker'])
    second = api.describe_branches(DBClusterIdentifier='application', Marker=first['Marker'], MaxRecords=30)
    assert len(first['Branches']) == 20 and len(second['Branches']) == 30 and 'Marker' not in second
    assert len({b['BranchArn'] for b in first['Branches'] + second['Branches']}) == 50
