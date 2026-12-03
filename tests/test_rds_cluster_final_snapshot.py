"""Cluster deletion preserves a verified native backup before removing SQL data."""
import json
import os
import signal
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from test_rds import client, error
from test_rds_instances import postgres
from test_rds_clusters import create, sql
from test_rds_cluster_snapshots import restore, snapshot, document as saved_document
from test_discovered_logs import services
from test_rds_final_snapshot import tools_with_verifier


def start(services, postgres):
    return services('rds', '--postgres-bin', str(postgres))


def document(state, name):
    return saved_document(state, 'cluster-snapshot', name)


def saved_cluster(state, name):
    return saved_document(state, 'cluster', name)


def archive(state, name):
    return state.with_suffix('.rds') / document(state, name)['Local']['Id'] / 'backup'

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Set AWS_MOCK_TEST_RDS=1 for native PostgreSQL integration')


def wait_deleted(api, name='application'):
    deadline = time.monotonic()+60
    while True:
        try:
            doc = api.describe_db_clusters(DBClusterIdentifier=name)['DBClusters'][0]
        except ClientError as exc:
            assert exc.response['Error']['Code'] == 'DBClusterNotFoundFault', exc.response
            return
        assert doc['Status'] == 'deleting' and time.monotonic()<deadline, doc
        time.sleep(.1)


def final(api, name='final', **kwargs):
    doc = api.delete_db_cluster(DBClusterIdentifier='application', FinalDBSnapshotIdentifier=name, **kwargs)['DBCluster']
    assert doc['Status'] == 'deleting'
    assert 'Local' not in json.dumps(doc,default=str)
    wait_deleted(api)
    return api.describe_db_cluster_snapshots(DBClusterSnapshotIdentifier=name.lower())['DBClusterSnapshots'][0]


@pytest.mark.parametrize('stopped',[False,True])
def test_final_snapshot_retains_sql_credentials_tags_and_survives_name_reuse(services,postgres,stopped):
    process,endpoint,state=start(services,postgres);api=client(endpoint)
    source=create(api,CopyTagsToSnapshot=True,Tags=[{'Key':'owner','Value':'database'}])
    sql(postgres,source,state,"CREATE TABLE saved(id serial PRIMARY KEY,value bytea); INSERT INTO saved(value) VALUES(decode(repeat('00ff',65536),'hex')); CREATE ROLE saved_role; CREATE DATABASE other;",database='app')
    if stopped: api.stop_db_cluster(DBClusterIdentifier='application')
    snapshot=final(api,name='DEFAULT',DeleteAutomatedBackups=False)
    assert snapshot['Status']=='available' and snapshot['SnapshotType']=='manual' and snapshot['PercentProgress']==100
    assert snapshot['DbClusterResourceId']==source['DbClusterResourceId'] and snapshot['TagList']==[{'Key':'owner','Value':'database'}]
    replacement=create(api)
    assert replacement['DbClusterResourceId']!=source['DbClusterResourceId']
    process.kill();process.wait(timeout=15);start(services,postgres)
    restored=restore(api,source='default')
    assert restored['DatabaseName']=='app'
    assert sql(postgres,restored,state,"SELECT count(*),sum(octet_length(value)) FROM saved; SELECT last_value FROM saved_id_seq; SELECT count(*) FROM pg_roles WHERE rolname='saved_role'; SELECT count(*) FROM pg_database WHERE datname='other';",database='app')=='1|131072\n1\n1\n1'
    api.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier='default')
    for name in ['application','restored']: api.delete_db_cluster(DBClusterIdentifier=name,SkipFinalSnapshot=True)
    assert not list(state.with_suffix('.rds').glob('*/pgdata'))
    assert not list(state.with_suffix('.rds').glob('*/backup'))


def test_final_validation_and_failed_acceptance_preserve_source(services,postgres):
    _,endpoint,state=start(services,postgres);api=client(endpoint);source=create(api)
    error('InvalidParameterCombination',api.delete_db_cluster,DBClusterIdentifier='application')
    error('InvalidParameterCombination',api.delete_db_cluster,DBClusterIdentifier='application',SkipFinalSnapshot=True,FinalDBSnapshotIdentifier='final')
    for name in ['bad_name','a--b','1first','last-','x'*256]:
        error('InvalidParameterValue',api.delete_db_cluster,DBClusterIdentifier='application',FinalDBSnapshotIdentifier=name)
    snapshot(api, name='existing')
    error('DBClusterSnapshotAlreadyExistsFault',api.delete_db_cluster,DBClusterIdentifier='application',FinalDBSnapshotIdentifier='existing')
    api.modify_db_cluster(DBClusterIdentifier='application',DeletionProtection=True,ApplyImmediately=True)
    error('InvalidParameterCombination',api.delete_db_cluster,DBClusterIdentifier='application',FinalDBSnapshotIdentifier='final')
    api.modify_db_cluster(DBClusterIdentifier='application',DeletionProtection=False,ApplyImmediately=True)
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_final_accept BEFORE UPDATE ON rds_resources WHEN NEW.kind='cluster' AND json_extract(NEW.document,'$.Status')='deleting' BEGIN SELECT RAISE(ABORT,'injected acceptance failure'); END")
    error('InternalError',api.delete_db_cluster,DBClusterIdentifier='application',FinalDBSnapshotIdentifier='final')
    assert [s['DBClusterSnapshotIdentifier'] for s in api.describe_db_cluster_snapshots()['DBClusterSnapshots']]==['existing']
    assert api.describe_db_clusters()['DBClusters'][0]['Status']=='available'
    assert sql(postgres,source,state,'SELECT 42;')=='42'
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_final_accept')
    final(api)
    assert api.describe_db_cluster_snapshots(DBClusterSnapshotIdentifier='final')['DBClusterSnapshots'][0]['TagList']==[]


@pytest.mark.parametrize('stopped',[False,True])
def test_failed_final_verification_preserves_database_and_allows_retry(services,postgres,tmp_path,stopped):
    broken=tmp_path/'broken';broken.touch()
    tools=tools_with_verifier(postgres,tmp_path/'tools','from pathlib import Path\nif Path('+repr(str(broken))+').exists(): sys.exit(1)\n')
    process,endpoint,state=start(services,tools);api=client(endpoint);source=create(api)
    sql(postgres,source,state,"CREATE TABLE saved(value text); INSERT INTO saved VALUES('preserved');")
    if stopped: api.stop_db_cluster(DBClusterIdentifier='application')
    api.delete_db_cluster(DBClusterIdentifier='application',FinalDBSnapshotIdentifier='failed')
    deadline=time.monotonic()+60
    while api.describe_db_cluster_snapshots(DBClusterSnapshotIdentifier='failed')['DBClusterSnapshots'][0]['Status']=='creating':
        assert time.monotonic()<deadline
        time.sleep(.1)
    assert document(state,'failed')['Status']=='failed'
    instance=api.describe_db_clusters()['DBClusters'][0]
    assert instance['Status']==('stopped' if stopped else 'available')
    assert 'FinalSnapshot' not in saved_cluster(state,'application')['Local']
    api.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier='failed');broken.unlink()
    if stopped: api.start_db_cluster(DBClusterIdentifier='application')
    assert sql(postgres,source,state,'SELECT value FROM saved;')=='preserved'
    final(api)
    restored=restore(api,source='final')
    assert sql(postgres,restored,state,'SELECT value FROM saved;')=='preserved'


def test_final_checkpoint_failure_preserves_source_and_published_snapshot(services,postgres):
    process,endpoint,state=start(services,postgres);api=client(endpoint);source=create(api)
    sql(postgres,source,state,"CREATE TABLE saved(value text); INSERT INTO saved VALUES('before');")
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_final_checkpoint BEFORE UPDATE ON rds_resources WHEN NEW.kind='cluster' AND json_extract(NEW.document,'$.Local.FinalSnapshot.Ready')=1 BEGIN SELECT RAISE(ABORT,'injected checkpoint failure'); END")
    api.delete_db_cluster(DBClusterIdentifier='application',FinalDBSnapshotIdentifier='final')
    deadline=time.monotonic()+30
    while not archive(state,'final').exists():
        assert time.monotonic()<deadline
        time.sleep(.1)
    error('InvalidDBClusterSnapshotStateFault',api.delete_db_cluster_snapshot,DBClusterSnapshotIdentifier='final')
    error('InvalidDBClusterStateFault',api.delete_db_cluster,DBClusterIdentifier='application',SkipFinalSnapshot=True)
    assert api.describe_db_clusters()['DBClusters'][0]['Status']=='deleting'
    assert document(state,'final')['Status']=='creating'
    sql(postgres,source,state,"UPDATE saved SET value='after';")
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_final_checkpoint')
    start(services,postgres);wait_deleted(api)
    restored=restore(api,source='final')
    assert sql(postgres,restored,state,'SELECT value FROM saved;')=='before'


def test_final_deletion_commit_recovers_without_restarting_removed_data(services,postgres):
    process,endpoint,state=start(services,postgres);api=client(endpoint);source=create(api)
    sql(postgres,source,state,"CREATE TABLE saved(value text); INSERT INTO saved VALUES('durable');")
    directory=state.with_suffix('.rds')/saved_cluster(state,'application')['Local']['Id']
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_final_delete BEFORE DELETE ON rds_resources WHEN OLD.kind='cluster' BEGIN SELECT RAISE(ABORT,'injected deletion failure'); END")
    api.delete_db_cluster(DBClusterIdentifier='application',FinalDBSnapshotIdentifier='final')
    deadline=time.monotonic()+30
    while directory.exists():
        assert time.monotonic()<deadline
        time.sleep(.1)
    assert saved_cluster(state,'application')['Local']['FinalSnapshot']['Ready'] is True
    assert document(state,'final')['Status']=='available'
    error('InvalidDBClusterSnapshotStateFault',api.delete_db_cluster_snapshot,DBClusterSnapshotIdentifier='final')
    error('InvalidDBClusterStateFault',api.delete_db_cluster,DBClusterIdentifier='application',SkipFinalSnapshot=True)
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_final_delete')
    start(services,postgres);wait_deleted(api)
    restored=restore(api,source='final')
    assert sql(postgres,restored,state,'SELECT value FROM saved;')=='durable'


def test_final_delete_returns_promptly_and_recovers_interrupted_backup(services,postgres,tmp_path):
    marker=tmp_path/'verifying';slow=tmp_path/'slow';slow.touch()
    tools=tools_with_verifier(postgres,tmp_path/'tools','from pathlib import Path\nimport time\nif Path('+repr(str(slow))+').exists():\n Path('+repr(str(marker))+').write_text(str(os.getpid()))\n time.sleep(12)\n')
    process,endpoint,state=start(services,tools);api=client(endpoint);source=create(api)
    sql(postgres,source,state,"CREATE TABLE saved(value text); INSERT INTO saved VALUES('interrupted');")
    began=time.monotonic()
    assert api.delete_db_cluster(DBClusterIdentifier='application',FinalDBSnapshotIdentifier='final')['DBCluster']['Status']=='deleting'
    assert time.monotonic()-began<5
    deadline=time.monotonic()+20
    while not marker.exists():
        assert time.monotonic()<deadline
        time.sleep(.05)
    began=time.monotonic()
    assert api.describe_db_clusters()['DBClusters'][0]['Status']=='deleting'
    assert api.describe_db_cluster_snapshots()['DBClusterSnapshots'][0]['Status']=='creating'
    assert time.monotonic()-began<5
    process.kill();process.wait(timeout=15)
    try: os.kill(int(marker.read_text()),signal.SIGKILL)
    except ProcessLookupError: pass
    slow.unlink();start(services,tools);wait_deleted(api)
    restored=restore(api,source='final')
    assert sql(postgres,restored,state,'SELECT value FROM saved;')=='interrupted'



def test_final_backup_keeps_independent_dependencies_until_source_removal(services, postgres):
    from test_rds_discovered_network import network, subnet_group, count
    from test_discovered_logs import until

    _, endpoint, network_state = services('ec2'); ec2 = client(endpoint, 'ec2')
    _, _, role_state = services('iam')
    _, endpoint, state = start(services, postgres); api = client(endpoint)
    _, subnets, group = network(ec2); subnet_group(api, subnets)
    source = create(api, DBSubnetGroupName='database', VpcSecurityGroupIds=[group])
    sql(postgres, source, state, "CREATE TABLE saved(value integer); INSERT INTO saved VALUES(42)")
    api.create_db_instance(DBInstanceIdentifier='member', DBClusterIdentifier='application', Engine='aurora-postgresql', DBInstanceClass='db.t3.medium')
    error('InvalidDBClusterStateFault', api.delete_db_cluster, DBClusterIdentifier='application', FinalDBSnapshotIdentifier='final')
    assert api.describe_db_cluster_snapshots()['DBClusterSnapshots'] == []
    api.delete_db_instance(DBInstanceIdentifier='member', SkipFinalSnapshot=True)
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_final_checkpoint BEFORE UPDATE ON rds_resources WHEN NEW.kind='cluster' AND json_extract(NEW.document,'$.Local.FinalSnapshot.Ready')=1 BEGIN SELECT RAISE(ABORT,'injected checkpoint failure'); END")
    api.delete_db_cluster(DBClusterIdentifier='application', FinalDBSnapshotIdentifier='final')
    until(lambda: archive(state, 'final').exists())
    assert count(network_state, 'ec2_rds_networks', 'released=0') == 1
    assert count(role_state, 'iam_rds_roles', 'released=0') == 1
    error('DependencyViolation', ec2.delete_security_group, GroupId=group)
    with sqlite3.connect(state) as db:
        db.execute('DROP TRIGGER fail_final_checkpoint')
    wait_deleted(api)
    until(lambda: count(network_state, 'ec2_rds_networks', 'released=0') == 0)
    until(lambda: count(role_state, 'iam_rds_roles', 'released=0') == 0)
    restored = restore(api, source='final', DBSubnetGroupName='database', VpcSecurityGroupIds=[group])
    assert count(network_state, 'ec2_rds_networks', 'released=0') == 1
    assert count(role_state, 'iam_rds_roles', 'released=0') == 1
    assert sql(postgres, restored, state, 'SELECT value FROM saved') == '42'
    api.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier='final')
    api.delete_db_cluster(DBClusterIdentifier='restored', SkipFinalSnapshot=True)
    until(lambda: count(network_state, 'ec2_rds_networks', 'released=0') == 0)
    until(lambda: count(role_state, 'iam_rds_roles', 'released=0') == 0)
    ec2.delete_security_group(GroupId=group)
