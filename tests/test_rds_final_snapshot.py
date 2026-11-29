import json
import os
import signal
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from test_rds import client, error
from test_rds_instances import postgres, create, sql
from test_rds_restore import restore, saved_instance
from test_rds_snapshots import start, archive, document

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Set AWS_MOCK_TEST_RDS=1 for native PostgreSQL integration')


def wait_deleted(api, name='application'):
    deadline = time.monotonic()+60
    while True:
        try:
            doc = api.describe_db_instances(DBInstanceIdentifier=name)['DBInstances'][0]
        except ClientError as exc:
            assert exc.response['Error']['Code'] == 'DBInstanceNotFound', exc.response
            return
        assert doc['DBInstanceStatus'] == 'deleting' and time.monotonic()<deadline, doc
        time.sleep(.1)


def final(api, name='final', **kwargs):
    doc = api.delete_db_instance(DBInstanceIdentifier='application', FinalDBSnapshotIdentifier=name, **kwargs)['DBInstance']
    assert doc['DBInstanceStatus'] == 'deleting'
    assert 'Local' not in json.dumps(doc,default=str)
    wait_deleted(api)
    return api.describe_db_snapshots(DBSnapshotIdentifier=name.lower())['DBSnapshots'][0]


def tools_with_verifier(postgres, directory, script):
    directory.mkdir()
    for tool in postgres.iterdir():
        path=directory/tool.name
        path.write_text('#!/usr/bin/env python3\nimport os,sys\n'+(script if tool.name=='pg_verifybackup' else '')+'os.execv('+repr(str(tool))+', ['+repr(str(tool))+', *sys.argv[1:]])\n')
        path.chmod(0o755)
    return directory


@pytest.mark.parametrize('stopped',[False,True])
def test_final_snapshot_retains_sql_credentials_tags_and_survives_name_reuse(emulator,postgres,stopped):
    process,endpoint,state=start(emulator,postgres);api=client(endpoint)
    source=create(api,database='app_data',CopyTagsToSnapshot=True,Tags=[{'Key':'owner','Value':'database'}])
    sql(postgres,source,state,"CREATE TABLE saved(id serial PRIMARY KEY,value bytea); INSERT INTO saved(value) VALUES(decode(repeat('00ff',65536),'hex')); CREATE ROLE saved_role; CREATE DATABASE other;",database='app_data')
    if stopped: api.stop_db_instance(DBInstanceIdentifier='application')
    snapshot=final(api,name='DEFAULT',DeleteAutomatedBackups=False)
    assert snapshot['Status']=='available' and snapshot['SnapshotType']=='manual' and snapshot['PercentProgress']==100
    assert snapshot['DbiResourceId']==source['DbiResourceId'] and snapshot['TagList']==[{'Key':'owner','Value':'database'}]
    replacement=create(api)
    assert replacement['DbiResourceId']!=source['DbiResourceId']
    process.kill();process.wait(timeout=15);start(emulator,postgres)
    restored=restore(api,snapshot='default')
    assert restored['DBName']=='app_data'
    assert sql(postgres,restored,state,"SELECT count(*),sum(octet_length(value)) FROM saved; SELECT last_value FROM saved_id_seq; SELECT count(*) FROM pg_roles WHERE rolname='saved_role'; SELECT count(*) FROM pg_database WHERE datname='other';",database='app_data')=='1|131072\n1\n1\n1'
    api.delete_db_snapshot(DBSnapshotIdentifier='default')
    for name in ['application','restored']: api.delete_db_instance(DBInstanceIdentifier=name,SkipFinalSnapshot=True)
    assert not list(state.with_suffix('.rds').glob('*/pgdata'))
    assert not list(state.with_suffix('.rds').glob('*/backup'))


def test_final_validation_and_failed_acceptance_preserve_source(emulator,postgres):
    _,endpoint,state=start(emulator,postgres);api=client(endpoint);source=create(api)
    error('InvalidParameterCombination',api.delete_db_instance,DBInstanceIdentifier='application')
    error('InvalidParameterCombination',api.delete_db_instance,DBInstanceIdentifier='application',SkipFinalSnapshot=True,FinalDBSnapshotIdentifier='final')
    for name in ['bad_name','a--b','1first','last-','x'*256]:
        error('InvalidParameterValue',api.delete_db_instance,DBInstanceIdentifier='application',FinalDBSnapshotIdentifier=name)
    api.create_db_snapshot(DBSnapshotIdentifier='existing',DBInstanceIdentifier='application')
    error('DBSnapshotAlreadyExists',api.delete_db_instance,DBInstanceIdentifier='application',FinalDBSnapshotIdentifier='existing')
    api.modify_db_instance(DBInstanceIdentifier='application',DeletionProtection=True,ApplyImmediately=True)
    error('InvalidParameterValue',api.delete_db_instance,DBInstanceIdentifier='application',FinalDBSnapshotIdentifier='final')
    api.modify_db_instance(DBInstanceIdentifier='application',DeletionProtection=False,ApplyImmediately=True)
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_final_accept BEFORE UPDATE ON rds_resources WHEN NEW.kind='db' AND json_extract(NEW.document,'$.DBInstanceStatus')='deleting' BEGIN SELECT RAISE(ABORT,'injected acceptance failure'); END")
    error('InternalError',api.delete_db_instance,DBInstanceIdentifier='application',FinalDBSnapshotIdentifier='final')
    assert [s['DBSnapshotIdentifier'] for s in api.describe_db_snapshots()['DBSnapshots']]==['existing']
    assert api.describe_db_instances()['DBInstances'][0]['DBInstanceStatus']=='available'
    assert sql(postgres,source,state,'SELECT 42;')=='42'
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_final_accept')
    final(api)
    assert api.describe_db_snapshots(DBSnapshotIdentifier='final')['DBSnapshots'][0]['TagList']==[]


@pytest.mark.parametrize('stopped',[False,True])
def test_failed_final_verification_preserves_database_and_allows_retry(emulator,postgres,tmp_path,stopped):
    broken=tmp_path/'broken';broken.touch()
    tools=tools_with_verifier(postgres,tmp_path/'tools','from pathlib import Path\nif Path('+repr(str(broken))+').exists(): sys.exit(1)\n')
    process,endpoint,state=start(emulator,tools);api=client(endpoint);source=create(api)
    sql(postgres,source,state,"CREATE TABLE saved(value text); INSERT INTO saved VALUES('preserved');")
    if stopped: api.stop_db_instance(DBInstanceIdentifier='application')
    api.delete_db_instance(DBInstanceIdentifier='application',FinalDBSnapshotIdentifier='failed')
    deadline=time.monotonic()+60
    while api.describe_db_snapshots(DBSnapshotIdentifier='failed')['DBSnapshots'][0]['Status']=='creating':
        assert time.monotonic()<deadline
        time.sleep(.1)
    assert document(state,'failed')['Status']=='failed'
    instance=api.describe_db_instances()['DBInstances'][0]
    assert instance['DBInstanceStatus']==('stopped' if stopped else 'available')
    assert 'FinalSnapshot' not in saved_instance(state,'application')['Local']
    api.delete_db_snapshot(DBSnapshotIdentifier='failed');broken.unlink()
    if stopped: api.start_db_instance(DBInstanceIdentifier='application')
    assert sql(postgres,source,state,'SELECT value FROM saved;')=='preserved'
    final(api)
    restored=restore(api,snapshot='final')
    assert sql(postgres,restored,state,'SELECT value FROM saved;')=='preserved'


def test_final_checkpoint_failure_preserves_source_and_published_snapshot(emulator,postgres):
    process,endpoint,state=start(emulator,postgres);api=client(endpoint);source=create(api)
    sql(postgres,source,state,"CREATE TABLE saved(value text); INSERT INTO saved VALUES('before');")
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_final_checkpoint BEFORE UPDATE ON rds_resources WHEN NEW.kind='db' AND json_extract(NEW.document,'$.Local.FinalSnapshot.Ready')=1 BEGIN SELECT RAISE(ABORT,'injected checkpoint failure'); END")
    api.delete_db_instance(DBInstanceIdentifier='application',FinalDBSnapshotIdentifier='final')
    deadline=time.monotonic()+30
    while not archive(state,'final').exists():
        assert time.monotonic()<deadline
        time.sleep(.1)
    error('InvalidDBSnapshotState',api.delete_db_snapshot,DBSnapshotIdentifier='final')
    error('InvalidDBInstanceState',api.delete_db_instance,DBInstanceIdentifier='application',SkipFinalSnapshot=True)
    assert api.describe_db_instances()['DBInstances'][0]['DBInstanceStatus']=='deleting'
    assert document(state,'final')['Status']=='creating'
    sql(postgres,source,state,"UPDATE saved SET value='after';")
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_final_checkpoint')
    start(emulator,postgres);wait_deleted(api)
    restored=restore(api,snapshot='final')
    assert sql(postgres,restored,state,'SELECT value FROM saved;')=='before'


def test_final_deletion_commit_recovers_without_restarting_removed_data(emulator,postgres):
    process,endpoint,state=start(emulator,postgres);api=client(endpoint);source=create(api)
    sql(postgres,source,state,"CREATE TABLE saved(value text); INSERT INTO saved VALUES('durable');")
    directory=state.with_suffix('.rds')/saved_instance(state,'application')['Local']['Id']
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_final_delete BEFORE DELETE ON rds_resources WHEN OLD.kind='db' BEGIN SELECT RAISE(ABORT,'injected deletion failure'); END")
    api.delete_db_instance(DBInstanceIdentifier='application',FinalDBSnapshotIdentifier='final')
    deadline=time.monotonic()+30
    while directory.exists():
        assert time.monotonic()<deadline
        time.sleep(.1)
    assert saved_instance(state,'application')['Local']['FinalSnapshot']['Ready'] is True
    assert document(state,'final')['Status']=='available'
    error('InvalidDBSnapshotState',api.delete_db_snapshot,DBSnapshotIdentifier='final')
    error('InvalidDBInstanceState',api.delete_db_instance,DBInstanceIdentifier='application',SkipFinalSnapshot=True)
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_final_delete')
    start(emulator,postgres);wait_deleted(api)
    restored=restore(api,snapshot='final')
    assert sql(postgres,restored,state,'SELECT value FROM saved;')=='durable'


def test_final_delete_returns_promptly_and_recovers_interrupted_backup(emulator,postgres,tmp_path):
    marker=tmp_path/'verifying';slow=tmp_path/'slow';slow.touch()
    tools=tools_with_verifier(postgres,tmp_path/'tools','from pathlib import Path\nimport time\nif Path('+repr(str(slow))+').exists():\n Path('+repr(str(marker))+').write_text(str(os.getpid()))\n time.sleep(12)\n')
    process,endpoint,state=start(emulator,tools);api=client(endpoint);source=create(api)
    sql(postgres,source,state,"CREATE TABLE saved(value text); INSERT INTO saved VALUES('interrupted');")
    began=time.monotonic()
    assert api.delete_db_instance(DBInstanceIdentifier='application',FinalDBSnapshotIdentifier='final')['DBInstance']['DBInstanceStatus']=='deleting'
    assert time.monotonic()-began<5
    deadline=time.monotonic()+20
    while not marker.exists():
        assert time.monotonic()<deadline
        time.sleep(.05)
    began=time.monotonic()
    assert api.describe_db_instances()['DBInstances'][0]['DBInstanceStatus']=='deleting'
    assert api.describe_db_snapshots()['DBSnapshots'][0]['Status']=='creating'
    assert time.monotonic()-began<5
    process.kill();process.wait(timeout=15)
    try: os.kill(int(marker.read_text()),signal.SIGKILL)
    except ProcessLookupError: pass
    slow.unlink();start(emulator,tools);wait_deleted(api)
    restored=restore(api,snapshot='final')
    assert sql(postgres,restored,state,'SELECT value FROM saved;')=='interrupted'


def test_final_snapshot_preserves_managed_password_after_secret_deletion(emulator,postgres):
    _,endpoint,state=start(emulator,postgres);api=client(endpoint);secrets=client(endpoint,'secretsmanager')
    source=api.create_db_instance(DBInstanceIdentifier='application',DBInstanceClass='db.t3.micro',Engine='postgres',EngineVersion='16',MasterUsername='developer',ManageMasterUserPassword=True,DBName='app',AllocatedStorage=20,BackupRetentionPeriod=0)['DBInstance']
    secret=source['MasterUserSecret']['SecretArn'];password=json.loads(secrets.get_secret_value(SecretId=secret)['SecretString'])['password']
    sql(postgres,source,state,"CREATE TABLE saved(value text); INSERT INTO saved VALUES('managed');",password=password)
    final(api)
    error('ResourceNotFoundException',secrets.describe_secret,SecretId=secret)
    restored=restore(api,snapshot='final')
    assert 'MasterUserSecret' not in restored
    assert sql(postgres,restored,state,'SELECT value FROM saved;',password=password)=='managed'
