import os
import shutil
import signal
import sqlite3
import time

import pytest
from test_rds import client, error
from test_rds_instances import postgres, create, sql
from test_rds_restore import restore
from test_rds_snapshots import start, archive, document, update

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Set AWS_MOCK_TEST_RDS=1 for native PostgreSQL integration')


def wait_copy(api, name='copied', expected='available'):
    deadline = time.monotonic()+60
    while True:
        doc = api.describe_db_snapshots(DBSnapshotIdentifier=name)['DBSnapshots'][0]
        if doc['Status'] == expected:
            return doc
        assert doc['Status'] == 'copying' and time.monotonic() < deadline, doc
        time.sleep(.1)


def copy(api, name='copied', source='backup', **kwargs):
    doc = api.copy_db_snapshot(SourceDBSnapshotIdentifier=source, TargetDBSnapshotIdentifier=name, **kwargs)['DBSnapshot']
    assert doc['Status'] == 'copying' and doc['PercentProgress'] == 0
    return wait_copy(api, name.lower())


def test_copies_restore_native_data_after_source_deletion_across_regions(emulator, postgres):
    process, endpoint, state = start(emulator, postgres); api = client(endpoint)
    source = create(api, database='app_data')
    sql(postgres, source, state, "CREATE TABLE saved (value bytea); INSERT INTO saved VALUES (decode(repeat('00ff',65536),'hex')); CREATE ROLE saved_role; CREATE DATABASE other;", database='app_data')
    original = api.create_db_snapshot(DBSnapshotIdentifier='backup', DBInstanceIdentifier='application', Tags=[{'Key':'owner','Value':'source'},{'Key':'kept','Value':'yes'}])['DBSnapshot']
    same = copy(api, CopyTags=True, Tags=[{'Key':'owner','Value':'copy'}])
    assert same['TagList'] == [{'Key':'kept','Value':'yes'},{'Key':'owner','Value':'copy'}]
    assert same['SourceDBSnapshotIdentifier'] == 'backup' and same['SourceRegion'] == 'us-east-1'
    remote = client(endpoint, region='eu-west-1')
    other = copy(remote, name='remote-copy', source=same['DBSnapshotArn'], PreSignedUrl='http://127.0.0.1:1/must-not-be-fetched')
    assert other['TagList'] == [] and other['SourceDBSnapshotIdentifier'] == same['DBSnapshotArn']
    assert other['SourceRegion'] == 'us-east-1' and other['DBSnapshotArn'].split(':')[3] == 'eu-west-1'
    assert other['OriginalSnapshotCreateTime'] == original['OriginalSnapshotCreateTime']
    assert other['SnapshotCreateTime'] >= same['SnapshotCreateTime']
    for key in ['DbiResourceId','EngineVersion','DBInstanceIdentifier','MasterUsername','AllocatedStorage']:
        assert original[key] == same[key] == other[key]
    assert len({document(state,n)['Local']['Id'] for n in ['backup','copied','remote-copy']}) == 3
    sql(postgres, source, state, 'TRUNCATE saved;', database='app_data')
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    api.delete_db_snapshot(DBSnapshotIdentifier='backup'); api.delete_db_snapshot(DBSnapshotIdentifier='copied')
    process.kill(); process.wait(timeout=15); start(emulator, postgres)
    restored = restore(remote, snapshot='remote-copy')
    assert restored['DBName'] == 'app_data'
    assert sql(postgres, restored, state, "SELECT sum(octet_length(value)) FROM saved; SELECT count(*) FROM pg_roles WHERE rolname='saved_role'; SELECT count(*) FROM pg_database WHERE datname='other';", database='app_data') == '131072\n1\n1'
    remote.delete_db_snapshot(DBSnapshotIdentifier='remote-copy')
    assert sql(postgres, restored, state, 'SELECT count(*) FROM saved;', database='app_data') == '1'
    remote.delete_db_instance(DBInstanceIdentifier='restored', SkipFinalSnapshot=True)
    assert not list(state.with_suffix('.rds').glob('*/backup'))


def test_copy_validation_is_atomic_and_scoped(emulator, postgres):
    _, endpoint, state = start(emulator, postgres); api = client(endpoint); create(api)
    original = api.create_db_snapshot(DBSnapshotIdentifier='backup', DBInstanceIdentifier='application')['DBSnapshot']
    base = dict(SourceDBSnapshotIdentifier='backup', TargetDBSnapshotIdentifier='copied')
    for key,value in [('KmsKeyId','key'),('OptionGroupName','group'),('TargetCustomAvailabilityZone','zone'),('SnapshotTarget','outposts'),('CopyOptionGroup',True)]:
        error('NotImplemented', api.copy_db_snapshot, **base, **{key:value})
    for name in ['bad_name','a--b','a-','0first','x'*256]:
        error('InvalidParameterValue', api.copy_db_snapshot, **dict(base,TargetDBSnapshotIdentifier=name))
    foreign = original['DBSnapshotArn'].replace('000000000000','111111111111')
    error('DBSnapshotNotFound', api.copy_db_snapshot, **dict(base,SourceDBSnapshotIdentifier=foreign))
    for arn in [original['DBSnapshotArn'].replace('arn:aws:','arn:aws-cn:'),original['DBSnapshotArn'].replace(':snapshot:',':db:')]:
        error('InvalidParameterValue', api.copy_db_snapshot, **dict(base,SourceDBSnapshotIdentifier=arn))
    for isolated in [client(endpoint, region='eu-west-1'),client(endpoint, account='111111111111')]:
        error('DBSnapshotNotFound', isolated.copy_db_snapshot, **base)
    update(state,'backup',lambda doc: doc.update(Status='failed'))
    error('InvalidDBSnapshotState',api.copy_db_snapshot,**base)
    update(state,'backup',lambda doc: doc.update(Status='available'))
    api.add_tags_to_resource(ResourceName=original['DBSnapshotArn'], Tags=[{'Key':f'key-{i}','Value':'source'} for i in range(50)])
    error('InvalidParameterValue',api.copy_db_snapshot,**base, CopyTags=True, Tags=[{'Key':'excess','Value':'no'}])
    assert [s['DBSnapshotIdentifier'] for s in api.describe_db_snapshots()['DBSnapshots']] == ['backup']
    assert len(list(state.with_suffix('.rds').glob('*/backup'))) == 1
    copied = copy(api, name='DEFAULT', CopyTags=True, Tags=[{'Key':'key-0','Value':'replacement'}], SnapshotTarget='region', CopyOptionGroup=False)
    assert len(copied['TagList']) == 50
    error('DBSnapshotAlreadyExists',api.copy_db_snapshot, **dict(base,TargetDBSnapshotIdentifier='default'))


def test_copy_recovery_never_replays_published_bytes_and_rejects_source_name_reuse(emulator, postgres):
    process, endpoint, state = start(emulator, postgres); api=client(endpoint); source=create(api)
    sql(postgres,source,state,"CREATE TABLE saved(value text); INSERT INTO saved VALUES ('original');")
    api.create_db_snapshot(DBSnapshotIdentifier='backup',DBInstanceIdentifier='application')
    for name in ['published','partial','replaced']:
        copy(api,name=name)
    process.kill(); process.wait(timeout=15)
    for name in ['published','partial']:
        update(state,name,lambda doc:doc.update(Status='copying',PercentProgress=0))
    shutil.rmtree(archive(state,'partial')); archive(state,'partial').with_name('backup.partial').mkdir()
    (archive(state,'partial').with_name('backup.partial')/'interrupted').write_text('partial')
    process,_,_=start(emulator,postgres)
    wait_copy(api,'published'); wait_copy(api,'partial')
    assert not archive(state,'partial').with_name('backup.partial').exists()
    api.delete_db_snapshot(DBSnapshotIdentifier='backup')
    sql(postgres,source,state,"UPDATE saved SET value='new source';")
    api.create_db_snapshot(DBSnapshotIdentifier='backup',DBInstanceIdentifier='application')
    process.kill(); process.wait(timeout=15)
    update(state,'published',lambda doc:doc.update(Status='copying'))
    update(state,'replaced',lambda doc:doc.update(Status='copying',PercentProgress=0))
    shutil.rmtree(archive(state,'replaced'))
    process,_,_=start(emulator,postgres)
    wait_copy(api,'published'); wait_copy(api,'replaced',expected='failed')
    restored=restore(api,snapshot='published')
    assert sql(postgres,restored,state,'SELECT value FROM saved;') == 'original'
    process.kill(); process.wait(timeout=15)
    control = archive(state,'partial')/'global/pg_control'; control.write_bytes(b'broken')
    update(state,'partial',lambda doc:doc.update(Status='copying'))
    start(emulator,postgres); wait_copy(api,'partial',expected='failed')
    assert control.read_bytes() == b'broken'


@pytest.mark.parametrize('region', ['us-east-1', 'eu-west-1'])
def test_corrupt_copy_fails_and_source_deletion_cancels_pending_copy_atomically(emulator, postgres, region):
    process,endpoint,state=start(emulator,postgres);api=client(endpoint);create(api)
    original=api.create_db_snapshot(DBSnapshotIdentifier='backup',DBInstanceIdentifier='application')['DBSnapshot']
    control=archive(state,'backup')/'global/pg_control'; content=control.read_bytes(); control.write_bytes(b'broken')
    api.copy_db_snapshot(SourceDBSnapshotIdentifier='backup',TargetDBSnapshotIdentifier='corrupt')
    wait_copy(api,'corrupt',expected='failed'); assert not archive(state,'corrupt').exists()
    control.write_bytes(content)
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_copy_finish BEFORE UPDATE ON rds_resources WHEN json_extract(OLD.document,'$.Status')='copying' AND json_extract(NEW.document,'$.Status')='available' BEGIN SELECT RAISE(ABORT,'injected completion failure'); END")
    remote=client(endpoint,region=region)
    def cancellations(api, name):
        events = api.describe_events(SourceType='db-snapshot', SourceIdentifier=name)['Events']
        return [e['Message'] for e in events if e['Message'].startswith('Canceled snapshot copy')]
    assert cancellations(api, 'corrupt') == []
    remote.copy_db_snapshot(SourceDBSnapshotIdentifier=original['DBSnapshotArn'],TargetDBSnapshotIdentifier='pending')
    deadline=time.monotonic()+30
    while not archive(state,'pending').exists():
        assert time.monotonic()<deadline
        time.sleep(.1)
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_source_delete BEFORE UPDATE ON rds_resources WHEN NEW.name='backup' AND json_extract(NEW.document,'$.Status')='deleting' BEGIN SELECT RAISE(ABORT,'injected deletion failure'); END")
    error('InternalError',api.delete_db_snapshot,DBSnapshotIdentifier='backup')
    assert document(state,'pending')['Status']=='copying' and document(state,'backup')['Status']=='available'
    assert cancellations(remote, 'pending') == []
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_source_delete')
    api.delete_db_snapshot(DBSnapshotIdentifier='backup')
    wait_copy(remote,'pending',expected='failed')
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_copy_finish')
    start(emulator,postgres);wait_copy(remote,'pending',expected='failed')
    direction = 'in' if region == 'us-east-1' else 'from'
    assert cancellations(remote, 'pending') == [f'Canceled snapshot copy request of backup {direction} region us-east-1.']
    remote.delete_db_snapshot(DBSnapshotIdentifier='pending')
    assert not list(state.with_suffix('.rds').glob('*/backup'))


def test_copy_returns_promptly_and_recovers_after_interrupted_verification(emulator, postgres, tmp_path):
    tools=tmp_path/'tools';tools.mkdir();marker=tmp_path/'verifying';slow=tmp_path/'slow'
    for tool in postgres.iterdir():
        path=tools/tool.name
        extra=''
        if tool.name=='pg_verifybackup':
            extra='from pathlib import Path\nimport time\nif Path('+repr(str(slow))+').exists():\n Path('+repr(str(marker))+').write_text(str(os.getpid()))\n time.sleep(12)\n'
        path.write_text('#!/usr/bin/env python3\nimport os,sys\n'+extra+'os.execv('+repr(str(tool))+', ['+repr(str(tool))+', *sys.argv[1:]])\n');path.chmod(0o755)
    process,endpoint,state=start(emulator,tools);api=client(endpoint);create(api)
    api.create_db_snapshot(DBSnapshotIdentifier='backup',DBInstanceIdentifier='application');slow.touch()
    began=time.monotonic()
    result=api.copy_db_snapshot(SourceDBSnapshotIdentifier='backup',TargetDBSnapshotIdentifier='copied')['DBSnapshot']
    assert time.monotonic()-began<5 and result['Status']=='copying'
    deadline=time.monotonic()+10
    while not marker.exists():
        assert time.monotonic()<deadline
        time.sleep(.05)
    began=time.monotonic()
    assert api.describe_db_snapshots(DBSnapshotIdentifier='copied')['DBSnapshots'][0]['Status']=='copying'
    assert api.describe_db_instances()['DBInstances'][0]['DBInstanceStatus']=='available'
    assert time.monotonic()-began<5
    process.kill();process.wait(timeout=15)
    try: os.kill(int(marker.read_text()),signal.SIGKILL)
    except ProcessLookupError: pass
    slow.unlink();start(emulator,tools);wait_copy(api)
