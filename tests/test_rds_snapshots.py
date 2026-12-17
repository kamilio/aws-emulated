import hashlib
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import threading
import time
from pathlib import Path

import pytest
from test_rds import client, error
from test_rds_instances import postgres, create, sql

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Set AWS_MOCK_TEST_RDS=1 for native PostgreSQL integration')


def start(emulator, postgres):
    return emulator('--postgres-bin', str(postgres), executable=os.environ.get('AWS_MOCK_RDS_BINARY'))


def document(state, name):
    with sqlite3.connect(state) as db:
        return json.loads(db.execute("SELECT document FROM rds_resources WHERE kind='snapshot' AND name=?", [name]).fetchone()[0])


def update(state, name, change):
    with sqlite3.connect(state) as db:
        doc = json.loads(db.execute("SELECT document FROM rds_resources WHERE kind='snapshot' AND name=?", [name]).fetchone()[0])
        change(doc)
        db.execute("UPDATE rds_resources SET document=? WHERE kind='snapshot' AND name=?", [json.dumps(doc), name])


def archive(state, name):
    return state.with_suffix('.rds') / document(state, name)['Local']['Id'] / 'backup'


def restore_sql(postgres, backup, work, statement, database='app'):
    """Boot an independent PostgreSQL from the backup, after verifying all native checksums."""
    verified = subprocess.run([str(postgres/'pg_verifybackup'), str(backup)], text=True, capture_output=True, timeout=30)
    assert verified.returncode == 0, verified.stdout + verified.stderr
    shutil.copytree(backup, work)
    with (work/'restore.log').open('w') as log:
        process = subprocess.Popen([str(postgres/'postgres'), '-D', str(work), '-c', 'listen_addresses=',
            '-c', 'unix_socket_directories=.', '-c', 'ssl=off'], cwd=work, stdout=log, stderr=log)
    try:
        deadline = time.monotonic()+15
        while 'database system is ready to accept connections' not in (work/'restore.log').read_text():
            assert process.poll() is None, (work/'restore.log').read_text()
            assert time.monotonic() < deadline, (work/'restore.log').read_text()
            time.sleep(.05)
        # pg_basebackup preserves the source port and its configuration.
        port = next(line.split('=')[1].strip() for line in (work/'postgresql.conf').read_text().splitlines() if line.startswith('port ='))
        result = subprocess.run([str(postgres/'psql'), '-X', '-qAt', '-v', 'ON_ERROR_STOP=1', '-h', '/proc/self/cwd',
            '-p', port, '-U', 'rdsadmin', '-d', database], cwd=work, input=statement, text=True, capture_output=True, timeout=10)
        assert result.returncode == 0, result.stderr
        return result.stdout.strip()
    finally:
        process.send_signal(signal.SIGINT); process.wait(timeout=15)
        shutil.rmtree(work)


def test_snapshot_keeps_real_sql_roles_and_databases_after_source_deletion(emulator, postgres, tmp_path):
    process, endpoint, state = start(emulator, postgres)
    api = client(endpoint)
    instance = create(api, CopyTagsToSnapshot=True, Tags=[{'Key':'owner','Value':'source'}])
    sql(postgres, instance, state, "CREATE TABLE records (id serial PRIMARY KEY, value bytea); INSERT INTO records(value) VALUES (decode(repeat('00ff',65536),'hex')); CREATE DATABASE other; CREATE ROLE saved_role; BEGIN; INSERT INTO records(value) VALUES ('aborted'); ROLLBACK;")
    # Store data in another database as well as the default application database.
    env = dict(os.environ, PGPASSWORD="local'pass\\word1", PGSSLMODE='verify-full', PGSSLROOTCERT=str(state.with_suffix('.rds')/'ca.crt'))
    subprocess.run([str(postgres/'psql'), '-X', '-v', 'ON_ERROR_STOP=1', '-h', instance['Endpoint']['Address'], '-p', str(instance['Endpoint']['Port']), '-U', 'developer', '-d', 'other', '-c', "CREATE TABLE second (value text); INSERT INTO second VALUES ('second database');"], env=env, check=True, capture_output=True)
    for username in ['developer', 'rdsadmin']:
        denied = tmp_path/('denied-'+username)
        result = subprocess.run([str(postgres/'pg_basebackup'), '--host='+instance['Endpoint']['Address'], '--port='+str(instance['Endpoint']['Port']), '--username='+username, '--no-password', '--pgdata='+str(denied)], env=env, text=True, capture_output=True, timeout=10)
        assert result.returncode != 0 and 'no pg_hba.conf entry for replication connection' in result.stderr, result.stderr
        assert not (denied/'PG_VERSION').exists()
    doc = api.create_db_snapshot(DBSnapshotIdentifier='Checkpoint', DBInstanceIdentifier='APPLICATION')['DBSnapshot']
    assert doc['DBSnapshotIdentifier'] == 'checkpoint' and doc['Status'] == 'available'
    assert doc['PercentProgress'] == 100 and doc['SnapshotType'] == 'manual'
    assert doc['DbiResourceId'] == instance['DbiResourceId'] and doc['EngineVersion'] == instance['EngineVersion']
    assert doc['TagList'] == [{'Key':'owner','Value':'source'}]
    assert 'Local' not in json.dumps(doc, default=str)
    backup = archive(state, 'checkpoint')
    assert backup.parent.stat().st_mode & 0o077 == 0
    digest = hashlib.sha256((backup/'backup_manifest').read_bytes()).hexdigest()
    sql(postgres, instance, state, "TRUNCATE records; DROP DATABASE other; DROP ROLE saved_role;")
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    process.kill(); process.wait(timeout=15); start(emulator, postgres)
    assert api.describe_db_snapshots(DBSnapshotIdentifier=doc['DBSnapshotArn'])['DBSnapshots'] == [doc]
    assert hashlib.sha256((backup/'backup_manifest').read_bytes()).hexdigest() == digest
    assert restore_sql(postgres, backup, tmp_path/'restored', "SELECT count(*), sum(octet_length(value)) FROM records; SELECT last_value FROM records_id_seq; SELECT count(*) FROM pg_roles WHERE rolname='saved_role'; SELECT rolpassword LIKE 'SCRAM-SHA-256$%' FROM pg_authid WHERE rolname='developer';") == '1|131072\n2\n1\nt'
    assert restore_sql(postgres, backup, tmp_path/'other', 'SELECT value FROM second;', database='other') == 'second database'
    api.delete_db_snapshot(DBSnapshotIdentifier=doc['DBSnapshotArn'])
    assert not backup.parent.exists() and api.describe_db_snapshots()['DBSnapshots'] == []


def test_snapshot_validation_tags_filters_pagination_and_scope(emulator, postgres):
    _, endpoint, state = start(emulator, postgres)
    api = client(endpoint); instance = create(api, CopyTagsToSnapshot=True, Tags=[{'Key':'owner','Value':'source'}])
    for name in ['invalid_name','a--b','ends-', '1starts', 'x'*256]:
        error('InvalidParameterValue', api.create_db_snapshot, DBSnapshotIdentifier=name, DBInstanceIdentifier='application')
    error('DBInstanceNotFound', api.create_db_snapshot, DBSnapshotIdentifier='missing', DBInstanceIdentifier='missing')
    api.stop_db_instance(DBInstanceIdentifier='application')
    error('InvalidDBInstanceState', api.create_db_snapshot, DBSnapshotIdentifier='stopped', DBInstanceIdentifier='application')
    api.start_db_instance(DBInstanceIdentifier='application')
    for i in range(21):
        api.create_db_snapshot(DBSnapshotIdentifier=f'backup-{i:02}', DBInstanceIdentifier='application', Tags=[{'Key':'snapshot','Value':'explicit'}])
    doc = api.describe_db_snapshots(DBSnapshotIdentifier='backup-00')['DBSnapshots'][0]
    assert doc['TagList'] == [{'Key':'snapshot','Value':'explicit'}]
    api.add_tags_to_resource(ResourceName=doc['DBSnapshotArn'], Tags=[{'Key':'owner','Value':'snapshot'}])
    api.remove_tags_from_resource(ResourceName=doc['DBSnapshotArn'], TagKeys=['snapshot'])
    assert api.list_tags_for_resource(ResourceName=doc['DBSnapshotArn'])['TagList'] == [{'Key':'owner','Value':'snapshot'}]
    assert api.describe_db_snapshot_attributes(DBSnapshotIdentifier='backup-00')['DBSnapshotAttributesResult']['DBSnapshotAttributes'] == [{'AttributeName':'restore','AttributeValues':[]}]
    shared = api.modify_db_snapshot_attribute(DBSnapshotIdentifier='backup-00', AttributeName='restore', ValuesToAdd=['all'])
    assert shared['DBSnapshotAttributesResult']['DBSnapshotAttributes'] == [{'AttributeName':'restore','AttributeValues':['all']}]
    private = api.modify_db_snapshot_attribute(DBSnapshotIdentifier='backup-00', AttributeName='restore', ValuesToRemove=['all'])
    assert private['DBSnapshotAttributesResult']['DBSnapshotAttributes'] == [{'AttributeName':'restore','AttributeValues':[]}]
    error('DBSnapshotAlreadyExists', api.create_db_snapshot, DBSnapshotIdentifier='BACKUP-00', DBInstanceIdentifier='application')
    error('DBSnapshotNotFound', api.describe_db_snapshots, DBSnapshotIdentifier='missing')
    error('DBSnapshotNotFound', api.delete_db_snapshot, DBSnapshotIdentifier='missing')
    for isolated in [client(endpoint, region='eu-west-1'), client(endpoint, account='111111111111')]:
        assert isolated.describe_db_snapshots()['DBSnapshots'] == []
        error('DBSnapshotNotFound', isolated.delete_db_snapshot, DBSnapshotIdentifier='backup-00')
    page = api.describe_db_snapshots(MaxRecords=20, DBInstanceIdentifier=instance['DBInstanceArn'])
    assert len(page['DBSnapshots']) == 20 and page['Marker']
    assert len(api.describe_db_snapshots(MaxRecords=20, DBInstanceIdentifier=instance['DBInstanceArn'], Marker=page['Marker'])['DBSnapshots']) == 1
    error('InvalidParameterValue', api.describe_db_snapshots, Marker=page['Marker'], SnapshotType='automated')
    error('InvalidParameterValue', api.describe_db_snapshots, MaxRecords=19)
    error('InvalidParameterValue', api.describe_db_snapshots, Filters=[{'Name':'unknown','Values':['x']}])
    for kind in ['automated','public','shared','awsbackup']:
        assert api.describe_db_snapshots(SnapshotType=kind)['DBSnapshots'] == []
    assert len(api.describe_db_snapshots(DbiResourceId=instance['DbiResourceId'])['DBSnapshots']) == 21
    for name, value in [('db-snapshot-id',doc['DBSnapshotArn']),('db-instance-id',instance['DBInstanceArn']),('dbi-resource-id',instance['DbiResourceId']),('engine','postgres'),('snapshot-type','manual')]:
        found = api.describe_db_snapshots(Filters=[{'Name':name,'Values':[value]}])['DBSnapshots']
        assert len(found) == (1 if name == 'db-snapshot-id' else 21)
    assert api.describe_db_snapshots(Filters=[{'Name':'engine','Values':['Postgres']}])['DBSnapshots'] == []
    for name in ['default', 'x'*255]:
        api.create_db_snapshot(DBSnapshotIdentifier=name, DBInstanceIdentifier='application')
        api.delete_db_snapshot(DBSnapshotIdentifier=name)
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    for doc in api.describe_db_snapshots()['DBSnapshots']:
        api.delete_db_snapshot(DBSnapshotIdentifier=doc['DBSnapshotIdentifier'])
    assert not list(state.with_suffix('.rds').glob('*/backup'))


def test_published_backup_is_never_recaptured_and_corruption_fails_visibly(emulator, postgres, tmp_path):
    process, endpoint, state = start(emulator, postgres)
    api = client(endpoint); instance = create(api)
    sql(postgres, instance, state, "CREATE TABLE saved (value text); INSERT INTO saved VALUES ('before');")
    api.create_db_snapshot(DBSnapshotIdentifier='published', DBInstanceIdentifier='application')
    backup = archive(state, 'published'); manifest = (backup/'backup_manifest').read_bytes()
    sql(postgres, instance, state, "UPDATE saved SET value='after';")
    update(state, 'published', lambda doc: doc.update(Status='creating', PercentProgress=0))
    error('InvalidDBInstanceState', api.delete_db_instance, DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    error('InvalidDBInstanceState', api.stop_db_instance, DBInstanceIdentifier='application')
    error('InvalidDBSnapshotState', api.delete_db_snapshot, DBSnapshotIdentifier='published')
    process.kill(); process.wait(timeout=15)
    process, _, _ = start(emulator, postgres)
    assert api.describe_db_snapshots()['DBSnapshots'][0]['Status'] == 'available'
    assert (backup/'backup_manifest').read_bytes() == manifest
    assert restore_sql(postgres, backup, tmp_path/'restored', 'SELECT value FROM saved;') == 'before'
    process.kill(); process.wait(timeout=15)
    (backup/'global/pg_control').write_bytes(b'broken')
    update(state, 'published', lambda doc: doc.update(Status='creating'))
    process, _, _ = start(emulator, postgres)
    assert api.describe_db_snapshots()['DBSnapshots'][0]['Status'] == 'failed'
    assert (backup/'global/pg_control').read_bytes() == b'broken'
    assert sql(postgres, instance, state, 'SELECT value FROM saved;') == 'after'
    api.delete_db_snapshot(DBSnapshotIdentifier='published')
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)


def test_interrupted_capture_and_deletion_recover(emulator, postgres, tmp_path):
    tools = tmp_path/'tools'; tools.mkdir()
    def proxy(tool):
        path = tools/tool.name
        path.write_text('#!/usr/bin/env python3\nimport os,sys\nos.execv('+repr(str(tool))+', ['+repr(str(tool))+', *sys.argv[1:]])\n')
        path.chmod(0o755)
    for tool in postgres.iterdir(): proxy(tool)
    marker = tmp_path/'capture.pid'
    wrapper = tools/'pg_verifybackup'; wrapper.unlink()
    wrapper.write_text('#!/usr/bin/env python3\nimport os,time\nfrom pathlib import Path\nPath('+repr(str(marker))+').write_text(str(os.getpid()))\ntime.sleep(120)\n')
    wrapper.chmod(0o755)
    process, endpoint, state = start(emulator, tools)
    api = client(endpoint); instance = create(api)
    sql(postgres, instance, state, "CREATE TABLE saved (value text); INSERT INTO saved VALUES ('durable');")
    failure = []
    def capture():
        try: api.create_db_snapshot(DBSnapshotIdentifier='interrupted', DBInstanceIdentifier='application')
        except Exception as exc: failure.append(exc)
    thread = threading.Thread(target=capture); thread.start()
    try:
        deadline = time.monotonic()+20
        while not marker.exists():
            assert time.monotonic() < deadline
            time.sleep(.05)
        assert document(state,'interrupted')['Status'] == 'creating'
        process.kill(); process.wait(timeout=15)
    finally:
        if marker.exists():
            try: os.kill(int(marker.read_text()), signal.SIGKILL)
            except ProcessLookupError: pass
        thread.join(timeout=15)
    assert not thread.is_alive() and failure
    proxy(postgres/'pg_verifybackup')
    process, _, _ = start(emulator, tools)
    doc = api.describe_db_snapshots()['DBSnapshots'][0]
    assert doc['Status'] == 'available'
    backup = archive(state,'interrupted')
    assert not backup.with_name('backup.partial').exists()
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    assert restore_sql(postgres, backup, tmp_path/'restored', 'SELECT value FROM saved;') == 'durable'
    process.kill(); process.wait(timeout=15)
    update(state, 'interrupted', lambda doc: doc.update(Status='deleting'))
    start(emulator, tools)
    assert not backup.parent.exists() and api.describe_db_snapshots()['DBSnapshots'] == []


def test_capture_failure_preserves_source_and_original_source_identity(emulator, postgres, tmp_path):
    tools = tmp_path/'tools'; tools.mkdir()
    for tool in postgres.iterdir():
        path = tools/tool.name
        path.write_text('#!/usr/bin/env python3\nimport os,sys\nos.execv('+repr(str(tool))+', ['+repr(str(tool))+', *sys.argv[1:]])\n')
        path.chmod(0o755)
    (tools/'pg_basebackup').unlink()
    process, endpoint, state = start(emulator, tools)
    api = client(endpoint); instance = create(api)
    sql(postgres, instance, state, "CREATE TABLE saved (value text); INSERT INTO saved VALUES ('original');")
    error('InternalError', api.create_db_snapshot, DBSnapshotIdentifier='failed', DBInstanceIdentifier='application')
    assert api.describe_db_snapshots()['DBSnapshots'][0]['Status'] == 'failed'
    assert sql(postgres, instance, state, 'SELECT value FROM saved;') == 'original'
    api.delete_db_snapshot(DBSnapshotIdentifier='failed')
    process.kill(); process.wait(timeout=15)
    process, _, _ = start(emulator, postgres)
    api.create_db_snapshot(DBSnapshotIdentifier='old-source', DBInstanceIdentifier='application')
    backup = archive(state,'old-source'); saved_manifest = (backup/'backup_manifest').read_bytes()
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    replacement = create(api)
    sql(postgres, replacement, state, "CREATE TABLE saved (value text); INSERT INTO saved VALUES ('replacement');")
    process.kill(); process.wait(timeout=15)
    backup.rename(backup.with_name('held'))
    update(state, 'old-source', lambda doc: doc.update(Status='creating', PercentProgress=0))
    start(emulator, postgres)
    assert api.describe_db_snapshots()['DBSnapshots'][0]['Status'] == 'failed'
    assert not backup.exists()
    assert (backup.with_name('held')/'backup_manifest').read_bytes() == saved_manifest
    assert sql(postgres, replacement, state, 'SELECT value FROM saved;') == 'replacement'
    api.delete_db_snapshot(DBSnapshotIdentifier='old-source')
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
