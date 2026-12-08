"""RDS native storage, WAL, reader copies and backups remain encrypted at rest."""
import os
import sqlite3
import json
from pathlib import Path

import pytest

from test_discovered_logs import services, until
from test_rds import client,error
from test_rds_instances import postgres,create as instance,sql
from test_rds_clusters import create as cluster
from test_rds_members import create as member
from test_rds_cluster_snapshots import snapshot,restore as restore_cluster,available
from test_rds_restore import restore as restore_instance

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS')!='1',reason='Requires native PostgreSQL')


def start(services,postgres):
    cryptfs=os.environ.get('AWS_MOCK_CACHE_CRYPTFS')
    if not cryptfs:pytest.skip('Set AWS_MOCK_CACHE_CRYPTFS; install gocryptfs and FUSE')
    return services('rds','--postgres-bin',str(postgres),'--storage-cryptfs',str(Path(cryptfs).resolve()))


def address(doc):
    return {'Endpoint':{'Address':doc['Endpoint'],'Port':doc['Port']}} if isinstance(doc['Endpoint'],str) else doc


def saved(state,kind,name):
    with sqlite3.connect(state) as db:
        return json.loads(db.execute('SELECT document FROM rds_resources WHERE kind=? AND name=?',[kind,name]).fetchone()[0])


def no_plaintext(state,payload):
    for root in [state.with_suffix('.rds'),state.with_suffix('.rds-cipher'),state.with_suffix('.rds-logs')]:
        for path in root.rglob('*'):
            if path.is_file():assert payload not in path.read_bytes(),path
    assert state.with_suffix('.rds-cipher').is_dir()
    assert state.with_suffix('.rds-key').stat().st_mode & 0o777 == 0o600


@pytest.mark.parametrize('kind',['instance','cluster'])
def test_encrypted_sql_snapshots_copy_restore_and_crash(services,postgres,kind):
    process,url,state=start(services,postgres);api=client(url)
    target=(cluster if kind=='cluster' else instance)(api,StorageEncrypted=True)
    if kind=='cluster':
        member(api,StorageEncrypted=True);reader=member(api,'reader',StorageEncrypted=True)
        assert reader['StorageEncrypted']
        error('InvalidParameterCombination',api.create_db_instance,DBInstanceIdentifier='wrong-encryption',DBClusterIdentifier='application',
              DBInstanceClass='db.t3.medium',Engine='aurora-postgresql',StorageEncrypted=False)
    payload='rds-encrypted-payload-73cb47b6a90c'
    sql(postgres,address(target),state,f"CREATE TABLE saved(value text); INSERT INTO saved VALUES('{payload}')")
    if kind=='cluster':
        until(lambda:sql(postgres,reader,state,"SELECT to_regclass('saved') IS NOT NULL")=='t')
        until(lambda:sql(postgres,reader,state,'SELECT value FROM saved')==payload)
        backup=snapshot(api)
        api.copy_db_cluster_snapshot(SourceDBClusterSnapshotIdentifier='backup',TargetDBClusterSnapshotIdentifier='copy')
        copy=available(api,'copy')
    else:
        backup=api.create_db_snapshot(DBInstanceIdentifier='application',DBSnapshotIdentifier='backup')['DBSnapshot']
        api.copy_db_snapshot(SourceDBSnapshotIdentifier='backup',TargetDBSnapshotIdentifier='copy')
        copy=until(lambda:next((doc for doc in api.describe_db_snapshots()['DBSnapshots'] if doc['DBSnapshotIdentifier']=='copy' and doc['Status']=='available'),None))
    assert backup['StorageEncrypted' if kind=='cluster' else 'Encrypted']
    assert copy['StorageEncrypted' if kind=='cluster' else 'Encrypted']
    node=saved(state,'cluster' if kind=='cluster' else 'db','application')
    assert not (state.with_suffix('.rds')/node['Local']['Id']).exists()
    assert (state.with_suffix('.rds-secure')/node['Local']['Id']/'pgdata'/'PG_VERSION').exists()
    if kind=='cluster':assert list((state.with_suffix('.rds-secure')/node['Local']['Id']).glob('reader-*/pgdata/PG_VERSION'))
    no_plaintext(state,payload.encode())
    process.kill();process.wait(timeout=15);process,_,_=start(services,postgres)
    assert sql(postgres,address(target),state,'SELECT value FROM saved')==payload
    restore=(lambda:restore_cluster(api,source='copy')) if kind=='cluster' else (lambda:restore_instance(api,snapshot='copy'))
    recovered=restore();assert recovered['StorageEncrypted']
    assert sql(postgres,address(recovered),state,'SELECT value FROM saved')==payload
    if kind=='cluster':
        member(api,'restored-writer',cluster='restored');restored_reader=member(api,'restored-reader',cluster='restored')
        assert restored_reader['StorageEncrypted']
        assert sql(postgres,restored_reader,state,'SELECT value FROM saved')==payload
        for name in ['reader','writer','restored-reader','restored-writer']:api.delete_db_instance(DBInstanceIdentifier=name)
        for name in ['application','restored']:api.delete_db_cluster(DBClusterIdentifier=name,SkipFinalSnapshot=True)
        for name in ['backup','copy']:api.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier=name)
    else:
        for name in ['application','restored']:api.delete_db_instance(DBInstanceIdentifier=name,SkipFinalSnapshot=True)
        for name in ['backup','copy']:api.delete_db_snapshot(DBSnapshotIdentifier=name)
    no_plaintext(state,payload.encode())
    process.terminate();process.wait(timeout=20)
    assert not any(state.with_suffix('.rds-secure').iterdir())


def test_encrypted_final_snapshot_and_retained_backup_restore(services,postgres):
    from test_rds_cluster_backups import wait_deleted,restore
    process,url,state=start(services,postgres);api=client(url)
    target=api.create_db_cluster(DBClusterIdentifier='application',Engine='aurora-postgresql',EngineVersion='16',
        MasterUsername='developer',MasterUserPassword="local'pass\\word1",DatabaseName='app',StorageEncrypted=True,BackupRetentionPeriod=7)['DBCluster']
    payload='encrypted-retained-backup-98edfc26'
    sql(postgres,address(target),state,f"CREATE TABLE saved(value text); INSERT INTO saved VALUES('{payload}')")
    api.delete_db_cluster(DBClusterIdentifier='application',FinalDBSnapshotIdentifier='final',DeleteAutomatedBackups=False)
    wait_deleted(api);backup=available(api,'final');assert backup['StorageEncrypted']
    retained=api.describe_db_cluster_automated_backups()['DBClusterAutomatedBackups'][0]
    assert retained['StorageEncrypted']
    process.terminate();process.wait(timeout=20);start(services,postgres)
    recovered=restore(api,SourceDbClusterResourceId=target['DbClusterResourceId'],UseLatestRestorableTime=True)
    assert recovered['StorageEncrypted']
    assert sql(postgres,address(recovered),state,'SELECT value FROM saved')==payload
    final=restore_cluster(api,name='from-final',source='final');assert final['StorageEncrypted']
    assert sql(postgres,address(final),state,'SELECT value FROM saved')==payload
    no_plaintext(state,payload.encode())
    for name in ['restored','from-final']:api.delete_db_cluster(DBClusterIdentifier=name,SkipFinalSnapshot=True)
    api.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier='final')
    api.delete_db_cluster_automated_backup(DbClusterResourceId=target['DbClusterResourceId'])


def test_missing_encryption_key_refuses_start_without_replacing_data(emulator,postgres):
    cryptfs=os.environ.get('AWS_MOCK_CACHE_CRYPTFS')
    if not cryptfs:pytest.skip('Set AWS_MOCK_CACHE_CRYPTFS')
    process,url,state=emulator('--postgres-bin',str(postgres),'--storage-cryptfs',cryptfs,executable=os.environ.get('AWS_MOCK_RDS_BINARY'))
    api=client(url);target=instance(api,StorageEncrypted=True)
    sql(postgres,target,state,"CREATE TABLE saved(value text); INSERT INTO saved VALUES('retained')")
    process.terminate();process.wait(timeout=20)
    key=state.with_suffix('.rds-key');saved_key=state.with_suffix('.saved-key');key.rename(saved_key)
    try:
        with pytest.raises(AssertionError,match='key is missing'):emulator(executable=os.environ.get('AWS_MOCK_RDS_BINARY'))
        assert not key.exists()
    finally:saved_key.rename(key)
    emulator(executable=os.environ.get('AWS_MOCK_RDS_BINARY'))
    assert sql(postgres,target,state,'SELECT value FROM saved')=='retained'
    api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)


def test_missing_runtime_is_actionable_and_does_not_block_plain_databases(services,postgres):
    _,url,state=services('rds','--postgres-bin',str(postgres),'--storage-cryptfs','/does-not-exist/gocryptfs')
    api=client(url)
    failure=error('InternalError',api.create_db_instance,DBInstanceIdentifier='encrypted',DBInstanceClass='db.t3.micro',Engine='postgres',
                  EngineVersion='16',MasterUsername='developer',MasterUserPassword='local-password1',StorageEncrypted=True)
    assert 'install gocryptfs and FUSE' in failure['Error']['Message']
    assert not api.describe_db_instances()['DBInstances']
    target=instance(api)
    payload='unencrypted-control-c392e8bb'
    sql(postgres,target,state,f"CREATE TABLE saved(value text); INSERT INTO saved VALUES('{payload}')")
    # Verify the absence check can detect an actual plaintext WAL record.
    assert any(payload.encode() in path.read_bytes() for path in state.with_suffix('.rds').rglob('*') if path.is_file())
    api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)


def test_encrypted_log_archive_survives_database_deletion_and_restart(services,postgres):
    from test_rds_logs import warning
    from test_discovered_logs import events
    from test_sns import client as service_client
    _,url,_=services('logs');logs=service_client(url,'logs')
    process,url,state=start(services,postgres);api=client(url)
    target=instance(api,StorageEncrypted=True)
    group='/aws/rds/instance/application/postgresql'
    warning(postgres,target,state,'before-encrypted-log-archive')
    until(lambda:any('before-encrypted-log-archive' in event['message'] for event in events(logs,group)))
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_checkpoint BEFORE UPDATE OF offset ON rds_log_sources BEGIN SELECT RAISE(FAIL,'injected checkpoint failure'); END")
    payload='pending-encrypted-log-archive-58210e'
    warning(postgres,target,state,payload)
    node=saved(state,'db','application')
    api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)
    archive=state.with_suffix('.rds-secure')/'logs'/(node['Local']['Id']+'.log')
    assert payload in archive.read_text()
    assert not (archive.parent.parent/node['Local']['Id']).exists()
    no_plaintext(state,payload.encode())
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(state) as db:db.execute('DROP TRIGGER fail_checkpoint')
    start(services,postgres)
    until(lambda:any(payload in event['message'] for event in events(logs,group)))
    until(lambda:not archive.exists())
