"""Recovery windows remain durable when the source is stopped or loses its primary data."""
import json
import os
import shutil
import sqlite3
from datetime import datetime, timedelta, timezone

import pytest
from test_discovered_logs import services, until
from test_rds import client, error
from test_rds_instances import postgres, create, sql
from test_rds_clusters import create as cluster
from test_rds_history import address, document, ready, restore

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS')!='1',reason='Requires native PostgreSQL')


def source(services,postgres,kind):
    process,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    doc=create(api) if kind=='instance' else cluster(api)
    field='DBInstanceIdentifier' if kind=='instance' else 'DBClusterIdentifier'
    (api.modify_db_instance if kind=='instance' else api.modify_db_cluster)(**{field:'application'},BackupRetentionPeriod=1,ApplyImmediately=True)
    return process,api,state,doc,field


def current(api,kind):
    return (api.describe_db_instances(DBInstanceIdentifier='application')['DBInstances'][0] if kind=='instance'
            else api.describe_db_clusters(DBClusterIdentifier='application')['DBClusters'][0])


def original(kind):
    return {'SourceDBInstanceIdentifier':'application'} if kind=='instance' else {'SourceDBClusterIdentifier':'application'}


@pytest.mark.parametrize('kind',['instance','cluster'])
def test_stopped_source_restores_history_and_latest_without_starting(services,postgres,kind):
    process,api,state,doc,field=source(services,postgres,kind)
    sql(postgres,address(doc),state,"CREATE TABLE saved(value text); INSERT INTO saved VALUES('before')")
    when=datetime.now(timezone.utc)
    sql(postgres,address(doc),state,"INSERT INTO saved VALUES('after')")
    (api.stop_db_instance if kind=='instance' else api.stop_db_cluster)(**{field:'application'})
    historical=restore(api,'historical',kind,when,**original(kind))
    assert sql(postgres,address(historical),state,'SELECT value FROM saved')=='before'
    latest=current(api,kind)['LatestRestorableTime']
    recovered=restore(api,'latest',kind,latest,**original(kind))
    assert sql(postgres,address(recovered),state,'SELECT count(*) FROM saved')=='2'
    assert current(api,kind)['LatestRestorableTime']==latest
    assert current(api,kind)['DBInstanceStatus' if kind=='instance' else 'Status']=='stopped'
    root=state.with_suffix('.rds')/document(state,kind)['Local']['Id']
    assert not (root/'pgdata/postmaster.pid').exists()
    process.kill();process.wait(timeout=15);services('rds','--postgres-bin',str(postgres))
    assert current(api,kind)['LatestRestorableTime']==latest
    future=latest+timedelta(seconds=1)
    error('InvalidParameterValue',restore,api=api,name='future',kind=kind,when=future,**original(kind))
    (api.start_db_instance if kind=='instance' else api.start_db_cluster)(**{field:'application'})
    sql(postgres,address(doc),state,"INSERT INTO saved VALUES('resumed')")
    (api.stop_db_instance if kind=='instance' else api.stop_db_cluster)(**{field:'application'})
    again=restore(api,'again',kind,when,**original(kind))
    assert sql(postgres,address(again),state,'SELECT value FROM saved')=='before'
    pauses=document(state,kind)['Local']['HistoryPauses']
    assert len(pauses)==2 and pauses[0].get('End') and 'End' not in pauses[1]
    for name in ['application','historical','latest','again']:
        (api.delete_db_instance if kind=='instance' else api.delete_db_cluster)(**{field:name},SkipFinalSnapshot=True)


@pytest.mark.parametrize('kind',['instance','cluster'])
@pytest.mark.parametrize('retained',[False,True])
def test_archived_history_survives_missing_primary_and_keeps_other_databases_running(services,postgres,kind,retained):
    process,api,state,doc,field=source(services,postgres,kind)
    other=create(api,name='healthy') if kind=='instance' else cluster(api,name='healthy')
    sql(postgres,address(doc),state,"CREATE TABLE saved(value text); INSERT INTO saved VALUES('durable')")
    when=datetime.now(timezone.utc)
    # Make the normal five-minute archive job due without slowing the test.
    baseline=document(state,kind)['Local']['History'][-1]['Id']
    with sqlite3.connect(state) as db:
        db.execute("UPDATE rds_resources SET document=json_set(document,'$.Local.HistoryLatestTime',?) WHERE name='application' AND kind=?",
                   [(when-timedelta(minutes=6)).isoformat(),'db' if kind=='instance' else 'cluster'])
    def archived():
        latest=current(api,kind).get('LatestRestorableTime')
        return latest if latest and latest>=when else None
    latest=until(archived,timeout=40)
    assert document(state,kind)['Local']['History'][-1]['Id']==baseline
    sql(postgres,address(doc),state,"INSERT INTO saved VALUES('after-the-published-window')")
    root=state.with_suffix('.rds')/document(state,kind)['Local']['Id']
    process.terminate();process.wait(timeout=30)
    shutil.rmtree(root/'pgdata')
    services('rds','--postgres-bin',str(postgres))
    broken=current(api,kind)
    assert broken['DBInstanceStatus' if kind=='instance' else 'Status']=='failed'
    assert broken['LatestRestorableTime']==latest
    if kind=='instance':
        backup=api.describe_db_instance_automated_backups(DbiResourceId=doc['DbiResourceId'])['DBInstanceAutomatedBackups'][0]
        assert backup['Status']=='active' and backup['RestoreWindow']['LatestTime']==latest
    assert not (root/'pgdata').exists()
    assert sql(postgres,address(other),state,'SELECT 42')=='42'
    restore_source=original(kind)
    if retained:
        (api.delete_db_instance if kind=='instance' else api.delete_db_cluster)(**{field:'application'},SkipFinalSnapshot=True,DeleteAutomatedBackups=False)
        until(lambda:not root.exists(),timeout=40)
        restore_source=({'SourceDbiResourceId':doc['DbiResourceId']} if kind=='instance' else {'SourceDbClusterResourceId':doc['DbClusterResourceId']})
    if kind=='instance':api.restore_db_instance_to_point_in_time(TargetDBInstanceIdentifier='recovered',UseLatestRestorableTime=True,**restore_source)
    else:api.restore_db_cluster_to_point_in_time(DBClusterIdentifier='recovered',UseLatestRestorableTime=True,**restore_source)
    recovered=ready(api,'recovered',kind)
    assert sql(postgres,address(recovered),state,'SELECT value FROM saved')=='durable'
    assert not (root/'pgdata').exists()
    error('InvalidParameterValue',restore,api=api,name='too-late',kind=kind,when=latest+timedelta(seconds=1),**restore_source)
    for name in (['healthy','recovered'] if retained else ['application','healthy','recovered']):
        (api.delete_db_instance if kind=='instance' else api.delete_db_cluster)(**{field:name},SkipFinalSnapshot=True)

    if retained:
        (api.delete_db_instance_automated_backup if kind=='instance' else api.delete_db_cluster_automated_backup)(**({'DbiResourceId':doc['DbiResourceId']} if kind=='instance' else {'DbClusterResourceId':doc['DbClusterResourceId']}))


@pytest.mark.parametrize('kind',['instance','cluster'])
def test_compressed_archives_preserve_legacy_recovery_and_stopped_retention_changes(services,postgres,kind):
    import gzip
    _,api,state,doc,field=source(services,postgres,kind)
    sql(postgres,address(doc),state,"CREATE TABLE saved(value text); INSERT INTO saved VALUES('legacy')")
    when=datetime.now(timezone.utc)
    (api.stop_db_instance if kind=='instance' else api.stop_db_cluster)(**{field:'application'})
    root=state.with_suffix('.rds')/document(state,kind)['Local']['Id']
    files=list((root/'wal').glob('*.gz'))
    assert files and sum(file.stat().st_size for file in files)<4*1024*1024
    # Archives produced by the previous release remain readable after upgrade.
    for file in files:
        file.with_suffix('').write_bytes(gzip.decompress(file.read_bytes()))
        file.unlink()
    recovered=restore(api,'legacy',kind,when,**original(kind))
    assert sql(postgres,address(recovered),state,'SELECT value FROM saved')=='legacy'
    change=api.modify_db_instance if kind=='instance' else api.modify_db_cluster
    change(**{field:'application'},BackupRetentionPeriod=0,ApplyImmediately=True)
    assert not (root/'wal').exists() and not (root/'history').exists()
    assert not current(api,kind).get('LatestRestorableTime')
    change(**{field:'application'},BackupRetentionPeriod=1,ApplyImmediately=True)
    if kind=='instance':
        assert api.describe_db_instance_automated_backups(DbiResourceId=doc['DbiResourceId'])['DBInstanceAutomatedBackups'][0]['Status']=='creating'
    expected='InvalidDBInstanceState' if kind=='instance' else 'InvalidDBClusterStateFault'
    error(expected,restore,api=api,name='unavailable',kind=kind,when=when,**original(kind))
    (api.start_db_instance if kind=='instance' else api.start_db_cluster)(**{field:'application'})
    until(lambda:current(api,kind).get('LatestRestorableTime'),timeout=40)
    assert sql(postgres,address(doc),state,'SELECT value FROM saved')=='legacy'
    for name in ['application','legacy']:
        (api.delete_db_instance if kind=='instance' else api.delete_db_cluster)(**{field:name},SkipFinalSnapshot=True)


@pytest.mark.parametrize('kind',['instance','cluster'])
def test_stop_checkpoint_failure_keeps_source_running_and_window_honest(services,postgres,kind):
    _,api,state,doc,field=source(services,postgres,kind)
    sql(postgres,address(doc),state,"CREATE TABLE saved(value text); INSERT INTO saved VALUES('before')")
    previous=current(api,kind)['LatestRestorableTime']
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_checkpoint BEFORE UPDATE ON rds_resources WHEN NEW.name='application' AND json_extract(NEW.document,'$.Local.HistoryLatestTime') != json_extract(OLD.document,'$.Local.HistoryLatestTime') BEGIN SELECT RAISE(ABORT,'injected archive checkpoint failure'); END")
    stop=api.stop_db_instance if kind=='instance' else api.stop_db_cluster
    error('InternalError',stop,**{field:'application'})
    assert current(api,kind)['LatestRestorableTime']==previous
    assert not document(state,kind)['Local'].get('HistoryPauses')
    assert sql(postgres,address(doc),state,'SELECT value FROM saved')=='before'
    with sqlite3.connect(state) as db:db.execute('DROP TRIGGER fail_checkpoint')
    stop(**{field:'application'})
    latest=current(api,kind)['LatestRestorableTime']
    assert latest>previous
    recovered=restore(api,'recovered',kind,latest,**original(kind))
    assert sql(postgres,address(recovered),state,'SELECT value FROM saved')=='before'
    for name in ['application','recovered']:
        (api.delete_db_instance if kind=='instance' else api.delete_db_cluster)(**{field:name},SkipFinalSnapshot=True)


@pytest.mark.parametrize('kind',['instance','cluster'])
def test_encrypted_history_recovers_after_primary_files_are_lost(services,postgres,kind):
    from pathlib import Path
    from test_rds_encryption import no_plaintext
    postgres=Path(os.environ.get('AWS_MOCK_POSTGRES17_BIN','.tools/postgres17/bin')).resolve()
    cryptfs=os.environ.get('AWS_MOCK_CACHE_CRYPTFS')
    if not cryptfs or not (postgres/'postgres').is_file():pytest.skip('Install PostgreSQL 17 and gocryptfs; set AWS_MOCK_CACHE_CRYPTFS')
    args=['--postgres-bin',str(postgres),'--storage-cryptfs',cryptfs]
    process,url,state=services('rds',*args);api=client(url)
    common=dict(EngineVersion='17',MasterUsername='developer',MasterUserPassword="local'pass\\word1",BackupRetentionPeriod=1,StorageEncrypted=True)
    if kind=='instance':
        doc=api.create_db_instance(DBInstanceIdentifier='application',Engine='postgres',DBName='app',DBInstanceClass='db.t3.micro',**common)['DBInstance']
    else:
        doc=api.create_db_cluster(DBClusterIdentifier='application',Engine='aurora-postgresql',DatabaseName='app',**common)['DBCluster']
    field='DBInstanceIdentifier' if kind=='instance' else 'DBClusterIdentifier'
    payload='encrypted-offline-recovery-c8a172'
    sql(postgres,address(doc),state,f"CREATE TABLE saved(value text); INSERT INTO saved VALUES('{payload}')")
    when=datetime.now(timezone.utc)
    sql(postgres,address(doc),state,"INSERT INTO saved VALUES('later')")
    (api.stop_db_instance if kind=='instance' else api.stop_db_cluster)(**{field:'application'})
    root=state.with_suffix('.rds-secure')/document(state,kind)['Local']['Id']
    shutil.rmtree(root/'pgdata')
    process.terminate();process.wait(timeout=30)
    # Simulate a start accepted before a crash, followed by missing native data.
    with sqlite3.connect(state) as db:
        key='DBInstanceStatus' if kind=='instance' else 'Status'
        db.execute(f"UPDATE rds_resources SET document=json_set(document,'$.{key}','starting') WHERE name='application' AND kind=?",
                   ['db' if kind=='instance' else 'cluster'])
    services('rds',*args)
    assert current(api,kind)[key]=='failed'
    recovered=restore(api,'recovered',kind,when,**original(kind))
    assert recovered['StorageEncrypted']
    assert sql(postgres,address(recovered),state,'SELECT value FROM saved')==payload
    assert not (root/'pgdata').exists()
    no_plaintext(state,payload.encode())
    for name in ['application','recovered']:
        (api.delete_db_instance if kind=='instance' else api.delete_db_cluster)(**{field:name},SkipFinalSnapshot=True)


@pytest.mark.parametrize('kind',['instance','cluster'])
def test_corrupt_wal_never_publishes_an_incomplete_restore(services,postgres,kind):
    _,api,state,doc,field=source(services,postgres,kind)
    sql(postgres,address(doc),state,"CREATE TABLE saved(value text); INSERT INTO saved VALUES('before')")
    when=datetime.now(timezone.utc)
    sql(postgres,address(doc),state,"INSERT INTO saved VALUES('after')")
    (api.stop_db_instance if kind=='instance' else api.stop_db_cluster)(**{field:'application'})
    root=state.with_suffix('.rds')/document(state,kind)['Local']['Id']
    start=document(state,kind)['Local']['History'][0]['StartWal']
    archives={p:p.read_bytes() for p in (root/'wal').glob('*.gz') if len(p.stem)==24 and p.stem>start}
    assert archives
    for path in archives:path.write_bytes(b'broken compressed WAL')
    if kind=='instance':api.restore_db_instance_to_point_in_time(TargetDBInstanceIdentifier='broken',RestoreTime=when,**original(kind))
    else:api.restore_db_cluster_to_point_in_time(DBClusterIdentifier='broken',RestoreToTime=when,**original(kind))
    def failed():
        doc=(api.describe_db_instances(DBInstanceIdentifier='broken')['DBInstances'][0] if kind=='instance'
             else api.describe_db_clusters(DBClusterIdentifier='broken')['DBClusters'][0])
        status=doc['DBInstanceStatus' if kind=='instance' else 'Status']
        assert status!='available'
        return status=='failed'
    until(failed,timeout=40)
    (api.delete_db_instance if kind=='instance' else api.delete_db_cluster)(**{field:'broken'},SkipFinalSnapshot=True)
    for path,contents in archives.items():path.write_bytes(contents)
    recovered=restore(api,'recovered',kind,when,**original(kind))
    assert sql(postgres,address(recovered),state,'SELECT value FROM saved')=='before'
    for name in ['application','recovered']:
        (api.delete_db_instance if kind=='instance' else api.delete_db_cluster)(**{field:name},SkipFinalSnapshot=True)
