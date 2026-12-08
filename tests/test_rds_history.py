"""Historical native WAL replay must exclude commits after the requested timestamp."""
import json
import os
import sqlite3
from datetime import datetime,timezone

import pytest

from test_discovered_logs import services,until
from test_rds import client
from test_rds_instances import postgres,create,sql
from test_rds_clusters import create as cluster
from test_rds_members import create as member

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS')!='1',reason='Requires native PostgreSQL')


def ready(api,name,kind):
    if kind=='cluster':
        def check():
            doc=api.describe_db_clusters(DBClusterIdentifier=name)['DBClusters'][0]
            return doc if doc['Status']=='available' else None
    else:
        def check():
            doc=api.describe_db_instances(DBInstanceIdentifier=name)['DBInstances'][0]
            return doc if doc['DBInstanceStatus']=='available' else None
    return until(check,timeout=40)


def address(doc):
    return {'Endpoint':{'Address':doc['Endpoint'],'Port':doc['Port']}} if isinstance(doc['Endpoint'],str) else doc


def restore(api,name,kind,when,**kwargs):
    if kind=='cluster':
        api.restore_db_cluster_to_point_in_time(DBClusterIdentifier=name,RestoreToTime=when,**kwargs)
    else:
        api.restore_db_instance_to_point_in_time(TargetDBInstanceIdentifier=name,RestoreTime=when,**kwargs)
    return ready(api,name,kind)


@pytest.mark.parametrize('kind',['instance','cluster'])
def test_history_excludes_later_commits_and_handles_idle_time(services,postgres,kind):
    process,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    source=(create(api) if kind=='instance' else cluster(api))
    change=api.modify_db_instance if kind=='instance' else api.modify_db_cluster
    source_field='DBInstanceIdentifier' if kind=='instance' else 'DBClusterIdentifier'
    change(**{source_field:'application'},BackupRetentionPeriod=7,ApplyImmediately=True)
    sql(postgres,address(source),state,"CREATE TABLE history(value text); INSERT INTO history VALUES('before')")
    when=datetime.now(timezone.utc)
    sql(postgres,address(source),state,"INSERT INTO history VALUES('after')")
    original={'SourceDBInstanceIdentifier':'application'} if kind=='instance' else {'SourceDBClusterIdentifier':'application'}
    historical=restore(api,'historical',kind,when,**original)
    assert sql(postgres,address(historical),state,'SELECT value FROM history')=='before'
    change(**{source_field:'historical'},BackupRetentionPeriod=1,ApplyImmediately=True)
    assert sql(postgres,address(source),state,'SELECT count(*) FROM history')=='2'
    # No application transaction follows this target. An internal WAL marker
    # must still let PostgreSQL prove the requested time has been reached.
    idle=datetime.now(timezone.utc)
    idle_restore=restore(api,'idle',kind,idle,**original)
    assert sql(postgres,address(idle_restore),state,'SELECT count(*) FROM history')=='2'
    process.kill();process.wait(timeout=15);services('rds','--postgres-bin',str(postgres))
    assert sql(postgres,address(historical),state,'SELECT value FROM history')=='before'
    sql(postgres,address(historical),state,"INSERT INTO history VALUES('independent')")
    for name in ['application','historical','idle']:
        (api.delete_db_instance if kind=='instance' else api.delete_db_cluster)(**{source_field:name},SkipFinalSnapshot=True)


@pytest.mark.parametrize('kind,encrypted',[('instance',False),('cluster',False),('instance',True),('cluster',True)])
def test_history_survives_promotion_and_source_deletion(services,postgres,kind,encrypted):
    from pathlib import Path
    from test_rds_encryption import no_plaintext
    major='17' if encrypted else '16'
    if encrypted:
        postgres=Path(os.environ.get('AWS_MOCK_POSTGRES17_BIN','.tools/postgres17/bin')).resolve()
        if not (postgres/'postgres').is_file():pytest.skip('Set AWS_MOCK_POSTGRES17_BIN')
    args=['--postgres-bin',str(postgres)]
    if encrypted:
        cryptfs=os.environ.get('AWS_MOCK_CACHE_CRYPTFS')
        if not cryptfs:pytest.skip('Install gocryptfs and FUSE; set AWS_MOCK_CACHE_CRYPTFS')
        args+=['--storage-cryptfs',cryptfs]
    _,url,state=services('rds',*args);api=client(url)
    common=dict(EngineVersion=major,MasterUsername='developer',MasterUserPassword="local'pass\\word1",
                BackupRetentionPeriod=7,StorageEncrypted=encrypted)
    if kind=='instance':
        source=api.create_db_instance(DBInstanceIdentifier='application',Engine='postgres',DBName='app',
                                      DBInstanceClass='db.t3.micro',AllocatedStorage=20,MultiAZ=True,**common)['DBInstance']
    else:
        source=api.create_db_cluster(DBClusterIdentifier='application',Engine='aurora-postgresql',DatabaseName='app',**common)['DBCluster']
        member(api);member(api,'reader')
    payload='history-private-41bf95'
    sql(postgres,address(source),state,f"CREATE TABLE history(value text); INSERT INTO history VALUES('{payload}')")
    before=datetime.now(timezone.utc)
    if kind=='instance':api.reboot_db_instance(DBInstanceIdentifier='application',ForceFailover=True)
    else:api.failover_db_cluster(DBClusterIdentifier='application',TargetDBInstanceIdentifier='reader')
    sql(postgres,address(source),state,"INSERT INTO history VALUES('after-promotion')")
    after=datetime.now(timezone.utc)
    sql(postgres,address(source),state,"INSERT INTO history VALUES('after-target')")
    source_field='DBInstanceIdentifier' if kind=='instance' else 'DBClusterIdentifier'
    source_id='DbiResourceId' if kind=='instance' else 'DbClusterResourceId'
    if kind=='cluster':
        for name in ['writer','reader']:api.delete_db_instance(DBInstanceIdentifier=name)
    (api.delete_db_instance if kind=='instance' else api.delete_db_cluster)(**{source_field:'application'},
        SkipFinalSnapshot=True,DeleteAutomatedBackups=False)
    describe=api.describe_db_instances if kind=='instance' else api.describe_db_clusters
    until(lambda:not describe()['DBInstances' if kind=='instance' else 'DBClusters'],timeout=40)
    original={'SourceDbiResourceId':source[source_id]} if kind=='instance' else {'SourceDbClusterResourceId':source[source_id]}
    old=restore(api,'before',kind,before,**original)
    recent=restore(api,'after',kind,after,**original)
    assert sql(postgres,address(old),state,'SELECT value FROM history')==payload
    assert sql(postgres,address(recent),state,'SELECT count(*) FROM history')=='2'
    if kind=='instance':api.restore_db_instance_to_point_in_time(TargetDBInstanceIdentifier='latest',UseLatestRestorableTime=True,**original)
    else:api.restore_db_cluster_to_point_in_time(DBClusterIdentifier='latest',UseLatestRestorableTime=True,**original)
    latest=ready(api,'latest',kind)
    assert sql(postgres,address(latest),state,'SELECT count(*) FROM history')=='3'
    if encrypted:no_plaintext(state,payload.encode())
    for name in ['before','after','latest']:
        (api.delete_db_instance if kind=='instance' else api.delete_db_cluster)(**{source_field:name},SkipFinalSnapshot=True)
    (api.delete_db_instance_automated_backup if kind=='instance' else api.delete_db_cluster_automated_backup)(**{source_id:source[source_id]})


def document(state,kind,name='application'):
    with sqlite3.connect(state) as db:
        return json.loads(db.execute('SELECT document FROM rds_resources WHERE kind=? AND name=?',
                                    ['db' if kind=='instance' else 'cluster',name]).fetchone()[0])


@pytest.mark.parametrize('kind',['instance','cluster'])
def test_history_rotates_prunes_and_restarts_after_retention_changes(services,postgres,kind):
    from datetime import timedelta
    process,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    source=create(api) if kind=='instance' else cluster(api)
    field='DBInstanceIdentifier' if kind=='instance' else 'DBClusterIdentifier'
    change=api.modify_db_instance if kind=='instance' else api.modify_db_cluster
    change(**{field:'application'},BackupRetentionPeriod=1,ApplyImmediately=True)
    root=state.with_suffix('.rds')/document(state,kind)['Local']['Id']
    sql(postgres,address(source),state,"CREATE TABLE history(value text); INSERT INTO history VALUES('kept')")
    # Age only the scheduling metadata, leaving native base backups intact.
    # Two daily rotations must retain one baseline before the retention boundary.
    for days in [3,2]:
        process.kill();process.wait(timeout=15)
        with sqlite3.connect(state) as db:
            doc=document(state,kind)
            doc['Local']['History'][-1]['Time']=(datetime.now(timezone.utc)-timedelta(days=days)).isoformat()
            db.execute('UPDATE rds_resources SET document=? WHERE kind=? AND name=?',
                       [json.dumps(doc),'db' if kind=='instance' else 'cluster','application'])
        old=doc['Local']['History'][-1]['Id']
        process,_,_=services('rds','--postgres-bin',str(postgres))
        until(lambda:document(state,kind)['Local']['History'][-1]['Id']!=old,timeout=40)
    history=document(state,kind)['Local']['History']
    assert len(history)==2
    assert {p.name for p in (root/'history').iterdir()}=={entry['Id'] for entry in history}
    # Verify actual WAL replay from the latest rotated backup.
    when=datetime.now(timezone.utc)
    sql(postgres,address(source),state,"INSERT INTO history VALUES('later')")
    original={'SourceDBInstanceIdentifier':'application'} if kind=='instance' else {'SourceDBClusterIdentifier':'application'}
    recovered=restore(api,'rotated',kind,when,BackupRetentionPeriod=0,**original)
    assert sql(postgres,address(recovered),state,'SELECT value FROM history')=='kept'
    change(**{field:'application'},BackupRetentionPeriod=0,ApplyImmediately=True)
    assert 'History' not in document(state,kind)['Local']
    assert not (root/'history').exists() and not (root/'wal').exists()
    sql(postgres,address(source),state,"INSERT INTO history VALUES('without-retention')")
    change(**{field:'application'},BackupRetentionPeriod=1,ApplyImmediately=True)
    fresh=document(state,kind)['Local']['History']
    assert len(fresh)==1 and fresh[0]['Id'] not in {entry['Id'] for entry in history}
    after=datetime.now(timezone.utc)
    sql(postgres,address(source),state,"INSERT INTO history VALUES('too-late')")
    recovered=restore(api,'reenabled',kind,after,BackupRetentionPeriod=0,**original)
    assert sql(postgres,address(recovered),state,'SELECT count(*) FROM history')=='3'
    from test_rds import error
    error('InvalidParameterValue',restore,api=api,name='expired',kind=kind,when=when,**original)
    for name in ['application','rotated','reenabled']:
        (api.delete_db_instance if kind=='instance' else api.delete_db_cluster)(**{field:name},SkipFinalSnapshot=True)


@pytest.mark.parametrize('kind',['instance','cluster'])
def test_history_retries_failed_publication_and_restore_cleanup(services,postgres,kind):
    from botocore.exceptions import ClientError
    process,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    source=create(api) if kind=='instance' else cluster(api)
    field='DBInstanceIdentifier' if kind=='instance' else 'DBClusterIdentifier'
    change=api.modify_db_instance if kind=='instance' else api.modify_db_cluster
    change(**{field:'application'},BackupRetentionPeriod=0,ApplyImmediately=True)
    root=state.with_suffix('.rds')/document(state,kind)['Local']['Id']
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_history BEFORE UPDATE ON rds_resources WHEN NEW.name='application' AND json_extract(NEW.document,'$.Local.History') IS NOT NULL BEGIN SELECT RAISE(ABORT,'injected history failure'); END")
    with pytest.raises(ClientError):change(**{field:'application'},BackupRetentionPeriod=1,ApplyImmediately=True)
    assert 'History' not in document(state,kind)['Local']
    assert list((root/'history').iterdir())
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(state) as db:db.execute('DROP TRIGGER fail_history')
    process,_,_=services('rds','--postgres-bin',str(postgres))
    until(lambda:document(state,kind)['Local'].get('History'),timeout=40)
    history=document(state,kind)['Local']['History']
    assert {p.name for p in (root/'history').iterdir()}=={entry['Id'] for entry in history}
    sql(postgres,address(source),state,"CREATE TABLE history(value text); INSERT INTO history VALUES('before')")
    when=datetime.now(timezone.utc)
    sql(postgres,address(source),state,"INSERT INTO history VALUES('after')")
    # Crash after the initialized checkpoint, before recovery-settings cleanup.
    # Retention=0 must still schedule cleanup on the next process start.
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_cleanup BEFORE UPDATE ON rds_resources WHEN NEW.name='recovered' AND json_extract(OLD.document,'$.Local.RestoreTime') IS NOT NULL AND json_extract(NEW.document,'$.Local.RestoreTime') IS NULL BEGIN SELECT RAISE(ABORT,'injected cleanup failure'); END")
    original={'SourceDBInstanceIdentifier':'application'} if kind=='instance' else {'SourceDBClusterIdentifier':'application'}
    recovered=restore(api,'recovered',kind,when,BackupRetentionPeriod=0,**original)
    assert sql(postgres,address(recovered),state,'SELECT value FROM history')=='before'
    sql(postgres,address(recovered),state,"INSERT INTO history VALUES('independent')")
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(state) as db:db.execute('DROP TRIGGER fail_cleanup')
    services('rds','--postgres-bin',str(postgres))
    until(lambda:'RestoreTime' not in document(state,kind,'recovered')['Local'],timeout=40)
    restored_root=state.with_suffix('.rds')/document(state,kind,'recovered')['Local']['Id']
    assert not (restored_root/'recovery-wal').exists()
    assert not (restored_root/'pgdata/postgresql.auto.conf').read_text()
    assert sql(postgres,address(recovered),state,'SELECT value FROM history ORDER BY value')=='before\nindependent'
    for name in ['application','recovered']:
        (api.delete_db_instance if kind=='instance' else api.delete_db_cluster)(**{field:name},SkipFinalSnapshot=True)


@pytest.mark.parametrize('kind',['instance','cluster'])
@pytest.mark.parametrize('discovered',[False,True])
def test_history_restore_installs_new_managed_credentials(emulator,services,postgres,kind,discovered):
    from test_rds_rotation import credentials
    if discovered:
        services('kms')
        _,se,_=services('secretsmanager');secrets=client(se,'secretsmanager')
        _,endpoint,state=services('rds','--postgres-bin',str(postgres))
    else:
        _,endpoint,state=emulator('--postgres-bin',str(postgres));secrets=client(endpoint,'secretsmanager')
    api=client(endpoint)
    common=dict(EngineVersion='16',MasterUsername='developer',ManageMasterUserPassword=True,BackupRetentionPeriod=1)
    if kind=='instance':
        source=api.create_db_instance(DBInstanceIdentifier='application',Engine='postgres',DBName='app',
                                      DBInstanceClass='db.t3.micro',**common)['DBInstance']
    else:
        source=api.create_db_cluster(DBClusterIdentifier='application',Engine='aurora-postgresql',DatabaseName='app',**common)['DBCluster']
    until(lambda:ready(api,'application',kind).get('LatestRestorableTime'),timeout=40)
    source_arn=source['MasterUserSecret']['SecretArn'];_,password=credentials(secrets,source_arn)
    sql(postgres,address(source),state,"CREATE TABLE history(value text); INSERT INTO history VALUES('before')",password=password)
    when=datetime.now(timezone.utc)
    field='DBInstanceIdentifier' if kind=='instance' else 'DBClusterIdentifier'
    change=api.modify_db_instance if kind=='instance' else api.modify_db_cluster
    change(**{field:'application'},RotateMasterUserPassword=True,ApplyImmediately=True)
    _,rotated=credentials(secrets,source_arn)
    sql(postgres,address(source),state,"INSERT INTO history VALUES('after')",password=rotated)
    original={'SourceDBInstanceIdentifier':'application'} if kind=='instance' else {'SourceDBClusterIdentifier':'application'}
    recovered=restore(api,'recovered',kind,when,**original,**({'ManageMasterUserPassword':True} if kind=='instance' else {}))
    if kind=='cluster':
        # Aurora's restore API preserves the historical password; managed
        # credentials are enabled afterwards through ModifyDBCluster.
        assert sql(postgres,address(recovered),state,'SELECT value FROM history',password=password)=='before'
        assert 'password authentication failed' in sql(postgres,address(recovered),state,'SELECT 1',password=rotated,success=False)
        recovered=change(**{field:'recovered'},ManageMasterUserPassword=True,ApplyImmediately=True)['DBCluster']
    new_arn=recovered['MasterUserSecret']['SecretArn'];assert new_arn!=source_arn
    _,new=credentials(secrets,new_arn)
    assert new not in [password,rotated]
    assert sql(postgres,address(recovered),state,'SELECT value FROM history',password=new)=='before'
    for old in [password,rotated]:
        assert 'password authentication failed' in sql(postgres,address(recovered),state,'SELECT 1',password=old,success=False)
    change(**{field:'recovered'},RotateMasterUserPassword=True,ApplyImmediately=True)
    _,latest=credentials(secrets,new_arn)
    assert sql(postgres,address(recovered),state,'SELECT value FROM history',password=latest)=='before'
    for name in ['application','recovered']:
        (api.delete_db_instance if kind=='instance' else api.delete_db_cluster)(**{field:name},SkipFinalSnapshot=True)
    until(lambda:not secrets.list_secrets()['SecretList'])


@pytest.mark.parametrize('kind',['instance','cluster'])
def test_reenable_retention_after_interrupted_history_removal(services,postgres,kind):
    _,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    source=create(api) if kind=='instance' else cluster(api)
    field='DBInstanceIdentifier' if kind=='instance' else 'DBClusterIdentifier'
    change=api.modify_db_instance if kind=='instance' else api.modify_db_cluster
    change(**{field:'application'},BackupRetentionPeriod=1,ApplyImmediately=True)
    sql(postgres,address(source),state,"CREATE TABLE history(value text); INSERT INTO history VALUES('retained')")
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_remove_history BEFORE UPDATE ON rds_resources WHEN NEW.name='application' AND json_extract(OLD.document,'$.Local.History') IS NOT NULL AND json_extract(NEW.document,'$.Local.History') IS NULL BEGIN SELECT RAISE(ABORT,'injected cleanup failure'); END")
    from botocore.exceptions import ClientError
    with pytest.raises(ClientError):change(**{field:'application'},BackupRetentionPeriod=0,ApplyImmediately=True)
    assert document(state,kind)['Local']['History']==[]
    change(**{field:'application'},BackupRetentionPeriod=1,ApplyImmediately=True)
    with sqlite3.connect(state) as db:db.execute('DROP TRIGGER fail_remove_history')
    when=datetime.now(timezone.utc)
    sql(postgres,address(source),state,"INSERT INTO history VALUES('later')")
    original={'SourceDBInstanceIdentifier':'application'} if kind=='instance' else {'SourceDBClusterIdentifier':'application'}
    recovered=restore(api,'recovered',kind,when,**original)
    assert sql(postgres,address(recovered),state,'SELECT value FROM history')=='retained'
    for name in ['application','recovered']:
        (api.delete_db_instance if kind=='instance' else api.delete_db_cluster)(**{field:name},SkipFinalSnapshot=True)
