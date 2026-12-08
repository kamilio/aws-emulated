"""Native synchronous replication, physical promotion, and durable Multi-AZ recovery."""
import json
import os
import signal
import sqlite3
import time

import pytest

from test_discovered_logs import services, until
from test_rds import client, error
from test_rds_instances import postgres, create, sql
from test_rds_encryption import no_plaintext

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


def start(services, postgres, encrypted=False):
    args = ['--postgres-bin',str(postgres)]
    if encrypted:
        cryptfs = os.environ.get('AWS_MOCK_CACHE_CRYPTFS')
        if not cryptfs: pytest.skip('Set AWS_MOCK_CACHE_CRYPTFS; install gocryptfs and FUSE')
        args += ['--storage-cryptfs',cryptfs]
    process,url,state = services('rds',*args)
    return process,client(url),state


def document(state, name='application'):
    with sqlite3.connect(state) as db:
        return json.loads(db.execute("SELECT document FROM rds_resources WHERE kind='db' AND name=?",[name]).fetchone()[0])


def directory(state, name='application'):
    doc = document(state,name)
    return state.with_suffix('.rds-secure' if doc['StorageEncrypted'] else '.rds')/doc['Local']['Id']


def pid(path):
    return int((path/'postmaster.pid').read_text().splitlines()[0])


def standby(state):
    doc = document(state)
    # The standby is an internal process, separate from the public instance endpoint.
    return {'Endpoint':{'Address':'127.0.0.1','Port':doc['Local']['Reader']['Port']}}


def available(api, zone=None):
    def ready():
        doc = api.describe_db_instances(DBInstanceIdentifier='application')['DBInstances'][0]
        return doc if doc['DBInstanceStatus']=='available' and (zone is None or doc['AvailabilityZone']==zone) else None
    return until(ready,timeout=45)


@pytest.mark.parametrize('encrypted',[False,True])
def test_multi_az_replication_planned_and_unplanned_promotion_restart_and_delete(services,postgres,encrypted):
    process,api,state = start(services,postgres,encrypted)
    target = create(api,MultiAZ=True,StorageEncrypted=encrypted)
    assert target['MultiAZ'] and target['AvailabilityZone'] != target['SecondaryAvailabilityZone']
    root = directory(state); old_pid = pid(root/'pgdata')
    assert pid(root/'reader'/'pgdata') != old_pid
    assert sql(postgres,standby(state),state,'SELECT pg_is_in_recovery()')=='t'
    payload='synchronous-multi-az-17e9be'
    sql(postgres,target,state,f"CREATE TABLE saved(value text); INSERT INTO saved VALUES('{payload}')")
    until(lambda:sql(postgres,standby(state),state,"SELECT to_regclass('saved') IS NOT NULL")=='t')
    until(lambda:sql(postgres,standby(state),state,'SELECT value FROM saved')==payload)
    assert 'read-only' in sql(postgres,standby(state),state,"INSERT INTO saved VALUES('forbidden')",success=False)
    promoted=api.reboot_db_instance(DBInstanceIdentifier='application',ForceFailover=True)['DBInstance']
    assert promoted['Endpoint']==target['Endpoint'] and promoted['AvailabilityZone']==target['SecondaryAvailabilityZone']
    assert pid(root/'pgdata') != old_pid and not (root/'old-primary').exists()
    assert sql(postgres,promoted,state,'SELECT value FROM saved')==payload
    assert sql(postgres,promoted,state,'SELECT pg_is_in_recovery()')=='f'
    sql(postgres,promoted,state,"INSERT INTO saved VALUES('acknowledged-before-crash')")
    os.kill(pid(root/'pgdata'),signal.SIGKILL)
    recovered=available(api,target['AvailabilityZone'])
    assert recovered['Endpoint']==target['Endpoint']
    assert sql(postgres,recovered,state,'SELECT count(*) FROM saved')=='2'
    assert 'Failover' not in document(state)['Local']
    process.kill();process.wait(timeout=15);start(services,postgres,encrypted)
    recovered=available(api,target['AvailabilityZone'])
    assert sql(postgres,recovered,state,'SELECT count(*) FROM saved')=='2'
    api.stop_db_instance(DBInstanceIdentifier='application')
    assert not (root/'pgdata'/'postmaster.pid').exists() and not (root/'reader'/'pgdata'/'postmaster.pid').exists()
    api.start_db_instance(DBInstanceIdentifier='application')
    assert sql(postgres,target,state,'SELECT count(*) FROM saved')=='2'
    if encrypted:no_plaintext(state,payload.encode())
    api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)
    assert not root.exists()


def test_enable_disable_multi_az_and_recover_dead_standby_without_changing_primary(services,postgres):
    _,api,state=start(services,postgres)
    error('InvalidParameterValue',create,api=api,MultiAZ=True,AvailabilityZone='us-east-1a')
    target=create(api)
    error('InvalidDBInstanceState',api.reboot_db_instance,DBInstanceIdentifier='application',ForceFailover=True)
    root=directory(state);primary=pid(root/'pgdata')
    enabled=api.modify_db_instance(DBInstanceIdentifier='application',MultiAZ=True,ApplyImmediately=True)['DBInstance']
    assert enabled['MultiAZ'] and enabled['Endpoint']==target['Endpoint']
    assert pid(root/'pgdata')==primary
    reader=pid(root/'reader'/'pgdata');os.kill(reader,signal.SIGKILL)
    until(lambda:(root/'reader'/'pgdata'/'postmaster.pid').exists() and pid(root/'reader'/'pgdata')!=reader,timeout=30)
    assert pid(root/'pgdata')==primary
    sql(postgres,target,state,'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(42)')
    disabled=api.modify_db_instance(DBInstanceIdentifier='application',MultiAZ=False,ApplyImmediately=True)['DBInstance']
    assert not disabled['MultiAZ'] and 'SecondaryAvailabilityZone' not in disabled
    assert not (root/'reader').exists()
    assert sql(postgres,target,state,'SELECT value FROM saved')=='42'
    assert sql(postgres,target,state,'SHOW synchronous_standby_names')==''
    assert sql(postgres,target,state,'SELECT count(*) FROM pg_replication_slots')=='0'
    api.modify_db_instance(DBInstanceIdentifier='application',MultiAZ=True,ApplyImmediately=True)
    api.modify_db_instance(DBInstanceIdentifier='application',MasterUserPassword='changed-password',ApplyImmediately=True)
    promoted=api.reboot_db_instance(DBInstanceIdentifier='application',ForceFailover=True)['DBInstance']
    assert sql(postgres,promoted,state,'SELECT value FROM saved',password='changed-password')=='42'
    api.modify_db_instance(DBInstanceIdentifier='application',MultiAZ=False,ApplyImmediately=True)
    assert sql(postgres,target,state,'SELECT value FROM saved',password='changed-password')=='42'
    api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)


@pytest.mark.parametrize('stage',['promote','swap','rebuild','complete'])
def test_interrupted_promotion_resumes_without_losing_data_or_changing_endpoint(services,postgres,stage):
    process,api,state=start(services,postgres)
    target=create(api,MultiAZ=True)
    root=directory(state)
    sql(postgres,target,state,"CREATE TABLE saved(value text); INSERT INTO saved VALUES('committed')")
    condition = "json_extract(NEW.document,'$.Local.Failover.Stage')='"+stage+"'" if stage!='complete' else "json_extract(OLD.document,'$.Local.Failover.Stage')='rebuild' AND json_extract(NEW.document,'$.Local.Failover') IS NULL"
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_promotion BEFORE UPDATE ON rds_resources WHEN NEW.kind='db' AND "+condition+" BEGIN SELECT RAISE(ABORT,'injected promotion checkpoint failure'); END")
    error('InternalError',api.reboot_db_instance,DBInstanceIdentifier='application',ForceFailover=True)
    assert document(state)['DBInstanceStatus']==('available' if stage=='promote' else 'rebooting')
    if stage=='complete':sql(postgres,target,state,"INSERT INTO saved VALUES('after-promotion')")
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(state) as db:db.execute('DROP TRIGGER fail_promotion')
    start(services,postgres)
    recovered=available(api,target['AvailabilityZone' if stage=='promote' else 'SecondaryAvailabilityZone'])
    assert recovered['Endpoint']==target['Endpoint']
    assert sql(postgres,recovered,state,'SELECT count(*) FROM saved')==('2' if stage=='complete' else '1')
    assert 'Failover' not in document(state)['Local'] and not (root/'old-primary').exists()
    sql(postgres,recovered,state,"INSERT INTO saved VALUES('after-restart')")
    api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)


@pytest.mark.parametrize('operation',['swap','rebuild','complete','enable','disable'])
def test_failed_operation_recovery_keeps_api_and_other_databases_available(services,postgres,operation):
    process,api,state=start(services,postgres)
    target=create(api,MultiAZ=operation!='enable')
    healthy=create(api,name='healthy')
    for database in [target,healthy]:
        sql(postgres,database,state,"CREATE TABLE saved(value text); INSERT INTO saved VALUES('committed')")
    modifying=operation in ['enable','disable']
    if modifying:
        condition="json_extract(OLD.document,'$.DBInstanceStatus')='modifying' AND json_extract(NEW.document,'$.DBInstanceStatus')='available'"
    elif operation=='complete':
        condition="json_extract(OLD.document,'$.Local.Failover.Stage')='rebuild' AND json_extract(NEW.document,'$.Local.Failover') IS NULL"
    else:
        condition="json_extract(NEW.document,'$.Local.Failover.Stage')='"+operation+"'"
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_operation BEFORE UPDATE ON rds_resources WHEN NEW.kind='db' AND NEW.name='application' AND "+condition+" BEGIN SELECT RAISE(ABORT,'persistent recovery checkpoint failure'); END")
    if modifying:
        error('InternalError',api.modify_db_instance,DBInstanceIdentifier='application',MultiAZ=operation=='enable',ApplyImmediately=True)
    else:
        error('InternalError',api.reboot_db_instance,DBInstanceIdentifier='application',ForceFailover=True)
    pending=document(state)
    process.kill();process.wait(timeout=15)
    # Leave the underlying fault in place while recovering the whole service.
    start(services,postgres)
    status='modifying' if modifying else 'rebooting'
    assert api.describe_db_instances(DBInstanceIdentifier='application')['DBInstances'][0]['DBInstanceStatus']==status
    assert sql(postgres,healthy,state,'SELECT value FROM saved')=='committed'
    sql(postgres,healthy,state,"INSERT INTO saved VALUES('while-other-database-is-unavailable')")
    if not modifying:
        assert document(state)['Local']['Failover']==pending['Local']['Failover']
        if operation in ['swap','rebuild']:
            assert sql(postgres,target,state,'SELECT 1',success=False)
    with sqlite3.connect(state) as db:db.execute('DROP TRIGGER fail_operation')
    recovered=available(api,None if modifying else target['SecondaryAvailabilityZone'])
    assert recovered['Endpoint']==target['Endpoint']
    assert recovered['MultiAZ']==(operation!='disable')
    assert sql(postgres,recovered,state,'SELECT value FROM saved')=='committed'
    assert sql(postgres,healthy,state,'SELECT count(*) FROM saved')=='2'
    assert 'Failover' not in document(state)['Local']
    for name in ['application','healthy']:
        api.delete_db_instance(DBInstanceIdentifier=name,SkipFinalSnapshot=True)


def test_multi_az_snapshot_and_retained_backup_restore_keep_native_standby(services,postgres):
    from test_rds_restore import restore
    from test_rds_instance_backups import restore as restore_latest,deleted
    _,api,state=start(services,postgres)
    target=create(api,MultiAZ=True)
    api.modify_db_instance(DBInstanceIdentifier='application',BackupRetentionPeriod=7,ApplyImmediately=True)
    sql(postgres,target,state,'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(42)')
    api.create_db_snapshot(DBInstanceIdentifier='application',DBSnapshotIdentifier='backup')
    recovered=restore(api,MultiAZ=True)
    assert recovered['MultiAZ'] and recovered['Endpoint']!=target['Endpoint']
    promoted=api.reboot_db_instance(DBInstanceIdentifier='restored',ForceFailover=True)['DBInstance']
    assert sql(postgres,promoted,state,'SELECT value FROM saved')=='42'
    api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True,DeleteAutomatedBackups=False);deleted(api)
    latest=restore_latest(api,name='latest',SourceDbiResourceId=target['DbiResourceId'],UseLatestRestorableTime=True,MultiAZ=True)
    promoted=api.reboot_db_instance(DBInstanceIdentifier='latest',ForceFailover=True)['DBInstance']
    assert sql(postgres,promoted,state,'SELECT value FROM saved')=='42'
    for name in ['restored','latest']:api.delete_db_instance(DBInstanceIdentifier=name,SkipFinalSnapshot=True)
    api.delete_db_snapshot(DBSnapshotIdentifier='backup')
    api.delete_db_instance_automated_backup(DbiResourceId=target['DbiResourceId'])


@pytest.mark.parametrize('version',['16','17'])
def test_multi_az_independent_network_and_managed_rotation_survive_promotion(services,postgres,version):
    from pathlib import Path
    from test_rds_discovered_network import network,subnet_group
    from test_rds_rotation import credentials
    if version=='17':
        postgres=Path(os.environ.get('AWS_MOCK_POSTGRES17_BIN','.tools/postgres17/bin')).resolve()
        if not (postgres/'postgres').exists():pytest.skip('Set AWS_MOCK_POSTGRES17_BIN')
    _,endpoint,_=services('ec2');ec2=client(endpoint,'ec2')
    services('iam');services('kms')
    _,endpoint,_=services('secretsmanager');secrets=client(endpoint,'secretsmanager')
    _,api,state=start(services,postgres,True)
    _,subnets,group=network(ec2);subnet_group(api,subnets[:2])
    target=api.create_db_instance(DBInstanceIdentifier='application',DBInstanceClass='db.t4g.small',Engine='postgres',EngineVersion=version,
        MasterUsername='developer',ManageMasterUserPassword=True,DBName='app',MultiAZ=True,StorageEncrypted=True,
        AllocatedStorage=20,MaxAllocatedStorage=100,StorageType='gp3',BackupRetentionPeriod=7,
        DBSubnetGroupName='database',VpcSecurityGroupIds=[group])['DBInstance']
    assert target['AvailabilityZone']!=target['SecondaryAvailabilityZone']
    arn=target['MasterUserSecret']['SecretArn'];_,password=credentials(secrets,arn)
    sql(postgres,target,state,'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(42)',password=password)
    api.modify_db_instance(DBInstanceIdentifier='application',RotateMasterUserPassword=True,ApplyImmediately=True)
    _,password=credentials(secrets,arn)
    promoted=api.reboot_db_instance(DBInstanceIdentifier='application',ForceFailover=True)['DBInstance']
    assert promoted['MasterUserSecret']['SecretArn']==arn and promoted['Endpoint']==target['Endpoint']
    assert sql(postgres,promoted,state,'SELECT value FROM saved',password=password)=='42'
    api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)
    until(lambda:not secrets.list_secrets()['SecretList'])


def test_promotion_recovers_between_the_two_directory_renames(services,postgres):
    process,api,state=start(services,postgres)
    target=create(api,MultiAZ=True);root=directory(state)
    sql(postgres,target,state,"CREATE TABLE saved(value text); INSERT INTO saved VALUES('durable')")
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_promotion BEFORE UPDATE ON rds_resources WHEN json_extract(NEW.document,'$.Local.Failover.Stage')='swap' BEGIN SELECT RAISE(ABORT,'injected checkpoint failure'); END")
    error('InternalError',api.reboot_db_instance,DBInstanceIdentifier='application',ForceFailover=True)
    process.kill();process.wait(timeout=15)
    # Reproduce a crash after committing the swap phase and moving only the old primary.
    with sqlite3.connect(state) as db:
        db.execute('DROP TRIGGER fail_promotion')
        db.execute("UPDATE rds_resources SET document=json_set(document,'$.Local.Failover.Stage','swap') WHERE kind='db' AND name='application'")
    (root/'pgdata').rename(root/'old-primary')
    start(services,postgres)
    recovered=available(api,target['SecondaryAvailabilityZone'])
    assert sql(postgres,recovered,state,'SELECT value FROM saved')=='durable'
    assert not (root/'old-primary').exists()
    api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)


def test_user_commit_waits_for_standby_wal_flush(services,postgres):
    import subprocess
    from concurrent.futures import ThreadPoolExecutor
    _,api,state=start(services,postgres)
    target=create(api,MultiAZ=True);root=directory(state)
    sql(postgres,target,state,'CREATE TABLE saved(value integer)')
    receiver=int(subprocess.check_output([str(postgres/'psql'),'--no-psqlrc','-At','--host=/proc/self/cwd',
        '--port='+str(document(state)['Local']['Reader']['Port']),'--username=rdsadmin','--dbname=postgres',
        '-c','SELECT pid FROM pg_stat_wal_receiver'],cwd=root/'reader'/'pgdata',text=True).strip())
    os.kill(receiver,signal.SIGSTOP)
    with ThreadPoolExecutor(max_workers=1) as pool:
        write=pool.submit(sql,postgres,target,state,'INSERT INTO saved VALUES(42)')
        try:
            time.sleep(.4)
            assert not write.done(),'A Multi-AZ commit acknowledged without the standby flushing WAL'
        finally:os.kill(receiver,signal.SIGCONT)
        assert write.result(timeout=10)==''
    os.kill(pid(root/'pgdata'),signal.SIGKILL)
    recovered=available(api,target['SecondaryAvailabilityZone'])
    assert sql(postgres,recovered,state,'SELECT value FROM saved')=='42'
    api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)


def test_multi_az_proxy_tls_endpoint_survives_planned_and_unplanned_promotion(services,postgres):
    from test_rds_proxy_endpoints import proxy,address
    _,api,state=start(services,postgres)
    target=create(api,MultiAZ=True)
    endpoint=proxy(api)
    api.register_db_proxy_targets(DBProxyName='application-proxy',DBInstanceIdentifiers=['application'])
    connection=address(endpoint)
    sql(postgres,connection,state,'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(42)')
    api.reboot_db_instance(DBInstanceIdentifier='application',ForceFailover=True)
    assert sql(postgres,connection,state,'SELECT value FROM saved')=='42'
    sql(postgres,connection,state,'INSERT INTO saved VALUES(43)')
    os.kill(pid(directory(state)/'pgdata'),signal.SIGKILL)
    available(api,target['AvailabilityZone'])
    assert api.describe_db_proxies()['DBProxies'][0]['Endpoint']==endpoint['Endpoint']
    assert api.describe_db_proxy_targets(DBProxyName='application-proxy')['Targets'][0]['TargetHealth']['State']=='AVAILABLE'
    assert sql(postgres,connection,state,'SELECT sum(value) FROM saved')=='85'
    api.delete_db_proxy(DBProxyName='application-proxy')
    api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)
