"""Real PostgreSQL credentials across independent RDS, Secrets Manager and KMS."""
import json
import os
import sqlite3

import pytest
from test_discovered_logs import services, until
from test_rds import client, error
from test_rds_instances import postgres
from test_rds_clusters import sql, create as unmanaged
from test_rds_rotation import credentials
from test_rds_discovered_credentials import intercepted
from concurrent.futures import ThreadPoolExecutor
from test_rds_discovered_network import count
from test_service_discovery import publish


def create(api, name='managed', **kwargs):
    return api.create_db_cluster(DBClusterIdentifier=name, Engine='aurora-postgresql', EngineVersion='16',
        MasterUsername='developer', ManageMasterUserPassword=True, DatabaseName='app', BackupRetentionPeriod=0, **kwargs)['DBCluster']


def rotate(api):
    return api.modify_db_cluster(DBClusterIdentifier='managed', RotateMasterUserPassword=True, ApplyImmediately=True)['DBCluster']


pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS')!='1',reason='Set AWS_MOCK_TEST_RDS=1 for native PostgreSQL integration')


def owners(services,postgres,region="us-east-1"):
    kp,ke,kd=services('kms')
    sp,se,sd=services('secretsmanager')
    rp,re,rd=services('rds','--postgres-bin',str(postgres))
    return (rp,client(re,region=region),rd),(sp,client(se,'secretsmanager',region=region),sd),(kp,client(ke,'kms',region=region),kd)


def document(database):
    with sqlite3.connect(database) as db:
        return json.loads(db.execute("SELECT document FROM rds_resources WHERE kind='cluster'").fetchone()[0])


def released(api):
    return not api.list_secrets()['SecretList']


@pytest.mark.parametrize('custom',[False,True])
@pytest.mark.parametrize('region',['us-east-1','cn-north-1','us-gov-west-1'])
def test_independent_encrypted_sql_rotation_scope_restart_and_deletion(services,postgres,custom,region):
    (rp,api,rd),(sp,secrets,sd),(kp,kms,kd)=owners(services,postgres,region)
    key=kms.create_key()['KeyMetadata']['Arn'] if custom else None
    instance=create(api,**({'MasterUserSecretKmsKeyId':key} if key else {}))
    arn=instance['MasterUserSecret']['SecretArn']
    first,password=credentials(secrets,arn)
    assert instance['MasterUserSecret']['SecretStatus']=='active'
    assert secrets.describe_secret(SecretId=arn)['OwningService']=='rds'
    description=secrets.describe_secret(SecretId=arn)
    assert {t['Key']:t['Value'] for t in description['Tags']}['aws:rds:primaryDBClusterArn']==instance['DBClusterArn']
    payload=json.loads(secrets.get_secret_value(SecretId=arn)['SecretString'])
    assert {k:v for k,v in payload.items() if k not in ['username','password']}==dict(engine='aurora-postgresql',host=instance['Endpoint'],port=instance['Port'],dbname='app',dbClusterIdentifier='managed')
    assert sql(postgres,instance,rd,"CREATE TABLE saved(value text); INSERT INTO saved VALUES ('independent');",password=password)==''
    with sqlite3.connect(rd) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name IN ('secrets','secret_versions','kms_keys')").fetchone()
        assert password not in db.execute("SELECT document FROM rds_resources WHERE kind='cluster'").fetchone()[0]
    with sqlite3.connect(sd) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name IN ('rds_resources','kms_keys')").fetchone()
        stored=db.execute('SELECT document FROM secret_versions').fetchall()
        assert stored and all('KmsCiphertext' in row[0] and password not in row[0] for row in stored)
    for scoped in [client(secrets.meta.endpoint_url,'secretsmanager',account='111111111111'),client(secrets.meta.endpoint_url,'secretsmanager',region='eu-west-1')]:
        error('ResourceNotFoundException',scoped.get_secret_value,SecretId=arn)
    error('InvalidRequestException',secrets.put_secret_value,SecretId=arn,SecretString='unowned')
    error('InvalidRequestException',secrets.delete_secret,SecretId=arn,ForceDeleteWithoutRecovery=True)
    updated=rotate(api);second,new=credentials(secrets,arn)
    assert second!=first and new!=password and updated['Endpoint']==instance['Endpoint']
    assert credentials(secrets,arn,VersionStage='AWSPREVIOUS')==(first,password)
    assert sql(postgres,instance,rd,'SELECT value FROM saved;',password=new)=='independent'
    assert 'password authentication failed' in sql(postgres,instance,rd,'SELECT 1;',password=password,success=False)
    for process,name in [(kp,'kms'),(sp,'secretsmanager'),(rp,'rds')]:
        process.kill();process.wait(timeout=15)
        services(name,*(['--postgres-bin',str(postgres)] if name=='rds' else []))
    assert credentials(secrets,arn)==(second,new)
    assert sql(postgres,instance,rd,'SELECT value FROM saved;',password=new)=='independent'
    api.delete_db_cluster(DBClusterIdentifier='managed',SkipFinalSnapshot=True)
    until(lambda:released(secrets));until(lambda:count(rd,'rds_credentials')==0)
    assert count(sd,'secret_versions')==0


def test_existing_sql_survives_owner_outage_and_deletion_releases_after_return(services,postgres):
    (rp,api,rd),(sp,secrets,sd),(kp,kms,kd)=owners(services,postgres)
    instance=create(api);arn=instance['MasterUserSecret']['SecretArn'];_,password=credentials(secrets,arn)
    sp.kill();sp.wait(timeout=15);kp.kill();kp.wait(timeout=15)
    rp.kill();rp.wait(timeout=15);services('rds','--postgres-bin',str(postgres))
    assert sql(postgres,instance,rd,'SELECT 42;',password=password)=='42'
    api.delete_db_cluster(DBClusterIdentifier='managed',SkipFinalSnapshot=True)
    assert not api.describe_db_clusters()['DBClusters'] and count(rd,'rds_credentials')==1
    services('secretsmanager')
    until(lambda:count(rd,'rds_credentials')==0)
    assert released(secrets) and count(sd,'secret_versions')==0


@pytest.mark.parametrize('failure',['publish','source'])
def test_rotation_retries_interrupted_publication_without_losing_password(services,postgres,failure):
    (rp,api,rd),(sp,secrets,sd),(kp,kms,kd)=owners(services,postgres)
    instance=create(api);arn=instance['MasterUserSecret']['SecretArn'];first,old=credentials(secrets,arn)
    path=sd if failure=='publish' else rd
    statement="BEFORE UPDATE ON secrets WHEN json_extract(NEW.document,'$.LastRotatedDate')!=json_extract(OLD.document,'$.LastRotatedDate')" if failure=='publish' else "BEFORE UPDATE ON rds_resources WHEN json_extract(OLD.document,'$.Local.PendingSecretVersion') IS NOT NULL AND json_extract(NEW.document,'$.Local.PendingSecretVersion') IS NULL"
    with sqlite3.connect(path) as db:db.execute(f"CREATE TRIGGER reject_finish {statement} BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError',rotate,api=api)
    version=document(rd)['Local']['PendingSecretVersion']
    _,password=credentials(secrets,arn,VersionId=version)
    assert sql(postgres,instance,rd,'SELECT 1;',password=password)=='1'
    if failure=='publish':assert credentials(secrets,arn)==(first,old)
    rp.kill();rp.wait(timeout=15)
    with sqlite3.connect(path) as db:db.execute('DROP TRIGGER reject_finish')
    services('rds','--postgres-bin',str(postgres))
    until(lambda:'PendingSecretVersion' not in document(rd)['Local'])
    assert credentials(secrets,arn)==(version,password)
    assert credentials(secrets,arn,VersionStage='AWSPREVIOUS')==(first,old)
    api.delete_db_cluster(DBClusterIdentifier='managed',SkipFinalSnapshot=True)


def test_enabling_disabling_and_automatic_rotation_use_remote_owner(services,postgres):
    (_,api,rd),(_,secrets,sd),(_,kms,kd)=owners(services,postgres)
    instance=unmanaged(api,name='managed')
    instance=api.modify_db_cluster(DBClusterIdentifier='managed',ManageMasterUserPassword=True,ApplyImmediately=True)['DBCluster']
    arn=instance['MasterUserSecret']['SecretArn'];first,old=credentials(secrets,arn)
    with sqlite3.connect(rd) as db:db.execute("UPDATE rds_resources SET document=json_set(document,'$.Local.NextSecretRotation',0) WHERE kind='cluster'")
    until(lambda:credentials(secrets,arn)[0]!=first)
    _,password=credentials(secrets,arn)
    assert sql(postgres,instance,rd,'SELECT 1;',password=password)=='1'
    changed=api.modify_db_cluster(DBClusterIdentifier='managed',ManageMasterUserPassword=False,MasterUserPassword='caller-managed-password',ApplyImmediately=True)['DBCluster']
    assert 'MasterUserSecret' not in changed
    assert sql(postgres,instance,rd,'SELECT 1;',password='caller-managed-password')=='1'
    assert released(secrets)
    assert not list(rd.with_suffix('.rds').glob('*/unmanaged-password.sql'))
    until(lambda:count(rd,'rds_credentials')==0)
    api.delete_db_cluster(DBClusterIdentifier='managed',SkipFinalSnapshot=True)


def test_failed_creation_cleans_remote_secret_without_kms(services,postgres):
    (_,api,rd),(_,secrets,sd),(kp,kms,kd)=owners(services,postgres)
    with sqlite3.connect(rd) as db:db.execute("CREATE TRIGGER reject_instance BEFORE INSERT ON rds_resources WHEN NEW.kind='cluster' BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError',create,api=api)
    assert not api.describe_db_clusters()['DBClusters']
    kp.kill();kp.wait(timeout=15)
    until(lambda:count(rd,'rds_credentials')==0)
    assert released(secrets) and count(sd,'secret_versions')==0


@pytest.mark.parametrize('action',['PrepareRdsRotation','FinishRdsRotation','ReleaseRdsSecret'])
def test_wrong_acknowledgements_replay_one_version_or_release(services,postgres,tmp_path,action):
    (_,api,rd),(_,secrets,sd),_=owners(services,postgres)
    instance=create(api);arn=instance['MasterUserSecret']['SecretArn'];first,old=credentials(secrets,arn)
    with intercepted(services,tmp_path,action):
        if action=='ReleaseRdsSecret':
            api.delete_db_cluster(DBClusterIdentifier='managed',SkipFinalSnapshot=True)
            until(lambda:released(secrets))
            assert count(rd,'rds_credentials')==1
        else:
            error('InternalError',rotate,api=api)
            assert document(rd)['Local']['PendingSecretVersion']
            assert count(sd,'secret_versions')==2
    if action=='ReleaseRdsSecret':until(lambda:count(rd,'rds_credentials')==0)
    else:
        until(lambda:'PendingSecretVersion' not in document(rd)['Local'])
        second,password=credentials(secrets,arn)
        assert second!=first and count(sd,'secret_versions')==2
        assert sql(postgres,instance,rd,'SELECT 1;',password=password)=='1'
        api.delete_db_cluster(DBClusterIdentifier='managed',SkipFinalSnapshot=True)


@pytest.mark.parametrize('phase',['acquired','encrypting'])
def test_crashed_acquisition_is_released_and_fences_late_creation(services,postgres,tmp_path,phase):
    (rp,api,rd),(_,secrets,sd),_=owners(services,postgres)
    action='AcquireRdsSecret' if phase=='acquired' else 'Encrypt'
    service='secretsmanager' if phase=='acquired' else 'kms'
    mode='delay' if phase=='acquired' else 'before'
    with intercepted(services,tmp_path,action,mode,service) as (accepted,release),ThreadPoolExecutor() as pool:
        future=pool.submit(create,api)
        assert accepted.wait(10)
        assert count(rd,'rds_credentials')==1
        rp.kill();rp.wait(timeout=15)
        publish(tmp_path,services.endpoints)
        services('rds','--postgres-bin',str(postgres))
        until(lambda:count(rd,'rds_credentials')==0)
        release.set()
        with pytest.raises(Exception):future.result(timeout=15)
    assert not api.describe_db_clusters()['DBClusters']
    assert released(secrets) and count(sd,'secret_versions')==0
    assert count(sd,'secret_rds_owners','released=1')==1


def test_disable_management_recovers_private_password_after_owner_outage(services,postgres):
    (rp,api,rd),(sp,secrets,sd),_=owners(services,postgres)
    instance=create(api);sp.kill();sp.wait(timeout=15)
    error('InternalError',api.modify_db_cluster,DBClusterIdentifier='managed',ManageMasterUserPassword=False,MasterUserPassword='caller-managed-password',ApplyImmediately=True)
    assert sql(postgres,instance,rd,'SELECT 1;',password='caller-managed-password')=='1'
    assert document(rd)['MasterUserSecret']['SecretStatus']=='rotating'
    paths=list(rd.with_suffix('.rds').glob('*/unmanaged-password.sql'))
    assert len(paths)==1 and paths[0].stat().st_mode&0o777==0o600
    rp.kill();rp.wait(timeout=15);services('rds','--postgres-bin',str(postgres));services('secretsmanager')
    until(lambda:'MasterUserSecret' not in document(rd))
    assert released(secrets)
    assert not paths[0].exists()
    assert sql(postgres,instance,rd,'SELECT 1;',password='caller-managed-password')=='1'
    api.delete_db_cluster(DBClusterIdentifier='managed',SkipFinalSnapshot=True)


@pytest.mark.parametrize('owner',['rds','secretsmanager'])
def test_adding_local_modules_keeps_remote_credential_and_key_ownership(emulator,services,postgres,tmp_path,owner):
    services('kms')
    if owner=='rds':services('secretsmanager')
    else:services('rds','--postgres-bin',str(postgres))
    original=os.environ['AWS_MOCK_'+owner.upper()+'_BINARY']
    process,endpoint,state=emulator('--postgres-bin',str(postgres),'--service-endpoints',str(tmp_path/'endpoints.json'),executable=original) if owner=='rds' else emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=original)
    services.endpoints[owner]=endpoint;publish(tmp_path,services.endpoints)
    api=client(services.endpoints['rds']);secrets=client(services.endpoints['secretsmanager'],'secretsmanager')
    rd=state if owner=='rds' else tmp_path/'rds'/'state.sqlite'
    instance=create(api);arn=instance['MasterUserSecret']['SecretArn'];first,password=credentials(secrets,arn)
    process.kill();process.wait(timeout=15)
    emulator('--postgres-bin',str(postgres),'--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ['AWS_MOCK_RDS_CREDENTIALS_COMBINED_BINARY'])
    assert credentials(secrets,arn)==(first,password)
    assert secrets.batch_get_secret_value(SecretIdList=[arn])['SecretValues'][0]['VersionId']==first
    rotate(api);second,password=credentials(secrets,arn)
    assert second!=first and sql(postgres,instance,rd,'SELECT 1;',password=password)=='1'
    with sqlite3.connect(state) as db:
        table='secrets' if owner=='rds' else 'kms_keys'
        assert db.execute(f'SELECT count(*) FROM {table}').fetchone()[0]==0
    api.delete_db_cluster(DBClusterIdentifier='managed',SkipFinalSnapshot=True)
    until(lambda:released(secrets))


def test_pending_disable_cannot_replace_password_or_lose_recovery_file(services,postgres):
    (rp,api,rd),(sp,secrets,sd),_=owners(services,postgres)
    instance=create(api);sp.kill();sp.wait(timeout=15)
    values=dict(DBClusterIdentifier='managed',ManageMasterUserPassword=False,MasterUserPassword='first-manual-password',ApplyImmediately=True)
    error('InternalError',api.modify_db_cluster,**values)
    error('InvalidDBClusterStateFault',api.modify_db_cluster,**dict(values,MasterUserPassword='second-manual-password'))
    with sqlite3.connect(rd) as db:db.execute("CREATE TRIGGER reject_disable BEFORE UPDATE ON rds_resources WHEN json_extract(NEW.document,'$.Local.DisableManagedSecret')=1 BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError',api.modify_db_cluster,**values)
    assert len(list(rd.with_suffix('.rds').glob('*/unmanaged-password.sql')))==1
    with sqlite3.connect(rd) as db:db.execute('DROP TRIGGER reject_disable')
    rp.kill();rp.wait(timeout=15);services('rds','--postgres-bin',str(postgres));services('secretsmanager')
    until(lambda:'MasterUserSecret' not in document(rd))
    assert sql(postgres,instance,rd,'SELECT 1;',password='first-manual-password')=='1'
    api.delete_db_cluster(DBClusterIdentifier='managed',SkipFinalSnapshot=True)


def test_failed_disable_intent_removes_private_file_and_keeps_managed_password(services,postgres):
    (_,api,rd),(_,secrets,sd),_=owners(services,postgres)
    instance=create(api);arn=instance['MasterUserSecret']['SecretArn'];_,password=credentials(secrets,arn)
    with sqlite3.connect(rd) as db:db.execute("CREATE TRIGGER reject_disable BEFORE UPDATE ON rds_resources WHEN json_extract(NEW.document,'$.Local.DisableManagedSecret')=1 BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError',api.modify_db_cluster,DBClusterIdentifier='managed',ManageMasterUserPassword=False,MasterUserPassword='manual-password',ApplyImmediately=True)
    assert not list(rd.with_suffix('.rds').glob('*/unmanaged-password.sql'))
    assert sql(postgres,instance,rd,'SELECT 1;',password=password)=='1'
    assert credentials(secrets,arn)[1]==password
    api.delete_db_cluster(DBClusterIdentifier='managed',SkipFinalSnapshot=True)



@pytest.mark.parametrize('failure', ['publish', 'checkpoint'])
def test_creation_waits_for_secret_publication_and_recovers_without_reinitializing(services, postgres, failure):
    (process, api, state), (_, secrets, secret_state), _ = owners(services, postgres)
    target = secret_state if failure == 'publish' else state
    condition = "BEFORE UPDATE ON secrets WHEN json_extract(NEW.document,'$.LastRotatedDate') IS NOT NULL" if failure == 'publish' else "BEFORE UPDATE ON rds_resources WHEN json_extract(OLD.document,'$.Local.PendingSecretVersion') IS NOT NULL AND json_extract(NEW.document,'$.Local.PendingSecretVersion') IS NULL"
    with sqlite3.connect(target) as db:
        db.execute(f"CREATE TRIGGER fail_publish {condition} BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError', create, api=api)
    cluster = api.describe_db_clusters()['DBClusters'][0]
    assert cluster['Status'] == 'creating'
    arn = cluster['MasterUserSecret']['SecretArn']; pending = document(state)['Local']['PendingSecretVersion']
    _, password = credentials(secrets, arn, VersionId=pending)
    sql(postgres, cluster, state, "CREATE TABLE saved(value text); INSERT INTO saved VALUES ('preserved')", password=password)
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(target) as db: db.execute('DROP TRIGGER fail_publish')
    services('rds', '--postgres-bin', str(postgres))
    until(lambda: api.describe_db_clusters()['DBClusters'][0]['Status'] == 'available')
    assert credentials(secrets, arn) == (pending, password)
    assert sql(postgres, cluster, state, 'SELECT value FROM saved', password=password) == 'preserved'
    assert len(secrets.list_secret_version_ids(SecretId=arn, IncludeDeprecated=True)['Versions']) == 1
    api.delete_db_cluster(DBClusterIdentifier='managed', SkipFinalSnapshot=True)
    until(lambda: released(secrets))
