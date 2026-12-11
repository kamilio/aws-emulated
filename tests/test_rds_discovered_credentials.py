"""Real PostgreSQL credentials across independent RDS, Secrets Manager and KMS."""
import json
import os
import sqlite3
import time
import uuid

import pytest
import requests
from test_discovered_logs import services, until
from test_rds import client, error
from test_rds_instances import postgres, sql, create as unmanaged
from test_rds_managed_password import create
from test_rds_rotation import credentials, rotate
from test_rds_discovered_network import count
from test_service_discovery import publish

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS')!='1',reason='Set AWS_MOCK_TEST_RDS=1 for native PostgreSQL integration')


def owners(services,postgres):
    kp,ke,kd=services('kms')
    sp,se,sd=services('secretsmanager')
    rp,re,rd=services('rds','--postgres-bin',str(postgres))
    return (rp,client(re),rd),(sp,client(se,'secretsmanager'),sd),(kp,client(ke,'kms'),kd)


def document(database):
    with sqlite3.connect(database) as db:
        return json.loads(db.execute("SELECT document FROM rds_resources WHERE kind='db'").fetchone()[0])


def released(api):
    return not api.list_secrets()['SecretList']


@pytest.mark.parametrize('custom',[False,True])
def test_independent_encrypted_sql_rotation_scope_restart_and_deletion(services,postgres,custom):
    (rp,api,rd),(sp,secrets,sd),(kp,kms,kd)=owners(services,postgres)
    key=kms.create_key()['KeyMetadata']['Arn'] if custom else None
    instance=create(api,**({'MasterUserSecretKmsKeyId':key} if key else {}))
    arn=instance['MasterUserSecret']['SecretArn']
    first,password=credentials(secrets,arn)
    assert instance['MasterUserSecret']['SecretStatus']=='active'
    assert secrets.describe_secret(SecretId=arn)['OwningService']=='rds'
    assert sql(postgres,instance,rd,"CREATE TABLE saved(value text); INSERT INTO saved VALUES ('independent');",password=password)==''
    with sqlite3.connect(rd) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name IN ('secrets','secret_versions','kms_keys')").fetchone()
        assert password not in db.execute("SELECT document FROM rds_resources WHERE kind='db'").fetchone()[0]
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
    api.delete_db_instance(DBInstanceIdentifier='managed',SkipFinalSnapshot=True)
    until(lambda:released(secrets));until(lambda:count(rd,'rds_credentials')==0)
    assert count(sd,'secret_versions')==0


def test_existing_sql_survives_owner_outage_and_deletion_releases_after_return(services,postgres):
    (rp,api,rd),(sp,secrets,sd),(kp,kms,kd)=owners(services,postgres)
    instance=create(api);arn=instance['MasterUserSecret']['SecretArn'];_,password=credentials(secrets,arn)
    sp.kill();sp.wait(timeout=15);kp.kill();kp.wait(timeout=15)
    rp.kill();rp.wait(timeout=15);services('rds','--postgres-bin',str(postgres))
    assert sql(postgres,instance,rd,'SELECT 42;',password=password)=='42'
    api.delete_db_instance(DBInstanceIdentifier='managed',SkipFinalSnapshot=True)
    assert not api.describe_db_instances()['DBInstances'] and count(rd,'rds_credentials')==1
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
    api.delete_db_instance(DBInstanceIdentifier='managed',SkipFinalSnapshot=True)


def test_enabling_disabling_and_automatic_rotation_use_remote_owner(services,postgres):
    (_,api,rd),(_,secrets,sd),(_,kms,kd)=owners(services,postgres)
    instance=unmanaged(api,name='managed')
    instance=api.modify_db_instance(DBInstanceIdentifier='managed',ManageMasterUserPassword=True,ApplyImmediately=True)['DBInstance']
    arn=instance['MasterUserSecret']['SecretArn'];first,old=credentials(secrets,arn)
    with sqlite3.connect(rd) as db:db.execute("UPDATE rds_resources SET document=json_set(document,'$.Local.NextSecretRotation',0) WHERE kind='db'")
    until(lambda:credentials(secrets,arn)[0]!=first)
    _,password=credentials(secrets,arn)
    assert sql(postgres,instance,rd,'SELECT 1;',password=password)=='1'
    changed=api.modify_db_instance(DBInstanceIdentifier='managed',ManageMasterUserPassword=False,MasterUserPassword='caller-managed-password',ApplyImmediately=True)['DBInstance']
    assert 'MasterUserSecret' not in changed
    assert sql(postgres,instance,rd,'SELECT 1;',password='caller-managed-password')=='1'
    assert released(secrets)
    assert not list(rd.with_suffix('.rds').glob('*/unmanaged-password.sql'))
    until(lambda:count(rd,'rds_credentials')==0)
    api.delete_db_instance(DBInstanceIdentifier='managed',SkipFinalSnapshot=True)


def test_failed_creation_cleans_remote_secret_without_kms(services,postgres):
    (_,api,rd),(_,secrets,sd),(kp,kms,kd)=owners(services,postgres)
    with sqlite3.connect(rd) as db:db.execute("CREATE TRIGGER reject_instance BEFORE INSERT ON rds_resources WHEN NEW.kind='db' BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError',create,api=api)
    assert not api.describe_db_instances()['DBInstances']
    kp.kill();kp.wait(timeout=15)
    until(lambda:count(rd,'rds_credentials')==0)
    assert released(secrets) and count(sd,'secret_versions')==0


from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
import threading


@contextmanager
def intercepted(services,path,action,mode='wrong',service='secretsmanager'):
    accepted=threading.Event();release=threading.Event()
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_POST(self):
            body=self.rfile.read(int(self.headers['content-length']))
            headers={k:v for k,v in self.headers.items() if k.lower() not in ['host','content-length']}
            target=self.headers.get('x-amz-target','').rsplit('.',1)[-1]
            selected=(target.removeprefix('SecretsManager') if service=='kms' else target)==action
            if selected and mode=='before':
                accepted.set();release.wait(20)
            response=requests.post(services.endpoints[service],data=body,headers=headers,timeout=15)
            data=response.content
            if selected:
                accepted.set()
                if mode=='delay':release.wait(20)
                if mode=='wrong' and response.status_code==200:
                    value=response.json();value['Token']=str(uuid.uuid4());data=json.dumps(value).encode()
            try:
                self.send_response(response.status_code);self.send_header('content-type','application/x-amz-json-1.1');self.send_header('content-length',str(len(data)));self.end_headers();self.wfile.write(data)
            except (BrokenPipeError,ConnectionResetError):pass
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler);thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    publish(path,dict(services.endpoints,**{service:f'http://127.0.0.1:{server.server_port}'}))
    try:yield accepted,release
    finally:
        release.set();server.shutdown();server.server_close();thread.join(timeout=5);publish(path,services.endpoints)


@pytest.mark.parametrize('action',['PrepareRdsRotation','FinishRdsRotation','ReleaseRdsSecret'])
def test_wrong_acknowledgements_replay_one_version_or_release(services,postgres,tmp_path,action):
    (_,api,rd),(_,secrets,sd),_=owners(services,postgres)
    instance=create(api);arn=instance['MasterUserSecret']['SecretArn'];first,old=credentials(secrets,arn)
    with intercepted(services,tmp_path,action):
        if action=='ReleaseRdsSecret':
            api.delete_db_instance(DBInstanceIdentifier='managed',SkipFinalSnapshot=True)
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
        api.delete_db_instance(DBInstanceIdentifier='managed',SkipFinalSnapshot=True)


@pytest.mark.parametrize('phase',['acquired','encrypting'])
def test_crashed_acquisition_is_released_and_fences_late_creation(services,postgres,tmp_path,phase):
    (rp,api,rd),(_,secrets,sd),_=owners(services,postgres)
    action='AcquireRdsSecret' if phase=='acquired' else 'GenerateDataKey'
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
    assert not api.describe_db_instances()['DBInstances']
    assert released(secrets) and count(sd,'secret_versions')==0
    assert count(sd,'secret_rds_owners','released=1')==1


def test_disable_management_recovers_private_password_after_owner_outage(services,postgres):
    (rp,api,rd),(sp,secrets,sd),_=owners(services,postgres)
    instance=create(api);sp.kill();sp.wait(timeout=15)
    error('InternalError',api.modify_db_instance,DBInstanceIdentifier='managed',ManageMasterUserPassword=False,MasterUserPassword='caller-managed-password',ApplyImmediately=True)
    assert sql(postgres,instance,rd,'SELECT 1;',password='caller-managed-password')=='1'
    assert document(rd)['MasterUserSecret']['SecretStatus']=='rotating'
    paths=list(rd.with_suffix('.rds').glob('*/unmanaged-password.sql'))
    assert len(paths)==1 and paths[0].stat().st_mode&0o777==0o600
    rp.kill();rp.wait(timeout=15);services('rds','--postgres-bin',str(postgres));services('secretsmanager')
    until(lambda:'MasterUserSecret' not in document(rd))
    assert released(secrets)
    assert not paths[0].exists()
    assert sql(postgres,instance,rd,'SELECT 1;',password='caller-managed-password')=='1'
    api.delete_db_instance(DBInstanceIdentifier='managed',SkipFinalSnapshot=True)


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
    api.delete_db_instance(DBInstanceIdentifier='managed',SkipFinalSnapshot=True)
    until(lambda:released(secrets))


def test_restored_managed_database_publishes_its_own_password_before_available(services,postgres):
    (_,api,rd),(_,secrets,sd),_=owners(services,postgres)
    source=create(api);arn=source['MasterUserSecret']['SecretArn'];_,password=credentials(secrets,arn)
    sql(postgres,source,rd,"CREATE TABLE saved(value text); INSERT INTO saved VALUES ('snapshot');",password=password)
    api.create_db_snapshot(DBSnapshotIdentifier='backup',DBInstanceIdentifier='managed')
    restored=api.restore_db_instance_from_db_snapshot(DBInstanceIdentifier='restored',DBSnapshotIdentifier='backup',ManageMasterUserPassword=True)['DBInstance']
    new_arn=restored['MasterUserSecret']['SecretArn'];assert arn!=new_arn
    until(lambda:api.describe_db_instances(DBInstanceIdentifier='restored')['DBInstances'][0]['DBInstanceStatus']=='available')
    _,new_password=credentials(secrets,new_arn)
    assert new_password!=password
    assert sql(postgres,restored,rd,'SELECT value FROM saved;',password=new_password)=='snapshot'
    api.delete_db_instance(DBInstanceIdentifier='managed',SkipFinalSnapshot=True)
    until(lambda:len(secrets.list_secrets()['SecretList'])==1)
    assert credentials(secrets,new_arn)[1]==new_password
    api.delete_db_instance(DBInstanceIdentifier='restored',SkipFinalSnapshot=True)
    api.delete_db_snapshot(DBSnapshotIdentifier='backup')
    until(lambda:released(secrets))


def test_pending_disable_cannot_replace_password_or_lose_recovery_file(services,postgres):
    (rp,api,rd),(sp,secrets,sd),_=owners(services,postgres)
    instance=create(api);sp.kill();sp.wait(timeout=15)
    values=dict(DBInstanceIdentifier='managed',ManageMasterUserPassword=False,MasterUserPassword='first-manual-password',ApplyImmediately=True)
    error('InternalError',api.modify_db_instance,**values)
    error('InvalidDBInstanceState',api.modify_db_instance,**dict(values,MasterUserPassword='second-manual-password'))
    with sqlite3.connect(rd) as db:db.execute("CREATE TRIGGER reject_disable BEFORE UPDATE ON rds_resources WHEN json_extract(NEW.document,'$.Local.DisableManagedSecret')=1 BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError',api.modify_db_instance,**values)
    assert len(list(rd.with_suffix('.rds').glob('*/unmanaged-password.sql')))==1
    with sqlite3.connect(rd) as db:db.execute('DROP TRIGGER reject_disable')
    rp.kill();rp.wait(timeout=15);services('rds','--postgres-bin',str(postgres));services('secretsmanager')
    until(lambda:'MasterUserSecret' not in document(rd))
    assert sql(postgres,instance,rd,'SELECT 1;',password='first-manual-password')=='1'
    api.delete_db_instance(DBInstanceIdentifier='managed',SkipFinalSnapshot=True)


def test_failed_disable_intent_removes_private_file_and_keeps_managed_password(services,postgres):
    (_,api,rd),(_,secrets,sd),_=owners(services,postgres)
    instance=create(api);arn=instance['MasterUserSecret']['SecretArn'];_,password=credentials(secrets,arn)
    with sqlite3.connect(rd) as db:db.execute("CREATE TRIGGER reject_disable BEFORE UPDATE ON rds_resources WHEN json_extract(NEW.document,'$.Local.DisableManagedSecret')=1 BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError',api.modify_db_instance,DBInstanceIdentifier='managed',ManageMasterUserPassword=False,MasterUserPassword='manual-password',ApplyImmediately=True)
    assert not list(rd.with_suffix('.rds').glob('*/unmanaged-password.sql'))
    assert sql(postgres,instance,rd,'SELECT 1;',password=password)=='1'
    assert credentials(secrets,arn)[1]==password
    api.delete_db_instance(DBInstanceIdentifier='managed',SkipFinalSnapshot=True)


def secret_ipc(endpoint,action,body,account='000000000000',region='us-east-1'):
    return requests.post(endpoint,json=body,headers={'x-amz-target':'AwsEmulatedSecretsManager.'+action,'authorization':f'AWS4-HMAC-SHA256 Credential={account}/20261203/{region}/secretsmanager/aws4_request, SignedHeaders=host;x-amz-date, Signature=local'},timeout=10)


def test_receipts_scope_rotation_replay_and_release_fencing(services):
    services('kms');_,endpoint,database=services('secretsmanager')
    request={'Token':str(uuid.uuid4()),'VersionId':str(uuid.uuid4()),'ResourceId':'db-'+uuid.uuid4().hex.upper(),'Owner':'arn:aws:rds:us-east-1:000000000000:db:managed','Username':'developer'}
    first=secret_ipc(endpoint,'AcquireRdsSecret',request);assert first.status_code==200,first.text
    assert secret_ipc(endpoint,'AcquireRdsSecret',request).json()==first.json()
    assert secret_ipc(endpoint,'AcquireRdsSecret',dict(request,Username='other')).status_code==400
    version={'Token':request['Token'],'VersionId':request['VersionId']}
    for values in [{'account':'111111111111'},{'region':'eu-west-1'}]:
        assert secret_ipc(endpoint,'ReadRdsSecret',version,**values).status_code!=200
    finished=secret_ipc(endpoint,'FinishRdsRotation',version)
    assert finished.status_code==200 and secret_ipc(endpoint,'FinishRdsRotation',version).json()==finished.json()
    next_version=dict(version,VersionId=str(uuid.uuid4()))
    pending=secret_ipc(endpoint,'PrepareRdsRotation',next_version)
    assert pending.status_code==200 and pending.json()['Password']!=first.json()['Password']
    assert secret_ipc(endpoint,'PrepareRdsRotation',next_version).json()==pending.json()
    assert secret_ipc(endpoint,'PrepareRdsRotation',dict(version,VersionId=str(uuid.uuid4()))).status_code==400
    assert secret_ipc(endpoint,'FinishRdsRotation',next_version).status_code==200
    assert secret_ipc(endpoint,'ReadRdsSecret',version).status_code==400
    assert secret_ipc(endpoint,'ReleaseRdsSecret',{'Token':request['Token']}).json()['Released']
    assert secret_ipc(endpoint,'AcquireRdsSecret',request).status_code!=200
    request['Token']=str(uuid.uuid4())
    assert secret_ipc(endpoint,'ReleaseRdsSecret',{'Token':request['Token']}).status_code==200
    assert secret_ipc(endpoint,'AcquireRdsSecret',request).status_code!=200
    assert count(database,'secret_versions')==0


def test_local_key_owner_does_not_fall_back_to_discovered_kms(emulator,services,postgres,tmp_path):
    _,_,external=services('kms')
    _,rds_endpoint,rd=services('rds','--postgres-bin',str(postgres));api=client(rds_endpoint)
    full=os.environ['AWS_MOCK_RDS_CREDENTIALS_COMBINED_BINARY']
    process,endpoint,state=emulator('--postgres-bin',str(postgres),'--service-endpoints',str(tmp_path/'endpoints.json'),executable=full)
    services.endpoints['secretsmanager']=endpoint;publish(tmp_path,services.endpoints)
    secrets=client(endpoint,'secretsmanager')
    instance=create(api);arn=instance['MasterUserSecret']['SecretArn'];first,password=credentials(secrets,arn)
    assert count(state,'kms_keys')>0 and count(external,'kms_keys')==0
    process.kill();process.wait(timeout=15)
    process,_,_=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ['AWS_MOCK_SECRETSMANAGER_BINARY'])
    error('NotImplemented',secrets.get_secret_value,SecretId=arn)
    error('NotImplemented',rotate,api=api)
    assert sql(postgres,instance,rd,'SELECT 1;',password=password)=='1'
    assert count(external,'kms_keys')==0
    process.kill();process.wait(timeout=15)
    emulator('--postgres-bin',str(postgres),'--service-endpoints',str(tmp_path/'endpoints.json'),executable=full)
    until(lambda:'PendingSecretVersion' not in document(rd)['Local'])
    assert credentials(secrets,arn)[0]!=first
    api.delete_db_instance(DBInstanceIdentifier='managed',SkipFinalSnapshot=True)
    until(lambda:released(secrets))


def test_slow_secret_owner_does_not_block_user_actions_behind_every_rotation(services,postgres,tmp_path):
    (_,api,rd),(_,secrets,sd),_=owners(services,postgres)
    instances={name:create(api,name=name) for name in ['first','second','third']}
    arn=instances['third']['MasterUserSecret']['SecretArn'];initial=credentials(secrets,arn)
    with intercepted(services,tmp_path,'PrepareRdsRotation','delay') as (accepted,release),ThreadPoolExecutor() as pool:
        with sqlite3.connect(rd) as db:db.execute("UPDATE rds_resources SET document=json_set(document,'$.Local.NextSecretRotation',0) WHERE kind='db'")
        assert accepted.wait(5)
        future=pool.submit(api.stop_db_instance,DBInstanceIdentifier='third')
        try:assert future.result(timeout=8)['DBInstance']['DBInstanceStatus']=='stopped'
        finally:release.set()
    assert credentials(secrets,arn)==initial
    for name in instances:api.delete_db_instance(DBInstanceIdentifier=name,SkipFinalSnapshot=True)
    until(lambda:released(secrets))
