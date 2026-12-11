"""Regional replicas use independent KMS and recover pending copies after crashes."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import uuid

import pytest
from botocore.exceptions import BotoCoreError

from test_discovered_logs import services, until
from test_rds import client, error
from test_secretsmanager_discovered_writes import independent, delayed_kms
from test_service_discovery import publish


def regional(services, region='eu-west-1'):
    return (client(services.endpoints['secretsmanager'], 'secretsmanager', region=region),
            client(services.endpoints['kms'], 'kms', region=region))


def status(api, arn):
    return {row['Region']: row['Status'] for row in api.describe_secret(SecretId=arn)['ReplicationStatus']}


def test_encrypted_replicas_values_metadata_history_and_key_retirement(independent, services):
    api, kms, source, target, database = independent
    replica, regional_kms = regional(services)
    other, other_kms = regional(services, 'ap-southeast-1')
    key = kms.create_key()['KeyMetadata']['Arn']
    regional_key = regional_kms.create_key()['KeyMetadata']['Arn']
    first = api.create_secret(Name='replicated', SecretBinary=b'\x00\xff'*32768, KmsKeyId=key,
        AddReplicaRegions=[{'Region':'eu-west-1','KmsKeyId':regional_key}, {'Region':'ap-southeast-1'}])
    arn = first['ARN']
    assert all(row['Status']=='InSync' for row in first['ReplicationStatus'])
    assert 'KmsKeyId' not in other.describe_secret(SecretId='replicated')
    assert other_kms.describe_key(KeyId='alias/aws/secretsmanager')['KeyMetadata']['KeyManager']=='AWS'
    for value in ['previous', 'current']:
        api.put_secret_value(SecretId=arn, SecretString=value)
    kms.disable_key(KeyId=key)
    assert replica.get_secret_value(SecretId='replicated')['SecretString']=='current'
    kms.enable_key(KeyId=key)
    api.update_secret(SecretId=arn, KmsKeyId=kms.create_key()['KeyMetadata']['Arn'])
    kms.disable_key(KeyId=key)
    api.put_secret_value(SecretId=arn, SecretString='after source key retirement')
    api.tag_resource(SecretId=arn, Tags=[{'Key':'stage','Value':'replicated'}])
    policy=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Principal':{'AWS':'arn:aws:iam::000000000000:root'},'Action':'secretsmanager:GetSecretValue','Resource':'*'}]})
    api.put_resource_policy(SecretId=arn, ResourcePolicy=policy)
    for remote in [replica,other]:
        assert remote.get_secret_value(SecretId='replicated')['SecretString']=='after source key retirement'
        assert remote.get_secret_value(SecretId='replicated', VersionId=first['VersionId'])['SecretBinary']==b'\x00\xff'*32768
        assert remote.describe_secret(SecretId='replicated')['Tags']==[{'Key':'stage','Value':'replicated'}]
        assert remote.get_resource_policy(SecretId='replicated')['ResourcePolicy']==policy
    # Re-encrypt old history using the regional copy when its primary key is retired.
    replacement=regional_kms.create_key()['KeyMetadata']['Arn']
    api.replicate_secret_to_regions(SecretId=arn, AddReplicaRegions=[{'Region':'eu-west-1','KmsKeyId':replacement}])
    regional_kms.disable_key(KeyId=regional_key)
    assert replica.get_secret_value(SecretId='replicated',VersionId=first['VersionId'])['SecretBinary']==b'\x00\xff'*32768
    api.delete_resource_policy(SecretId=arn);api.untag_resource(SecretId=arn,TagKeys=['stage'])
    api.update_secret_version_stage(SecretId=arn,VersionStage='HISTORY',MoveToVersionId=first['VersionId'])
    assert replica.get_secret_value(SecretId='replicated',VersionStage='HISTORY')['SecretBinary']==b'\x00\xff'*32768
    assert 'ResourcePolicy' not in replica.get_resource_policy(SecretId='replicated')
    assert replica.describe_secret(SecretId='replicated')['Tags']==[]
    with sqlite3.connect(database) as db:
        assert not db.execute('SELECT 1 FROM secret_replication_jobs').fetchone()
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='kms_keys'").fetchone()
        assert all('SecretString' not in json.loads(row[0]) and 'SecretBinary' not in json.loads(row[0]) for row in db.execute('SELECT document FROM secret_versions'))
    source.kill();source.wait(timeout=10);target.kill();target.wait(timeout=10)
    services('secretsmanager');services('kms')
    assert replica.get_secret_value(SecretId='replicated')['SecretString']=='after source key retirement'


def test_failures_preserve_replica_and_retry_explicitly(independent, services):
    api,kms,_,_,database=independent
    replica,regional_kms=regional(services)
    key=kms.create_key()['KeyMetadata']['Arn'];regional_key=regional_kms.create_key()['KeyMetadata']['Arn']
    arn=api.create_secret(Name='failure',SecretString='original',KmsKeyId=key,AddReplicaRegions=[{'Region':'eu-west-1','KmsKeyId':regional_key},{'Region':'ap-southeast-1'}])['ARN']
    regional_kms.disable_key(KeyId=regional_key)
    api.put_secret_value(SecretId=arn,SecretString='updated')
    assert status(api,arn)=={'eu-west-1':'Failed','ap-southeast-1':'InSync'}
    regional_kms.enable_key(KeyId=regional_key)
    assert replica.get_secret_value(SecretId='failure')['SecretString']=='original'
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_replica BEFORE UPDATE ON secret_versions WHEN OLD.arn LIKE '%:eu-west-1:%' BEGIN SELECT RAISE(ABORT,'injected'); END")
    request={'SecretId':arn,'AddReplicaRegions':[{'Region':'eu-west-1','KmsKeyId':regional_key}]}
    assert api.replicate_secret_to_regions(**request)['ReplicationStatus'][1]['Status']=='Failed'
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_replica')
    assert replica.get_secret_value(SecretId='failure')['SecretString']=='original'
    api.replicate_secret_to_regions(**request)
    assert status(api,arn)=={'eu-west-1':'InSync','ap-southeast-1':'InSync'}
    assert replica.get_secret_value(SecretId='failure')['SecretString']=='updated'


def test_forced_overwrite_never_reuses_promoted_payloads_or_deletes_on_failure(independent,services):
    api,kms,_,_,_=independent
    replica,regional_kms=regional(services)
    key=kms.create_key()['KeyMetadata']['Arn'];regional_key=regional_kms.create_key()['KeyMetadata']['Arn']
    first=api.create_secret(Name='forked',SecretString='original',KmsKeyId=key,AddReplicaRegions=[{'Region':'eu-west-1','KmsKeyId':regional_key}])
    arn=first['ARN'];replica.stop_replication_to_replica(SecretId='forked')
    token=str(uuid.uuid4())
    api.put_secret_value(SecretId=arn,SecretString='primary',ClientRequestToken=token)
    replica.put_secret_value(SecretId='forked',SecretString='independent',ClientRequestToken=token)
    request={'SecretId':arn,'AddReplicaRegions':[{'Region':'eu-west-1','KmsKeyId':regional_key}],'ForceOverwriteReplicaSecret':True}
    regional_kms.disable_key(KeyId=regional_key)
    assert api.replicate_secret_to_regions(**request)['ReplicationStatus'][0]['Status']=='Failed'
    regional_kms.enable_key(KeyId=regional_key)
    assert replica.get_secret_value(SecretId='forked')['SecretString']=='independent'
    assert api.replicate_secret_to_regions(**request)['ReplicationStatus'][0]['Status']=='InSync'
    assert replica.get_secret_value(SecretId='forked')['SecretString']=='primary'
    error('InvalidRequestException',replica.put_secret_value,SecretId='forked',SecretString='forbidden')


@pytest.mark.parametrize('change',['tag','write','remove','promote','target-key'])
def test_delayed_replica_revalidates_source_and_cancellation(independent,services,tmp_path,change):
    api,kms,_,_,database=independent
    replica,regional_kms=regional(services)
    key=kms.create_key()['KeyMetadata']['Arn'];regional_key=regional_kms.create_key()['KeyMetadata']['Arn']
    arn=api.create_secret(Name='races',SecretString='original',KmsKeyId=key,AddReplicaRegions=[{'Region':'eu-west-1','KmsKeyId':regional_key}])['ARN']
    replacement=regional_kms.create_key()['KeyMetadata']['Arn']
    with delayed_kms(services,tmp_path,services.endpoints['kms']) as (accepted,release), ThreadPoolExecutor() as pool:
        future=pool.submit(api.replicate_secret_to_regions,SecretId=arn,AddReplicaRegions=[{'Region':'eu-west-1','KmsKeyId':replacement}])
        assert accepted.wait(5)
        replica.get_secret_value(SecretId='races')
        if change=='tag': api.tag_resource(SecretId=arn,Tags=[{'Key':'concurrent','Value':'preserved'}])
        if change=='write': api.put_secret_value(SecretId=arn,SecretString='concurrent value')
        if change=='remove': api.remove_regions_from_replication(SecretId=arn,RemoveReplicaRegions=['eu-west-1'])
        if change=='promote':
            replica.stop_replication_to_replica(SecretId='races')
            replica.put_secret_value(SecretId='races',SecretString='promoted value')
        if change=='target-key': api.replicate_secret_to_regions(SecretId=arn,AddReplicaRegions=[{'Region':'eu-west-1','KmsKeyId':regional_key}])
        release.set();future.result(timeout=10)
    if change=='remove':error('ResourceNotFoundException',replica.get_secret_value,SecretId='races')
    else:
        # Check read metadata before another GetSecretValue could recreate it.
        history=replica.list_secret_version_ids(SecretId='races')['Versions']
        assert any('LastAccessedDate' in row for row in history)
        assert 'LastAccessedDate' in replica.describe_secret(SecretId='races')
        value=replica.get_secret_value(SecretId='races')['SecretString']
        assert value=={'write':'concurrent value','promote':'promoted value'}.get(change,'original')
        if change=='tag':assert replica.describe_secret(SecretId='races')['Tags']==[{'Key':'concurrent','Value':'preserved'}]
        if change=='target-key':assert replica.describe_secret(SecretId='races')['KmsKeyId']==regional_key
    with sqlite3.connect(database) as db:assert not db.execute('SELECT 1 FROM secret_replication_jobs').fetchone()


def test_crash_after_remote_encryption_recovers_durable_copy(independent,services,tmp_path):
    api,kms,source,_,database=independent
    replica,regional_kms=regional(services)
    key=kms.create_key()['KeyMetadata']['Arn'];regional_key=regional_kms.create_key()['KeyMetadata']['Arn']
    arn=api.create_secret(Name='crash',SecretString='durable',KmsKeyId=key)['ARN']
    with delayed_kms(services,tmp_path,services.endpoints['kms']) as (accepted,release),ThreadPoolExecutor() as pool:
        future=pool.submit(api.replicate_secret_to_regions,SecretId=arn,AddReplicaRegions=[{'Region':'eu-west-1','KmsKeyId':regional_key}])
        assert accepted.wait(5)
        source.kill();source.wait(timeout=10);release.set()
        with pytest.raises(BotoCoreError):future.result(timeout=10)
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM secret_replication_jobs').fetchone()[0]==1
    source,_,_=services('secretsmanager',discovery=False)
    assert status(api,arn)=={'eu-west-1':'InProgress'}
    source.kill();source.wait(timeout=10);services('secretsmanager')
    until(lambda:status(api,arn)=={'eu-west-1':'InSync'})
    assert replica.get_secret_value(SecretId='crash')['SecretString']=='durable'


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_terraform_independent_replica_lifecycle(independent,services,tmp_path,version):
    api,kms,source,target,_=independent
    services('sts')
    replica,_=regional(services);other,_=regional(services,'ap-southeast-1')
    terraform=str(Path('.tools/terraform').resolve());work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/secretsmanager-replication',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    path=work/'main.tf';path.write_text(path.read_text().replace('= 6.70.0','= '+version))
    shutil.copyfile(f'tests/terraform/provider-compatibility/{version}.lock.hcl',work/'.terraform.lock.hcl')
    (work/'local.auto.tfvars.json').write_text(json.dumps({'endpoint':api.meta.endpoint_url,'service_endpoints':services.endpoints,'enable_kms':True}))
    def run(*args):
        result=subprocess.run([terraform,*args,'-input=false','-no-color'],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    arn=json.loads(subprocess.check_output([terraform,'output','-json','secret_arn'],cwd=work))
    assert json.loads(replica.get_secret_value(SecretId='rust-terraform-app-secret')['SecretString'])['password']=='local-development-password'
    assert 'No changes' in run('plan','-detailed-exitcode')
    subprocess.run([terraform,'state','rm','aws_secretsmanager_secret.app'],cwd=work,check=True,capture_output=True,timeout=30)
    result=subprocess.run([terraform,'import','-input=false','-no-color','aws_secretsmanager_secret.app',arn],cwd=work,text=True,capture_output=True,timeout=120)
    assert result.returncode==0,result.stdout+result.stderr
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables=['-var=password=updated-password','-var=replica_regions=["eu-west-1","ap-southeast-1"]']
    run('apply','-auto-approve',*variables)
    for remote in [api,replica,other]:assert json.loads(remote.get_secret_value(SecretId='rust-terraform-app-secret')['SecretString'])['password']=='updated-password'
    source.kill();source.wait(timeout=10);target.kill();target.wait(timeout=10)
    services('secretsmanager');services('kms')
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    api.remove_regions_from_replication(SecretId=arn,RemoveReplicaRegions=['eu-west-1']);run('apply','-auto-approve',*variables)
    assert json.loads(replica.get_secret_value(SecretId='rust-terraform-app-secret')['SecretString'])['password']=='updated-password'
    variables[-1]='-var=replica_regions=["eu-west-1"]';run('apply','-auto-approve',*variables)
    error('ResourceNotFoundException',other.describe_secret,SecretId='rust-terraform-app-secret')
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    run('destroy','-auto-approve',*variables)
    for remote in [api,replica,other]:assert remote.list_secrets(IncludePlannedDeletion=True)['SecretList']==[]


def test_replication_checkpoints_preserve_source_and_target_on_failure(independent,services):
    api,kms,source,_,database=independent
    replica,regional_kms=regional(services)
    key=kms.create_key()['KeyMetadata']['Arn'];regional_key=regional_kms.create_key()['KeyMetadata']['Arn']
    arn=api.create_secret(Name='checkpoints',SecretString='original',KmsKeyId=key,AddReplicaRegions=[{'Region':'eu-west-1','KmsKeyId':regional_key}])['ARN']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_enqueue BEFORE INSERT ON secret_replication_jobs BEGIN SELECT RAISE(ABORT,'injected'); END")
    error('InternalError',api.put_secret_value,SecretId=arn,SecretString='must rollback')
    assert api.get_secret_value(SecretId=arn)['SecretString']=='original'
    assert replica.get_secret_value(SecretId='checkpoints')['SecretString']=='original'
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_enqueue')
        db.execute("CREATE TRIGGER reject_ack BEFORE UPDATE ON secrets WHEN OLD.arn LIKE '%:us-east-1:%' AND json_extract(OLD.document,'$.ReplicationStatus[0].Status')='InProgress' AND json_extract(NEW.document,'$.ReplicationStatus[0].Status')='InSync' BEGIN SELECT RAISE(ABORT,'injected'); END")
    token=str(uuid.uuid4())
    error('InternalError',api.put_secret_value,SecretId=arn,SecretString='committed source',ClientRequestToken=token)
    assert status(api,arn)=={'eu-west-1':'InProgress'}
    assert api.get_secret_value(SecretId=arn)['SecretString']=='committed source'
    assert replica.get_secret_value(SecretId='checkpoints')['SecretString']=='original'
    source.kill();source.wait(timeout=10)
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_ack')
    services('secretsmanager')
    until(lambda:status(api,arn)=={'eu-west-1':'InSync'})
    assert replica.get_secret_value(SecretId='checkpoints')['SecretString']=='committed source'
    assert api.put_secret_value(SecretId=arn,SecretString='committed source',ClientRequestToken=token)['VersionId']==token


def test_missing_discovery_keeps_encrypted_replication_pending(independent,services,tmp_path):
    api,kms,_,_,database=independent
    replica,regional_kms=regional(services)
    key=kms.create_key()['KeyMetadata']['Arn'];regional_key=regional_kms.create_key()['KeyMetadata']['Arn']
    arn=api.create_secret(Name='discovery',SecretString='preserved',KmsKeyId=key)['ARN']
    publish(tmp_path,{name:url for name,url in services.endpoints.items() if name!='kms'})
    result=api.replicate_secret_to_regions(SecretId=arn,AddReplicaRegions=[{'Region':'eu-west-1','KmsKeyId':regional_key}])
    assert result['ReplicationStatus'][0]['Status']=='InProgress'
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM secret_replication_jobs').fetchone()[0]==1
    publish(tmp_path,services.endpoints)
    until(lambda:status(api,arn)=={'eu-west-1':'InSync'})
    assert replica.get_secret_value(SecretId='discovery')['SecretString']=='preserved'


@pytest.mark.parametrize('primary_region,target_region,partition',[('us-gov-west-1','us-gov-east-1','aws-us-gov'),('cn-north-1','cn-northwest-1','aws-cn')])
def test_replica_crypto_context_and_scope(independent,services,primary_region,target_region,partition):
    _,_,_,_,database=independent
    endpoints=services.endpoints
    account='111122223333'
    api=client(endpoints['secretsmanager'],'secretsmanager',region=primary_region,account=account)
    replica=client(endpoints['secretsmanager'],'secretsmanager',region=target_region,account=account)
    kms=client(endpoints['kms'],'kms',region=primary_region,account=account)
    key=kms.create_key()['KeyMetadata']['Arn']
    arn=api.create_secret(Name='scoped',SecretString='regional',KmsKeyId=key,AddReplicaRegions=[{'Region':target_region}])['ARN']
    remote=replica.get_secret_value(SecretId='scoped')
    assert remote['SecretString']=='regional'
    assert remote['ARN'].startswith(f'arn:{partition}:secretsmanager:{target_region}:{account}:')
    error('ResourceNotFoundException',client(endpoints['secretsmanager'],'secretsmanager',region=target_region).get_secret_value,SecretId=remote['ARN'])
    with sqlite3.connect(database) as db:
        ciphertext=db.execute('SELECT document FROM secret_versions WHERE arn=?',(arn,)).fetchone()[0]
        db.execute('UPDATE secret_versions SET document=? WHERE arn=?',(ciphertext,remote['ARN']))
    error('DecryptionFailure',replica.get_secret_value,SecretId='scoped')
    assert api.get_secret_value(SecretId=arn)['SecretString']=='regional'


def test_existing_combined_replica_ciphertext_survives_separation(emulator,services,tmp_path):
    baseline=os.environ.get('AWS_MOCK_SECRETS_KMS_BASELINE')
    if not baseline:pytest.skip('Set AWS_MOCK_SECRETS_KMS_BASELINE to the existing combined executable')
    donor,endpoint,database=emulator(executable=baseline)
    api=client(endpoint,'secretsmanager');kms=client(endpoint,'kms')
    key=kms.create_key()['KeyMetadata']['Arn']
    arn=api.create_secret(Name='migrated',SecretString='original ciphertext',KmsKeyId=key,AddReplicaRegions=[{'Region':'eu-west-1'}])['ARN']
    donor.terminate();assert donor.wait(timeout=20)==0
    directory=tmp_path/'kms';directory.mkdir()
    with sqlite3.connect(database) as source,sqlite3.connect(directory/'state.sqlite') as target:source.backup(target)
    services('kms');_,endpoint,new_database=services('secretsmanager')
    with sqlite3.connect(database) as source,sqlite3.connect(new_database) as target:
        for table in ['secrets','secret_versions']:
            for row in source.execute('SELECT * FROM '+table):target.execute('INSERT INTO '+table+' VALUES ('+','.join('?' for _ in row)+')',row)
    api=client(endpoint,'secretsmanager');replica,_=regional(services)
    assert replica.get_secret_value(SecretId='migrated')['SecretString']=='original ciphertext'
    api.put_secret_value(SecretId=arn,SecretString='independent update')
    assert status(api,arn)=={'eu-west-1':'InSync'}
    assert replica.get_secret_value(SecretId='migrated')['SecretString']=='independent update'
    assert replica.get_secret_value(SecretId='migrated',VersionStage='AWSPREVIOUS')['SecretString']=='original ciphertext'


def test_overwriting_promoted_primary_cancels_its_inflight_copies(independent,services,tmp_path):
    api,kms,_,_,database=independent
    replica,regional_kms=regional(services);other,other_kms=regional(services,'ap-southeast-1')
    key=kms.create_key()['KeyMetadata']['Arn'];regional_key=regional_kms.create_key()['KeyMetadata']['Arn']
    arn=api.create_secret(Name='promoted-primary',SecretString='original',KmsKeyId=key,AddReplicaRegions=[{'Region':'eu-west-1','KmsKeyId':regional_key}])['ARN']
    replica.stop_replication_to_replica(SecretId='promoted-primary')
    replica.replicate_secret_to_regions(SecretId='promoted-primary',AddReplicaRegions=[{'Region':'ap-southeast-1'}])
    replacement=other_kms.create_key()['KeyMetadata']['Arn']
    with delayed_kms(services,tmp_path,services.endpoints['kms']) as (accepted,release),ThreadPoolExecutor() as pool:
        future=pool.submit(replica.replicate_secret_to_regions,SecretId='promoted-primary',AddReplicaRegions=[{'Region':'ap-southeast-1','KmsKeyId':replacement}])
        assert accepted.wait(5)
        api.replicate_secret_to_regions(SecretId=arn,AddReplicaRegions=[{'Region':'eu-west-1','KmsKeyId':regional_key}],ForceOverwriteReplicaSecret=True)
        release.set();future.result(timeout=10)
    assert replica.describe_secret(SecretId='promoted-primary')['PrimaryRegion']=='us-east-1'
    assert other.describe_secret(SecretId='promoted-primary').get('KmsKeyId')!=replacement
    with sqlite3.connect(database) as db:assert not db.execute('SELECT 1 FROM secret_replication_jobs').fetchone()


def test_unavailable_key_cannot_starve_default_key_recovery(independent,services,tmp_path):
    api,kms,_,_,database=independent
    key=kms.create_key()['KeyMetadata']['Arn']
    sources=[api.create_secret(Name=f'pending-{i}',SecretString='encrypted',KmsKeyId=key)['ARN'] for i in range(33)]
    publish(tmp_path,{'secretsmanager':services.endpoints['secretsmanager']})
    for arn in sources:
        api.replicate_secret_to_regions(SecretId=arn,AddReplicaRegions=[{'Region':'eu-west-1'}])
    kms.disable_key(KeyId=key)
    publish(tmp_path,services.endpoints)
    # A failed acknowledgement behind a full batch of unavailable-key work must
    # recover independently using the regional default key.
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_default_ack BEFORE UPDATE ON secrets WHEN NEW.name='default-key' AND NEW.region='us-east-1' AND json_extract(NEW.document,'$.ReplicationStatus[0].Status')='InSync' BEGIN SELECT RAISE(ABORT,'injected'); END")
    error('InternalError',api.create_secret,Name='default-key',SecretString='recoverable',AddReplicaRegions=[{'Region':'eu-west-1'}])
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_default_ack')
    until(lambda:status(api,'default-key')=={'eu-west-1':'InSync'})
    replica,_=regional(services)
    assert replica.get_secret_value(SecretId='default-key')['SecretString']=='recoverable'
    assert all(status(api,arn)['eu-west-1'] in ['InProgress','Failed'] for arn in sources)
