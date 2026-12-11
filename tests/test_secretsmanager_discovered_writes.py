"""Independent KMS encryption commits secret metadata and versions atomically."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import threading
import time
import uuid
from urllib.parse import parse_qs

import pytest
import requests
from botocore.exceptions import ClientError, BotoCoreError

from test_discovered_logs import services
from test_rds import client, error
from test_service_discovery import publish


@pytest.fixture
def independent(services):
    target, key_endpoint, _ = services('kms')
    source, endpoint, database = services('secretsmanager')
    return client(endpoint,'secretsmanager'), client(key_endpoint,'kms'), source, target, database


@contextmanager
def delayed_kms(services, tmp_path, endpoint, action='Encrypt', service='kms'):
    accepted, release = threading.Event(), threading.Event()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args): pass
        def do_POST(self):
            body = self.rfile.read(int(self.headers['content-length']))
            with requests.Session() as http:
                http.trust_env = False
                response = http.post(endpoint, data=body, headers={k:v for k,v in self.headers.items() if k.lower()!='host'}, timeout=5)
            query_action = parse_qs(body.decode()).get('Action', [None])[0] if self.headers.get('content-type', '').startswith('application/x-www-form-urlencoded') else None
            target = self.headers.get('x-amz-target','').rsplit('.',1)[-1]
            target = target.removeprefix('SecretsManager').removeprefix('ParameterStore') if service == 'kms' else target
            matches = target == action or (service == 'kms' and action == 'Encrypt' and target == 'GenerateDataKey') or query_action == action
            validation = service == 'kms' and json.loads(body).get('EncryptionContext',{}).get('SecretVersionId') == 'RequestToValidateKeyAccess' if query_action is None else False
            if matches and not validation and not accepted.is_set():
                accepted.set(); release.wait(10)
            try:
                self.send_response(response.status_code)
                self.send_header('content-length',str(len(response.content)))
                self.end_headers(); self.wfile.write(response.content)
            except (BrokenPipeError, ConnectionResetError): pass

    server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    publish(tmp_path,dict(services.endpoints, **{service:f'http://127.0.0.1:{server.server_port}'}))
    try: yield accepted,release
    finally:
        release.set();server.shutdown();server.server_close();thread.join(timeout=5)
        publish(tmp_path,services.endpoints)


def test_independent_values_sizes_tokens_stages_and_restarts(independent, services):
    api,kms,source,target,database=independent
    key=kms.create_key()['KeyMetadata']['Arn']
    created=api.create_secret(Name='application',KmsKeyId=key,SecretString='private-initial-password')
    arn=created['ARN'];token=str(uuid.uuid4())
    pending=api.put_secret_value(SecretId=arn,ClientRequestToken=token,SecretBinary=b'\x00\xff'*32768,VersionStages=['AWSPENDING'])
    assert api.get_secret_value(SecretId=arn)['SecretString']=='private-initial-password'
    replay=api.put_secret_value(SecretId=arn,ClientRequestToken=token,SecretBinary=b'\x00\xff'*32768,VersionStages=['ignored-on-retry'])
    assert replay['VersionId']==pending['VersionId'] and replay['VersionStages']==['AWSPENDING']
    error('ResourceExistsException',api.put_secret_value,SecretId=arn,ClientRequestToken=token,SecretString='different')
    api.update_secret_version_stage(SecretId=arn,VersionStage='AWSCURRENT',MoveToVersionId=token,RemoveFromVersionId=created['VersionId'])
    assert api.get_secret_value(SecretId=arn)['SecretBinary']==b'\x00\xff'*32768
    escaped=api.create_secret(Name='escaped',KmsKeyId=key,SecretString='\x01'*65536)
    assert api.get_secret_value(SecretId=escaped['ARN'])['SecretString']=='\x01'*65536
    assert api.create_secret(Name='application',ClientRequestToken=created['VersionId'],SecretString='private-initial-password')['ARN']==arn
    error('InvalidParameterException',api.create_secret,Name='application',ClientRequestToken=created['VersionId'])
    error('ResourceExistsException',api.create_secret,Name='application',ClientRequestToken=str(uuid.uuid4()))
    assert len(api.list_secret_version_ids(SecretId=arn,IncludeDeprecated=True)['Versions'])==2
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='kms_keys'").fetchone()
        assert all('SecretString' not in json.loads(row[0]) and 'SecretBinary' not in json.loads(row[0]) for row in db.execute('SELECT document FROM secret_versions'))
    target.kill();target.wait(timeout=10)
    error('EncryptionFailure',api.put_secret_value,SecretId=arn,SecretString='must-not-persist')
    api.update_secret(SecretId=arn,Description='available without KMS')
    source.kill();source.wait(timeout=10)
    services('secretsmanager');services('kms')
    assert api.describe_secret(SecretId=arn)['Description']=='available without KMS'
    assert api.get_secret_value(SecretId=arn)['SecretBinary']==b'\x00\xff'*32768
    for path in [database,database.with_name(database.name+'-wal'),database.parent/'server.log']:
        if path.exists():
            data=path.read_bytes()
            assert b'private-initial-password' not in data and b'must-not-persist' not in data


def test_key_changes_and_failed_commits_preserve_metadata_and_history(independent):
    api,kms,_,_,database=independent
    first=kms.create_key()['KeyMetadata']['Arn'];second=kms.create_key()['KeyMetadata']['Arn']
    kms.disable_key(KeyId=first)
    error('EncryptionFailure',api.create_secret,Name='application',KmsKeyId=first,SecretString='rejected')
    assert api.list_secrets()['SecretList']==[]
    kms.enable_key(KeyId=first)
    original=api.create_secret(Name='application',KmsKeyId=first,SecretString='deprecated');arn=original['ARN']
    api.put_secret_value(SecretId=arn,SecretString='previous')
    api.put_secret_value(SecretId=arn,SecretString='current')
    pending=api.put_secret_value(SecretId=arn,SecretString='pending',VersionStages=['AWSPENDING'])
    kms.disable_key(KeyId=second)
    error('EncryptionFailure',api.update_secret,SecretId=arn,KmsKeyId=second,Description='rejected')
    assert api.describe_secret(SecretId=arn)['KmsKeyId']==first
    assert 'Description' not in api.describe_secret(SecretId=arn)
    kms.enable_key(KeyId=second)
    with sqlite3.connect(database) as db:
        before=db.execute('SELECT id,document FROM secret_versions ORDER BY id').fetchall()
        db.execute("CREATE TRIGGER fail_secret_update BEFORE UPDATE ON secrets BEGIN SELECT RAISE(FAIL,'commit failed'); END")
    error('InternalError',api.update_secret,SecretId=arn,KmsKeyId=second,Description='rolled back')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT id,document FROM secret_versions ORDER BY id').fetchall()==before
        db.execute('DROP TRIGGER fail_secret_update')
    assert api.describe_secret(SecretId=arn)['KmsKeyId']==first
    api.update_secret(SecretId=arn,KmsKeyId=second,Description='committed')
    kms.disable_key(KeyId=first)
    assert api.get_secret_value(SecretId=arn)['SecretString']=='current'
    assert api.get_secret_value(SecretId=arn,VersionStage='AWSPREVIOUS')['SecretString']=='previous'
    assert api.get_secret_value(SecretId=arn,VersionStage='AWSPENDING')['VersionId']==pending['VersionId']
    error('DecryptionFailure',api.get_secret_value,SecretId=arn,VersionId=original['VersionId'])
    token=str(uuid.uuid4())
    with sqlite3.connect(database) as db: db.execute("CREATE TRIGGER fail_version BEFORE INSERT ON secret_versions BEGIN SELECT RAISE(FAIL,'version commit failed'); END")
    error('InternalError',api.put_secret_value,SecretId=arn,ClientRequestToken=token,SecretString='after-failure')
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_version')
    assert api.get_secret_value(SecretId=arn)['SecretString']=='current'
    api.put_secret_value(SecretId=arn,ClientRequestToken=token,SecretString='after-failure')
    assert api.get_secret_value(SecretId=arn)['SecretString']=='after-failure'


@pytest.mark.parametrize('change',['metadata','delete','key','stage'])
def test_delayed_encryption_preserves_concurrent_mutations(independent,services,tmp_path,change):
    api,kms,_,_,_=independent
    first=kms.create_key()['KeyMetadata']['Arn'];second=kms.create_key()['KeyMetadata']['Arn']
    original=api.create_secret(Name='application',KmsKeyId=first,SecretString='original');arn=original['ARN']
    with delayed_kms(services,tmp_path,kms.meta.endpoint_url) as (accepted,release):
        with ThreadPoolExecutor(1) as pool:
            pending=pool.submit(api.put_secret_value,SecretId=arn,SecretString='delayed-new-value')
            assert accepted.wait(10)
            began=time.monotonic()
            if change=='delete': api.delete_secret(SecretId=arn,ForceDeleteWithoutRecovery=True)
            elif change=='key': api.update_secret(SecretId=arn,KmsKeyId=second)
            elif change=='stage': api.put_secret_value(SecretId=arn,SecretString='concurrent-version')
            else: api.tag_resource(SecretId=arn,Tags=[{'Key':'during','Value':'encryption'}])
            assert time.monotonic()-began<2
            release.set()
            if change=='delete':
                with pytest.raises(ClientError,match='ResourceNotFoundException'): pending.result(timeout=10)
            else:
                result=pending.result(timeout=10)
                assert api.get_secret_value(SecretId=arn)['VersionId']==result['VersionId']
                if change=='metadata': assert api.describe_secret(SecretId=arn)['Tags']==[{'Key':'during','Value':'encryption'}]
                if change=='stage': assert api.get_secret_value(SecretId=arn,VersionStage='AWSPREVIOUS')['SecretString']=='concurrent-version'
                if change=='key':
                    kms.disable_key(KeyId=first)
                    assert api.get_secret_value(SecretId=arn)['SecretString']=='delayed-new-value'


def test_rekey_retries_after_concurrent_new_version(independent,services,tmp_path):
    api,kms,_,_,_=independent
    first=kms.create_key()['KeyMetadata']['Arn'];second=kms.create_key()['KeyMetadata']['Arn']
    arn=api.create_secret(Name='application',KmsKeyId=first,SecretString='original')['ARN']
    with delayed_kms(services,tmp_path,kms.meta.endpoint_url) as (accepted,release):
        with ThreadPoolExecutor(1) as pool:
            pending=pool.submit(api.update_secret,SecretId=arn,KmsKeyId=second,Description='new key')
            assert accepted.wait(10)
            newer=api.put_secret_value(SecretId=arn,SecretString='arrived-during-rekey')
            api.tag_resource(SecretId=arn,Tags=[{'Key':'concurrent','Value':'kept'}])
            release.set();pending.result(timeout=15)
    kms.disable_key(KeyId=first)
    assert api.get_secret_value(SecretId=arn)['VersionId']==newer['VersionId']
    assert api.get_secret_value(SecretId=arn,VersionStage='AWSPREVIOUS')['SecretString']=='original'
    assert api.describe_secret(SecretId=arn)['Tags']==[{'Key':'concurrent','Value':'kept'}]


@pytest.mark.parametrize('same',[True,False])
def test_concurrent_create_tokens_cannot_overwrite_winner(independent,services,tmp_path,same):
    api,kms,_,_,database=independent
    key=kms.create_key()['KeyMetadata']['Arn'];token=str(uuid.uuid4())
    with delayed_kms(services,tmp_path,kms.meta.endpoint_url) as (accepted,release):
        with ThreadPoolExecutor(1) as pool:
            pending=pool.submit(api.create_secret,Name='contended',KmsKeyId=key,SecretString='first-value',ClientRequestToken=token)
            assert accepted.wait(10)
            winner=api.create_secret(Name='contended',KmsKeyId=key,SecretString='first-value' if same else 'second-value',ClientRequestToken=token)
            release.set()
            if same: assert pending.result(timeout=10)['ARN']==winner['ARN']
            else:
                with pytest.raises(ClientError,match='ResourceExistsException'): pending.result(timeout=10)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM secrets').fetchone()[0]==1
        assert db.execute('SELECT count(*) FROM secret_versions').fetchone()[0]==1


def test_crash_after_encryption_before_commit_leaves_retryable_version(independent,services,tmp_path):
    api,kms,source,_,database=independent
    key=kms.create_key()['KeyMetadata']['Arn']
    arn=api.create_secret(Name='application',KmsKeyId=key,SecretString='before-crash')['ARN'];token=str(uuid.uuid4())
    with delayed_kms(services,tmp_path,kms.meta.endpoint_url) as (accepted,release):
        with ThreadPoolExecutor(1) as pool:
            pending=pool.submit(api.put_secret_value,SecretId=arn,SecretString='after-crash',ClientRequestToken=token)
            assert accepted.wait(10)
            source.kill();source.wait(timeout=10);release.set()
            with pytest.raises(BotoCoreError): pending.result(timeout=10)
    with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM secret_versions').fetchone()[0]==1
    services('secretsmanager')
    assert api.get_secret_value(SecretId=arn)['SecretString']=='before-crash'
    api.put_secret_value(SecretId=arn,SecretString='after-crash',ClientRequestToken=token)
    assert api.get_secret_value(SecretId=arn)['SecretString']=='after-crash'


@pytest.mark.parametrize('region',['eu-west-1','us-gov-west-1'])
def test_independent_writes_resolve_regional_aliases_and_scope(services,region):
    _,key_endpoint,_=services('kms');_,endpoint,_=services('secretsmanager')
    kms=client(key_endpoint,'kms',account='111122223333',region=region)
    api=client(endpoint,'secretsmanager',account='111122223333',region=region)
    key=kms.create_key()['KeyMetadata']['Arn'];kms.create_alias(AliasName='alias/secret-key',TargetKeyId=key)
    arn=api.create_secret(Name='scoped',KmsKeyId='alias/secret-key',SecretString='regional-private-value')['ARN']
    assert api.describe_secret(SecretId=arn)['KmsKeyId']==key
    assert api.get_secret_value(SecretId=arn)['SecretString']=='regional-private-value'
    error('ResourceNotFoundException',client(endpoint,'secretsmanager').get_secret_value,SecretId=arn)


@pytest.mark.parametrize('version',['6.74.0','5.100.0'])
def test_terraform_independent_encryption_import_rotation_rekey_and_restart(independent,services,tmp_path,version):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    api,kms,source,target,_=independent
    services('sts')
    work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/secretsmanager',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    path=work/'main.tf';path.write_text(path.read_text().replace('= 6.70.0','= '+version))
    shutil.copyfile(f'tests/terraform/provider-compatibility/{version}.lock.hcl',work/'.terraform.lock.hcl')
    (work/'local.auto.tfvars.json').write_text(json.dumps({'endpoint':api.meta.endpoint_url,'service_endpoints':services.endpoints,'enable_kms':True}))
    def run(*args):
        result=subprocess.run([terraform,*args,'-input=false','-no-color'],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    outputs={k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    arn=outputs['secret_arn']
    assert json.loads(api.get_secret_value(SecretId=arn)['SecretString'])['password']=='local-development-password'
    subprocess.run([terraform,'state','rm','aws_secretsmanager_secret.app'],cwd=work,check=True,capture_output=True,timeout=30)
    imported=subprocess.run([terraform,'import','-input=false','-no-color','aws_secretsmanager_secret.app',arn],cwd=work,text=True,capture_output=True,timeout=120)
    assert imported.returncode==0,imported.stdout+imported.stderr
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables=['-var=password=independently-rotated-password']
    run('apply','-auto-approve',*variables)
    old_key=api.describe_secret(SecretId=arn)['KmsKeyId']
    text=path.read_text().replace('var.enable_kms ? aws_kms_key.app[0].arn : null','var.enable_kms ? aws_kms_key.replacement.arn : null')
    path.write_text(text+'\nresource "aws_kms_key" "replacement" { description = "Replacement secret encryption" }\n')
    run('apply','-auto-approve',*variables)
    assert api.describe_secret(SecretId=arn)['KmsKeyId']!=old_key
    # Both provider versions can retain the configured partial ARN in a root
    # output even though the data-source state already holds the full response.
    plan=subprocess.run([terraform,'plan','-input=false','-no-color','-detailed-exitcode','-out=rekey.plan',*variables],cwd=work,text=True,capture_output=True,timeout=120)
    assert plan.returncode==2,plan.stdout+plan.stderr
    planned=json.loads(subprocess.check_output([terraform,'show','-json','rekey.plan'],cwd=work))
    assert all(row['change']['actions']==['no-op'] for row in planned.get('resource_changes',[])),planned.get('resource_changes')
    changed={name:row for name,row in planned['output_changes'].items() if row['actions']!=['no-op']}
    assert set(changed)=={'resolved_arn'}
    assert changed['resolved_arn']['before']==arn[:-7] and changed['resolved_arn']['after']==arn
    run('apply','-refresh-only','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    assert json.loads(api.get_secret_value(SecretId=arn,VersionStage='AWSPREVIOUS')['SecretString'])['password']=='local-development-password'
    source.kill();source.wait(timeout=10);target.kill();target.wait(timeout=10)
    services('secretsmanager')
    assert api.describe_secret(SecretId=arn)['ARN']==arn
    error('DecryptionFailure',api.get_secret_value,SecretId=arn)
    services('kms')
    assert json.loads(api.get_secret_value(SecretId=arn)['SecretString'])['password']=='independently-rotated-password'
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    run('destroy','-auto-approve',*variables)
    assert api.list_secrets(IncludePlannedDeletion=True)['SecretList']==[]
