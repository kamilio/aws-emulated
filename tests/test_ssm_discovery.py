"""SSM uses independent KMS and Secrets Manager without storing their state."""
from concurrent.futures import ThreadPoolExecutor
import base64
import datetime
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess

import pytest
from botocore.exceptions import ClientError

from test_discovered_logs import services
from test_rds import client, error
from test_secretsmanager_discovered_writes import delayed_kms
from test_service_discovery import publish
from test_ssm_secrets import PREFIX, DEPENDENCY, get


@pytest.fixture
def independent(services):
    target,kms_endpoint,_=services('kms')
    source,endpoint,database=services('ssm')
    return client(endpoint,'ssm'),client(kms_endpoint,'kms'),source,target,database


def test_secure_values_aliases_history_paths_scope_and_restarts(independent,services):
    api,kms,source,target,database=independent
    key=kms.create_key()['KeyMetadata']['Arn'];second=kms.create_key()['KeyMetadata']['Arn']
    kms.create_alias(AliasName='alias/application',TargetKeyId=key)
    name='/application/password'
    assert api.put_parameter(Name=name,Type='SecureString',Value='界'*1365+'x',KeyId='alias/application')['Version']==1
    raw=api.get_parameter(Name=name)['Parameter']
    assert kms.decrypt(CiphertextBlob=base64.b64decode(raw['Value']),EncryptionContext={'PARAMETER_ARN':raw['ARN']})['Plaintext'].decode()=='界'*1365+'x'
    api.label_parameter_version(Name=name,Labels=['stable'],ParameterVersion=1)
    kms.update_alias(AliasName='alias/application',TargetKeyId=second)
    assert api.put_parameter(Name=name,Value='rotated password',Overwrite=True)['Version']==2
    assert api.get_parameter(Name=name+':stable',WithDecryption=True)['Parameter']['Value']=='界'*1365+'x'
    assert api.get_parameter(Name=raw['ARN'],WithDecryption=True)['Parameter']['Value']=='rotated password'
    history=list(api.get_paginator('get_parameter_history').paginate(Name=name,WithDecryption=True,PaginationConfig={'PageSize':1}))
    assert [p['Value'] for page in history for p in page['Parameters']]==['界'*1365+'x','rotated password']
    assert all(p['KeyId']=='alias/application' for page in history for p in page['Parameters'])
    assert api.get_parameters_by_path(Path='/application',WithDecryption=True,ParameterFilters=[{'Key':'Label','Values':['stable']}])['Parameters'][0]['Value']=='界'*1365+'x'
    api.put_parameter(Name='/application/default',Type='SecureString',Value='default password')
    assert kms.describe_key(KeyId='alias/aws/ssm')['KeyMetadata']['KeyManager']=='AWS'
    assert len(api.get_parameters_by_path(Path='/application',WithDecryption=True)['Parameters'])==2
    kms.disable_key(KeyId=key)
    error('InvalidKeyId',api.get_parameter,Name=name+':1',WithDecryption=True)
    assert api.get_parameter(Name=name,WithDecryption=True)['Parameter']['Value']=='rotated password'
    api.add_tags_to_resource(ResourceType='Parameter',ResourceId=name,Tags=[{'Key':'owner','Value':'local'}])
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name IN ('kms_keys','secrets','secret_versions')").fetchone()
        assert all('password' not in json.loads(row[0])['Value'] for row in db.execute('SELECT document FROM ssm_versions'))
    target.kill();target.wait(timeout=10)
    error('InvalidKeyId',api.put_parameter,Name=name,Value='rejected',Overwrite=True)
    error('InvalidKeyId',api.get_parameter,Name=name,WithDecryption=True)
    assert api.get_parameter(Name=name)['Parameter']['Version']==2
    api.put_parameter(Name='/plain',Type='String',Value='available')
    assert api.get_parameter(Name='/plain',WithDecryption=True)['Parameter']['Value']=='available'
    source.kill();source.wait(timeout=10);services('ssm');services('kms')
    assert api.get_parameter(Name=name,WithDecryption=True)['Parameter']['Value']=='rotated password'
    assert api.list_tags_for_resource(ResourceType='Parameter',ResourceId=name)['TagList']==[{'Key':'owner','Value':'local'}]


def test_parameter_crypto_and_commit_failures_are_atomic(independent):
    api,kms,_,_,database=independent
    key=kms.create_key()['KeyMetadata']['Arn']
    api.put_parameter(Name='/atomic',Type='SecureString',Value='original',KeyId=key)
    error('InvalidKeyId',api.put_parameter,Name='/atomic',Value='bad key',KeyId='alias/missing',Overwrite=True)
    error('ParameterPatternMismatchException',api.put_parameter,Name='/atomic',Value='bad pattern',AllowedPattern='[0-9]+',Overwrite=True)
    rsa=kms.create_key(KeySpec='RSA_2048',KeyUsage='ENCRYPT_DECRYPT')['KeyMetadata']['Arn']
    error('InvalidKeyId',api.put_parameter,Name='/atomic',Value='asymmetric',KeyId=rsa,Overwrite=True)
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER reject_parameter BEFORE INSERT ON ssm_versions BEGIN SELECT RAISE(ABORT,'injected'); END")
    error('InternalError',api.put_parameter,Name='/atomic',Value='failed commit',Overwrite=True)
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_parameter')
    assert api.get_parameter(Name='/atomic',WithDecryption=True)['Parameter']['Value']=='original'
    assert len(api.get_parameter_history(Name='/atomic')['Parameters'])==1


@pytest.mark.parametrize('change',['tag','write','delete'])
def test_delayed_parameter_write_preserves_concurrent_changes(independent,services,tmp_path,change):
    api,kms,_,_,_=independent
    api.put_parameter(Name='/raced',Type='SecureString',Value='original')
    with delayed_kms(services,tmp_path,services.endpoints['kms']) as (accepted,release),ThreadPoolExecutor() as pool:
        future=pool.submit(api.put_parameter,Name='/raced',Value='delayed',Overwrite=True)
        assert accepted.wait(5)
        if change=='tag':api.add_tags_to_resource(ResourceType='Parameter',ResourceId='/raced',Tags=[{'Key':'owner','Value':'concurrent'}])
        if change=='write':api.put_parameter(Name='/raced',Value='concurrent',Overwrite=True)
        if change=='delete':api.delete_parameter(Name='/raced')
        release.set()
        if change=='delete':
            with pytest.raises(ClientError,match='ParameterNotFound'):future.result(timeout=10)
        else:assert future.result(timeout=10)['Version']==(3 if change=='write' else 2)
    if change=='delete':error('ParameterNotFound',api.get_parameter,Name='/raced')
    else:
        assert api.get_parameter(Name='/raced',WithDecryption=True)['Parameter']['Value']=='delayed'
        if change=='tag':assert api.list_tags_for_resource(ResourceType='Parameter',ResourceId='/raced')['TagList']==[{'Key':'owner','Value':'concurrent'}]
        if change=='write':assert api.get_parameter(Name='/raced:2',WithDecryption=True)['Parameter']['Value']=='concurrent'


@pytest.mark.parametrize('action',['get_parameter','get_parameters','get_parameters_by_path','get_parameter_history'])
@pytest.mark.parametrize('change',['update','delete'])
def test_delayed_parameter_reads_revalidate(independent,services,tmp_path,action,change):
    api,kms,_,_,_=independent
    api.put_parameter(Name='/raced/value',Type='SecureString',Value='original')
    kwargs={'Path':'/raced'} if action=='get_parameters_by_path' else {'Names':['/raced/value']} if action=='get_parameters' else {'Name':'/raced/value'}
    with delayed_kms(services,tmp_path,services.endpoints['kms'],action='Decrypt') as (accepted,release),ThreadPoolExecutor() as pool:
        future=pool.submit(getattr(api,action),**kwargs,WithDecryption=True)
        assert accepted.wait(5)
        if change=='update':api.put_parameter(Name='/raced/value',Value='new value',Overwrite=True)
        else:api.delete_parameter(Name='/raced/value')
        release.set()
        if change=='delete' and action in ['get_parameter','get_parameter_history']:
            with pytest.raises(ClientError,match='ParameterNotFound'):future.result(timeout=10)
        else:
            result=future.result(timeout=10)
            values=[result['Parameter']] if action=='get_parameter' else result['Parameters']
            expected=[] if change=='delete' else ['original','new value'] if action=='get_parameter_history' else ['new value']
            assert [p['Value'] for p in values]==expected


def test_secret_references_live_versions_source_results_and_dependency_failures(independent,services,tmp_path):
    api,kms,_,_,database=independent
    source,endpoint,secret_db=services('secretsmanager');sm=client(endpoint,'secretsmanager')
    key=kms.create_key()['KeyMetadata']['Arn']
    first=sm.create_secret(Name='application/nested',SecretString='private "界"\n',ClientRequestToken='1'*32,KmsKeyId=key)
    current=sm.put_secret_value(SecretId=first['ARN'],SecretString='current',ClientRequestToken='2'*32)
    sm.update_secret_version_stage(SecretId=first['ARN'],VersionStage=first['VersionId'],MoveToVersionId=current['VersionId'])
    for selector,value in [('', 'current'),(':AWSPREVIOUS','private "界"\n'),(':'+first['VersionId'],'private "界"\n')]:
        p=get(api,'application/nested'+selector);raw=json.loads(p['SourceResult'])
        assert p['Value']==value and raw['secretString']==value and p['ARN']==first['ARN']
        assert p['Version']==0 and p['Type']=='SecureString' and 'DataType' not in p
        assert raw['createdDate']==p['LastModifiedDate'].astimezone(datetime.timezone.utc).strftime('%b %-d, %Y, %-I:%M:%S %p')
    sm.create_secret(Name='binary',SecretBinary=b'\x00\xff',KmsKeyId=key)
    p=get(api,'binary');assert 'Value' not in p and 'secretBinary' not in json.loads(p['SourceResult'])
    api.put_parameter(Name='/ordinary',Type='String',Value='ordinary')
    result=api.get_parameters(Names=['/ordinary',PREFIX+'application/nested',PREFIX+'missing',PREFIX+'binary',PREFIX+'application/nested:bad/stage'],WithDecryption=True)
    assert [p['Name'] for p in result['Parameters']]==sorted(['/ordinary',PREFIX+'application/nested',PREFIX+'binary'])
    assert result['InvalidParameters']==[PREFIX+'application/nested:bad/stage',PREFIX+'missing']
    assert api.get_parameters(Names=[PREFIX+'application/nested'])['InvalidParameters']==[PREFIX+'application/nested']
    error('ValidationException',api.get_parameter,Name=PREFIX+'application/nested:bad/stage',WithDecryption=False)
    kms.disable_key(KeyId=key)
    result=error('ValidationException',api.get_parameters,Names=['/ordinary',PREFIX+'application/nested'],WithDecryption=True)
    assert result['Error']['Message']==DEPENDENCY
    kms.enable_key(KeyId=key);sm.put_secret_value(SecretId=first['ARN'],SecretString='rotated')
    assert get(api,'application/nested')['Value']=='rotated'
    source.kill();source.wait(timeout=10)
    result=error('ValidationException',api.get_parameter,Name=PREFIX+'application/nested',WithDecryption=True)
    assert result['Error']['Message']==DEPENDENCY
    services('secretsmanager');assert get(api,'application/nested')['Value']=='rotated'
    publish(tmp_path,{name:url for name,url in services.endpoints.items() if name!='secretsmanager'})
    assert error('ValidationException',api.get_parameter,Name=PREFIX+'application/nested',WithDecryption=True)['Error']['Message']==DEPENDENCY
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM ssm_parameters').fetchone()[0]==1
        assert db.execute('SELECT count(*) FROM ssm_versions').fetchone()[0]==1
    assert api.get_parameters_by_path(Path=PREFIX,Recursive=True)['Parameters']==[]


@pytest.mark.parametrize('region,account',[('eu-west-1','111122223333'),('us-gov-west-1','444455556666')])
def test_independent_crypto_and_references_preserve_scope(independent,services,region,account):
    _,_,_,_,_=independent
    _,endpoint,_=services('secretsmanager')
    api=client(services.endpoints['ssm'],'ssm',account=account,region=region)
    sm=client(endpoint,'secretsmanager',account=account,region=region)
    kms=client(services.endpoints['kms'],'kms',account=account,region=region)
    key=kms.create_key()['KeyMetadata']['Arn']
    api.put_parameter(Name='/scoped',Type='SecureString',Value='scoped parameter',KeyId=key)
    sm.create_secret(Name='scoped',SecretString='scoped secret',KmsKeyId=key)
    assert api.get_parameter(Name='/scoped',WithDecryption=True)['Parameter']['Value']=='scoped parameter'
    assert get(api,'scoped')['Value']=='scoped secret'
    foreign=client(services.endpoints['ssm'],'ssm')
    error('ParameterNotFound',foreign.get_parameter,Name='/scoped',WithDecryption=True)
    error('ParameterNotFound',foreign.get_parameter,Name=PREFIX+'scoped',WithDecryption=True)


def test_remote_encryption_rechecks_history_retention(independent,services,tmp_path):
    api,_,_,_,_=independent
    for version in range(1,101):
        api.put_parameter(Name='/history',Type='SecureString',Value=str(version),Overwrite=True)
    with delayed_kms(services,tmp_path,services.endpoints['kms']) as (accepted,release),ThreadPoolExecutor() as pool:
        future=pool.submit(api.put_parameter,Name='/history',Value='101',Overwrite=True)
        assert accepted.wait(5)
        api.label_parameter_version(Name='/history',ParameterVersion=1,Labels=['retain'])
        release.set()
        with pytest.raises(ClientError,match='ParameterMaxVersionLimitExceeded'):future.result(timeout=10)
    assert api.get_parameter(Name='/history')['Parameter']['Version']==100
    api.label_parameter_version(Name='/history',ParameterVersion=100,Labels=['retain'])
    assert api.put_parameter(Name='/history',Value='101',Overwrite=True)['Version']==101
    history=[p for page in api.get_paginator('get_parameter_history').paginate(Name='/history',WithDecryption=True) for p in page['Parameters']]
    assert [p['Version'] for p in history]==list(range(2,102))
    assert api.get_parameter(Name='/history:retain',WithDecryption=True)['Parameter']['Value']=='100'


def test_reference_deletion_during_remote_decryption_does_not_cache_value(independent,services,tmp_path):
    api,kms,_,_,_=independent
    _,endpoint,_=services('secretsmanager');sm=client(endpoint,'secretsmanager')
    key=kms.create_key()['KeyMetadata']['Arn']
    sm.create_secret(Name='removed',SecretString='must not return',KmsKeyId=key)
    with delayed_kms(services,tmp_path,services.endpoints['kms'],action='Decrypt') as (accepted,release),ThreadPoolExecutor() as pool:
        future=pool.submit(get,api,'removed')
        assert accepted.wait(5)
        api.put_parameter(Name='/responsive',Type='String',Value='source lock released')
        sm.delete_secret(SecretId='removed',ForceDeleteWithoutRecovery=True)
        sm.create_secret(Name='removed',SecretString='replacement',KmsKeyId=key)
        release.set()
        with pytest.raises(ClientError,match='ParameterNotFound'):future.result(timeout=10)
    assert get(api,'removed')['Value']=='replacement'


@pytest.mark.parametrize('fixture',['ssm','ssm-secrets'])
@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_terraform_independent_parameters_and_references(independent,services,tmp_path,fixture,version):
    api,kms,source,target,_=independent
    secrets=None
    if fixture=='ssm-secrets':
        secret_process,endpoint,_=services('secretsmanager');secrets=client(endpoint,'secretsmanager')
    services('sts')
    terraform=str(Path('.tools/terraform').resolve());work=tmp_path/'terraform'
    shutil.copytree(Path('tests/terraform')/fixture,work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    path=work/'main.tf';path.write_text(path.read_text().replace('= 6.70.0','= '+version).replace('= 6.74.0','= '+version))
    shutil.copyfile(f'tests/terraform/provider-compatibility/{version}.lock.hcl',work/'.terraform.lock.hcl')
    variables={'endpoint':api.meta.endpoint_url,'service_endpoints':services.endpoints}
    if fixture=='ssm':variables['enable_kms']=True
    (work/'local.auto.tfvars.json').write_text(json.dumps(variables))
    def run(*args):
        result=subprocess.run([terraform,*args,'-input=false','-no-color'],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    first=outputs()
    if fixture=='ssm':
        assert api.get_parameter(Name='/rust-terraform/secret/password',WithDecryption=True)['Parameter']['Value']=='development-local-password'
        imports=[('aws_ssm_parameter.app','/rust-terraform/config/environment'),('aws_ssm_parameter.password[0]','/rust-terraform/secret/password')]
    else:
        assert first['values']==['development-password','original-password','original-password']
        imports=[('aws_secretsmanager_secret.app',first['secret']),('aws_secretsmanager_secret_version.current',first['secret']+'|'+first['current_version'])]
    assert 'No changes' in run('plan','-detailed-exitcode')
    for resource,identifier in imports:
        subprocess.run([terraform,'state','rm',resource],cwd=work,check=True,capture_output=True,timeout=30)
        result=subprocess.run([terraform,'import','-input=false','-no-color',resource,identifier],cwd=work,text=True,capture_output=True,timeout=120)
        assert result.returncode==0,result.stdout+result.stderr
    assert 'No changes' in run('plan','-detailed-exitcode')
    updated=['-var=value=staging'] if fixture=='ssm' else ['-var=password=rotated-password']
    run('apply','-auto-approve',*updated)
    assert 'No changes' in run('plan','-detailed-exitcode',*updated)
    source.kill();source.wait(timeout=10);target.kill();target.wait(timeout=10)
    if secrets:secret_process.kill();secret_process.wait(timeout=10)
    services('ssm');services('kms')
    if secrets:services('secretsmanager')
    assert 'No changes' in run('plan','-detailed-exitcode',*updated)
    if fixture=='ssm':
        assert api.get_parameter(Name='/rust-terraform/secret/password',WithDecryption=True)['Parameter']['Value']=='staging-local-password'
        api.put_parameter(Name='/rust-terraform/secret/password',Type='SecureString',Value='outside Terraform',Overwrite=True)
    else:
        assert get(api,'local-ssm-reference')['Value']=='rotated-password'
        assert outputs()['values']==['rotated-password','original-password','original-password']
    if fixture=='ssm':
        run('apply','-auto-approve',*updated)
        assert api.get_parameter(Name='/rust-terraform/secret/password',WithDecryption=True)['Parameter']['Value']=='staging-local-password'
        assert 'No changes' in run('plan','-detailed-exitcode',*updated)
    run('destroy','-auto-approve',*updated)
    assert api.describe_parameters()['Parameters']==[]
    if secrets:assert secrets.list_secrets(IncludePlannedDeletion=True)['SecretList']==[]


def test_existing_ciphertext_and_default_key_survive_separation(emulator,services,tmp_path):
    baseline=os.environ.get('AWS_MOCK_SSM_BASELINE')
    if not baseline:pytest.skip('Set AWS_MOCK_SSM_BASELINE to the previous combined executable')
    donor,endpoint,database=emulator(executable=baseline)
    api=client(endpoint,'ssm')
    api.put_parameter(Name='/existing',Type='SecureString',Value='x'*4096)
    raw=api.get_parameter(Name='/existing')['Parameter']['Value']
    api.label_parameter_version(Name='/existing',Labels=['original'])
    donor.terminate();assert donor.wait(timeout=20)==0
    directory=tmp_path/'kms';directory.mkdir()
    with sqlite3.connect(database) as source,sqlite3.connect(directory/'state.sqlite') as target:source.backup(target)
    services('kms');_,endpoint,own_database=services('ssm')
    with sqlite3.connect(database) as source,sqlite3.connect(own_database) as target:
        for table in ['ssm_parameters','ssm_versions']:
            for row in source.execute('SELECT * FROM '+table):target.execute('INSERT INTO '+table+' VALUES ('+','.join('?' for _ in row)+')',row)
    api=client(endpoint,'ssm')
    assert api.get_parameter(Name='/existing')['Parameter']['Value']==raw
    assert api.get_parameter(Name='/existing:original',WithDecryption=True)['Parameter']['Value']=='x'*4096
    api.put_parameter(Name='/existing',Value='new value',Overwrite=True)
    assert api.get_parameter(Name='/existing',WithDecryption=True)['Parameter']['Value']=='new value'
    assert api.get_parameter(Name='/existing:1')['Parameter']['Value']==raw


def test_interrupted_encryption_does_not_create_a_parameter_version(independent,services,tmp_path):
    from botocore.exceptions import BotoCoreError
    api,_,source,_,_=independent
    api.put_parameter(Name='/crash',Type='SecureString',Value='before')
    with delayed_kms(services,tmp_path,services.endpoints['kms']) as (accepted,release),ThreadPoolExecutor() as pool:
        future=pool.submit(api.put_parameter,Name='/crash',Value='after',Overwrite=True)
        assert accepted.wait(5)
        source.kill();source.wait(timeout=10);release.set()
        with pytest.raises(BotoCoreError):future.result(timeout=10)
    services('ssm')
    assert api.get_parameter(Name='/crash',WithDecryption=True)['Parameter']['Value']=='before'
    assert api.put_parameter(Name='/crash',Value='after',Overwrite=True)['Version']==2


@pytest.mark.parametrize('mode',['full','secrets','kms'])
def test_compiled_dependencies_remain_authoritative(emulator,services,tmp_path,mode):
    binaries={name:os.environ.get('AWS_MOCK_SSM_'+name.upper()+'_BINARY') for name in ['full','secrets','kms']}
    if not binaries[mode] or not binaries['full']:pytest.skip('Set the SSM full and mixed dependency executables')
    local,endpoint,database=emulator(executable=binaries['full'])
    api=client(endpoint,'ssm');manager=client(endpoint,'secretsmanager');kms=client(endpoint,'kms')
    key=kms.create_key()['KeyMetadata']['Arn']
    api.put_parameter(Name='/owned',Type='SecureString',Value='local parameter',KeyId=key)
    manager.create_secret(Name='owned',SecretString='local manager',KmsKeyId=key)
    local.terminate();assert local.wait(timeout=20)==0
    directory=tmp_path/'kms';directory.mkdir()
    with sqlite3.connect(database) as source,sqlite3.connect(directory/'state.sqlite') as target:source.backup(target)
    services('kms');_,remote_endpoint,_=services('secretsmanager')
    remote_manager=client(remote_endpoint,'secretsmanager')
    remote_manager.create_secret(Name='owned',SecretString='remote manager')
    remote_kms=client(services.endpoints['kms'],'kms')
    local,_,_=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=binaries[mode])
    assert api.get_parameter(Name='/owned',WithDecryption=True)['Parameter']['Value']=='local parameter'
    assert get(api,'owned')['Value']==('remote manager' if mode=='kms' else 'local manager')
    remote_kms.disable_key(KeyId=key)
    if mode=='secrets':
        error('InvalidKeyId',api.get_parameter,Name='/owned',WithDecryption=True)
        error('ValidationException',api.get_parameter,Name=PREFIX+'owned',WithDecryption=True)
    else:
        assert api.get_parameter(Name='/owned',WithDecryption=True)['Parameter']['Value']=='local parameter'
        assert get(api,'owned')['Value']==('remote manager' if mode=='kms' else 'local manager')


def test_decrypted_pagination_keeps_original_query_binding(independent):
    api,kms,_,_,_=independent
    first,second=[kms.create_key()['KeyMetadata']['Arn'] for _ in range(2)]
    api.put_parameter(Name='/pages/a',Type='SecureString',Value='first page',KeyId=first)
    api.put_parameter(Name='/pages/z',Type='SecureString',Value='later page',KeyId=second)
    api.put_parameter(Name='/history-pages',Type='SecureString',Value='first version',KeyId=first)
    api.put_parameter(Name='/history-pages',Value='later version',KeyId=second,Overwrite=True)
    kms.disable_key(KeyId=second)
    for operation,arguments,expected in [(api.get_parameters_by_path,{'Path':'/pages'},'first page'),(api.get_parameter_history,{'Name':'/history-pages'},'first version')]:
        page=operation(**arguments,MaxResults=1,WithDecryption=True)
        assert page['Parameters'][0]['Value']==expected
        error('InvalidNextToken',operation,**arguments,NextToken=page['NextToken'],WithDecryption=False)
        error('InvalidKeyId',operation,**arguments,NextToken=page['NextToken'],WithDecryption=True)
