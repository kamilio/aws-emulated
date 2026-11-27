import datetime
import json
import os
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
import requests
from botocore.exceptions import ClientError

from test_sns import client
from test_apigatewayv2 import error

PREFIX = '/aws/reference/secretsmanager/'
DECRYPT = 'WithDecryption flag must be True for retrieving a Secret Manager secret.'
SYNTAX = 'Invalid parameter name. Please use correct syntax for referencing a version/label  <name>:<version/label>'
DEPENDENCY = 'An error occurred while calling one AWS dependency service.'


def start(emulator):
    return emulator(executable=os.environ.get('AWS_MOCK_SSM_BINARY'))


def get(ssm, name, **kwargs):
    return ssm.get_parameter(Name=PREFIX+name,WithDecryption=True,**kwargs)['Parameter']


def test_secret_references_versions_stages_source_metadata_and_restart(emulator):
    process,endpoint,database=start(emulator);sm=client(endpoint,'secretsmanager');ssm=client(endpoint,'ssm')
    name='application/nested/credentials';value='private "quoted" \\ text\n界'
    first=sm.create_secret(Name=name,SecretString=value,ClientRequestToken='1'*32)
    second=sm.put_secret_value(SecretId=name,SecretString='current',ClientRequestToken='2'*32,VersionStages=['AWSCURRENT','local.v2-stage'])
    for selector,expected,vid in [('', 'current',second['VersionId']),(':AWSCURRENT','current',second['VersionId']),(':AWSPREVIOUS',value,first['VersionId']),(':'+first['VersionId'],value,first['VersionId']),(':local.v2-stage','current',second['VersionId'])]:
        p=get(ssm,name+selector);source=json.loads(p['SourceResult']);raw=sm.get_secret_value(SecretId=name,VersionId=vid)
        assert p['Name']==PREFIX+name and p['Type']=='SecureString' and p['Version']==0
        assert p['ARN']==first['ARN'] and p['Value']==expected and p['LastModifiedDate']==raw['CreatedDate']
        assert p.get('Selector')==(selector or None) and 'DataType' not in p
        assert list(source)==['ARN','name','versionId','secretString','versionStages','createdDate']
        assert source['ARN']==first['ARN'] and source['name']==name and source['versionId']==vid
        assert source['secretString']==expected and source['versionStages']==raw['VersionStages']
        assert source['createdDate']==raw['CreatedDate'].astimezone(datetime.timezone.utc).strftime('%b %-d, %Y, %-I:%M:%S %p')
    # IDs have precedence when a different version owns a stage with that same name.
    sm.update_secret_version_stage(SecretId=name,VersionStage=first['VersionId'],MoveToVersionId=second['VersionId'])
    assert get(ssm,name+':'+first['VersionId'])['Value']==value
    process.kill();process.wait(timeout=10);start(emulator)
    assert get(ssm,name)['Value']=='current'
    sm.put_secret_value(SecretId=name,SecretString='rotated');assert get(ssm,name)['Value']=='rotated'
    assert ssm.describe_parameters()['Parameters']==[]
    assert ssm.get_parameters_by_path(Path=PREFIX.rstrip('/'),Recursive=True,WithDecryption=True)['Parameters']==[]
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM ssm_parameters').fetchone()[0]==0
        assert db.execute('SELECT count(*) FROM ssm_versions').fetchone()[0]==0


def test_reference_validation_precedence_batch_errors_binary_and_read_only(emulator):
    _,endpoint,_=start(emulator);sm=client(endpoint,'secretsmanager');ssm=client(endpoint,'ssm')
    created=sm.create_secret(Name='text',SecretString='plain');sm.create_secret(Name='binary',SecretBinary=b'\x00\xffprivate')
    ssm.put_parameter(Name='/ordinary',Type='String',Value='ordinary')
    for name in ['text','absent']:
        for kwargs in [{},{'WithDecryption':False}]:
            with pytest.raises(ClientError) as caught:ssm.get_parameter(Name=PREFIX+name,**kwargs)
            assert caught.value.response['Error']=={'Message':DECRYPT,'Code':'ValidationException'}
    for suffix in [':',':a:b',':bad/stage',':bad@stage',':bad stage',':é',':'+('a'*257)]:
        for decrypt in [False,True]:
            with pytest.raises(ClientError) as caught:ssm.get_parameter(Name=PREFIX+'text'+suffix,WithDecryption=decrypt)
            assert caught.value.response['Error']['Message']==SYNTAX
    with pytest.raises(ClientError) as caught:get(ssm,created['ARN'])
    assert caught.value.response['Error']['Message']==SYNTAX
    for name in ['absent','text:absent','text:1']:
        with pytest.raises(ClientError) as caught:get(ssm,name)
        assert caught.value.response['Error']['Code']=='ParameterNotFound'
        assert 'plain' not in str(caught.value)
    binary=get(ssm,'binary');assert 'Value' not in binary and 'DataType' not in binary
    source=json.loads(binary['SourceResult']);assert 'secretString' not in source and 'secretBinary' not in source
    names=['/ordinary',PREFIX+'text',PREFIX+'text:AWSCURRENT',PREFIX+'absent',PREFIX+'text:bad/stage',PREFIX+'text:absent',PREFIX+'binary']
    result=ssm.get_parameters(Names=names,WithDecryption=True)
    assert [p['Name']+p.get('Selector','') for p in result['Parameters']]==sorted(names[:3]+[PREFIX+'binary'])
    assert set(result['InvalidParameters'])==set(names[3:6])
    plain=ssm.get_parameters(Names=['/ordinary',PREFIX+'text'])
    assert [p['Value'] for p in plain['Parameters']]==['ordinary'] and plain['InvalidParameters']==[PREFIX+'text']
    error('ValidationException',ssm.put_parameter,Name=PREFIX+'text',Type='String',Value='overwrite')
    error('ParameterNotFound',ssm.delete_parameter,Name=PREFIX+'text')
    error('ParameterNotFound',ssm.get_parameter_history,Name=PREFIX+'text',WithDecryption=True)
    error('ParameterNotFound',ssm.label_parameter_version,Name=PREFIX+'text',Labels=['stage'])
    assert ssm.delete_parameters(Names=[PREFIX+'text'])['InvalidParameters']==[PREFIX+'text']
    assert sm.get_secret_value(SecretId='text')['SecretString']=='plain'


def test_references_scope_deletion_restore_expiry_and_recreation(emulator):
    _,endpoint,database=start(emulator);local=client(endpoint,'ssm');sm=client(endpoint,'secretsmanager')
    for account,region in [('test','us-east-1'),('111111111111','us-east-1'),('test','eu-west-1')]:
        manager=client(endpoint,'secretsmanager',account=account,region=region)
        manager.create_secret(Name='shared',SecretString=account+'/'+region)
        assert get(client(endpoint,'ssm',account=account,region=region),'shared')['Value']==account+'/'+region
    secret=sm.create_secret(Name='local',SecretString='local-only')
    error('ParameterNotFound',client(endpoint,'ssm',account='111111111111').get_parameter,Name=PREFIX+'local',WithDecryption=True)
    sm.delete_secret(SecretId='local',RecoveryWindowInDays=7)
    with pytest.raises(ClientError) as caught:get(local,'local')
    assert caught.value.response['Error']['Code']=='ValidationException' and caught.value.response['Error']['Message']=='Invalid Request to Secrets Manager'
    assert local.get_parameters(Names=[PREFIX+'local'],WithDecryption=True)['InvalidParameters']==[PREFIX+'local']
    sm.restore_secret(SecretId='local');assert get(local,'local')['Value']=='local-only'
    sm.delete_secret(SecretId='local',RecoveryWindowInDays=7)
    with sqlite3.connect(database) as db:db.execute("UPDATE secrets SET document=json_set(document,'$.DeletedDate',?) WHERE arn=?",(time.time()-1,secret['ARN']))
    error('ParameterNotFound',local.get_parameter,Name=PREFIX+'local',WithDecryption=True)
    replacement=sm.create_secret(Name='local',SecretString='replacement')
    assert replacement['ARN']!=secret['ARN'] and get(local,'local')['Value']=='replacement'
    sm.delete_secret(SecretId='local',ForceDeleteWithoutRecovery=True)
    error('ParameterNotFound',local.get_parameter,Name=PREFIX+'local',WithDecryption=True)


def test_kms_reference_failures_do_not_update_access_dates_or_cache_values(emulator):
    process,endpoint,database=start(emulator)
    if 'kms' not in requests.get(endpoint+'/health',timeout=5).json()['services']:pytest.skip('Requires KMS')
    sm=client(endpoint,'secretsmanager');ssm=client(endpoint,'ssm');kms=client(endpoint,'kms')
    key=kms.create_key()['KeyMetadata']['Arn'];secret=sm.create_secret(Name='encrypted',SecretString='private-encrypted',KmsKeyId=key)
    sm.create_secret(Name='first',SecretString='plain-first')
    kms.disable_key(KeyId=key)
    for call in [lambda:get(ssm,'encrypted'),lambda:ssm.get_parameters(Names=[PREFIX+'first',PREFIX+'encrypted'],WithDecryption=True)]:
        with pytest.raises(ClientError) as caught:call()
        assert caught.value.response['Error']['Code']=='ValidationException' and caught.value.response['Error']['Message']==DEPENDENCY
    with sqlite3.connect(database) as db:
        assert all('LastAccessedDate' not in json.loads(r[0]) for r in db.execute('SELECT document FROM secret_versions'))
        assert db.execute('SELECT count(*) FROM ssm_versions').fetchone()[0]==0
        assert 'private-encrypted' not in db.execute('SELECT document FROM secret_versions WHERE arn=?',[secret['ARN']]).fetchone()[0]
    kms.enable_key(KeyId=key);assert get(ssm,'encrypted')['Value']=='private-encrypted'
    process.kill();process.wait(timeout=10);start(emulator)
    assert get(ssm,'encrypted')['Value']=='private-encrypted'
    kms.disable_key(KeyId=key)
    error('ValidationException',ssm.get_parameter,Name=PREFIX+'encrypted',WithDecryption=True)


def test_reference_storage_failures_rollback_batches_and_concurrent_rotation_is_consistent(emulator):
    _,endpoint,database=start(emulator);sm=client(endpoint,'secretsmanager');ssm=client(endpoint,'ssm')
    for name in ['a-first','z-fault']:sm.create_secret(Name=name,SecretString='value-'+name)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_reference BEFORE UPDATE ON secrets WHEN NEW.name='z-fault' BEGIN SELECT RAISE(ABORT,'read fault'); END")
    error('InternalError',ssm.get_parameters,Names=[PREFIX+'a-first',PREFIX+'z-fault'],WithDecryption=True)
    with sqlite3.connect(database) as db:
        assert all('LastAccessedDate' not in json.loads(r[0]) for r in db.execute('SELECT document FROM secret_versions'))
        db.execute('DROP TRIGGER fail_reference')
    def work(index):
        if index%2:sm.put_secret_value(SecretId='a-first',SecretString='value-'+str(index))
        else:
            parameter=get(ssm,'a-first');source=json.loads(parameter['SourceResult'])
            assert parameter['Value']==source['secretString']
            assert sm.get_secret_value(SecretId='a-first',VersionId=source['versionId'])['SecretString']==parameter['Value']
    with ThreadPoolExecutor(max_workers=8) as pool:list(pool.map(work,range(32)))
    assert ssm.describe_parameters()['Parameters']==[]


def test_references_survive_service_module_removal(emulator):
    minimal=os.environ.get('AWS_MOCK_SSM_ONLY_BINARY');without_kms=os.environ.get('AWS_MOCK_SSM_SECRETS_BINARY');s3_only=os.environ.get('AWS_MOCK_S3_BINARY')
    if not minimal or not without_kms or not s3_only:pytest.skip('Requires SSM-only, SSM+Secrets Manager and S3-only builds')
    process,endpoint,_=start(emulator);ssm=client(endpoint,'ssm');sm=client(endpoint,'secretsmanager');kms=client(endpoint,'kms')
    sm.create_secret(Name='plain',SecretString='preserved');key=kms.create_key()['KeyMetadata']['Arn'];sm.create_secret(Name='encrypted',SecretString='protected',KmsKeyId=key)
    process.kill();process.wait(timeout=10);process,_,_=emulator(executable=minimal)
    error('NotImplemented',ssm.get_parameter,Name=PREFIX+'plain',WithDecryption=True)
    ssm.put_parameter(Name='/ordinary',Type='String',Value='still available')
    assert ssm.get_parameter(Name='/ordinary')['Parameter']['Value']=='still available'
    process.kill();process.wait(timeout=10);process,_,_=emulator(executable=without_kms)
    assert get(ssm,'plain')['Value']=='preserved'
    error('NotImplemented',ssm.get_parameter,Name=PREFIX+'encrypted',WithDecryption=True)
    process.kill();process.wait(timeout=10);process,_,_=emulator(executable=s3_only)
    error('NotImplemented',ssm.get_parameter,Name=PREFIX+'plain',WithDecryption=True)
    process.kill();process.wait(timeout=10);start(emulator)
    assert get(ssm,'plain')['Value']=='preserved' and get(ssm,'encrypted')['Value']=='protected'
