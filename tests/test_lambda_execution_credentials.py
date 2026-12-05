"""Native Lambda SDK identity and durable execution-role credential lifetimes."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from types import SimpleNamespace

import pytest
from botocore.exceptions import ClientError, BotoCoreError

from test_discovered_logs import services, until
from test_discovered_credentials import api, error, ACCOUNT
from test_firehose_discovered_s3 import rows
from test_lambda_runtime import deployment, invoke
from test_lambda_native import directories
from test_scheduler import execute
from test_service_discovery import publish
from test_secretsmanager_discovered_writes import delayed_kms


SOURCE='''import boto3,os
from botocore.config import Config
sts=boto3.client('sts',config=Config(retries={'max_attempts':0},connect_timeout=1,read_timeout=1))
def handler(event,context):
 result={'identity':sts.get_caller_identity(),'key':os.environ['AWS_ACCESS_KEY_ID'],'pid':os.getpid(),'version':context.function_version}
 if 'queue' in event:
  boto3.client('sqs').send_message(QueueUrl=event['queue'],MessageBody=result['identity']['Arn'])
 return result
'''


@pytest.fixture
def execution(services,emulator,tmp_path,request):
    mode,region=getattr(request,'param',('independent','us-east-1'))
    owners={name:services(name) for name in ['iam','sts','sqs']} if mode=='independent' else {}
    binary=os.environ.get('AWS_MOCK_LAMBDA_BINARY' if mode=='independent' else 'AWS_MOCK_LAMBDA_ROLE_FULL_BINARY')
    if not binary:pytest.skip('Set Lambda standalone/full binaries')
    def restart(executable=binary,discovery=True):
        args=['--docker','/does-not-exist']
        if mode=='independent' and discovery:args+=['--service-endpoints',str(tmp_path/'endpoints.json')]
        return emulator(*args,executable=executable)
    process,endpoint,db=restart()
    if mode=='independent':services.endpoints['lambda']=endpoint;publish(tmp_path,services.endpoints)
    endpoints={name:owners[name][1] if owners else endpoint for name in ['iam','sts','sqs']}
    partition='aws-cn' if region.startswith('cn-') else 'aws-us-gov' if region.startswith('us-gov-') else 'aws'
    iam=api('iam',endpoints['iam'],region=region)
    principal='lambda.amazonaws.com.cn' if region.startswith('cn-') else 'lambda.amazonaws.com'
    trust={'Version':'2012-10-17','Statement':[{'Effect':'Allow','Principal':{'Service':principal},'Action':'sts:AssumeRole'}]}
    role=iam.create_role(RoleName='execution',Path='/functions/',AssumeRolePolicyDocument=json.dumps(trust))['Role']
    return SimpleNamespace(api=api('lambda',endpoint,region=region),iam=iam,role=role,trust=trust,
        endpoints=endpoints,db=db,sdb=owners['sts'][2] if owners else db,owners=owners,process=process,restart=restart,
        region=region,partition=partition,mode=mode)


def create(s,name='worker',role=None,source=SOURCE,**kwargs):
    return s.api.create_function(FunctionName=name,Runtime='python3.12',Handler='app.handler',Role=role or s.role['Arn'],
        MemorySize=256,Timeout=5,Code={'ZipFile':deployment(source)},**kwargs)


def call(s,name='worker',**kwargs):
    response,result=invoke(s.api,name,**kwargs)
    assert 'FunctionError' not in response,result
    return result


def sessions(s):return [json.loads(row[0]) for row in rows(s.sdb,"SELECT document FROM local_credentials WHERE json_extract(document,'$.LambdaRuntimeId') IS NOT NULL")]
def inactive(s,key):return any(v['AccessKeyId']==key and v['Status']=='Inactive' for v in sessions(s))


@pytest.mark.parametrize('execution',[(mode,region) for mode in ['combined','independent'] for region in ['us-east-1','cn-north-1','us-gov-west-1']],indirect=True)
def test_native_sdk_identity_aliases_updates_and_restart(execution,services):
    s=execution
    create(s,Publish=True,Environment={'Variables':{'APP':'local'}})
    s.api.create_alias(FunctionName='worker',Name='live',FunctionVersion='1')
    first=call(s,Qualifier='live');assert first['version']=='1'
    identity=first['identity'];assert identity['Account']==ACCOUNT
    assert identity['UserId']==s.role['RoleId']+':worker'
    assert identity['Arn']==f'arn:{s.partition}:sts::{ACCOUNT}:assumed-role/execution/worker'
    assert first['key'].startswith('ASIA') and call(s,Qualifier='live')['key']==first['key']
    sqs=api('sqs',s.endpoints['sqs'],region=s.region)
    queue=sqs.create_queue(QueueName='lambda-output')['QueueUrl']
    s.iam.put_role_policy(RoleName='execution',PolicyName='output',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':'sqs:SendMessage','Resource':f'arn:{s.partition}:sqs:{s.region}:{ACCOUNT}:lambda-output'}]}))
    call(s,payload={'queue':queue},Qualifier='live')
    assert sqs.receive_message(QueueUrl=queue)['Messages'][0]['Body']==identity['Arn']
    latest=call(s);assert latest['key']!=first['key']
    next_role=s.iam.create_role(RoleName='updated',AssumeRolePolicyDocument=json.dumps(s.trust))['Role']
    s.api.update_function_configuration(FunctionName='worker',Role=next_role['Arn'])
    updated=call(s);assert updated['identity']['UserId']==next_role['RoleId']+':worker'
    until(lambda:inactive(s,latest['key']))
    assert call(s,Qualifier='live')['key']==first['key']
    assert s.api.get_function_configuration(FunctionName='worker',Qualifier='1')['Environment']['Variables']=={'APP':'local'}
    if s.mode=='independent':
        assert not rows(s.db,"SELECT name FROM sqlite_master WHERE name IN ('local_credentials','iam_resources')")
        for record in sessions(s):
            for path in [s.db,*s.db.parent.glob(s.db.name+'-*'),s.db.parent/'server.log']:
                if path.exists():
                    for field in ['SecretAccessKey','SessionToken']:assert record[field].encode() not in path.read_bytes()
    s.process.kill();s.process.wait(timeout=10)
    for process,_,_ in s.owners.values():process.kill();process.wait(timeout=10)
    for owner in s.owners:services(owner)
    s.restart()
    until(lambda:inactive(s,first['key']) and inactive(s,updated['key']))
    assert call(s,Qualifier='live')['identity']['UserId']==identity['UserId']
    assert call(s)['identity']['UserId']==next_role['RoleId']+':worker'
    s.api.delete_function(FunctionName='worker')
    until(lambda:not rows(s.db,'SELECT * FROM lambda_runtime_credentials'))
    assert not rows(s.db,'SELECT * FROM lambda_execution_roles')
    assert all(v['Status']=='Inactive' for v in sessions(s))


def test_unknown_roles_remain_placeholders_but_bound_roles_never_downgrade(execution):
    s=execution
    create(s,role=f'arn:aws:iam::{ACCOUNT}:role/missing')
    assert call(s)['identity']['Arn']==f'arn:aws:iam::{ACCOUNT}:root'
    assert sessions(s)==[]
    s.api.update_function_configuration(FunctionName='worker',Role=s.role['Arn'])
    first=call(s)
    # Publishing a bound version preserves its stable ID even before its first invocation.
    version=s.api.publish_version(FunctionName='worker')['Version']
    s.iam.delete_role(RoleName='execution')
    replacement=s.iam.create_role(RoleName='execution',Path='/functions/',AssumeRolePolicyDocument=json.dumps(s.trust))['Role']
    assert replacement['RoleId']!=s.role['RoleId']
    s.api.update_function_configuration(FunctionName='worker',MemorySize=384)
    for qualifier in [None,version]:
        with pytest.raises(ClientError):invoke(s.api,'worker',**({'Qualifier':qualifier} if qualifier else {}))
    until(lambda:inactive(s,first['key']))
    assert len(sessions(s))==1
    create(s,name='new-worker',role=replacement['Arn'])
    assert call(s,'new-worker')['identity']['UserId']==replacement['RoleId']+':new-worker'


def test_release_retries_during_sts_outage_and_after_source_restart(execution,services):
    s=execution;create(s);first=call(s)
    credentials=next(v for v in sessions(s) if v['AccessKeyId']==first['key'])
    s.owners['sts'][0].kill();s.owners['sts'][0].wait(timeout=10)
    s.api.delete_function(FunctionName='worker')
    assert rows(s.db,'SELECT * FROM lambda_runtime_credentials')
    s.process.kill();s.process.wait(timeout=10);s.restart()
    services('sts')
    until(lambda:not rows(s.db,'SELECT * FROM lambda_runtime_credentials'))
    error('InvalidClientTokenId',api('sts',s.endpoints['sts'],credentials).get_caller_identity)


def test_failed_intents_and_failed_release_checkpoints_do_not_leak_sessions(execution):
    s=execution;create(s)
    execute(s.db,"CREATE TRIGGER fail BEFORE INSERT ON lambda_runtime_credentials BEGIN SELECT RAISE(FAIL,'credential intent'); END")
    with pytest.raises(ClientError):invoke(s.api,'worker')
    assert sessions(s)==[] and directories(s.db)==[]
    execute(s.db,'DROP TRIGGER fail');first=call(s)
    execute(s.db,"CREATE TRIGGER fail BEFORE DELETE ON lambda_runtime_credentials BEGIN SELECT RAISE(FAIL,'release checkpoint'); END")
    s.api.delete_function(FunctionName='worker')
    until(lambda:inactive(s,first['key']))
    assert rows(s.db,'SELECT * FROM lambda_runtime_credentials')
    execute(s.db,'DROP TRIGGER fail')
    until(lambda:not rows(s.db,'SELECT * FROM lambda_runtime_credentials'))


def test_late_issuance_after_function_deletion_is_revoked_without_execution(execution,services,tmp_path):
    s=execution;create(s,source='def handler(event,context):\n raise AssertionError("must not run")')
    with delayed_kms(services,tmp_path,s.endpoints['sts'],service='sts',action='GetLambdaRuntimeCredentials') as (entered,resume):
        with ThreadPoolExecutor(1) as pool:
            pending=pool.submit(invoke,s.api,'worker')
            assert entered.wait(10)
            assert len(sessions(s))==1
            s.api.delete_function(FunctionName='worker')
            resume.set()
            with pytest.raises(ClientError):pending.result(timeout=15)
    until(lambda:not rows(s.db,'SELECT * FROM lambda_runtime_credentials'))
    assert sessions(s)[0]['Status']=='Inactive' and directories(s.db)==[]


def test_crash_after_owner_issuance_releases_unacknowledged_credentials(execution,services,tmp_path):
    s=execution;create(s)
    with delayed_kms(services,tmp_path,s.endpoints['sts'],service='sts',action='GetLambdaRuntimeCredentials') as (entered,resume):
        with ThreadPoolExecutor(1) as pool:
            pending=pool.submit(invoke,s.api,'worker')
            assert entered.wait(10);assert len(sessions(s))==1
            s.process.kill();s.process.wait(timeout=10);resume.set()
            with pytest.raises((ClientError,BotoCoreError)):pending.result(timeout=15)
    s.restart()
    until(lambda:sessions(s)[0]['Status']=='Inactive')
    assert call(s)['key']!=sessions(s)[0]['AccessKeyId']


def test_remote_bindings_survive_local_modules_and_missing_discovery(execution,services):
    s=execution;create(s);first=call(s)
    s.process.kill();s.process.wait(timeout=10)
    s.process,_,_=s.restart(os.environ['AWS_MOCK_LAMBDA_ROLE_FULL_BINARY'])
    local=api('iam',s.api.meta.endpoint_url)
    shadow=local.create_role(RoleName='execution',Path='/functions/',AssumeRolePolicyDocument=json.dumps(s.trust))['Role']
    assert shadow['RoleId']!=s.role['RoleId']
    second=call(s);assert second['identity']['UserId']==first['identity']['UserId']
    assert rows(s.db,'SELECT id FROM local_credentials')==[]
    s.process.kill();s.process.wait(timeout=10)
    s.process,_,_=s.restart(discovery=False)
    with pytest.raises(ClientError):invoke(s.api,'worker')
    assert rows(s.db,'SELECT * FROM lambda_runtime_credentials')
    s.process.kill();s.process.wait(timeout=10);s.restart()
    until(lambda:inactive(s,second['key']))
    assert call(s)['identity']['UserId']==first['identity']['UserId']


@pytest.mark.parametrize('execution',[('combined','us-east-1')],indirect=True)
def test_local_issuer_removal_never_redirects_bound_roles(execution):
    s=execution;create(s);first=call(s)
    s.process.kill();s.process.wait(timeout=10)
    s.process,_,_=s.restart(os.environ['AWS_MOCK_LAMBDA_BINARY'])
    with pytest.raises(ClientError):invoke(s.api,'worker')
    assert rows(s.db,'SELECT * FROM lambda_runtime_credentials')
    s.process.kill();s.process.wait(timeout=10);s.restart()
    until(lambda:inactive(s,first['key']))
    assert call(s)['identity']['UserId']==first['identity']['UserId']


def test_runtime_rotates_before_session_expiry(execution,services,tmp_path):
    from datetime import datetime,timedelta,timezone
    from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
    import threading
    import time
    import requests

    s=execution;create(s)
    shortened=threading.Event()
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_POST(self):
            body=self.rfile.read(int(self.headers['content-length']))
            with requests.Session() as http:
                http.trust_env=False
                reply=http.post(s.endpoints['sts'],data=body,headers={k:v for k,v in self.headers.items() if k.lower()!='host'},timeout=5)
            content=reply.content
            if self.headers.get('x-amz-target','').endswith('.GetLambdaRuntimeCredentials') and reply.status_code==200 and not shortened.is_set():
                shortened.set();value=reply.json()
                value['Credentials']['Expiration']=(datetime.now(timezone.utc)+timedelta(seconds=69)).isoformat()
                content=json.dumps(value).encode()
            self.send_response(reply.status_code);self.send_header('content-length',str(len(content)))
            self.end_headers();self.wfile.write(content)
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    publish(tmp_path,services.endpoints | {'sts':f'http://127.0.0.1:{server.server_port}'})
    try:
        first=call(s);assert shortened.is_set()
        time.sleep(5)
        second=call(s)
        assert second['key']!=first['key'] and second['pid']!=first['pid']
        assert second['identity']['UserId']==first['identity']['UserId']
        until(lambda:inactive(s,first['key']))
    finally:
        server.shutdown();server.server_close();thread.join(timeout=5)
        publish(tmp_path,services.endpoints)


def test_provisioned_runtimes_keep_distinct_sessions_and_release_on_removal(execution):
    from test_lambda_concurrency import ready
    s=execution;version=create(s,Publish=True)['Version']
    s.api.create_alias(FunctionName='worker',Name='live',FunctionVersion=version)
    s.api.put_provisioned_concurrency_config(FunctionName='worker',Qualifier='live',ProvisionedConcurrentExecutions=2)
    ready(s.api,'worker','live',2)
    issued=sessions(s)
    assert len(issued)==2 and all(v['Status']=='Active' for v in issued)
    assert len({v['AccessKeyId'] for v in issued})==2
    assert call(s,Qualifier='live')['key'] in {v['AccessKeyId'] for v in issued}
    s.api.delete_provisioned_concurrency_config(FunctionName='worker',Qualifier='live')
    until(lambda:all(inactive(s,v['AccessKeyId']) for v in issued))
    assert not rows(s.db,'SELECT * FROM lambda_runtime_credentials')
    assert call(s,Qualifier='live')['key'] not in {v['AccessKeyId'] for v in issued}


def test_failed_native_initialization_releases_issued_role_session(execution):
    s=execution;create(s,source='raise RuntimeError("failed native initialization")')
    response,value=invoke(s.api,'worker')
    assert response['FunctionError']=='Unhandled' and value['errorType']=='RuntimeError'
    until(lambda:sessions(s) and all(v['Status']=='Inactive' for v in sessions(s)))
    assert directories(s.db)==[]
