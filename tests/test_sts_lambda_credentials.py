"""Lambda runtime generations retain scoped STS sessions through retries and release."""
from concurrent.futures import ThreadPoolExecutor
import json
import time
import uuid

import pytest

from test_discovered_logs import services
from test_discovered_credentials import api, error, ACCOUNT
from test_firehose_discovered_s3 import rows
from test_scheduler import execute
from test_sts_ecs_credentials import request
from test_secretsmanager_discovered_writes import delayed_kms


def function(region='us-east-1',account=ACCOUNT):
    partition='aws-cn' if region.startswith('cn-') else 'aws-us-gov' if region.startswith('us-gov-') else 'aws'
    return f'arn:{partition}:lambda:{region}:{account}:function:handler-{uuid.uuid4().hex[:8]}:1'


def setup(services,region='us-east-1'):
    ip,ie,idb=services('iam');sp,se,sdb=services('sts');iam=api('iam',ie,region=region)
    arn=function(region);principal='lambda.amazonaws.com.cn' if region.startswith('cn-') else 'lambda.amazonaws.com'
    policy={'Version':'2012-10-17','Statement':[{'Effect':'Allow','Principal':{'Service':principal},'Action':'sts:AssumeRole','Condition':{'StringEquals':{'aws:SourceAccount':ACCOUNT},'ArnLike':{'aws:SourceArn':arn.rsplit(':',1)[0]+':*'}}}]}
    role=iam.create_role(RoleName='execution',Path='/functions/',AssumeRolePolicyDocument=json.dumps(policy),Tags=[{'Key':'app','Value':'execution'}])['Role']
    data={'FunctionArn':arn,'RuntimeId':uuid.uuid4().hex,'RoleArn':role['Arn'],'RoleId':role['RoleId'],'RemoteRole':True}
    return iam,ip,sp,se,sdb,idb,data


def get(endpoint,data,**kwargs):return request(endpoint,'GetLambdaRuntimeCredentials',data,**kwargs)
def release(endpoint,data,**kwargs):return request(endpoint,'ReleaseLambdaRuntimeCredentials',{'FunctionArn':data['FunctionArn'],'RuntimeId':data['RuntimeId']},**kwargs)


@pytest.mark.parametrize('region',['us-east-1','cn-north-1','us-gov-west-1'])
def test_sdk_identity_refresh_restart_and_generation_release(services,region):
    iam,ip,sp,endpoint,db,idb,data=setup(services,region)
    iam.put_role_policy(RoleName='execution',PolicyName='queue-test',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':['sqs:CreateQueue','sqs:GetQueueAttributes','sqs:SendMessage','sqs:ReceiveMessage'],'Resource':f"arn:{data['RoleArn'].split(':')[1]}:sqs:{region}:{ACCOUNT}:execution"}]}))
    first=get(endpoint,data,region=region);creds=first['Credentials']
    assert get(endpoint,data,region=region)==first
    identity=api('sts',endpoint,creds,region=region).get_caller_identity()
    assert identity['UserId']==data['RoleId']+':'+data['FunctionArn'].split(':')[6]
    assert identity['Arn'].endswith('/execution/'+data['FunctionArn'].split(':')[6])
    _,qe,qdb=services('sqs');sqs=api('sqs',qe,creds,region=region)
    queue=sqs.create_queue(QueueName='execution')['QueueUrl'];sqs.send_message(QueueUrl=queue,MessageBody='actual Lambda session')
    assert sqs.receive_message(QueueUrl=queue)['Messages'][0]['Body']=='actual Lambda session'
    ip.kill();ip.wait(timeout=10);sp.kill();sp.wait(timeout=10);services('iam');services('sts')
    assert get(endpoint,data,region=region)==first
    execute(db,"UPDATE local_credentials SET document=json_set(document,'$.Expiration',?)",[int(time.time())+200])
    with ThreadPoolExecutor(8) as pool:renewed=list(pool.map(lambda _:get(endpoint,data,region=region),range(16)))
    assert all(v==renewed[0] for v in renewed)
    assert renewed[0]['Credentials']['AccessKeyId']!=creds['AccessKeyId']
    assert rows(db,'SELECT count(*) FROM local_credentials')==[(2,)]
    replacement=dict(data,RuntimeId=uuid.uuid4().hex)
    next_creds=get(endpoint,replacement,region=region)['Credentials']
    release(endpoint,data,region=region);release(endpoint,data,region=region)
    get(endpoint,data,region=region,code='AccessDenied')
    for old in [creds,renewed[0]['Credentials']]:error('InvalidClientTokenId',api('sqs',qe,old,region=region).list_queues)
    assert api('sts',endpoint,next_creds,region=region).get_caller_identity()['UserId']==identity['UserId']
    assert not rows(db,"SELECT name FROM sqlite_master WHERE name='iam_resources'")
    for database in [idb,qdb]:
        for path in [database,database.with_name(database.name+'-wal'),database.parent/'server.log']:
            if path.exists():assert creds['SecretAccessKey'].encode() not in path.read_bytes()
    release(endpoint,replacement,region=region)


def test_scope_immutable_receipts_and_role_replacement(services):
    iam,_,_,endpoint,db,_,data=setup(services)
    for changed in [dict(data,FunctionArn=function(account='999999999999')),dict(data,FunctionArn=function(region='eu-west-1')),dict(data,RuntimeId='bad'),dict(data,RemoteRole='true')]:
        get(endpoint,changed,code='ValidationError')
    get(endpoint,dict(data,RoleArn=data['RoleArn'].replace(ACCOUNT,'999999999999')),code='AccessDenied')
    assert rows(db,'SELECT * FROM local_credentials')==[]
    first=get(endpoint,data)
    get(endpoint,dict(data,RoleId='other'),code='ValidationError')
    release(endpoint,dict(data,FunctionArn=function()),code='ValidationError')
    get(endpoint,dict(data,FunctionArn=function()),code='ValidationError')
    before=dict(data,RuntimeId=uuid.uuid4().hex);release(endpoint,before);get(endpoint,before,code='AccessDenied')
    iam.delete_role(RoleName='execution')
    iam.create_role(RoleName='execution',Path='/functions/',AssumeRolePolicyDocument=json.dumps({'Statement':{'Effect':'Allow','Principal':{'Service':'lambda.amazonaws.com'},'Action':'sts:AssumeRole'}}))
    get(endpoint,data,code='AccessDenied')
    assert rows(db,'SELECT count(*) FROM local_credentials')==[(1,)]
    release(endpoint,data)
    error('InvalidClientTokenId',api('sts',endpoint,first['Credentials']).get_caller_identity)


def test_atomic_issuance_refresh_and_release(services):
    _,_,_,endpoint,db,_,data=setup(services)
    execute(db,"CREATE TRIGGER fail BEFORE INSERT ON sts_lambda_credentials BEGIN SELECT RAISE(FAIL,'receipt checkpoint'); END")
    get(endpoint,data,code='InternalError')
    assert rows(db,'SELECT * FROM local_credentials')==[] and rows(db,'SELECT * FROM sts_remote_roles')==[]
    execute(db,'DROP TRIGGER fail');first=get(endpoint,data)
    execute(db,"UPDATE local_credentials SET document=json_set(document,'$.Expiration',?)",[int(time.time())+200])
    execute(db,"CREATE TRIGGER fail BEFORE UPDATE OF key ON sts_lambda_credentials BEGIN SELECT RAISE(FAIL,'refresh checkpoint'); END")
    get(endpoint,data,code='InternalError');assert rows(db,'SELECT count(*) FROM local_credentials')==[(1,)]
    execute(db,'DROP TRIGGER fail');second=get(endpoint,data)
    execute(db,"CREATE TRIGGER fail BEFORE UPDATE ON local_credentials BEGIN SELECT RAISE(FAIL,'revocation checkpoint'); END")
    release(endpoint,data,code='InternalError');assert get(endpoint,data)==second
    execute(db,'DROP TRIGGER fail');release(endpoint,data)
    assert rows(db,"SELECT count(*) FROM local_credentials WHERE json_extract(document,'$.Status')='Active'")==[(0,)]


def test_release_during_iam_lookup_prevents_late_issuance(services,tmp_path):
    _,_,_,endpoint,db,_,data=setup(services)
    with delayed_kms(services,tmp_path,services.endpoints['iam'],service='iam',action='GetRole') as (entered,resume):
        with ThreadPoolExecutor(1) as pool:
            pending=pool.submit(get,endpoint,data,code='AccessDenied')
            assert entered.wait(10)
            release(endpoint,data)
            resume.set();pending.result(timeout=15)
    assert rows(db,'SELECT * FROM local_credentials')==[]



def test_changed_trust_refuses_cached_and_new_sessions(services):
    iam,_,_,endpoint,db,_,data=setup(services)
    first=get(endpoint,data)
    iam.update_assume_role_policy(RoleName='execution',PolicyDocument=json.dumps({'Statement':{'Effect':'Allow','Principal':{'Service':'ec2.amazonaws.com'},'Action':'sts:AssumeRole'}}))
    get(endpoint,data,code='AccessDenied')
    get(endpoint,dict(data,RuntimeId=uuid.uuid4().hex),code='AccessDenied')
    assert rows(db,'SELECT count(*) FROM local_credentials')==[(1,)]
    release(endpoint,data)
    error('InvalidClientTokenId',api('sts',endpoint,first['Credentials']).get_caller_identity)
