"""Ordinary SDK clients inside Lambda reach independent service processes."""
import json
import sqlite3

import pytest
from botocore.exceptions import ClientError

from test_discovered_logs import services, events, until
from test_lambda_native import native_create, directories
from test_lambda_runtime import invoke, deployment
from test_service_discovery import publish
from test_sns import client, queue, messages


SOURCE = '''import boto3,json,os
from botocore.config import Config
clients={name:boto3.client(name,config=Config(retries={'max_attempts':0},connect_timeout=1,read_timeout=1)) for name in ['s3','sqs','sts']}
counter=0
def handler(event,context):
 global counter
 counter+=1
 result={'pid':os.getpid(),'counter':counter,'endpoints':{name:c.meta.endpoint_url for name,c in clients.items()},
         'environment':{k:v for k,v in os.environ.items() if k.startswith('AWS_ENDPOINT_URL')},
         'region':os.environ['AWS_REGION'],'account':os.environ['AWS_ACCESS_KEY_ID'],'token':os.getenv('AWS_SESSION_TOKEN')}
 if 'bucket' in event:
  clients['s3'].put_object(Bucket=event['bucket'],Key=event['key'],Body=event['body'].encode())
  result['body']=clients['s3'].get_object(Bucket=event['bucket'],Key=event['key'])['Body'].read().decode()
  url=clients['sqs'].get_queue_url(QueueName=event['queue'])['QueueUrl']
  clients['sqs'].send_message(QueueUrl=url,MessageBody=result['body'])
 if event.get('identity'):result['identity']=clients['sts'].get_caller_identity()['Account']
 print('discovered-sdk '+json.dumps(result),flush=True)
 return result
'''


def success(api, name, event=None, **kwargs):
    response, result = invoke(api, name, event, **kwargs)
    assert 'FunctionError' not in response, result
    return result


@pytest.mark.parametrize('account,region', [('000000000000','us-east-1'),('111122223333','cn-north-1'),('444455556666','us-gov-west-1')])
def test_sdk_traffic_scope_versions_outages_and_independent_restarts(services, tmp_path, monkeypatch, account, region):
    # Host credentials/endpoints must not contaminate the function environment.
    monkeypatch.setenv('AWS_ENDPOINT_URL_S3','http://127.0.0.1:1')
    monkeypatch.setenv('AWS_SESSION_TOKEN','host-token')
    owners = {name:services(name) for name in ['s3','sqs','sts','logs']}
    source, endpoint, database = services('lambda','--docker','/does-not-exist')
    apis = {name:client(owner[1],name,account,region) for name,owner in owners.items()}
    api = client(endpoint,'lambda',account,region)
    bucket = 'native-discovery-'+account
    apis['s3'].create_bucket(Bucket=bucket,**({'CreateBucketConfiguration':{'LocationConstraint':region}} if region!='us-east-1' else {}))
    url, _ = queue(apis['sqs'],'native-discovery')
    name = 'native-discovery'
    partition='aws-cn' if region.startswith('cn-') else 'aws-us-gov' if region.startswith('us-gov-') else 'aws'
    api.create_function(FunctionName=name,Runtime='python3.12',Handler='app.handler',Role=f'arn:{partition}:iam::{account}:role/test',
        MemorySize=256,Timeout=10,Code={'ZipFile':deployment(SOURCE)},Publish=True,Environment={'Variables':{'APP':'unchanged'}})
    api.create_alias(FunctionName=name,Name='live',FunctionVersion='1')
    event = {'bucket':bucket,'queue':'native-discovery','key':'sdk-object','body':'actual SDK data 界','identity':True}
    first = success(api,name,event,Qualifier='live')
    assert first['identity']==first['account']==account and first['region']==region
    assert first['body']==event['body'] and first['token'] is None
    assert first['endpoints']=={name:owners[name][1] for name in ['s3','sqs','sts']}
    assert first['environment']['AWS_ENDPOINT_URL_CLOUDWATCH_LOGS']==owners['logs'][1]
    assert first['environment']['AWS_ENDPOINT_URL']==endpoint
    assert messages(apis['sqs'],url)[0]['Body']==event['body']
    assert api.get_function_configuration(FunctionName=name,Qualifier='1')['Environment']['Variables']=={'APP':'unchanged'}
    assert success(api,name,Qualifier='live')['pid']==first['pid']
    until(lambda: any('discovered-sdk ' in e['message'] for e in events(apis['logs'],'/aws/lambda/'+name)))
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('s3_buckets','queues','local_credentials','logs_groups')").fetchall()
    owners['s3'][0].kill();owners['s3'][0].wait(timeout=10)
    response, error = invoke(api,name,event,Qualifier='live')
    assert response['FunctionError']=='Unhandled' and error['errorType']=='EndpointConnectionError'
    owners['s3']=services('s3')
    assert success(api,name,event,Qualifier='live')['pid']==first['pid']
    messages(apis['sqs'],url)
    source.kill();source.wait(timeout=10)
    for process,_,_ in owners.values():process.kill();process.wait(timeout=10)
    for service in owners:services(service)
    services('lambda','--docker','/does-not-exist')
    resumed=success(api,name,event,Qualifier='live')
    assert resumed['pid']!=first['pid'] and resumed['counter']==1
    assert resumed['endpoints']==first['endpoints']
    assert messages(apis['sqs'],url)[0]['Body']==event['body']
    assert apis['s3'].get_object(Bucket=bucket,Key=event['key'])['Body'].read().decode()==event['body']


@pytest.mark.parametrize('global_override',[False,True])
def test_explicit_endpoint_settings_win_without_changing_saved_configuration(services,tmp_path,global_override):
    _,s3_endpoint,_=services('s3');s3=client(s3_endpoint,'s3')
    _,sqs_endpoint,_=services('sqs');sqs=client(sqs_endpoint,'sqs')
    _,endpoint,_=services('lambda','--docker','/does-not-exist');api=client(endpoint,'lambda')
    s3.create_bucket(Bucket='explicit-endpoint');url,_=queue(sqs,'explicit-endpoint')
    variables={'AWS_ENDPOINT_URL_S3':s3_endpoint+'/', 'APP':'override'}
    if global_override:
        variables.update(AWS_ENDPOINT_URL=s3_endpoint,AWS_ENDPOINT_URL_SQS=sqs_endpoint)
        # An explicit global endpoint opts out of discovery, even when its file is missing.
        (tmp_path/'endpoints.json').unlink()
    else:
        # A per-service setting overrides the published endpoint for just that SDK.
        publish(tmp_path,services.endpoints | {'s3':'http://127.0.0.1:1'})
    native_create(api,'overrides',SOURCE,Environment={'Variables':variables})
    event={'bucket':'explicit-endpoint','queue':'explicit-endpoint','key':'object','body':'custom settings'}
    result=success(api,'overrides',event)
    assert result['body']==event['body'] and messages(sqs,url)[0]['Body']==event['body']
    assert result['endpoints']['s3']==s3_endpoint+'/'
    assert result['endpoints']['sqs']==sqs_endpoint
    if global_override:assert result['environment']=={k:v for k,v in variables.items() if k.startswith('AWS_ENDPOINT_URL')}
    assert api.get_function_configuration(FunctionName='overrides')['Environment']['Variables']==variables


def test_warm_snapshots_new_cold_starts_and_invalid_discovery(services,tmp_path):
    _,s3_endpoint,_=services('s3')
    _,endpoint,database=services('lambda','--docker','/does-not-exist');api=client(endpoint,'lambda')
    native_create(api,'snapshots',SOURCE,Publish=True)
    first=success(api,'snapshots',Qualifier='1')
    # Warm SDK clients keep their endpoints; later runtimes read the current publication.
    publish(tmp_path,services.endpoints | {'sts':s3_endpoint,'unknown-future-service':False})
    assert success(api,'snapshots',Qualifier='1')['environment']==first['environment']
    second=success(api,'snapshots')
    assert second['endpoints']['sts']==s3_endpoint
    api.update_function_configuration(FunctionName='snapshots',MemorySize=384)
    for invalid in [None, '{', json.dumps({'services':{'s3':'https://s3.amazonaws.com'}}), json.dumps({'services':{'s3':endpoint+'/path'}})]:
        path=tmp_path/'endpoints.json'
        if invalid is None:path.unlink()
        else:path.write_text(invalid)
        with pytest.raises(ClientError):invoke(api,'snapshots')
        assert len(directories(database))==1  # Only the earlier published-version runtime remains.
        assert success(api,'snapshots',Qualifier='1')['pid']==first['pid']
    publish(tmp_path,services.endpoints)
    assert success(api,'snapshots')['endpoints']['s3']==s3_endpoint
    assert api.get_function_configuration(FunctionName='snapshots')['MemorySize']==384
    publish(tmp_path,{'lambda':endpoint})
    api.update_function_configuration(FunctionName='snapshots',MemorySize=512)
    assert success(api,'snapshots')['environment']=={'AWS_ENDPOINT_URL':endpoint,'AWS_ENDPOINT_URL_LAMBDA':endpoint}


def test_node_runtime_receives_sdk_service_names_and_reachable_callback_host(services,tmp_path):
    _,s3_endpoint,_=services('s3');client(s3_endpoint,'s3').create_bucket(Bucket='node-discovery')
    _,endpoint,_=services('lambda','--docker','/does-not-exist','--lambda-runtime-host','127.0.0.1');api=client(endpoint,'lambda')
    # The discovery origin is translated to the workload's configured callback host.
    publish(tmp_path,services.endpoints | {name:s3_endpoint.replace('127.0.0.1','127.0.0.2') for name in ['s3','secretsmanager','logs','dynamodb','ses','states','servicequotas','cognito-identity']})
    source='''exports.handler = async () => {
 const response = await fetch(process.env.AWS_ENDPOINT_URL_S3+'/node-discovery');
 return {status:response.status, body:await response.text(), endpoints:Object.fromEntries(Object.entries(process.env).filter(([key])=>key.startsWith('AWS_ENDPOINT_URL')))};
};'''
    native_create(api,'node-discovery',source,runtime='nodejs22.x',path='app.js')
    result=success(api,'node-discovery')
    assert result['status']==200 and 'ListBucketResult' in result['body']
    for service in ['S3','SECRETS_MANAGER','CLOUDWATCH_LOGS','DYNAMODB','DYNAMODB_STREAMS','SES','SESV2','SFN','SERVICE_QUOTAS','COGNITO_IDENTITY']:
        assert result['endpoints']['AWS_ENDPOINT_URL_'+service]==s3_endpoint
