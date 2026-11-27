import base64
import gzip
import http.client
import json
import os
import sqlite3
import time
from urllib.parse import urlsplit

import pytest
import requests
from test_elbv2 import client, network, free_port
from test_instances import ec2_client
from test_lambda_runtime import create, deployment
from test_launch_templates import error
from test_sns import client as aws
from test_autoscaling import wait_for

native=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA')!='1',reason='Requires native Lambda runtime')
SOURCE='''import base64,json,time
completed=[]
checks=[]
def handler(event,context):
 headers=event.get('headers',event.get('multiValueHeaders',{}))
 if headers.get('user-agent') in ['ELB-HealthChecker/2.0',['ELB-HealthChecker/2.0']]:
  checks.append(event)
  return {'statusCode':503 if event['path']=='/unhealthy' else 200}
 path=event['path']
 if path=='/fail': raise ValueError('handler failure')
 if path=='/invalid': return {'body':'no status'}
 if path=='/large': return {'statusCode':200,'body':'x'*(1024*1024)}
 if path=='/bad-base64': return {'statusCode':200,'body':'%','isBase64Encoded':True}
 if path=='/bad-header': return {'statusCode':200,'headers':{'X-Bad':'one\\r\\ntwo'}}
 if path=='/sleep': time.sleep(2);completed.append('finished')
 multi='multiValueHeaders' in event
 headers={'Content-Type':'application/json','Set-Cookie':'one=1','Connection':'x-private','x-private':'remove','Content-Length':'9999'}
 if multi: headers={k:[v] for k,v in headers.items()};headers['Set-Cookie']=['one=1','two=2']
 value={'event':event,'version':context.function_version,'arn':context.invoked_function_arn,'completed':completed,'checks':checks}
 response={'statusCode':201,'isBase64Encoded':False,'multiValueHeaders' if multi else 'headers':headers,'body':json.dumps(value)}
 if path=='/binary': response.update(body=base64.b64encode(b'\\x00\\xff').decode(),isBase64Encoded=True)
 if path=='/no-body': response={'statusCode':204,'body':'discard'}
 return response
'''


def start(emulator):return emulator(executable=os.environ.get('AWS_MOCK_ELBV2_BINARY'))


def setup(api,ec2,arn):
    vpc,subnets=network(ec2)
    lb=api.create_load_balancer(Name='lambda-balancer',Subnets=subnets)['LoadBalancers'][0]
    group=api.create_target_group(Name='lambda-target',TargetType='lambda')['TargetGroups'][0]
    api.register_targets(TargetGroupArn=group['TargetGroupArn'],Targets=[{'Id':arn}])
    port=free_port();listener=api.create_listener(LoadBalancerArn=lb['LoadBalancerArn'],Protocol='HTTP',Port=port,DefaultActions=[{'Type':'forward','TargetGroupArn':group['TargetGroupArn']}])['Listeners'][0]
    return lb,group,listener,f'http://{lb["DNSName"]}:{port}',vpc,subnets


def cleanup(api,ec2,lb,group,vpc,subnets):
    api.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn']);api.delete_target_group(TargetGroupArn=group['TargetGroupArn'])
    for subnet in subnets:ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_vpc(VpcId=vpc)


def send(url,path='/',headers=(),body=b'',method='POST'):
    parsed=urlsplit(url);conn=http.client.HTTPConnection(parsed.hostname,parsed.port,timeout=40)
    conn.putrequest(method,path)
    for key,value in headers:conn.putheader(key,value)
    conn.putheader('Content-Length',str(len(body)));conn.endheaders(body)
    response=conn.getresponse();data=response.read();fields=response.getheaders();status=response.status;conn.close();return status,fields,data


def test_lambda_target_group_network_restrictions_and_persistence(emulator):
    process,endpoint,_=start(emulator);api=client(endpoint)
    group=api.create_target_group(Name='lambda-control',TargetType='lambda',Tags=[{'Key':'Environment','Value':'local'}])['TargetGroups'][0];arn=group['TargetGroupArn']
    assert group['HealthCheckEnabled'] is False and group['HealthCheckTimeoutSeconds']==30 and group['HealthCheckIntervalSeconds']==35
    assert all(key not in group for key in ['Port','Protocol','ProtocolVersion','VpcId','HealthCheckPort','HealthCheckProtocol','IpAddressType'])
    assert api.create_target_group(Name='lambda-control',TargetType='lambda',Tags=[{'Key':'Environment','Value':'local'}])['TargetGroups'][0]['TargetGroupArn']==arn
    for field,value in [('Port',80),('Protocol','HTTP'),('VpcId','vpc-invalid'),('HealthCheckProtocol','HTTP'),('HealthCheckPort','80'),('ProtocolVersion','HTTP1'),('IpAddressType','ipv4')]:
        error('ValidationError',api.create_target_group,Name='invalid-'+field.lower(),TargetType='lambda',**{field:value})
    assert len(api.describe_target_groups()['TargetGroups'])==1
    assert api.describe_target_group_attributes(TargetGroupArn=arn)['Attributes']==[{'Key':'lambda.multi_value_headers.enabled','Value':'false'}]
    api.modify_target_group_attributes(TargetGroupArn=arn,Attributes=[{'Key':'lambda.multi_value_headers.enabled','Value':'true'}])
    process.kill();process.wait(timeout=10);start(emulator)
    assert api.describe_target_group_attributes(TargetGroupArn=arn)['Attributes'][0]['Value']=='true'
    assert api.describe_target_groups(TargetGroupArns=[arn])['TargetGroups'][0]==group
    api.delete_target_group(TargetGroupArn=arn)


@native
def test_lambda_target_real_http_multivalue_binary_limits_errors_and_restart(emulator,name):
    process,endpoint,database=start(emulator);api=client(endpoint);ec2=ec2_client(endpoint);functions=aws(endpoint,'lambda');fn=create(functions,name,source=SOURCE)
    lb,group,listener,url,vpc,subnets=setup(api,ec2,fn['FunctionArn']);tg=group['TargetGroupArn']
    health=api.describe_target_health(TargetGroupArn=tg)['TargetHealthDescriptions'][0]
    assert health['Target']=={'Id':fn['FunctionArn']} and 'HealthCheckPort' not in health
    assert health['TargetHealth']['State']=='unavailable' and health['TargetHealth']['Reason']=='Target.HealthCheckDisabled'
    status,headers,body=send(url,'/raw%2Fpath?dup=one&dup=two&encoded=a%2Bb+c',headers=[('X-Duplicate','one'),('X-Duplicate','two'),('Content-Type','text/plain')],body='hello ☃'.encode())
    value=json.loads(body);assert status==201,value
    event=value['event'];assert event['requestContext']['elb']['targetGroupArn']==tg and event['path']=='/raw%2Fpath'
    assert event['queryStringParameters']=={'dup':'two','encoded':'a%2Bb+c'} and event['headers']['x-duplicate']=='two'
    assert event['body']=='hello ☃' and not event['isBase64Encoded'] and event['headers']['x-forwarded-proto']=='http'
    assert event['headers']['x-forwarded-for']=='127.0.0.1' and event['headers']['x-forwarded-port']==str(urlsplit(url).port)
    assert event['headers']['x-amzn-trace-id'].startswith('Root=1-') and not any(k.lower()=='x-private' for k,v in headers)
    assert [v for k,v in headers if k.lower()=='set-cookie']==['one=1']
    for content_type,content_encoding,payload,encoded in [('application/json',None,b'{}',False),('application/octet-stream',None,b'plain ascii',True),('text/plain','gzip',gzip.compress(b'compressed'),True)]:
        request_headers=[('Content-Type',content_type)]+([('Content-Encoding',content_encoding)] if content_encoding else [])
        response=send(url,headers=request_headers,body=payload);event=json.loads(response[2])['event']
        assert event['isBase64Encoded']==encoded
        assert (base64.b64decode(event['body']) if encoded else event['body'].encode())==payload
    assert send(url,'/binary')[2]==b'\x00\xff'
    api.modify_load_balancer_attributes(LoadBalancerArn=lb['LoadBalancerArn'],Attributes=[{'Key':'idle_timeout.timeout_seconds','Value':'1'}])
    assert json.loads(send(url,'/sleep')[2])['completed']==['finished']
    for path in ['/fail','/invalid','/large','/bad-base64','/bad-header']:
        assert send(url,path)[0]==502,path
    assert send(url,headers=[('Content-Type','text/plain')],body=b'x'*(1024*1024+1))[0]==413
    assert send(url,headers=[('Upgrade','websocket'),('Connection','upgrade')])[0]==400
    assert send(url,'/no-body')[0:3:2]==(204,b'')
    assert send(url,method='HEAD')[2]==b''
    from test_acm import certificate, material
    from test_elbv2_tls import request as tls_request, POLICY
    acm=aws(endpoint,'acm');root=certificate('Lambda target root',ca=True);pair=certificate(issuer=root)
    cert=acm.import_certificate(**material(pair,[root]))['CertificateArn'];tls_port=free_port()
    api.create_listener(LoadBalancerArn=lb['LoadBalancerArn'],Protocol='HTTPS',Port=tls_port,SslPolicy=POLICY,Certificates=[{'CertificateArn':cert}],DefaultActions=[{'Type':'forward','TargetGroupArn':tg}])
    tls_headers,tls_body,_,_=tls_request(lb['DNSName'],tls_port,root)
    assert b'201 Created' in tls_headers and json.loads(tls_body)['event']['headers']['x-forwarded-proto']=='https'
    api.modify_target_group_attributes(TargetGroupArn=tg,Attributes=[{'Key':'lambda.multi_value_headers.enabled','Value':'true'}])
    process.kill();process.wait(timeout=10);start(emulator)
    status,headers,body=send(url,'/multi?dup=one&dup=two',headers=[('X-Duplicate','one'),('X-Duplicate','two')]);event=json.loads(body)['event']
    assert status==201 and 'headers' not in event and 'queryStringParameters' not in event
    assert event['multiValueHeaders']['x-duplicate']==['one','two'] and event['multiValueQueryStringParameters']=={'dup':['one','two']}
    assert [v for k,v in headers if k.lower()=='set-cookie']==['one=1','two=2']
    with sqlite3.connect(database) as db:
        if db.execute("SELECT 1 FROM sqlite_master WHERE name='elbv2_request_counts'").fetchone():
            assert db.execute('SELECT COUNT(*) FROM elbv2_request_counts WHERE target_group=?',(tg,)).fetchone()[0]==0
    cleanup(api,ec2,lb,group,vpc,subnets);acm.delete_certificate(CertificateArn=cert);functions.delete_function(FunctionName=name)


@native
def test_lambda_target_registration_alias_health_checks_and_rollback(emulator,name):
    process,endpoint,database=start(emulator);api=client(endpoint);ec2=ec2_client(endpoint);functions=aws(endpoint,'lambda');fn=create(functions,name,source=SOURCE,Publish=True)
    alias=functions.create_alias(FunctionName=name,Name='live',FunctionVersion='1')['AliasArn']
    lb,group,listener,url,vpc,subnets=setup(api,ec2,alias);tg=group['TargetGroupArn']
    api.register_targets(TargetGroupArn=tg,Targets=[{'Id':alias}]);assert len(api.describe_target_health(TargetGroupArn=tg)['TargetHealthDescriptions'])==1
    error('TooManyTargets',api.register_targets,TargetGroupArn=tg,Targets=[{'Id':fn['FunctionArn']}])
    for value in [{'Id':alias,'Port':80},{'Id':alias,'AvailabilityZone':'all'}]:error('ValidationError',api.register_targets,TargetGroupArn=tg,Targets=[value])
    empty=api.create_target_group(Name='empty-lambda',TargetType='lambda')['TargetGroups'][0]['TargetGroupArn']
    for arn in [alias.replace('us-east-1','eu-west-1'),alias.replace('000000000000','111111111111'),alias+'-missing','not-an-arn']:
        error('InvalidTarget',api.register_targets,TargetGroupArn=empty,Targets=[{'Id':arn}])
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER fail_lambda_target BEFORE UPDATE ON elbv2_resources WHEN NEW.kind='targetgroup' BEGIN SELECT RAISE(FAIL,'target failed'); END")
    error('InternalError',api.register_targets,TargetGroupArn=empty,Targets=[{'Id':alias}])
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_lambda_target')
    assert api.describe_target_health(TargetGroupArn=empty)['TargetHealthDescriptions']==[];api.delete_target_group(TargetGroupArn=empty)
    assert json.loads(send(url)[2])['version']=='1'
    functions.update_function_configuration(FunctionName=name,Description='next');version=functions.publish_version(FunctionName=name)['Version'];functions.update_alias(FunctionName=name,Name='live',FunctionVersion=version)
    assert json.loads(send(url)[2])['version']==version
    api.modify_target_group_attributes(TargetGroupArn=tg,Attributes=[{'Key':'lambda.multi_value_headers.enabled','Value':'true'}])
    api.modify_target_group(TargetGroupArn=tg,HealthCheckEnabled=True,HealthCheckPath='/',HealthCheckIntervalSeconds=5,HealthCheckTimeoutSeconds=2,HealthyThresholdCount=2,UnhealthyThresholdCount=2)
    health=lambda:api.describe_target_health(TargetGroupArn=tg)['TargetHealthDescriptions'][0]['TargetHealth']
    wait_for(health,lambda h:h['State']=='healthy')
    checks=json.loads(send(url)[2])['checks'];assert checks and checks[-1]['multiValueHeaders']=={'user-agent':['ELB-HealthChecker/2.0']}
    assert checks[-1]['requestContext']['elb']['targetGroupArn']==tg and checks[-1]['body']=='' and not checks[-1]['isBase64Encoded']
    api.modify_target_group(TargetGroupArn=tg,HealthCheckPath='/unhealthy')
    wait_for(health,lambda h:h['State']=='unhealthy' and h['Reason']=='Target.ResponseCodeMismatch')
    assert send(url)[0]==201  # ALB fails open when every registered target is unhealthy.
    api.modify_target_group(TargetGroupArn=tg,HealthCheckEnabled=False)
    assert health()['Reason']=='Target.HealthCheckDisabled'
    process.kill();process.wait(timeout=10);start(emulator);assert send(url)[0]==201
    api.deregister_targets(TargetGroupArn=tg,Targets=[{'Id':alias}]);assert api.describe_target_health(TargetGroupArn=tg)['TargetHealthDescriptions']==[] and send(url)[0]==503
    api.register_targets(TargetGroupArn=tg,Targets=[{'Id':alias}]);functions.delete_function(FunctionName=name)
    assert send(url)[0]==502
    api.deregister_targets(TargetGroupArn=tg,Targets=[{'Id':alias}]);cleanup(api,ec2,lb,group,vpc,subnets)


@native
@pytest.mark.skipif(not os.environ.get('AWS_MOCK_ELBV2_NO_LAMBDA_BINARY'),reason='Requires ELB without Lambda')
def test_lambda_target_module_removal_and_restore(emulator,name):
    process,endpoint,_=start(emulator);api=client(endpoint);ec2=ec2_client(endpoint);functions=aws(endpoint,'lambda');fn=create(functions,name,source=SOURCE)
    lb,group,listener,url,vpc,subnets=setup(api,ec2,fn['FunctionArn'])
    assert send(url)[0]==201
    process.kill();process.wait(timeout=10);process,_,_=emulator(executable=os.environ['AWS_MOCK_ELBV2_NO_LAMBDA_BINARY'])
    assert send(url)[0]==503
    assert api.describe_target_health(TargetGroupArn=group['TargetGroupArn'])['TargetHealthDescriptions'][0]['Target']['Id']==fn['FunctionArn']
    process.kill();process.wait(timeout=10);start(emulator);assert send(url)[0]==201
    cleanup(api,ec2,lb,group,vpc,subnets);functions.delete_function(FunctionName=name)
