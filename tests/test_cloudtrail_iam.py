"""IAM audit shapes, secret redaction and global scope through actual AWS APIs."""
import json
import re
import sqlite3

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
import pytest
import requests

from test_acm import certificate, material
from test_cloudtrail import delivered, event
from test_cloudtrail_logs import captured, settings
from test_cloudtrail_metadata import find, history
from test_discovered_logs import services, until
from test_sns import client


@pytest.fixture(params=[False, True], ids=['combined','independent'])
def setup(request, emulator, services):
    if request.param:
        _,endpoint,_=services('cloudtrail');audit=client(endpoint,'cloudtrail')
        _,endpoint,database=services('iam');iam=client(endpoint,'iam')
    else:
        _,endpoint,database=emulator();audit=client(endpoint,'cloudtrail');iam=client(endpoint,'iam')
    return audit,iam,database


def audited(audit,response):
    return until(lambda:find(audit,response['ResponseMetadata']['RequestId']))


def test_typed_fields_errors_read_redaction_and_self_deleting_caller(setup,name):
    audit,iam,_=setup
    response=iam.create_user(UserName=name,Path='/developers/',Tags=[{'Key':'team','Value':'1'}])
    user=response['User'];item=audited(audit,response)
    assert item['requestParameters']=={'userName':name,'path':'/developers/','tags':[{'key':'team','value':'1'}]}
    assert item['responseElements']['user']['arn']==user['Arn']
    assert re.fullmatch(r'[A-Z][a-z]{2} \d{1,2}, \d{4} \d{1,2}:\d{2}:\d{2} [AP]M',item['responseElements']['user']['createDate'])
    response=iam.get_user(UserName=name);item=audited(audit,response)
    assert item['readOnly'] and item['responseElements'] is None
    with pytest.raises(ClientError) as error:iam.create_user(UserName=name)
    item=audited(audit,error.value.response)
    assert item['errorCode']=='EntityAlreadyExistsException'
    assert item['errorMessage']==error.value.response['Error']['Message']
    assert item['responseElements'] is None and item['requestParameters']=={'userName':name}
    with pytest.raises(ClientError) as error:iam.delete_user(UserName='missing')
    assert audited(audit,error.value.response)['errorCode']=='NoSuchEntityException'
    response=iam.create_access_key(UserName=name);key=response['AccessKey']
    item=audited(audit,response);saved=item['responseElements']['accessKey']
    assert saved['accessKeyId']==key['AccessKeyId'] and 'secretAccessKey' not in saved
    iam.put_user_policy(UserName=name,PolicyName='rotate-own-key',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':'iam:DeleteAccessKey','Resource':user['Arn']}]}))
    caller=boto3.client('iam',endpoint_url=iam.meta.endpoint_url,region_name='us-east-1',
        aws_access_key_id=key['AccessKeyId'],aws_secret_access_key=key['SecretAccessKey'],
        config=Config(retries={'max_attempts':0}))
    item=audited(audit,caller.delete_access_key(AccessKeyId=key['AccessKeyId']))
    assert item['userIdentity']['arn']==user['Arn'] and item['userIdentity']['principalId']==user['UserId']
    assert item['userIdentity']['accessKeyId']==key['AccessKeyId'] and item['userIdentity']['userName']==name
    assert item['responseElements'] is None
    assert key['SecretAccessKey'] not in json.dumps(history(audit))
    trust=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Principal':{'Service':'lambda.amazonaws.com'},'Action':'sts:AssumeRole'}]})
    response=iam.create_role(RoleName=name,AssumeRolePolicyDocument=trust,MaxSessionDuration=7200)
    item=audited(audit,response)
    assert item['requestParameters']['maxSessionDuration']==7200
    assert item['requestParameters']['assumeRolePolicyDocument']==trust
    assert item['responseElements']['role']['maxSessionDuration']==7200
    doc=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':'s3:ListAllMyBuckets','Resource':'*'}]})
    item=audited(audit,iam.create_policy(PolicyName=name,PolicyDocument=doc,Description='true'))
    policy=item['responseElements']['policy']
    assert policy['isAttachable'] is True and policy['attachmentCount']==0 and policy['description']=='true'
    item=audited(audit,iam.untag_user(UserName=name,TagKeys=['team']))
    assert item['requestParameters']['tagKeys']==['team'] and item['responseElements'] is None


@pytest.mark.parametrize('region,leader,partition',[
    ('eu-west-1','us-east-1','aws'),('cn-northwest-1','cn-north-1','aws-cn'),('us-gov-east-1','us-gov-west-1','aws-us-gov')])
def test_iam_global_history_uses_partition_region_and_account(setup,name,region,leader,partition):
    audit,iam,_=setup;account='111122223333'
    api=client(iam.meta.endpoint_url,'iam',region=region,account=account)
    response=api.create_user(UserName=name)
    target=client(audit.meta.endpoint_url,'cloudtrail',region=leader,account=account)
    item=audited(target,response)
    assert item['awsRegion']==leader and item['recipientAccountId']==account
    assert item['userIdentity']['arn']==f'arn:{partition}:iam::{account}:root'
    assert client(audit.meta.endpoint_url,'cloudtrail',region=region,account=account).lookup_events()['Events']==[]
    assert audit.lookup_events()['Events']==[]


def test_certificate_private_key_never_enters_history_or_delivery(setup,services,name):
    audit,iam,database=setup
    # Destination ownership is independent in either source topology.
    # Combined sources already own S3/Logs locally, so select their matching endpoint.
    if audit.meta.endpoint_url==iam.meta.endpoint_url:
        endpoint=audit.meta.endpoint_url;s3=client(endpoint,'s3');logs=client(endpoint,'logs')
    else:
        _,endpoint,_=services('s3');s3=client(endpoint,'s3')
        _,endpoint,_=services('logs');logs=client(endpoint,'logs')
    s3.create_bucket(Bucket=name);logs.create_log_group(logGroupName=name)
    audit.create_trail(Name=name,S3BucketName=name,**settings(name));audit.start_logging(Name=name)
    pem=material(certificate());private=pem['PrivateKey'].decode();public=pem['Certificate'].decode()
    response=iam.upload_server_certificate(ServerCertificateName=name,CertificateBody=public,PrivateKey=private)
    item=audited(audit,response)
    assert item['requestParameters']=={'serverCertificateName':name,'certificateBody':public}
    assert item['responseElements']['serverCertificateMetadata']['serverCertificateName']==name
    assert until(lambda:delivered(s3,name,'UploadServerCertificate'))[0][1]==item
    assert until(lambda:[e for e in captured(logs,name) if e['eventName']=='UploadServerCertificate'])==[item]
    with sqlite3.connect(database) as db:
        tables={row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        for table,column in [('cloudtrail_capture_pending','document'),('cloudtrail_events','document')]:
            if table in tables:
                assert all('PRIVATE KEY' not in row[0] for row in db.execute(f'SELECT {column} FROM {table}'))
    # A supported call failing validation must redact the same key before recording its request.
    with pytest.raises(ClientError) as error:
        iam.upload_server_certificate(ServerCertificateName=name+'invalid',CertificateBody=public,PrivateKey='invalid-private-key-sentinel')
    item=audited(audit,error.value.response)
    assert 'privateKey' not in item['requestParameters'] and 'invalid-private-key-sentinel' not in json.dumps(item)


def test_unsupported_operation_does_not_create_an_iam_event(setup):
    audit,iam,_=setup
    response=requests.post(iam.meta.endpoint_url,headers={'authorization':'AWS4-HMAC-SHA256 Credential=test/20261204/us-east-1/iam/aws4_request, Signature=local'},
        data={'Action':'MadeUpOperation','Version':'2010-05-08','Password':'private'},timeout=10)
    assert response.status_code>=400
    audited(audit,iam.list_users()) # Drain preceding capture.
    assert event(audit,'MadeUpOperation')==[]


@pytest.mark.parametrize('padding,request_omitted',[('x'*110000,True),('é'*35000,False)],ids=['both-large','encoded-response-large'])
def test_large_policy_fields_do_not_lose_the_event(setup,name,padding,request_omitted):
    audit,iam,_=setup
    trust=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Sid':padding,'Principal':{'Service':'lambda.amazonaws.com'},'Action':'sts:AssumeRole'}]},ensure_ascii=False)
    item=audited(audit,iam.create_role(RoleName=name,AssumeRolePolicyDocument=trust))
    assert (item['requestParameters'] is None)==request_omitted
    assert item['responseElements'] is None
    assert item['eventName']=='CreateRole' and item['requestID'] and not item.get('errorCode')
    assert iam.get_role(RoleName=name)['Role']['AssumeRolePolicyDocument']['Statement'][0]['Sid']==padding


def test_queued_key_event_is_redacted_before_independent_delivery_and_restart(services,name):
    cp,endpoint,_=services('cloudtrail');audit=client(endpoint,'cloudtrail')
    ip,endpoint,database=services('iam');iam=client(endpoint,'iam')
    audited(audit,iam.create_user(UserName=name))
    cp.kill();cp.wait(timeout=10)
    response=iam.create_access_key(UserName=name);key=response['AccessKey']
    with sqlite3.connect(database) as db:
        values=[json.loads(r[0]) for r in db.execute('SELECT document FROM cloudtrail_capture_pending')]
    queued=next(e for e in values if e['requestID']==response['ResponseMetadata']['RequestId'])
    assert queued['responseElements']['accessKey']['accessKeyId']==key['AccessKeyId']
    assert key['SecretAccessKey'] not in json.dumps(values)
    ip.kill();ip.wait(timeout=10);services('iam');services('cloudtrail')
    assert audited(audit,response)==queued
    assert sum(e['requestID']==queued['requestID'] for e in history(audit))==1


def test_global_events_respect_trail_region_and_inclusion(setup,services,name):
    audit,iam,_=setup
    if audit.meta.endpoint_url==iam.meta.endpoint_url:s3_endpoint=audit.meta.endpoint_url
    else:_,s3_endpoint,_=services('s3')
    destinations={}
    for suffix,region,multi,include in [('leader','us-east-1',False,True),('excluded','us-east-1',False,False),('regional','us-west-2',False,True),('multi','us-west-2',True,True)]:
        bucket=name+'-'+suffix;s3=client(s3_endpoint,'s3',region=region)
        s3.create_bucket(Bucket=bucket,**({'CreateBucketConfiguration':{'LocationConstraint':region}} if region!='us-east-1' else {}))
        trail=client(audit.meta.endpoint_url,'cloudtrail',region=region)
        trail.create_trail(Name=bucket,S3BucketName=bucket,IsMultiRegionTrail=multi,IncludeGlobalServiceEvents=include)
        trail.start_logging(Name=bucket);destinations[suffix]=(s3,bucket)
    response=client(iam.meta.endpoint_url,'iam',region='us-west-2').create_user(UserName=name)
    item=audited(audit,response)
    for suffix in ['leader','multi']:
        s3,bucket=destinations[suffix]
        assert until(lambda:delivered(s3,bucket,'CreateUser'))[0][1]==item
    for suffix in ['excluded','regional']:
        s3,bucket=destinations[suffix]
        assert delivered(s3,bucket,'CreateUser')==[]
