"""Audit metadata comes from the connection and matches AWS response request IDs."""
import concurrent.futures
import json
import sqlite3
import xml.etree.ElementTree as ET

import pytest
import requests

from test_discovered_logs import services, until
from test_sns import client
from test_cloudtrail import delivered


def history(api):
    return [json.loads(item['CloudTrailEvent']) for page in api.get_paginator('lookup_events').paginate() for item in page['Events']]


def find(api,request_id):
    return next((item for item in history(api) if item['requestID']==request_id),None)


def headers(service,agent):
    return {'authorization':f'AWS4-HMAC-SHA256 Credential=000000000000/20261204/us-east-1/{service}/aws4_request, Signature=local',
            'user-agent':agent,'x-forwarded-for':'203.0.113.7','forwarded':'for=198.51.100.7',
            'x-real-ip':'192.0.2.7','x-amzn-requestid':'client-controlled','x-amz-request-id':'client-controlled'}


def assert_metadata(item,request_id,agent,source='127.0.0.1'):
    assert item['requestID']==request_id and request_id!='client-controlled'
    assert item['sourceIPAddress']==source
    assert item['userAgent']==agent
    assert 'Signature=local' not in json.dumps(item)


@pytest.mark.parametrize('independent',[True,False])
def test_query_success_error_and_json_metadata_survive_handoff(emulator,services,name,independent):
    if independent:
        _,endpoint,_=services('cloudtrail');audit=client(endpoint,'cloudtrail')
        _,iam_endpoint,_=services('iam')
        _,sqs_endpoint,_=services('sqs')
    else:
        _,endpoint,_=emulator();audit=client(endpoint,'cloudtrail');iam_endpoint=sqs_endpoint=endpoint
    for index in range(2):
        response=requests.post(iam_endpoint,headers=headers('iam','audit-query-'+str(index)),data={'Action':'CreateUser','Version':'2010-05-08','UserName':name},timeout=10)
        assert response.status_code==(200 if index==0 else 409),response.text
        request_id=response.headers['x-amzn-requestid']
        root=ET.fromstring(response.text)
        assert next(e.text for e in root.iter() if e.tag.split('}')[-1]=='RequestId')==request_id
        item=until(lambda:find(audit,request_id))
        assert_metadata(item,request_id,'audit-query-'+str(index))
        assert item['eventName']=='CreateUser'
        assert item.get('errorCode')==(None if index==0 else 'EntityAlreadyExistsException')
        assert item['requestParameters']=={'userName':name}
        if index==0:assert item['responseElements']['user']['userName']==name
        else:assert item['responseElements'] is None
    response=requests.post(sqs_endpoint,headers={**headers('sqs','audit-json'),'x-amz-target':'AmazonSQS.CreateQueue'},json={'QueueName':name},timeout=10)
    assert response.status_code==200,response.text
    request_id=response.headers['x-amzn-requestid'];item=until(lambda:find(audit,request_id))
    assert_metadata(item,request_id,'audit-json');assert item['eventName']=='CreateQueue'


def test_concurrent_requests_keep_their_own_metadata(services,name):
    _,endpoint,_=services('cloudtrail');audit=client(endpoint,'cloudtrail')
    _,endpoint,_=services('iam')
    def create(index):
        agent='parallel-audit-'+str(index)
        response=requests.post(endpoint,headers=headers('iam',agent),data={'Action':'CreateUser','Version':'2010-05-08','UserName':name+str(index)},timeout=20)
        assert response.status_code==200,response.text
        return response.headers['x-amzn-requestid'],agent
    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:expected=dict(pool.map(create,range(40)))
    assert len(expected)==40
    output=until(lambda:([e for e in history(audit) if e['requestID'] in expected] if sum(e['requestID'] in expected for e in history(audit))==40 else None))
    for item in output:assert_metadata(item,item['requestID'],expected[item['requestID']])


def test_offline_audit_owner_preserves_original_request_metadata(services,name):
    cp,endpoint,_=services('cloudtrail');audit=client(endpoint,'cloudtrail')
    ip,endpoint,database=services('iam')
    cp.kill();cp.wait(timeout=10)
    response=requests.post(endpoint,headers=headers('iam','offline-source'),data={'Action':'CreateUser','Version':'2010-05-08','UserName':name},timeout=10)
    assert response.status_code==200,response.text
    request_id=response.headers['x-amzn-requestid']
    with sqlite3.connect(database) as db:
        queued=json.loads(db.execute('SELECT document FROM cloudtrail_capture_pending').fetchone()[0])
        assert_metadata(queued,request_id,'offline-source')
    ip.kill();ip.wait(timeout=10);services('iam');services('cloudtrail')
    item=until(lambda:find(audit,request_id));assert_metadata(item,request_id,'offline-source')


@pytest.mark.parametrize('independent',[True,False])
def test_s3_data_errors_notifications_and_audit_use_response_ids(emulator,services,name,independent):
    if independent:
        _,endpoint,_=services('cloudtrail');audit=client(endpoint,'cloudtrail')
        _,endpoint,_=services('s3');s3=client(endpoint,'s3')
        _,endpoint,_=services('sqs');sqs=client(endpoint,'sqs')
    else:
        _,endpoint,_=emulator();audit=client(endpoint,'cloudtrail');s3=client(endpoint,'s3');sqs=client(endpoint,'sqs')
    source=name+'-app';destination=name+'-audit'
    for bucket in [source,destination]:s3.create_bucket(Bucket=bucket)
    queue=sqs.create_queue(QueueName=name)['QueueUrl']
    arn=sqs.get_queue_attributes(QueueUrl=queue,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    s3.put_bucket_notification_configuration(Bucket=source,NotificationConfiguration={'QueueConfigurations':[{'QueueArn':arn,'Events':['s3:ObjectCreated:*']}]})
    audit.create_trail(Name=name,S3BucketName=destination)
    audit.put_event_selectors(TrailName=name,EventSelectors=[{'IncludeManagementEvents':False,'DataResources':[{'Type':'AWS::S3::Object','Values':[f'arn:aws:s3:::{source}/']}]}])
    audit.start_logging(Name=name)
    response=requests.put(s3.meta.endpoint_url+'/'+source+'/object',headers=headers('s3','s3-put-agent'),data=b'never include these object bytes in audit',timeout=10)
    assert response.status_code==200,response.text
    request_id=response.headers['x-amz-request-id']
    output=until(lambda:delivered(s3,destination,'PutObject'));assert len(output)==1
    assert_metadata(output[0][1],request_id,'s3-put-agent')
    def notification():
        for item in sqs.receive_message(QueueUrl=queue,MaxNumberOfMessages=10).get('Messages',[]):
            body=json.loads(item['Body'])
            if body.get('Records'):return body['Records'][0]
    notice=until(notification);assert notice['responseElements']['x-amz-request-id']==request_id
    for method,key,status,operation in [('GET','absent',404,'GetObject'),('HEAD','object',200,'HeadObject'),('DELETE','object',204,'DeleteObject')]:
        agent='s3-'+method.lower();response=requests.request(method,s3.meta.endpoint_url+'/'+source+'/'+key,headers=headers('s3',agent),timeout=10)
        assert response.status_code==status,response.text
        request_id=response.headers['x-amz-request-id']
        if status==404:assert ET.fromstring(response.text).findtext('RequestId')==request_id
        found=until(lambda:delivered(s3,destination,operation));assert len(found)==1
        assert_metadata(found[0][1],request_id,agent)
        if status==404:assert found[0][1]['errorCode']=='NoSuchKey'
    assert 'never include these object bytes' not in json.dumps(output)


def test_s3_management_request_metadata(emulator,name):
    _,endpoint,_=emulator();audit=client(endpoint,'cloudtrail')
    response=requests.put(endpoint+'/'+name,headers=headers('s3','s3-management'),timeout=10)
    assert response.status_code==200,response.text
    request_id=response.headers['x-amz-request-id'];item=until(lambda:find(audit,request_id))
    assert_metadata(item,request_id,'s3-management');assert item['eventName']=='CreateBucket'


@pytest.mark.parametrize('service,action,payload',[
    ('dynamodb','DynamoDB_20120810.ListTables',{}),
    ('logs','Logs_20140328.DescribeLogGroups',{}),
])
def test_specialized_json_responses_share_audit_id(emulator,service,action,payload):
    _,endpoint,_=emulator();audit=client(endpoint,'cloudtrail')
    response=requests.post(endpoint,headers={**headers(service,service+'-agent'),'x-amz-target':action},json=payload,timeout=10)
    assert response.status_code==200,response.text
    request_id=response.headers['x-amzn-requestid'];item=until(lambda:find(audit,request_id))
    assert_metadata(item,request_id,service+'-agent')


def test_cloudwatch_cbor_and_query_get_share_response_id(emulator,monkeypatch):
    import botocore.model
    monkeypatch.setattr(botocore.model,'PRIORITY_ORDERED_SUPPORTED_PROTOCOLS',['smithy-rpc-v2-cbor','json','query'])
    _,endpoint,_=emulator();audit=client(endpoint,'cloudtrail');api=client(endpoint,'cloudwatch')
    assert api.meta.service_model.resolved_protocol=='smithy-rpc-v2-cbor'
    agents=[]
    def agent(request,**kwargs):agents.append(request.headers['User-Agent'].decode())
    api.meta.events.register('before-send.cloudwatch.ListMetrics',agent)
    response=api.list_metrics()
    request_id=response['ResponseMetadata']['RequestId'];item=until(lambda:find(audit,request_id))
    assert_metadata(item,request_id,agents[0]);assert item['eventSource']=='monitoring.amazonaws.com'
    response=requests.get(endpoint,headers=headers('monitoring','audit-query-get'),params={'Action':'ListMetrics','Version':'2010-08-01'},timeout=10)
    assert response.status_code==200,response.text
    request_id=response.headers['x-amzn-requestid'];item=until(lambda:find(audit,request_id))
    assert_metadata(item,request_id,'audit-query-get');assert item['readOnly'] is True
    root=ET.fromstring(response.text)
    assert next(e.text for e in root.iter() if e.tag.split('}')[-1]=='RequestId')==request_id


@pytest.mark.parametrize('service,action,version',[
    ('ec2','DescribeVpcs','2016-11-15'),
    ('rds','DescribeDBInstances','2014-10-31'),
    ('elasticache','DescribeCacheClusters','2015-02-02'),
])
def test_specialized_query_responses_share_audit_id(emulator,service,action,version):
    _,endpoint,_=emulator();audit=client(endpoint,'cloudtrail')
    response=requests.post(endpoint,headers=headers(service,service+'-query'),data={'Action':action,'Version':version},timeout=10)
    assert response.status_code==200,response.text
    request_id=response.headers['x-amzn-requestid'];item=until(lambda:find(audit,request_id))
    assert_metadata(item,request_id,service+'-query');assert item['eventName']==action
    assert any(e.text==request_id for e in ET.fromstring(response.text).iter())


def test_ipv6_source_uses_socket_address(services,name):
    _,endpoint,_=services('cloudtrail');audit=client(endpoint,'cloudtrail')
    _,endpoint,_=services('iam',bind='[::1]')
    with requests.Session() as session:
        session.trust_env=False
        response=session.post(endpoint,headers=headers('iam','ipv6-audit'),data={'Action':'CreateUser','Version':'2010-05-08','UserName':name},timeout=10)
    assert response.status_code==200,response.text
    request_id=response.headers['x-amzn-requestid'];item=until(lambda:find(audit,request_id))
    assert_metadata(item,request_id,'ipv6-audit',source='::1')
