"""Audit dedicated JSON/CBOR service handlers without recording data-plane traffic."""
import json
import sqlite3
import time

import botocore.session
from botocore.serialize import CBORSerializer
import pytest
import requests
from botocore.exceptions import ClientError

from test_discovered_logs import services, until
from test_cloudtrail_metadata import history, find, assert_metadata
from test_kinesis_cbor import decode
from test_sns import client
from test_servicediscovery import client as cloudmap

PREFIX={'kinesis':'Kinesis_20131202','firehose':'Firehose_20150804','servicediscovery':'Route53AutoNaming_v20170314'}


def call(endpoint,service,action,params,wire='json',account='000000000000',region='us-east-1'):
    agent=f'audit-{service}-{wire}'
    headers={'authorization':f'AWS4-HMAC-SHA256 Credential={account}/20261204/{region}/{service}/aws4_request, Signature=local',
             'user-agent':agent,'x-amz-target':PREFIX[service]+'.'+action,'x-forwarded-for':'203.0.113.7'}
    if wire=='cbor':
        serializer=CBORSerializer();serializer.TIMESTAMP_FORMAT='unixtimestamp'
        body=bytearray();model=botocore.session.get_session().get_service_model(service)
        serializer._serialize_data_item(body,params,model.operation_model(action).input_shape)
        if service=='kinesis':headers['content-type']='application/x-amz-cbor-1.1'
        else:
            endpoint+='/service/Route53AutoNaming_v20170314/operation/'+action
            headers['content-type']='application/cbor';headers['smithy-protocol']='rpc-v2-cbor'
            del headers['x-amz-target']
        response=requests.post(endpoint,headers=headers,data=bytes(body),timeout=30)
        value=decode(response.content)
    else:
        response=requests.post(endpoint,headers=headers,json=params,timeout=30)
        value=response.json()
    return response,value,agent


def create(service,name,bucket=None,account='000000000000'):
    if service=='kinesis':return 'CreateStream',dict(StreamName=name,ShardCount=1)
    if service=='firehose':return 'CreateDeliveryStream',dict(DeliveryStreamName=name,ExtendedS3DestinationConfiguration={
        'RoleARN':f'arn:aws:iam::{account}:role/firehose','BucketARN':'arn:aws:s3:::'+bucket,
        'BufferingHints':{'IntervalInSeconds':1,'SizeInMBs':1}})
    return 'CreateHttpNamespace',dict(Name=name)


def missing(service):
    return {'kinesis':('DescribeStreamSummary',{'StreamName':'missing'}),
            'firehose':('DescribeDeliveryStream',{'DeliveryStreamName':'missing'}),
            'servicediscovery':('GetNamespace',{'Id':'missing'})}[service]


@pytest.mark.parametrize('service,wire',[('kinesis','json'),('kinesis','cbor'),('firehose','json'),('servicediscovery','json'),('servicediscovery','cbor')])
@pytest.mark.parametrize('independent',[True,False])
def test_dedicated_control_calls_are_audited_once_with_scoped_errors(emulator,services,name,service,wire,independent):
    account='111122223333';region='eu-west-1'
    if independent:
        _,endpoint,_=services('cloudtrail');audit=client(endpoint,'cloudtrail',account=account,region=region)
        _,endpoint,_=services('s3');s3=client(endpoint,'s3',account=account,region=region)
        _,endpoint,database=services(service)
    else:
        _,endpoint,database=emulator();audit=client(endpoint,'cloudtrail',account=account,region=region);s3=client(endpoint,'s3',account=account,region=region)
    if service=='firehose':s3.create_bucket(Bucket=name,CreateBucketConfiguration={'LocationConstraint':region})
    action,params=create(service,name,name,account)
    response,_,agent=call(endpoint,service,action,params,wire,account,region)
    assert response.status_code==200,response.text
    request_id=response.headers['x-amzn-requestid'];item=until(lambda:find(audit,request_id))
    assert_metadata(item,request_id,agent)
    assert item['eventSource']==service+'.amazonaws.com' and item['eventName']==action
    assert not item['readOnly'] and item['requestParameters'] is None and item['responseElements'] is None
    action,params=missing(service)
    response,value,agent=call(endpoint,service,action,params,wire,account,region)
    assert response.status_code>=400
    request_id=response.headers['x-amzn-requestid'];item=until(lambda:find(audit,request_id))
    assert_metadata(item,request_id,agent)
    assert item['errorCode']==value['__type'] and item['readOnly']
    assert sum(e['requestID']==request_id for e in history(audit))==1
    assert client(audit.meta.endpoint_url,'cloudtrail').lookup_events()['Events']==[]
    if independent:
        with sqlite3.connect(database) as db:
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='cloudtrail_events'").fetchone()


@pytest.mark.parametrize('service',['kinesis','firehose','servicediscovery'])
def test_source_outage_and_restart(services,name,service):
    cp,endpoint,_=services('cloudtrail');audit=client(endpoint,'cloudtrail')
    _,endpoint,_=services('s3');s3=client(endpoint,'s3');s3.create_bucket(Bucket=name)
    source,endpoint,database=services(service)
    cp.kill();cp.wait(timeout=10)
    action,params=create(service,name,name)
    response,_,agent=call(endpoint,service,action,params)
    assert response.status_code==200,response.text
    request_id=response.headers['x-amzn-requestid']
    with sqlite3.connect(database) as db:
        queued=json.loads(db.execute('SELECT document FROM cloudtrail_capture_pending').fetchone()[0])
        assert_metadata(queued,request_id,agent)
    source.kill();source.wait(timeout=10);services(service);services('cloudtrail')
    item=until(lambda:find(audit,request_id));assert_metadata(item,request_id,agent)
    time.sleep(.3);assert sum(e['requestID']==request_id for e in history(audit))==1


@pytest.mark.parametrize('service',['kinesis','firehose','servicediscovery'])
def test_unconfigured_sources_do_not_create_audit_storage(services,service):
    _,endpoint,database=services(service,discovery=False)
    action={'kinesis':'ListStreams','firehose':'ListDeliveryStreams','servicediscovery':'ListNamespaces'}[service]
    response,_,_=call(endpoint,service,action,{})
    assert response.status_code==200,response.text
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT name FROM sqlite_master WHERE name LIKE 'cloudtrail_%'").fetchall()==[]


def test_stream_record_traffic_and_private_handoffs_stay_out_of_history(services,name):
    _,endpoint,_=services('cloudtrail');audit=client(endpoint,'cloudtrail')
    _,endpoint,_=services('s3');s3=client(endpoint,'s3');s3.create_bucket(Bucket=name)
    _,endpoint,_=services('kinesis');kinesis=client(endpoint,'kinesis')
    kinesis.create_stream(StreamName=name,ShardCount=1)
    kinesis.put_record(StreamName=name,PartitionKey='key',Data=b'never-audit-stream-bytes')
    kinesis.put_records(StreamName=name,Records=[{'PartitionKey':'key','Data':b'never-audit-batch-bytes'}])
    shard=kinesis.list_shards(StreamName=name)['Shards'][0]['ShardId']
    iterator=kinesis.get_shard_iterator(StreamName=name,ShardId=shard,ShardIteratorType='TRIM_HORIZON')['ShardIterator']
    assert len(kinesis.get_records(ShardIterator=iterator)['Records'])==2
    response=requests.post(endpoint,headers={'x-amz-target':'AwsEmulatedKinesis.GetPipeSource'},json={},timeout=10)
    assert response.status_code>=400
    _,endpoint,_=services('firehose');firehose=client(endpoint,'firehose')
    action,params=create('firehose',name,name);response,_,_=call(endpoint,'firehose',action,params);assert response.status_code==200
    firehose.put_record(DeliveryStreamName=name,Record={'Data':b'never-audit-firehose-bytes'})
    firehose.put_record_batch(DeliveryStreamName=name,Records=[{'Data':b'never-audit-firehose-batch'}])
    assert until(lambda:s3.list_objects_v2(Bucket=name).get('Contents'))
    with pytest.raises(ClientError):firehose.put_record(DeliveryStreamName='absent',Record={'Data':b'private-failed-record'})
    # A later control operation confirms that both source queues reached CloudTrail.
    ids=[kinesis.list_streams()['ResponseMetadata']['RequestId'],firehose.list_delivery_streams()['ResponseMetadata']['RequestId']]
    until(lambda:all(find(audit,request_id) for request_id in ids))
    records=history(audit)
    excluded={'PutRecord','PutRecords','PutRecordBatch','GetRecords','GetShardIterator','GetPipeSource'}
    assert not any(item['eventName'] in excluded for item in records)
    assert 'never-audit' not in json.dumps(records) and 'private-failed-record' not in json.dumps(records)


def test_cloudmap_discovery_and_attributes_are_data_events(services,name):
    _,endpoint,_=services('cloudtrail');audit=client(endpoint,'cloudtrail')
    _,endpoint,_=services('servicediscovery');api=cloudmap(endpoint)
    operation=api.create_http_namespace(Name=name)['OperationId']
    ns=api.get_operation(OperationId=operation)['Operation']['Targets']['NAMESPACE']
    api.update_http_namespace(Id=ns,Namespace={'Description':'updated'})
    service=api.create_service(Name='worker',NamespaceId=ns)['Service']['Id']
    api.register_instance(ServiceId=service,InstanceId='one',Attributes={'version':'private-instance-attribute'})
    assert api.discover_instances(NamespaceName=name,ServiceName='worker')['Instances']
    api.discover_instances_revision(NamespaceName=name,ServiceName='worker')
    api.update_service_attributes(ServiceId=service,Attributes={'version':'private-service-attribute'})
    api.get_service_attributes(ServiceId=service)
    response=api.list_services();until(lambda:find(audit,response['ResponseMetadata']['RequestId']))
    records=history(audit)
    assert not any(item['eventName'] in {'DiscoverInstances','DiscoverInstancesRevision','GetServiceAttributes'} for item in records)
    assert any(item['eventName']=='RegisterInstance' for item in records)
    assert any(item['eventName']=='UpdateHttpNamespace' for item in records)
    assert any(item['eventName']=='UpdateServiceAttributes' for item in records)
    assert 'private-instance-attribute' not in json.dumps(records) and 'private-service-attribute' not in json.dumps(records)
