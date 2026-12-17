"""Configuration-only resource metrics control plane; no OTel collection is claimed."""
import concurrent.futures
import datetime as dt
import json
import os
import sqlite3

import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError
from test_cloudwatch_metrics import client,timestamp
from test_sns import client as service
from test_kinesis import create


def setup(emulator):
    process,url,database=emulator();cloudwatch=client(url);sqs=service(url,'sqs')
    queue=sqs.create_queue(QueueName='measured')['QueueUrl']
    arn=sqs.get_queue_attributes(QueueUrl=queue,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    return process,url,database,cloudwatch,sqs,queue,arn


def test_resource_metrics_crud_replacement_timestamps_scope_and_restart(emulator):
    process,url,database,api,sqs,queue,arn=setup(emulator)
    created=api.create_resource_metrics_configuration(ResourceArn=arn)['ResourceMetricsConfiguration']
    assert created['ResourceArn']==arn and 'MetricSelections' not in created
    assert created['CreatedAt']==created['UpdatedAt'] and created['CreatedAt'].tzinfo
    with pytest.raises(ClientError,match='ConflictException') as conflict:api.create_resource_metrics_configuration(ResourceArn=arn)
    assert conflict.value.response['ResponseMetadata']['HTTPStatusCode']==409
    selected=[{'IncludeMetrics':['Messages','Age']}]
    changed=api.update_resource_metrics_configuration(ResourceArn=arn,MetricSelections=selected)['ResourceMetricsConfiguration']
    assert changed['CreatedAt']==created['CreatedAt'] and changed['UpdatedAt']>=created['UpdatedAt']
    assert changed['MetricSelections']==selected
    replaced=api.update_resource_metrics_configuration(ResourceArn=arn,MetricSelections=[{'IncludeMetrics':['Age']}])['ResourceMetricsConfiguration']
    assert replaced['MetricSelections']==[{'IncludeMetrics':['Age']}]
    for foreign in [client(url,'eu-west-1'),client(url,account='111111111111')]:
        with pytest.raises(ClientError,match='ResourceNotFoundException') as missing:foreign.get_resource_metrics_configuration(ResourceArn=arn)
        assert missing.value.response['ResponseMetadata']['HTTPStatusCode']==404
    process.kill();process.wait(timeout=10);emulator()
    assert api.get_resource_metrics_configuration(ResourceArn=arn)['ResourceMetricsConfiguration']==replaced
    reset=api.update_resource_metrics_configuration(ResourceArn=arn)['ResourceMetricsConfiguration']
    assert 'MetricSelections' not in reset and reset['CreatedAt']==created['CreatedAt']
    # Metadata must not invent an OTel producer or suppress classic metric data.
    at=timestamp();api.put_metric_data(Namespace='AWS/SQS',MetricData=[{'MetricName':'UnselectedClassic','Timestamp':at,'Value':9}])
    points=api.get_metric_statistics(Namespace='AWS/SQS',MetricName='UnselectedClassic',StartTime=at,EndTime=at+dt.timedelta(minutes=1),Period=60,Statistics=['Sum'])['Datapoints']
    assert points[0]['Sum']==9
    sqs.send_message(QueueUrl=queue,MessageBody='still works')
    assert sqs.receive_message(QueueUrl=queue)['Messages'][0]['Body']=='still works'
    api.delete_resource_metrics_configuration(ResourceArn=arn)
    for method in [api.get_resource_metrics_configuration,api.update_resource_metrics_configuration,api.delete_resource_metrics_configuration]:
        with pytest.raises(ClientError,match='ResourceNotFoundException'):method(ResourceArn=arn)


def test_resource_deletion_replacement_and_configuration_cleanup(emulator):
    _,url,_,api,_,_,_=setup(emulator);kinesis=service(url,'kinesis')
    arn=create(kinesis,count=1)['StreamARN']
    api.create_resource_metrics_configuration(ResourceArn=arn,MetricSelections=[{'IncludeMetrics':['IncomingRecords']}])
    kinesis.delete_stream(StreamName='events')
    with pytest.raises(ClientError,match='ResourceNotFoundException'):api.get_resource_metrics_configuration(ResourceArn=arn)
    with pytest.raises(ClientError,match='ResourceNotFoundException'):api.create_resource_metrics_configuration(ResourceArn=arn)
    assert create(kinesis,count=1)['StreamARN']==arn
    with pytest.raises(ClientError,match='ResourceNotFoundException'):api.update_resource_metrics_configuration(ResourceArn=arn)
    fresh=api.create_resource_metrics_configuration(ResourceArn=arn)['ResourceMetricsConfiguration']
    assert 'MetricSelections' not in fresh
    kinesis.delete_stream(StreamName='events')
    api.delete_resource_metrics_configuration(ResourceArn=arn)


def test_resource_metrics_concurrent_create_has_one_winner(emulator):
    _,_,_,api,_,_,arn=setup(emulator)
    def attempt(_):
        try:return api.create_resource_metrics_configuration(ResourceArn=arn)['ResourceMetricsConfiguration']
        except ClientError as error:
            assert error.response['Error']['Code']=='ConflictException'
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        results=list(pool.map(attempt,range(12)))
    assert len([r for r in results if r])==1


def test_resource_metrics_validation_rollback_and_legacy_query(emulator):
    _,url,_,api,_,_,arn=setup(emulator)
    original=api.create_resource_metrics_configuration(ResourceArn=arn)['ResourceMetricsConfiguration']
    # Raw JSON bypasses SDK constraints so server-side validation is exercised.
    def raw(action,body):
        return requests.post(url,json=body,headers={'X-Amz-Target':'GraniteServiceVersion20100801.'+action,'Content-Type':'application/x-amz-json-1.0'},timeout=5)
    for selections in [[],[{},{}],[{}],[{'IncludeMetrics':[]}],[{'IncludeMetrics':['x']*501}],[{'IncludeMetrics':['x'*256]}],[{'IncludeMetrics':['bad\nname']}]]:
        result=raw('UpdateResourceMetricsConfiguration',{'ResourceArn':arn,'MetricSelections':selections})
        assert result.status_code==400 and 'ValidationException' in result.text,result.text
    assert api.get_resource_metrics_configuration(ResourceArn=arn)['ResourceMetricsConfiguration']==original
    for value in ['invalid',arn.replace('000000000000','123'),arn.replace('sqs','bad/service')]:
        result=raw('CreateResourceMetricsConfiguration',{'ResourceArn':value})
        assert result.status_code==400 and 'ValidationException' in result.text,result.text
    result=raw('CreateResourceMetricsConfiguration',{'ResourceArn':'arn:aws:unsupported:us-east-1:000000000000:thing/id'})
    assert result.status_code==400 and 'ValidationException' in result.text
    for action in ['GetResourceMetricsConfiguration','UpdateResourceMetricsConfiguration']:
        response=requests.post(url,data={'Action':action,'Version':'2010-08-01','ResourceArn':arn,'MetricSelections.member.1.IncludeMetrics.member.1':'Selected'},timeout=5)
        assert response.status_code==200 and '<CreatedAt>' in response.text,response.text
    assert api.get_resource_metrics_configuration(ResourceArn=arn)['ResourceMetricsConfiguration']['MetricSelections']==[{'IncludeMetrics':['Selected']}]


def test_resource_owner_outage_preserves_configuration_and_allows_cleanup(emulator):
    standalone=os.environ.get('AWS_MOCK_CLOUDWATCH_ONLY_BINARY')
    if not standalone:pytest.skip('Set AWS_MOCK_CLOUDWATCH_ONLY_BINARY')
    process,_,database,api,_,_,arn=setup(emulator)
    saved=api.create_resource_metrics_configuration(ResourceArn=arn)['ResourceMetricsConfiguration']
    process.kill();process.wait(timeout=10)
    outage,_,_=emulator(executable=standalone)
    with pytest.raises(ClientError,match='resource owner'):api.get_resource_metrics_configuration(ResourceArn=arn)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM cloudwatch_resource_metrics').fetchone()[0]==1
    outage.kill();outage.wait(timeout=10);recovered,_,_=emulator()
    assert api.get_resource_metrics_configuration(ResourceArn=arn)['ResourceMetricsConfiguration']==saved
    recovered.kill();recovered.wait(timeout=10);emulator(executable=standalone)
    api.delete_resource_metrics_configuration(ResourceArn=arn)


def test_deleted_queue_identity_does_not_rebind_when_sqlite_reuses_row_id(emulator):
    _,_,database,api,sqs,queue,arn=setup(emulator)
    api.create_resource_metrics_configuration(ResourceArn=arn)
    with sqlite3.connect(database) as db:before=db.execute('SELECT id,identity FROM queues').fetchone()
    sqs.delete_queue(QueueUrl=queue)
    sqs.create_queue(QueueName='measured')
    with sqlite3.connect(database) as db:after=db.execute('SELECT id,identity FROM queues').fetchone()
    assert after[0]==before[0] and after[1]!=before[1]
    with pytest.raises(ClientError,match='ResourceNotFoundException'):api.get_resource_metrics_configuration(ResourceArn=arn)
    api.create_resource_metrics_configuration(ResourceArn=arn)
