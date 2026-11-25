import datetime
import os

import botocore.session
from botocore.parsers import BaseCBORParser
from botocore.serialize import CBORSerializer
import pytest
import requests
from test_sns import client


def decode(body):
    parser=BaseCBORParser()
    return parser.parse_data_item(parser.get_peekable_stream_from_bytes(body))


def call(endpoint,action,account='test',raw=None,**params):
    serializer=CBORSerializer();serializer.TIMESTAMP_FORMAT='unixtimestamp'
    if raw is None:
        body=bytearray()
        model=botocore.session.get_session().get_service_model('kinesis')
        serializer._serialize_data_item(body,params,model.operation_model(action).input_shape)
        body=bytes(body)
    else:body=raw
    headers={'Content-Type':'Application/X-Amz-Cbor-1.1; charset=binary','X-Amz-Target':'Kinesis_20131202.'+action,'Authorization':f'AWS4-HMAC-SHA256 Credential={account}/20260101/us-east-1/kinesis/aws4_request, SignedHeaders=host, Signature=local'}
    response=requests.post(endpoint,data=body,headers=headers,timeout=20)
    assert response.headers['Content-Type']=='application/x-amz-cbor-1.1'
    assert 'smithy-protocol' not in response.headers
    return response.status_code,decode(response.content)


def test_kinesis_legacy_cbor_binary_records_timestamps_and_json_interop(emulator):
    process,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_TEST_KINESIS_ONLY'))
    status,_=call(endpoint,'CreateStream',StreamName='binary',ShardCount=1,Tags={'Data':'not base64','CreatedTimestamp':'a tag'})
    assert status==200
    api=client(endpoint,'kinesis')
    summary=api.describe_stream_summary(StreamName='binary')['StreamDescriptionSummary']
    status,description=call(endpoint,'DescribeStreamSummary',StreamName='binary')
    assert status==200 and description['StreamDescriptionSummary']['StreamCreationTimestamp']==summary['StreamCreationTimestamp']
    assert call(endpoint,'ListShards',StreamName='binary',StreamCreationTimestamp=summary['StreamCreationTimestamp'])[0]==200
    status,written=call(endpoint,'PutRecord',StreamName='binary',Data=b'\x00\x80\xffCBOR',PartitionKey='p')
    assert status==200
    api.put_record(StreamName='binary',Data=b'JSON',PartitionKey='p')
    status,page=call(endpoint,'GetShardIterator',StreamName='binary',ShardId=written['ShardId'],ShardIteratorType='AT_TIMESTAMP',Timestamp=datetime.datetime(2000,1,1,tzinfo=datetime.timezone.utc))
    assert status==200
    saved=page['ShardIterator']
    status,page=call(endpoint,'GetRecords',ShardIterator=saved)
    assert status==200 and [r['Data'] for r in page['Records']]==[b'\x00\x80\xffCBOR',b'JSON']
    assert isinstance(page['Records'][0]['ApproximateArrivalTimestamp'],datetime.datetime)
    assert api.get_records(ShardIterator=saved)['Records'][0]['Data']==b'\x00\x80\xffCBOR'
    status,tags=call(endpoint,'ListTagsForResource',ResourceARN=summary['StreamARN'])
    assert status==200 and {t['Key']:t['Value'] for t in tags['Tags']}=={'Data':'not base64','CreatedTimestamp':'a tag'}
    process.terminate();process.wait(timeout=10);emulator(executable=os.environ.get('AWS_MOCK_TEST_KINESIS_ONLY'))
    assert call(endpoint,'GetRecords',ShardIterator=saved)[1]['Records'][0]['Data']==b'\x00\x80\xffCBOR'
    status,limits=call(endpoint,'DescribeLimits',raw=b'')
    assert status==200 and limits['OpenShardCount']==1


@pytest.mark.parametrize('body',[b'\xff',b'\xa0\xa0',b'\xa2aa\x01aa\x02',b'\xa1\x01\x01',b'\xa1aX\xfb\x7f\xf0\x00\x00\x00\x00\x00\x00'])
def test_kinesis_cbor_malformed_requests_return_cbor_errors(emulator,body):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_TEST_KINESIS_ONLY'))
    status,result=call(endpoint,'ListStreams',raw=body)
    assert status==400 and result['__type']=='SerializationException'


def test_kinesis_cbor_modeled_and_credential_errors(emulator):
    _,endpoint,_=emulator()
    status,result=call(endpoint,'DescribeStreamSummary',StreamName='missing')
    assert status==400 and result['__type']=='ResourceNotFoundException'
    status,result=call(endpoint,'CreateStream',StreamName='bad',ShardCount=0)
    assert status==400 and result['__type']=='InvalidArgumentException'
    iam=client(endpoint,'iam');iam.create_user(UserName='cbor-caller')
    key=iam.create_access_key(UserName='cbor-caller')['AccessKey']['AccessKeyId']
    iam.update_access_key(UserName='cbor-caller',AccessKeyId=key,Status='Inactive')
    status,result=call(endpoint,'ListStreams',account=key)
    assert status==403 and result['__type']=='InvalidClientTokenId'
