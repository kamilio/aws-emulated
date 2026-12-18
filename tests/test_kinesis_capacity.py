"""On-demand capacity settings and record placement through the AWS JSON API."""
import base64
from collections import Counter
import requests
import time
from test_sns import client
from test_kinesis import iterator


def call(endpoint,action,account='test',region='us-east-1',status=200,**params):
    response=requests.post(endpoint,json=params,headers={'X-Amz-Target':'Kinesis_20131202.'+action,'Authorization':f'AWS4-HMAC-SHA256 Credential={account}/20260101/{region}/kinesis/aws4_request, SignedHeaders=host, Signature=local'},timeout=10)
    assert response.status_code==status,response.text
    return response.json()


def test_account_commitment_and_warm_throughput_persist(emulator):
    process,endpoint,_=emulator()
    assert call(endpoint,'DescribeAccountSettings')['MinimumThroughputBillingCommitment']=={'Status':'DISABLED'}
    call(endpoint,'CreateStream',StreamName='events',StreamModeDetails={'StreamMode':'ON_DEMAND'})
    call(endpoint,'UpdateStreamWarmThroughput',StreamName='events',WarmThroughputMiBps=100,status=400)
    enabled=call(endpoint,'UpdateAccountSettings',MinimumThroughputBillingCommitment={'Status':'ENABLED'})['MinimumThroughputBillingCommitment']
    assert enabled['EarliestAllowedEndAt']-enabled['StartedAt']==86400
    for scope in ({'account':'222222222222'},{'region':'us-west-2'}):
        assert call(endpoint,'DescribeAccountSettings',**scope)['MinimumThroughputBillingCommitment']['Status']=='DISABLED'
    for size in (100,20,0,10240):
        warm=call(endpoint,'UpdateStreamWarmThroughput',StreamName='events',WarmThroughputMiBps=size)['WarmThroughput']
        assert warm['TargetMiBps']==size
        updating=call(endpoint,'DescribeStreamSummary',StreamName='events')['StreamDescriptionSummary']
        assert updating['StreamStatus']=='UPDATING'
        call(endpoint,'PutRecord',StreamName='events',Data='YQ==',PartitionKey='key')
        call(endpoint,'UpdateStreamWarmThroughput',StreamName='events',WarmThroughputMiBps=size,status=400)
        if size==100:
            process.terminate();process.wait(timeout=30);process,_,_=emulator()
        deadline=time.monotonic()+5
        while True:
            current=call(endpoint,'DescribeStreamSummary',StreamName='events')['StreamDescriptionSummary']
            if current['StreamStatus']=='ACTIVE':break
            assert time.monotonic()<deadline
            time.sleep(.05)
        assert current['WarmThroughput']=={'CurrentMiBps':size,'TargetMiBps':size}
    for size in (-1,10241,True,'10'):
        call(endpoint,'UpdateStreamWarmThroughput',StreamName='events',WarmThroughputMiBps=size,status=400)
    call(endpoint,'CreateStream',StreamName='provisioned',ShardCount=1)
    call(endpoint,'UpdateStreamWarmThroughput',StreamName='provisioned',WarmThroughputMiBps=20,status=400)
    pending=call(endpoint,'UpdateAccountSettings',MinimumThroughputBillingCommitment={'Status':'DISABLED'})['MinimumThroughputBillingCommitment']
    assert pending['Status']=='ENABLED_UNTIL_EARLIEST_ALLOWED_END'
    assert pending['StartedAt']==enabled['StartedAt']
    restored=call(endpoint,'UpdateAccountSettings',MinimumThroughputBillingCommitment={'Status':'ENABLED'})['MinimumThroughputBillingCommitment']
    assert restored==enabled
    process.terminate();process.wait(timeout=30);emulator()
    assert call(endpoint,'DescribeAccountSettings')['MinimumThroughputBillingCommitment']==enabled
    assert call(endpoint,'DescribeStreamSummary',StreamName='events')['StreamDescriptionSummary']['WarmThroughput']['CurrentMiBps']==10240
    call(endpoint,'CreateStream',StreamName='warm',StreamModeDetails={'StreamMode':'ON_DEMAND'},WarmThroughputMiBps=128)
    assert call(endpoint,'DescribeStreamSummary',StreamName='warm')['StreamDescriptionSummary']['WarmThroughput']['CurrentMiBps']==128


def test_auto_distribution_optional_keys_switching_and_restart(emulator):
    process,endpoint,_=emulator();api=client(endpoint,'kinesis')
    call(endpoint,'CreateStream',StreamName='events',StreamModeDetails={'StreamMode':'ON_DEMAND'},RecordDistributionStrategy='AUTO')
    arn=api.describe_stream_summary(StreamName='events')['StreamDescriptionSummary']['StreamARN']
    shards=api.list_shards(StreamName='events')['Shards'];ids={s['ShardId'] for s in shards}
    data=base64.b64encode(b'\x00payload\xff').decode()
    records=[{'Data':data,'PartitionKey':'constant','ExplicitHashKey':'0'} for _ in range(20)]
    records.extend({'Data':data} for _ in range(20))
    result=call(endpoint,'PutRecords',StreamName='events',Records=records)
    assert Counter(r['ShardId'] for r in result['Records'])==dict.fromkeys(ids,10)
    # Separate requests must continue distributing even with a single hot key.
    singles=[call(endpoint,'PutRecord',StreamName='events',Data=data,PartitionKey='constant',ExplicitHashKey=str(2**128-1)) for _ in range(4)]
    assert {r['ShardId'] for r in singles}==ids
    before={s:api.get_records(ShardIterator=iterator(api,s))['Records'] for s in ids}
    assert sum(map(len,before.values()))==44
    assert all(r['Data']==b'\x00payload\xff' for records in before.values() for r in records)
    call(endpoint,'UpdateStreamMode',StreamARN=arn,StreamModeDetails={'StreamMode':'PROVISIONED'},status=400)
    call(endpoint,'UpdateStreamRecordDistributionStrategy',StreamARN=arn,RecordDistributionStrategy='USER_PARTITION_KEY')
    call(endpoint,'PutRecord',StreamName='events',Data=data,status=400)
    for hash_key in ('-1',str(2**128),'abc'):
        call(endpoint,'PutRecord',StreamName='events',Data=data,PartitionKey='key',ExplicitHashKey=hash_key,status=400)
    for shard in shards:
        for boundary in shard['HashKeyRange'].values():
            assert call(endpoint,'PutRecord',StreamName='events',Data=data,PartitionKey='key',ExplicitHashKey=boundary)['ShardId']==shard['ShardId']
    call(endpoint,'UpdateStreamRecordDistributionStrategy',StreamName='events',RecordDistributionStrategy='AUTO',status=400)
    call(endpoint,'UpdateStreamRecordDistributionStrategy',StreamARN=arn,RecordDistributionStrategy='invalid',status=400)
    call(endpoint,'UpdateStreamRecordDistributionStrategy',StreamARN=arn,RecordDistributionStrategy='AUTO')
    process.terminate();process.wait(timeout=30);emulator()
    assert call(endpoint,'DescribeStreamSummary',StreamName='events')['StreamDescriptionSummary']['RecordDistributionStrategy']=='AUTO'
    assert 'RecordDistributionStrategy' not in call(endpoint,'DescribeStream',StreamName='events')['StreamDescription']
    assert {call(endpoint,'PutRecord',StreamName='events',Data=data)['ShardId'] for _ in range(4)}==ids
    call(endpoint,'CreateStream',StreamName='invalid',ShardCount=1,RecordDistributionStrategy='AUTO',status=400)


def test_capacity_boto3_and_cbor(emulator):
    from test_kinesis_cbor import call as cbor
    _,endpoint,_=emulator();api=client(endpoint,'kinesis')
    enabled=api.update_account_settings(MinimumThroughputBillingCommitment={'Status':'ENABLED'})['MinimumThroughputBillingCommitment']
    assert enabled['StartedAt'].timestamp()>0
    assert api.describe_account_settings()['MinimumThroughputBillingCommitment']==enabled
    api.create_stream(StreamName='sdk',StreamModeDetails={'StreamMode':'ON_DEMAND'},WarmThroughputMiBps=64,RecordDistributionStrategy='AUTO')
    stream=api.describe_stream_summary(StreamName='sdk')['StreamDescriptionSummary']
    assert stream['WarmThroughput']=={'TargetMiBps':64,'CurrentMiBps':64}
    assert stream['RecordDistributionStrategy']=='AUTO'
    assert api.list_streams()['StreamSummaries'][0]['StreamName']=='sdk'
    api.put_record(StreamName='sdk',Data=b'optional key')
    api.update_stream_record_distribution_strategy(StreamARN=stream['StreamARN'],RecordDistributionStrategy='USER_PARTITION_KEY')
    assert api.describe_stream_summary(StreamName='sdk')['StreamDescriptionSummary']['RecordDistributionStrategy']=='USER_PARTITION_KEY'
    warm=api.update_stream_warm_throughput(StreamARN=stream['StreamARN'],WarmThroughputMiBps=100)['WarmThroughput']
    assert warm=={'TargetMiBps':100,'CurrentMiBps':64}
    status,result=cbor(endpoint,'DescribeAccountSettings')
    assert status==200 and result['MinimumThroughputBillingCommitment']['StartedAt'].timestamp()==enabled['StartedAt'].timestamp()
    status,result=cbor(endpoint,'DescribeStreamSummary',StreamName='sdk')
    assert status==200 and result['StreamDescriptionSummary']['WarmThroughput']['TargetMiBps']==100
