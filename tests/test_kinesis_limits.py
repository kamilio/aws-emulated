"""Regional Kinesis stream and S3 delivery quotas through the SDK."""
import pytest
from botocore.exceptions import ClientError

from test_kinesis import create
from test_kinesis_queues_channels import channel, eventually, stream
from test_sns import client


def test_shard_quota_is_regional_and_resharding_is_atomic(emulator):
    _, endpoint, _ = emulator()
    for region, quota in [('us-east-1', 20000), ('eu-west-1', 20000), ('us-east-2', 6000),
                          ('ap-south-1', 6000), ('eu-west-2', 1000)]:
        api = client(endpoint, 'kinesis', region=region)
        assert api.describe_limits()['ShardLimit'] == quota
    create(api, 'bulk', count=999)
    create(api, 'single', count=1)
    assert api.describe_limits()['OpenShardCount'] == 1000
    original = api.list_shards(StreamName='single')['Shards']
    with pytest.raises(ClientError, match='LimitExceededException'):
        api.split_shard(StreamName='single', ShardToSplit=original[0]['ShardId'], NewStartingHashKey='1')
    with pytest.raises(ClientError, match='LimitExceededException'):
        api.update_shard_count(StreamName='single', TargetShardCount=2, ScalingType='UNIFORM_SCALING')
    assert api.list_shards(StreamName='single')['Shards'] == original
    with pytest.raises(ClientError, match='LimitExceededException'):
        create(api, 'extra', count=1)
    assert set(api.list_streams()['StreamNames']) == {'bulk', 'single'}
    source = stream(api)
    assert api.describe_limits()['OpenShardCount'] == 1004
    with pytest.raises(ClientError, match='LimitExceededException'):
        api.update_stream_mode(StreamARN=source, StreamModeDetails={'StreamMode': 'PROVISIONED'})
    assert api.describe_limits()['OnDemandStreamCount'] == 1
    api.delete_stream(StreamName='bulk')
    api.update_stream_mode(StreamARN=source, StreamModeDetails={'StreamMode': 'PROVISIONED'})
    api.split_shard(StreamName='single', ShardToSplit=original[0]['ShardId'], NewStartingHashKey='1')
    assert api.describe_limits()['OpenShardCount'] == 6
    assert api.describe_limits()['OnDemandStreamCount'] == 0


def test_on_demand_admission_and_capacity_release(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'kinesis')
    mode = dict(StreamMode='ON_DEMAND')
    provisioned = create(api, 'fixed', count=1)['StreamARN']
    assert api.describe_limits()['OnDemandStreamCountLimit'] == 50
    for index in range(50):
        api.create_stream(StreamName=f'auto-{index}', StreamModeDetails=mode)
    with pytest.raises(ClientError, match='LimitExceededException'):
        api.create_stream(StreamName='overflow', StreamModeDetails=mode)
    with pytest.raises(ClientError, match='LimitExceededException'):
        api.update_stream_mode(StreamARN=provisioned, StreamModeDetails=mode)
    assert api.describe_limits()['OnDemandStreamCount'] == 50
    api.delete_stream(StreamName='auto-0')
    api.update_stream_mode(StreamARN=provisioned, StreamModeDetails=mode)
    assert api.describe_limits()['OnDemandStreamCount'] == 50


def test_s3_channel_counts_scope_restart_and_replacement(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint, 'kinesis')
    source = stream(api)
    arn = channel(api, source)
    with pytest.raises(ClientError, match='LimitExceededException'):
        channel(api, source, name='duplicate')
    limits = api.describe_limits()
    assert limits['ChannelCount'] == 1
    assert limits['ChannelCountLimit'] == limits['OnDemandStreamCountLimit']
    for other in (client(endpoint, 'kinesis', region='eu-west-1'),
                  client(endpoint, 'kinesis', account='111111111111')):
        empty = other.describe_limits()
        assert empty['ChannelCount'] == empty['OpenShardCount'] == empty['OnDemandStreamCount'] == 0
    process.terminate()
    process.wait(timeout=15)
    emulator()
    assert api.describe_limits()['ChannelCount'] == 1
    assert api.describe_stream_summary(StreamARN=source)['StreamDescriptionSummary']['ChannelCount'] == 1
    api.delete_channel(ChannelARN=arn)
    eventually(api.describe_limits, lambda limits: limits['ChannelCount'] == 0)
    assert api.describe_stream_summary(StreamARN=source)['StreamDescriptionSummary']['ChannelCount'] == 0
    assert channel(api, source) != arn
