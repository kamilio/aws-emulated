"""SDK routing only: these checks never create or start a Kafka broker."""
import boto3
import pytest
from botocore import UNSIGNED
from botocore.config import Config
from botocore.exceptions import ClientError

CLUSTER='arn:aws:kafka:us-east-1:000000000000:cluster/route-test/00000000-0000-0000-0000-000000000000-1'
CHANNEL='arn:aws:kafka:us-east-1:000000000000:channel/route-test/id'
REPLICATOR='arn:aws:kafka:us-east-1:000000000000:replicator/route-test/id'


@pytest.mark.parametrize('operation,parameters',[
    ('create_channel',{'ClusterArn':CLUSTER}),
    ('delete_channel',{'ClusterArn':CLUSTER,'ChannelArn':CHANNEL}),
    ('describe_channel',{'ClusterArn':CLUSTER,'ChannelArn':CHANNEL}),
    ('get_compatible_kafka_versions',{}),
    ('list_channels',{'ClusterArn':CLUSTER,'TopicNameFilter':'topic'}),
    ('update_channel',{'ClusterArn':CLUSTER,'ChannelArn':CHANNEL}),
    ('update_cluster_kafka_version',{'ClusterArn':CLUSTER,'TargetKafkaVersion':'3.9.x','CurrentVersion':'1'}),
    ('update_rebalancing',{'ClusterArn':CLUSTER}),
    ('update_replication_info',{'ReplicatorArn':REPLICATOR}),
    ('create_replicator',{'ServiceExecutionRoleArn':'fixture','ReplicatorName':'routing','ReplicationInfoList':[],'KafkaClusters':[]}),
    ('describe_replicator',{'ReplicatorArn':REPLICATOR}),
    ('delete_replicator',{'ReplicatorArn':REPLICATOR}),
    ('list_replicators',{}),
])
def test_sdk_unsupported_operation_reaches_kafka(emulator,operation,parameters):
    _,endpoint,_=emulator()
    api=boto3.client('kafka',endpoint_url=endpoint,region_name='us-east-1',aws_access_key_id='test',aws_secret_access_key='test',
        config=Config(retries={'max_attempts':0},parameter_validation=False))
    with pytest.raises(ClientError) as caught:getattr(api,operation)(**parameters)
    error=caught.value.response
    assert error['Error']['Code']=='NotImplemented',error
    expected=api.meta.method_to_api_mapping[operation]
    assert expected in error['Error']['Message']
    assert error['ResponseMetadata']['HTTPHeaders']['content-type'].startswith('application/json')
    assert api.list_clusters()['ClusterInfoList']==[]


def test_signed_s3_objects_preserve_replication_paths(emulator):
    _,endpoint,_=emulator()
    api=boto3.client('s3',endpoint_url=endpoint,region_name='us-east-1',aws_access_key_id='test',aws_secret_access_key='test',
        config=Config(retries={'max_attempts':0},s3={'addressing_style':'path'}))
    api.create_bucket(Bucket='replication')
    key='v1/replicators/fixture/replication-info'
    api.put_object(Bucket='replication',Key=key,Body=b'ordinary S3 object')
    assert api.get_object(Bucket='replication',Key=key)['Body'].read()==b'ordinary S3 object'

    unsigned=boto3.client('s3',endpoint_url=endpoint,region_name='us-east-1',
        config=Config(signature_version=UNSIGNED,retries={'max_attempts':0},s3={'addressing_style':'path'}))
    assert unsigned.get_object(Bucket='replication',Key=key)['Body'].read()==b'ordinary S3 object'


def test_query_signed_replication_request_reaches_kafka(emulator):
    _,endpoint,_=emulator()
    api=boto3.client('kafka',endpoint_url=endpoint,region_name='us-east-1',aws_access_key_id='test',aws_secret_access_key='test',
        config=Config(signature_version='v4-query',retries={'max_attempts':0},parameter_validation=False))
    with pytest.raises(ClientError) as caught:api.update_replication_info(ReplicatorArn=REPLICATOR)
    assert caught.value.response['Error']['Code']=='NotImplemented'
    assert 'UpdateReplicationInfo' in caught.value.response['Error']['Message']


@pytest.mark.parametrize('operation,parameters',[
    ('describe_topic_partitions',{'ClusterArn':CLUSTER,'TopicName':'topic.name','MaxResults':2}),
    ('reboot_broker',{'ClusterArn':CLUSTER,'BrokerIds':['0']}),
])
def test_native_operation_routes_validate_missing_cluster(emulator,operation,parameters):
    _,endpoint,_=emulator()
    api=boto3.client('kafka',endpoint_url=endpoint,region_name='us-east-1',aws_access_key_id='test',aws_secret_access_key='test',config=Config(retries={'max_attempts':0}))
    with pytest.raises(ClientError) as caught:getattr(api,operation)(**parameters)
    assert caught.value.response['Error']['Code']=='NotFoundException'
