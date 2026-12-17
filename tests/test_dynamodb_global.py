import concurrent.futures
import time

import pytest
from botocore.exceptions import ClientError
from test_dynamodb import client, table


def item(key, value='v'):
    return {'pk': {'S': key}, 'value': {'S': value}}


def get(ddb, key):
    return ddb.get_item(TableName='records', Key={'pk': {'S': key}}).get('Item')


def test_regional_replication_writes_rollback_restart_and_removal(emulator):
    process, endpoint, _ = emulator()
    east, west = client(endpoint), client(endpoint, region='us-west-2')
    table(east)
    east.put_item(TableName='records', Item=item('initial'))
    east.update_table(TableName='records', ReplicaUpdates=[{'Create': {'RegionName': 'us-west-2'}}])
    assert get(west, 'initial') == item('initial')
    for local, peer in [(east, west), (west, east)]:
        local.put_item(TableName='records', Item=item('put'))
        assert get(peer, 'put') == item('put')
        local.update_item(TableName='records', Key={'pk': {'S': 'put'}}, UpdateExpression='SET #v = :v', ExpressionAttributeNames={'#v': 'value'}, ExpressionAttributeValues={':v': {'S': 'changed'}})
        assert get(peer, 'put') == item('put', 'changed')
        local.delete_item(TableName='records', Key={'pk': {'S': 'put'}})
        assert get(peer, 'put') is None
        local.batch_write_item(RequestItems={'records': [{'PutRequest': {'Item': item('batch')}}]})
        assert get(peer, 'batch') == item('batch')
        local.transact_write_items(TransactItems=[{'Put': {'TableName': 'records', 'Item': item('transaction')}}])
        assert get(peer, 'transaction') == item('transaction')
        with pytest.raises(ClientError):
            local.transact_write_items(TransactItems=[{'Put': {'TableName': 'records', 'Item': item('rollback')}}, {'ConditionCheck': {'TableName': 'records', 'Key': {'pk': {'S': 'missing'}}, 'ConditionExpression': 'attribute_exists(pk)'}}])
        assert get(peer, 'rollback') is None
        with pytest.raises(ClientError):
            local.put_item(TableName='records', Item=item('initial', 'bad'), ConditionExpression='attribute_not_exists(pk)')
        assert get(peer, 'initial') == item('initial')
    def write(i):
        (east if i % 2 else west).put_item(TableName='records', Item=item(str(i)))
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(write, range(24)))
    assert east.scan(TableName='records')['Count'] == west.scan(TableName='records')['Count'] == 27
    process.kill(); process.wait(timeout=10); emulator()
    west.put_item(TableName='records', Item=item('restart'))
    assert get(east, 'restart') == item('restart')
    assert east.describe_table(TableName='records')['Table']['Replicas'][0]['RegionName'] == 'us-west-2'
    east.update_table(TableName='records', ReplicaUpdates=[{'Delete': {'RegionName': 'us-west-2'}}])
    assert west.list_tables()['TableNames'] == []
    table(west)
    east.put_item(TableName='records', Item=item('detached'))
    assert get(west, 'detached') is None


def test_replica_validation_and_isolation(emulator):
    _, endpoint, _ = emulator()
    east = client(endpoint)
    table(east)
    for updates in [[{'Create': {'RegionName': 'us-east-1'}}], [{'Create': {'RegionName': 'us-west-2'}}, {'Create': {'RegionName': 'eu-west-1'}}]]:
        with pytest.raises(ClientError):
            east.update_table(TableName='records', ReplicaUpdates=updates)
    assert client(endpoint, region='us-west-2').list_tables()['TableNames'] == []
    east.update_table(TableName='records', ReplicaUpdates=[{'Create': {'RegionName': 'us-west-2'}}])
    with pytest.raises(ClientError):
        east.update_table(TableName='records', ReplicaUpdates=[{'Create': {'RegionName': 'us-west-2'}}])
    assert client(endpoint, account='111222333444', region='us-west-2').list_tables()['TableNames'] == []


def test_legacy_lifecycle_and_detachment(emulator):
    _, endpoint, _ = emulator()
    east, west, eu = [client(endpoint, region=r) for r in ['us-east-1', 'us-west-2', 'eu-west-1']]
    for ddb in [east, west, eu]:
        table(ddb, StreamSpecification={'StreamEnabled': True, 'StreamViewType': 'NEW_AND_OLD_IMAGES'})
    desc = east.create_global_table(GlobalTableName='records', ReplicationGroup=[{'RegionName': 'us-east-1'}, {'RegionName': 'us-west-2'}])['GlobalTableDescription']
    assert len(desc['ReplicationGroup']) == 2
    assert east.list_global_tables()['GlobalTables'][0]['GlobalTableName'] == 'records'
    assert east.describe_table(TableName='records')['Table']['GlobalTableVersion'] == '2017.11.29'
    east.put_item(TableName='records', Item=item('backfill'))
    east.update_global_table(GlobalTableName='records', ReplicaUpdates=[{'Create': {'RegionName': 'eu-west-1'}}])
    assert get(eu, 'backfill') == item('backfill')
    west.put_item(TableName='records', Item=item('legacy'))
    assert get(east, 'legacy') == get(eu, 'legacy') == item('legacy')
    east.update_global_table(GlobalTableName='records', ReplicaUpdates=[{'Delete': {'RegionName': 'eu-west-1'}}])
    west.put_item(TableName='records', Item=item('after'))
    assert get(eu, 'after') is None
    assert get(eu, 'legacy') == item('legacy')
    assert len(east.describe_global_table(GlobalTableName='records')['GlobalTableDescription']['ReplicationGroup']) == 2
    with pytest.raises(ClientError):
        east.update_table(TableName='records', ReplicaUpdates=[{'Create': {'RegionName': 'ap-south-1'}}])


def test_isolated_tables_cannot_merge_into_existing_group(emulator):
    _, endpoint, _ = emulator()
    east, eu = client(endpoint), client(endpoint, region='eu-west-1')
    table(east); table(eu)
    east.update_table(TableName='records', ReplicaUpdates=[{'Create': {'RegionName': 'us-west-2'}}])
    with pytest.raises(ClientError):
        eu.update_table(TableName='records', ReplicaUpdates=[{'Create': {'RegionName': 'ap-south-1'}}])
    with pytest.raises(ClientError):
        east.update_table(TableName='records', StreamSpecification={'StreamEnabled': False})
    assert client(endpoint, region='ap-south-1').list_tables()['TableNames'] == []


def test_replica_indexes_and_stream_records(emulator):
    import boto3
    _, endpoint, _ = emulator()
    east, west = client(endpoint), client(endpoint, region='us-west-2')
    east.create_table(TableName='records', KeySchema=[{'AttributeName': 'pk', 'KeyType': 'HASH'}], AttributeDefinitions=[{'AttributeName': 'pk', 'AttributeType': 'S'}, {'AttributeName': 'value', 'AttributeType': 'S'}], BillingMode='PAY_PER_REQUEST', GlobalSecondaryIndexes=[{'IndexName': 'by_value', 'KeySchema': [{'AttributeName': 'value', 'KeyType': 'HASH'}], 'Projection': {'ProjectionType': 'ALL'}}])
    east.update_table(TableName='records', ReplicaUpdates=[{'Create': {'RegionName': 'us-west-2'}}])
    desc = west.describe_table(TableName='records')['Table']
    assert ':us-west-2:' in desc['GlobalSecondaryIndexes'][0]['IndexArn']
    east.put_item(TableName='records', Item=item('indexed'))
    result = west.query(TableName='records', IndexName='by_value', KeyConditionExpression='#v = :v', ExpressionAttributeNames={'#v': 'value'}, ExpressionAttributeValues={':v': {'S': 'v'}})
    assert result['Items'] == [item('indexed')]
    streams = boto3.client('dynamodbstreams', endpoint_url=endpoint, aws_access_key_id='test', aws_secret_access_key='test', region_name='us-west-2')
    arn = desc['LatestStreamArn']
    shard = streams.describe_stream(StreamArn=arn)['StreamDescription']['Shards'][0]['ShardId']
    iterator = streams.get_shard_iterator(StreamArn=arn, ShardId=shard, ShardIteratorType='TRIM_HORIZON')['ShardIterator']
    records = streams.get_records(ShardIterator=iterator)['Records']
    assert len(records) == 1
    assert records[0]['awsRegion'] == 'us-west-2'
    assert records[0]['dynamodb']['NewImage'] == item('indexed')


def test_legacy_capacity_settings_persist_and_validate_atomically(emulator):
    process, endpoint, _ = emulator()
    east, west = client(endpoint), client(endpoint, region='us-west-2')
    for ddb in [east, west]:
        table(ddb, StreamSpecification={'StreamEnabled': True, 'StreamViewType': 'NEW_AND_OLD_IMAGES'})
    east.create_global_table(GlobalTableName='records', ReplicationGroup=[{'RegionName': 'us-east-1'}, {'RegionName': 'us-west-2'}])
    east.update_global_table_settings(GlobalTableName='records', GlobalTableBillingMode='PROVISIONED', GlobalTableProvisionedWriteCapacityUnits=7, ReplicaSettingsUpdate=[{'RegionName': 'us-east-1', 'ReplicaProvisionedReadCapacityUnits': 3}, {'RegionName': 'us-west-2', 'ReplicaProvisionedReadCapacityUnits': 4}])
    assert west.describe_table(TableName='records')['Table']['ProvisionedThroughput']['ReadCapacityUnits'] == 4
    with pytest.raises(ClientError):
        east.update_global_table_settings(GlobalTableName='records', GlobalTableProvisionedWriteCapacityUnits=9, ReplicaSettingsUpdate=[{'RegionName': 'eu-west-1', 'ReplicaProvisionedReadCapacityUnits': 4}])
    process.kill(); process.wait(timeout=10); emulator()
    settings = east.describe_global_table_settings(GlobalTableName='records')['ReplicaSettings']
    assert {r['ReplicaProvisionedWriteCapacityUnits'] for r in settings} == {7}
    east.update_global_table_settings(GlobalTableName='records', GlobalTableBillingMode='PAY_PER_REQUEST')
    assert west.describe_table(TableName='records')['Table']['BillingModeSummary']['BillingMode'] == 'PAY_PER_REQUEST'


def test_replica_protection_and_ttl(emulator):
    _, endpoint, _ = emulator()
    east, west = client(endpoint), client(endpoint, region='us-west-2')
    table(east)
    east.update_table(TableName='records', ReplicaUpdates=[{'Create': {'RegionName': 'us-west-2'}}])
    west.update_table(TableName='records', DeletionProtectionEnabled=True)
    with pytest.raises(ClientError):
        east.update_table(TableName='records', ReplicaUpdates=[{'Delete': {'RegionName': 'us-west-2'}}])
    assert west.describe_table(TableName='records')['Table']['DeletionProtectionEnabled']
    east.update_time_to_live(TableName='records', TimeToLiveSpecification={'Enabled': True, 'AttributeName': 'expires'})
    east.put_item(TableName='records', Item={**item('expired'), 'expires': {'N': str(int(time.time()) - 60)}})
    assert get(west, 'expired') is None
    assert get(east, 'expired') is None


def test_legacy_creation_rejects_nonempty_or_mismatched_tables(emulator):
    _, endpoint, _ = emulator()
    east, west = client(endpoint), client(endpoint, region='us-west-2')
    stream = {'StreamEnabled': True, 'StreamViewType': 'NEW_AND_OLD_IMAGES'}
    table(east, StreamSpecification=stream)
    table(west, StreamSpecification=stream)
    west.put_item(TableName='records', Item=item('present'))
    args = {'GlobalTableName': 'records', 'ReplicationGroup': [{'RegionName': 'us-east-1'}, {'RegionName': 'us-west-2'}]}
    with pytest.raises(ClientError):
        east.create_global_table(**args)
    assert east.list_global_tables()['GlobalTables'] == []
    west.delete_table(TableName='records')
    table(west, kind='N', StreamSpecification=stream)
    with pytest.raises(ClientError):
        east.create_global_table(**args)
    assert east.list_global_tables()['GlobalTables'] == []
