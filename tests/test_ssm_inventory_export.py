import json

from test_ssm import client
from test_ssm_inventory import NODE, OTHER, KIND, item

BUCKET = 'node-inventory'
DEST = dict(BucketName=BUCKET, SyncFormat='JsonSerDe', Region='us-east-1', Prefix='daily/')


def status(api):
    return api.list_resource_data_sync()['ResourceDataSyncItems'][0]


def rows(s3, key):
    data = s3.get_object(Bucket=BUCKET, Key=key)['Body'].read()
    return [json.loads(line) for line in data.splitlines()]


def test_backfill_partitioned_updates_and_stop(emulator):
    process, endpoint, _ = emulator()
    api, s3 = client(endpoint, region='us-west-2'), client(endpoint, 's3')
    s3.create_bucket(Bucket=BUCKET)
    client(endpoint).put_inventory(InstanceId=OTHER, Items=[item('other-region')])
    api.put_inventory(InstanceId=NODE, Items=[item('one', 'two', ContentHash='v1')])
    api.create_resource_data_sync(SyncName='daily', S3Destination=DEST)
    partition = 'accountid=000000000000/region=us-west-2/resourcetype=EC2Instance'
    key = f'daily/{KIND}/{partition}/{NODE}.json'
    assert [o['Key'] for o in s3.list_objects_v2(Bucket=BUCKET)['Contents']] == [key]
    assert rows(s3, key) == [{'Name': n, 'ResourceId': NODE} for n in ('one', 'two')]
    assert status(api)['LastStatus'] == 'Successful'
    process.terminate()
    process.wait(timeout=15)
    emulator()
    cached = item(ContentHash='v1')
    del cached['Content']
    api.put_inventory(InstanceId=NODE, Items=[cached, item('host', kind='AWS:InstanceInformation')])
    assert rows(s3, key)[1]['Name'] == 'two'
    info = f'daily/AWS:InstanceInformation/{partition}/{NODE}.json'
    assert rows(s3, info) == [{'Name': 'host', 'InstanceId': NODE}]
    api.put_inventory(InstanceId=NODE, Items=[item('new')])
    api.delete_resource_data_sync(SyncName='daily')
    api.put_inventory(InstanceId=NODE, Items=[item('later')])
    assert rows(s3, key) == [{'Name': 'new', 'ResourceId': NODE}]


def test_missing_bucket_recovers_all_pending_nodes(emulator):
    _, endpoint, _ = emulator()
    api, s3 = client(endpoint), client(endpoint, 's3')
    api.create_resource_data_sync(SyncName='recover', S3Destination=DEST)
    api.put_inventory(InstanceId=OTHER, Items=[item('pending')])
    failed = status(api)
    assert failed['LastStatus'] == 'Failed' and 'NoSuchBucket' in failed['LastSyncStatusMessage']
    assert 'LastSuccessfulSyncTime' not in failed
    assert api.list_inventory_entries(InstanceId=OTHER, TypeName=KIND)['Entries'] == [{'Name':'pending'}]
    s3.create_bucket(Bucket=BUCKET)
    api.put_inventory(InstanceId=NODE, Items=[item('fresh')])
    recovered = status(api)
    assert recovered['LastStatus'] == 'Successful' and 'LastSyncStatusMessage' not in recovered
    assert recovered['LastSuccessfulSyncTime'] == recovered['LastSyncTime'] >= failed['LastSyncTime']
    keys = s3.list_objects_v2(Bucket=BUCKET)['Contents']
    assert len(keys) == 2
    assert {rows(s3, obj['Key'])[0]['ResourceId'] for obj in keys} == {NODE, OTHER}


def test_failed_batch_isolated_from_other_destinations(emulator):
    import sqlite3

    _, endpoint, database = emulator()
    api, s3 = client(endpoint), client(endpoint, 's3')
    s3.create_bucket(Bucket=BUCKET)
    for name in ('bad', 'good'):
        api.create_resource_data_sync(SyncName=name, S3Destination=dict(DEST, Prefix=name))
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TRIGGER interrupt_batch BEFORE INSERT ON s3_objects
            WHEN NEW.key LIKE 'bad/%' AND EXISTS(SELECT 1 FROM s3_objects WHERE key LIKE 'bad/%')
            BEGIN SELECT RAISE(FAIL, 'interrupted write'); END""")
    api.put_inventory(InstanceId=NODE, Items=[item('first'), item('second', kind='Custom:Other')])
    states = {s['SyncName']: s for s in api.list_resource_data_sync()['ResourceDataSyncItems']}
    assert states['bad']['LastStatus'] == 'Failed'
    assert states['bad']['LastSuccessfulSyncTime'] <= states['bad']['LastSyncTime']
    assert states['good']['LastStatus'] == 'Successful'
    assert s3.list_objects_v2(Bucket=BUCKET, Prefix='bad/')['KeyCount'] == 0
    assert s3.list_objects_v2(Bucket=BUCKET, Prefix='good/')['KeyCount'] == 2
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER interrupt_batch')
    api.put_inventory(InstanceId=NODE, Items=[item('third')])
    assert s3.list_objects_v2(Bucket=BUCKET, Prefix='bad/')['KeyCount'] == 2
