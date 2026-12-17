import base64
import gzip
import hashlib
import json
import sqlite3
import time

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError
from test_dynamodb import client, table
from test_dynamodb_pitr import enable, put, recovery


def setup(endpoint):
    ddb = client(endpoint)
    source = table(ddb)
    enable(ddb)
    s3 = boto3.client('s3', endpoint_url=endpoint, aws_access_key_id='test', aws_secret_access_key='test', region_name='us-east-1', config=Config(retries={'max_attempts': 0}))
    s3.create_bucket(Bucket='exports')
    return ddb, s3, source['TableArn']


def start(ddb, arn, **options):
    return ddb.export_table_to_point_in_time(TableArn=arn, S3Bucket='exports', **options)['ExportDescription']


def wait(ddb, export):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        result = ddb.describe_export(ExportArn=export['ExportArn'])['ExportDescription']
        if result['ExportStatus'] != 'IN_PROGRESS':
            assert result['ExportStatus'] == 'COMPLETED', result
            return result
        time.sleep(.05)
    raise AssertionError('export did not complete')


def contents(s3, export):
    def read(key):
        return s3.get_object(Bucket='exports', Key=key)['Body'].read()
    summary_bytes = read(export['ExportManifest'])
    summary = json.loads(summary_bytes)
    files_bytes = read(summary['manifestFilesS3Key'])
    for key, data in [(export['ExportManifest'], summary_bytes), (summary['manifestFilesS3Key'], files_bytes)]:
        assert read(key.removesuffix('.json')+'.checksum') == base64.b64encode(hashlib.md5(data).digest())
    assert summary['itemCount'] == export['ItemCount']
    assert summary['billedSizeBytes'] == export['BilledSizeBytes']
    assert summary['exportArn'] == export['ExportArn']
    assert 'exportType' not in summary
    items = []
    files = [json.loads(line) for line in files_bytes.splitlines()]
    for file in files:
        data = read(file['dataFileS3Key'])
        assert file['md5Checksum'] == base64.b64encode(hashlib.md5(data).digest()).decode()
        assert file['etag'] == s3.head_object(Bucket='exports', Key=file['dataFileS3Key'])['ETag'].strip('"')
        records = [json.loads(line)['Item'] for line in gzip.decompress(data).splitlines()]
        assert len(records) == file['itemCount']
        items.extend(records)
    assert len(items) == export['ItemCount']
    assert read(export['ExportManifest'].removesuffix('manifest-summary.json')+'_started') == b''
    return items, files


def test_historical_snapshot_latest_typed_data_and_checksums(emulator):
    _, endpoint, _ = emulator()
    ddb, s3, arn = setup(endpoint)
    put(ddb, 'old', 'before')
    instant = recovery(ddb)['LatestRestorableDateTime']
    put(ddb, 'old', 'after')
    item = {'pk': {'S': 'typed'}, 'binary': {'B': b'\x00\xff'}, 'set': {'NS': ['1', '2']}, 'nested': {'M': {'a': {'L': [{'BOOL': True}, {'NULL': True}]}}}}
    ddb.put_item(TableName='records', Item=item)
    historical = wait(ddb, start(ddb, arn, ExportTime=instant, S3Prefix='history'))
    assert contents(s3, historical)[0] == [{'pk': {'S': 'old'}, 'value': {'S': 'before'}}]
    latest = wait(ddb, start(ddb, arn))
    items, _ = contents(s3, latest)
    exported = {item['pk']['S']: item for item in items}
    assert exported['old']['value'] == {'S': 'after'}
    item['binary']['B'] = base64.b64encode(item['binary']['B']).decode()
    assert exported['typed'] == item


def test_empty_export_idempotency_expiry_and_pagination(emulator):
    _, endpoint, database = emulator()
    ddb, s3, arn = setup(endpoint)
    export = start(ddb, arn, ClientToken='stable')
    same = start(ddb, arn, ClientToken='stable', ExportFormat='DYNAMODB_JSON', S3Prefix='', S3SseAlgorithm='AES256', ExportType='FULL_EXPORT')
    assert same['ExportArn'] == export['ExportArn']
    with pytest.raises(ClientError) as error:
        start(ddb, arn, ClientToken='stable', S3Prefix='different')
    assert error.value.response['Error']['Code'] == 'ExportConflictException'
    items, files = contents(s3, wait(ddb, export))
    assert items == [] and len(files) == 1
    with sqlite3.connect(database) as db:
        db.execute('UPDATE dynamodb_exports SET created=created-28801')
    assert start(ddb, arn, ClientToken='stable')['ExportArn'] != export['ExportArn']
    first = ddb.list_exports(TableArn=arn, MaxResults=1)
    assert len(first['ExportSummaries']) == 1
    token = first['NextToken']
    # New jobs do not enter the page's fixed watermark.
    third = start(ddb, arn)
    second = ddb.list_exports(TableArn=arn, MaxResults=1, NextToken=token)
    assert 'NextToken' not in second
    assert second['ExportSummaries'][0]['ExportArn'] != third['ExportArn']
    with pytest.raises(ClientError):
        ddb.list_exports(MaxResults=1, NextToken=token)
    with pytest.raises(ClientError):
        client(endpoint, region='us-west-2').describe_export(ExportArn=export['ExportArn'])
    with pytest.raises(ClientError) as error:
        ddb.describe_export(ExportArn=arn+'/export/missing')
    assert error.value.response['Error']['Code'] == 'ExportNotFoundException'


def test_restart_checkpoint_snapshot_survives_source_deletion(emulator):
    process, endpoint, database = emulator()
    ddb, s3, arn = setup(endpoint)
    s3.put_bucket_versioning(Bucket='exports', VersioningConfiguration={'Status': 'Enabled'})
    for offset in range(0, 600, 25):
        ddb.batch_write_item(RequestItems={'records': [{'PutRequest': {'Item': {'pk': {'S': str(i)}, 'payload': {'S': 'x'*4096}}}} for i in range(offset, offset+25)]})
    # Hold checkpoint commits until the immutable snapshot has been accepted.
    with sqlite3.connect(database) as db:
        db.executescript("CREATE TRIGGER fail_export BEFORE UPDATE OF cursor ON dynamodb_exports BEGIN SELECT RAISE(ABORT,'injected checkpoint failure'); END;")
    export = start(ddb, arn, ClientToken='survives')
    ddb.delete_table(TableName='records')
    assert start(ddb, arn, ClientToken='survives')['ExportArn'] == export['ExportArn']
    time.sleep(1.2)
    assert not s3.list_objects_v2(Bucket='exports').get('Contents')
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(database) as db:
        db.executescript("DROP TRIGGER fail_export; CREATE TRIGGER pause_export BEFORE UPDATE OF cursor ON dynamodb_exports WHEN OLD.part>=1 BEGIN SELECT RAISE(ABORT,'pause after one part'); END;")
    process, _, _ = emulator()
    deadline = time.monotonic()+10
    while time.monotonic()<deadline:
        with sqlite3.connect(database) as db:
            part, status = db.execute('SELECT part,status FROM dynamodb_exports').fetchone()
        if part >= 1:
            assert status == 'IN_PROGRESS'
            break
        time.sleep(.02)
    else:
        raise AssertionError('no partial checkpoint')
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(database) as db:
        db.execute("DROP TRIGGER pause_export")
    emulator()
    result = wait(ddb, export)
    items, files = contents(s3, result)
    assert len(items) == 600 and len(files) >= 3
    assert {i['pk']['S'] for i in items} == {str(i) for i in range(600)}
    versions = s3.list_object_versions(Bucket='exports')['Versions']
    assert len(versions) == len({v['Key'] for v in versions})
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM dynamodb_export_items').fetchone()[0] == 0


@pytest.mark.parametrize('options', [{'ExportFormat': 'ION'}, {'ExportType': 'INCREMENTAL_EXPORT'}, {'S3SseAlgorithm': 'KMS'}, {'S3SseKmsKeyId': 'key'}])
def test_unsupported_modes_are_explicit(emulator, options):
    _, endpoint, _ = emulator()
    ddb, _, arn = setup(endpoint)
    with pytest.raises(ClientError) as error:
        start(ddb, arn, **options)
    assert error.value.response['Error']['Code'] == 'NotImplemented'
    assert ddb.list_exports()['ExportSummaries'] == []


def test_invalid_times_pitr_and_destination(emulator):
    _, endpoint, _ = emulator()
    ddb, s3, arn = setup(endpoint)
    with pytest.raises(ClientError) as error:
        start(ddb, arn, ExportTime=0)
    assert error.value.response['Error']['Code'] == 'InvalidExportTimeException'
    s3.delete_bucket(Bucket='exports')
    with pytest.raises(ClientError):
        start(ddb, arn)
    ddb.update_continuous_backups(TableName='records', PointInTimeRecoverySpecification={'PointInTimeRecoveryEnabled': False})
    with pytest.raises(ClientError) as error:
        start(ddb, arn)
    assert error.value.response['Error']['Code'] == 'PointInTimeRecoveryUnavailableException'


@pytest.mark.parametrize('failure', ['missing-bucket', 'checkpoint'])
def test_failed_job_does_not_block_other_exports(emulator, failure):
    _, endpoint, database = emulator()
    ddb, s3, arn = setup(endpoint)
    put(ddb, 'one', 'value')
    # Install before acceptance to make the worker race irrelevant.
    with sqlite3.connect(database) as db:
        db.executescript("CREATE TRIGGER block_first BEFORE UPDATE OF cursor ON dynamodb_exports WHEN OLD.id=1 BEGIN SELECT RAISE(ABORT,'checkpoint failure'); END;")
    broken = start(ddb, arn)
    if failure == 'missing-bucket':
        s3.delete_bucket(Bucket='exports')
    s3.create_bucket(Bucket='second-export')
    clean = ddb.export_table_to_point_in_time(TableArn=arn, S3Bucket='second-export')['ExportDescription']
    assert wait(ddb, clean)['ItemCount'] == 1
    state = ddb.describe_export(ExportArn=broken['ExportArn'])['ExportDescription']
    if failure == 'missing-bucket':
        assert state['ExportStatus'] == 'FAILED' and state['FailureCode'] == 'NoSuchBucket'
    else:
        assert state['ExportStatus'] == 'IN_PROGRESS'
        with sqlite3.connect(database) as db:
            db.execute('DROP TRIGGER block_first')
        assert wait(ddb, broken)['ItemCount'] == 1


def test_practical_throughput_for_5000_items(emulator):
    _, endpoint, _ = emulator()
    ddb, s3, arn = setup(endpoint)
    for offset in range(0, 5000, 25):
        ddb.batch_write_item(RequestItems={'records': [{'PutRequest': {'Item': {'pk': {'S': str(i)}, 'value': {'S': 'payload'}}}} for i in range(offset, offset+25)]})
    began = time.monotonic()
    result = wait(ddb, start(ddb, arn))
    assert time.monotonic()-began < 8
    items, files = contents(s3, result)
    assert len(items) == 5000 and len(files) == 20


def test_historical_export_filter_keys_and_nested_projection(emulator):
    _, endpoint, _ = emulator()
    ddb, s3, _ = setup(endpoint)
    arn = table(ddb, name='sorted', sort=True)['TableArn']
    enable(ddb, 'sorted')
    for key, sort, keep in [('a', '1', False), ('a', '2', True), ('a', '3', True), ('b', '2', True)]:
        ddb.put_item(TableName='sorted', Item={'pk': {'S': key}, 'sk': {'N': sort}, 'keep': {'BOOL': keep}, 'data': {'M': {'nested': {'L': [{'S': 'first'}, {'S': 'second'}]}, 'omit': {'S': 'private'}}}})
    at = recovery(ddb, 'sorted')['LatestRestorableDateTime']
    ddb.delete_item(TableName='sorted', Key={'pk': {'S': 'a'}, 'sk': {'N': '2'}})
    spec = {'KeyConditionExpression': '#pk=:pk AND sk BETWEEN :lo AND :hi', 'FilterExpression': '#keep = :yes', 'ProjectionExpression': 'sk, #data.nested[1]', 'ExpressionAttributeNames': {'#pk': 'pk', '#keep': 'keep', '#data': 'data'}, 'ExpressionAttributeValues': {':pk': {'S': 'a'}, ':lo': {'N': '1'}, ':hi': {'N': '2'}, ':yes': {'BOOL': True}}}
    result = wait(ddb, start(ddb, arn, ExportTime=at, FilterSpecification=spec))
    items, _ = contents(s3, result)
    assert items == [{'sk': {'N': '2'}, 'data': {'M': {'nested': {'L': [{'S': 'second'}]}}}}]
    assert result['FilterSpecification'] == spec
    empty = wait(ddb, start(ddb, arn, FilterSpecification=spec))
    assert contents(s3, empty)[0] == []
    # Without a key condition, a scan-style filter can refer to primary keys.
    spec = {'FilterExpression': 'pk=:pk', 'ProjectionExpression': 'pk, sk', 'ExpressionAttributeValues': {':pk': {'S': 'b'}}}
    result = wait(ddb, start(ddb, arn, FilterSpecification=spec))
    assert contents(s3, result)[0] == [{'pk': {'S': 'b'}, 'sk': {'N': '2'}}]


@pytest.mark.parametrize('spec', [
    {'FilterExpression': ''},
    {'FilterExpression': 'pk=:missing'},
    {'FilterExpression': '#missing=:v', 'ExpressionAttributeValues': {':v': {'S': 'v'}}},
    {'FilterExpression': 'pk=:v', 'ExpressionAttributeValues': {':v': {'S': 'v'}, ':unused': {'S': 'v'}}},
    {'ProjectionExpression': 'pk,pk'},
    {'ProjectionExpression': '#name', 'ExpressionAttributeNames': {'#name': ''}},
    {'KeyConditionExpression': 'pk<>:v', 'ExpressionAttributeValues': {':v': {'S': 'v'}}},
    {'KeyConditionExpression': 'other=:v', 'ExpressionAttributeValues': {':v': {'S': 'v'}}},
    {'KeyConditionExpression': 'pk=:v', 'ExpressionAttributeValues': {':v': {'N': '1'}}},
    {'KeyConditionExpression': 'pk=:v', 'FilterExpression': 'attribute_exists(pk)', 'ExpressionAttributeValues': {':v': {'S': 'v'}}},
    {'ExpressionAttributeNames': {'#unused': 'pk'}},
    {'ExpressionAttributeValues': {}},
])
def test_filter_validation_does_not_create_partial_export(emulator, spec):
    _, endpoint, _ = emulator()
    ddb, s3, arn = setup(endpoint)
    with pytest.raises(ClientError) as error:
        start(ddb, arn, FilterSpecification=spec)
    assert error.value.response['Error']['Code'] == 'ValidationException'
    assert not ddb.list_exports()['ExportSummaries']
    assert not s3.list_objects_v2(Bucket='exports').get('Contents')
