"""Bulk puts run against native S3 and normal DynamoDB item/stream operations."""
import gzip
import json
import shutil
import sqlite3
import subprocess
import time

import pytest
from botocore.exceptions import ClientError
from test_dynamodb import client, table
from test_dynamodb_imports import setup, parameters


def until(read, predicate, timeout=25):
    end = time.monotonic()+timeout
    while True:
        value = read()
        if predicate(value): return value
        assert time.monotonic()<end, value
        time.sleep(.04)


def start(ddb, name='records', **kwargs):
    args = dict(TableName=name, InputS3Configuration=dict(S3Bucket='imports', S3KeyPrefix='data/', InputFormat='DYNAMODB_JSON'), OutputS3Configuration=dict(S3Bucket='reports', S3KeyPrefix='result/', OutputType=['ERROR', 'CONDITION_CHECK_FAILURE']))
    args.update(kwargs)
    return ddb.start_bulk_put_items(**args)['BulkOperationDescription']


def describe(ddb, job):
    return ddb.describe_bulk_operation(BulkOperationArn=job['BulkOperationArn'])['BulkOperationDescription']


def done(ddb, job):
    return until(lambda: describe(ddb, job), lambda d: d['BulkOperationStatus'] not in ['IN_PROGRESS', 'CANCELLING'])


def prepare(endpoint):
    ddb, s3 = setup(endpoint)
    s3.create_bucket(Bucket='reports')
    table(ddb)
    return ddb, s3


def data(rows):
    return b'\n'.join(json.dumps(row).encode() for row in rows)+b'\n'


def item(pk, **fields):
    return {'Item': {'pk': {'S': pk}, **fields}}


def outputs(s3, job):
    operation = job['BulkOperationArn'].split('/')[-1]
    prefix = f'result/AWSDynamoDB/BulkOperation/000000000000:{operation}/'
    objects = s3.list_objects_v2(Bucket='reports', Prefix=prefix).get('Contents', [])
    result = {}
    for obj in objects:
        key = obj['Key']; body = s3.get_object(Bucket='reports', Key=key)['Body'].read()
        if key.endswith('.gz'): body = gzip.decompress(body)
        result[key.removeprefix(prefix)] = [json.loads(row) for row in body.splitlines()]
    return result


@pytest.mark.parametrize('compression', ['NONE', 'GZIP', 'ZSTD'])
def test_bulk_real_writes_conditions_counters_reports_and_compression(emulator, compression):
    _, endpoint, database = emulator(); ddb, s3 = prepare(endpoint)
    ddb.put_item(TableName='records', Item={'pk': {'S': 'existing'}, 'v': {'N': '1'}})
    records = [dict(item('existing', v={'N': '2'}), ConditionExpression='attribute_not_exists(pk)'), item('new'), {'Item': {'wrong': {'S': 'no-key'}}}, item('after')]
    raw = data(records)
    payload = raw
    if compression == 'GZIP': payload = gzip.compress(raw)
    if compression == 'ZSTD':
        binary = shutil.which('zstd')
        if not binary: pytest.skip('Install zstd to verify compressed bulk input')
        payload = subprocess.check_output([binary, '-c'], input=raw)
    s3.put_object(Bucket='imports', Key='data/items', Body=payload)
    job = start(ddb, ClientToken='bulk-token', InputS3Configuration=dict(S3Bucket='imports', S3KeyPrefix='data/', InputFormat='DYNAMODB_JSON', InputCompressionType=compression))
    result = done(ddb, job)
    assert result['BulkOperationStatus'] == 'COMPLETED_WITH_ERRORS', result
    assert result['ProcessedItemCount'] == 4 and result['FailedItemCount'] == 1
    assert result['ProcessedInputBytes'] == result['TotalInputBytes'] == len(payload)
    assert ddb.get_item(TableName='records', Key={'pk': {'S': 'existing'}})['Item']['v'] == {'N': '1'}
    assert ddb.scan(TableName='records')['Count'] == 3
    files = outputs(s3, job)
    manifest = files['manifest-files.json'][0]
    assert manifest['fileProcessingStatus'] == 'FULLY_PROCESSED'
    assert manifest['processedRanges'] == [[0, 3]]
    error = next(v for k, v in files.items() if '/errors/' in k)[0]
    assert error['itemLocation']['itemIndex'] == 2
    conflict = next(v for k, v in files.items() if '/condition-check-failures/' in k)[0]
    assert conflict['newImage']['v'] == {'N': '2'} and conflict['oldImage']['v'] == {'N': '1'}
    assert result['BulkOperationUsage'][0]['BulkPutBytes'] > 0
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM dynamodb_bulk_objects WHERE body IS NOT NULL').fetchone()[0] == 0


def test_bulk_restart_idempotency_no_duplicate_streams_and_pagination(emulator):
    process, endpoint, database = emulator(); ddb, s3 = prepare(endpoint)
    ddb.update_table(TableName='records', StreamSpecification={'StreamEnabled': True, 'StreamViewType': 'NEW_AND_OLD_IMAGES'})
    s3.put_object(Bucket='imports', Key='data/many', Body=data([item(str(n)) for n in range(700)]))
    job = start(ddb, ClientToken='durable', MaxWriteRequestUnits=1024)
    assert start(ddb, ClientToken='durable', MaxWriteRequestUnits=1024)['BulkOperationArn'] == job['BulkOperationArn']
    with pytest.raises(ClientError, match='IdempotentParameterMismatchException'):
        start(ddb, ClientToken='durable', MaxWriteRequestUnits=2048)
    with pytest.raises(ClientError, match='ResourceInUseException'):
        start(ddb)
    until(lambda: describe(ddb, job)['ProcessedItemCount'], lambda n: n >= 256)
    process.kill(); process.wait(timeout=10); emulator()
    result = done(ddb, job)
    assert result['BulkOperationStatus'] == 'COMPLETED' and result['ProcessedItemCount'] == 700
    assert ddb.scan(TableName='records')['Count'] == 700
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM dynamodb_stream_records').fetchone()[0] == 700
    s3.put_object(Bucket='imports', Key='data/many', Body=data([item('one')]))
    second = start(ddb); done(ddb, second)
    page = ddb.list_bulk_operations(MaxResults=1)
    assert page['BulkOperationsSummaryList'][0]['BulkOperationArn'] == second['BulkOperationArn']
    assert ddb.list_bulk_operations(NextToken=page['NextToken'])['BulkOperationsSummaryList'][0]['BulkOperationArn'] == job['BulkOperationArn']
    assert client(endpoint, region='eu-west-1').list_bulk_operations()['BulkOperationsSummaryList'] == []
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        client(endpoint, account='111122223333').describe_bulk_operation(BulkOperationArn=job['BulkOperationArn'])


def test_bulk_cancellation_preserves_committed_rows_and_manifest(emulator):
    _, endpoint, database = emulator(); ddb, s3 = prepare(endpoint)
    s3.put_object(Bucket='imports', Key='data/first', Body=data([item(str(n)) for n in range(2000)]))
    s3.put_object(Bucket='imports', Key='data/second', Body=data([item('later')]))
    job = start(ddb, MaxWriteRequestUnits=1024)
    until(lambda: describe(ddb, job)['ProcessedItemCount'], lambda n: n >= 256)
    cancelled = ddb.cancel_bulk_operation(BulkOperationArn=job['BulkOperationArn'])
    assert cancelled['BulkOperationStatus'] == 'CANCELLING'
    result = done(ddb, job)
    assert result['BulkOperationStatus'] == 'CANCELLED' and result['FailureCode'] == 'RequestCancelled'
    count = ddb.scan(TableName='records')['Count']
    assert count == result['ProcessedItemCount'] and 0 < count < 2000
    manifest = outputs(s3, job)['manifest-files.json']
    assert manifest[0]['processedRanges'] == [[0, count-1]]
    assert manifest[0]['fileProcessingStatus'] == 'PARTIALLY_PROCESSED'
    assert manifest[1]['fileProcessingStatus'] == 'NOT_PROCESSED'
    assert ddb.cancel_bulk_operation(BulkOperationArn=job['BulkOperationArn'])['BulkOperationStatus'] == 'CANCELLED'
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM dynamodb_bulk_objects WHERE body IS NOT NULL').fetchone()[0] == 0


@pytest.mark.parametrize('bad', [b'not-json', b'{"Item":{},"Item":{}}', b'{"Item":{},"Unknown":true}', b'{"Item":{"pk":{"INVALID":"bad"}}}'])
def test_bulk_bad_record_stops_only_its_object(emulator, bad):
    _, endpoint, _ = emulator(); ddb, s3 = prepare(endpoint)
    s3.put_object(Bucket='imports', Key='data/first', Body=data([item('before')])+bad+b'\n'+data([item('skipped')]))
    s3.put_object(Bucket='imports', Key='data/second', Body=data([item('other')]))
    job = start(ddb); result = done(ddb, job)
    assert result['BulkOperationStatus'] == 'COMPLETED_WITH_ERRORS'
    assert result['ProcessedItemCount'] == 3 and result['FailedItemCount'] == 1
    assert ddb.scan(TableName='records')['Count'] == 2
    files = outputs(s3, job)
    manifest = files['manifest-files.json']
    assert manifest[0]['fileProcessingStatus'] == 'PARTIALLY_PROCESSED' and manifest[0]['processedRanges'] == [[0, 0]]
    assert manifest[1]['fileProcessingStatus'] == 'FULLY_PROCESSED'
    error = next(v for k, v in files.items() if '/errors/' in k)[0]
    assert 'itemIndex' not in error['itemLocation']


def test_bulk_checkpoint_failure_rolls_back_items_streams_and_reports_without_starvation(emulator):
    _, endpoint, database = emulator(); ddb, s3 = prepare(endpoint)
    ddb.update_table(TableName='records', StreamSpecification={'StreamEnabled': True, 'StreamViewType': 'NEW_IMAGE'})
    table(ddb, name='other')
    s3.put_bucket_versioning(Bucket='reports', VersioningConfiguration={'Status': 'Enabled'})
    s3.put_object(Bucket='imports', Key='data/rows', Body=data([item('ok'), {'Item': {'bad': {'S': 'no-key'}}}]))
    job = start(ddb)
    with sqlite3.connect(database) as db:
        op = db.execute('SELECT id FROM dynamodb_bulk_operations WHERE arn=?', (job['BulkOperationArn'],)).fetchone()[0]
        db.execute(f"CREATE TRIGGER refuse_checkpoint BEFORE UPDATE OF description ON dynamodb_bulk_operations WHEN OLD.id={op} BEGIN SELECT RAISE(ABORT,'checkpoint failure'); END")
    second = start(ddb, name='other')
    assert done(ddb, second)['BulkOperationStatus'] == 'COMPLETED_WITH_ERRORS'
    assert describe(ddb, job)['ProcessedItemCount'] == 0
    assert ddb.scan(TableName='records')['Count'] == 0
    assert outputs(s3, job) == {}
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM dynamodb_stream_records').fetchone()[0] == 0
        db.execute('DROP TRIGGER refuse_checkpoint')
    assert done(ddb, job)['ProcessedItemCount'] == 2
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM dynamodb_stream_records').fetchone()[0] == 1
    versions = s3.list_object_versions(Bucket='reports')['Versions']
    assert len(versions) == 4  # One error report and one manifest per operation; no rolled-back versions.


def test_bulk_manifest_failure_retains_written_items_and_table_identity_is_checked(emulator):
    _, endpoint, database = emulator(); ddb, s3 = prepare(endpoint)
    s3.put_object(Bucket='imports', Key='data/rows', Body=data([item('written')]))
    job = start(ddb, OutputS3Configuration={'S3Bucket': 'reports', 'S3BucketOwner': '111122223333', 'OutputType': ['ERROR']})
    result = done(ddb, job)
    assert result['BulkOperationStatus'] == 'FAILED' and result['FailureCode'] == 'S3AccessDenied'
    assert result['FailureMessage'].startswith('Manifest is not available.')
    assert ddb.get_item(TableName='records', Key={'pk': {'S': 'written'}})['Item']
    assert s3.list_objects_v2(Bucket='reports').get('Contents', []) == []
    s3.put_object(Bucket='imports', Key='data/rows', Body=data([item(str(n)) for n in range(700)]))
    job = start(ddb, MaxWriteRequestUnits=1024)
    until(lambda: describe(ddb, job)['ProcessedItemCount'], lambda n: n>=256)
    ddb.delete_table(TableName='records'); table(ddb)
    result = done(ddb, job)
    assert result['BulkOperationStatus'] == 'FAILED' and result['FailureCode'] == 'DynamoDBResourceNotFoundException'
    assert ddb.scan(TableName='records')['Count'] == 0


def test_bulk_validation_errors_continue_and_gsi_usage_matches_writes(emulator):
    _, endpoint, _ = emulator(); ddb, s3 = setup(endpoint); s3.create_bucket(Bucket='reports')
    params = parameters()
    params['AttributeDefinitions'].append({'AttributeName': 'g', 'AttributeType': 'S'})
    params['GlobalSecondaryIndexes'] = [{'IndexName': 'bygroup', 'KeySchema': [{'AttributeName': 'g', 'KeyType': 'HASH'}], 'Projection': {'ProjectionType': 'ALL'}}]
    ddb.create_table(**params)
    rows = [item('too-big', huge={'S': 'x'*(400*1024)}), item('good', g={'S': 'shared'}), item('bad-index', g={'N': '1'}), item('after')]
    s3.put_object(Bucket='imports', Key='data/rows', Body=data(rows))
    job = start(ddb); result = done(ddb, job)
    assert result['BulkOperationStatus'] == 'COMPLETED_WITH_ERRORS'
    assert result['ProcessedItemCount'] == 4 and result['FailedItemCount'] == 2
    assert ddb.scan(TableName='records')['Count'] == 2
    assert ddb.query(TableName='records', IndexName='bygroup', KeyConditionExpression='g=:g', ExpressionAttributeValues={':g': {'S': 'shared'}})['Count'] == 1
    usage = result['BulkOperationUsage'][0]
    assert usage['GlobalSecondaryIndexes']['bygroup']['BulkPutBytes'] > 0
    assert usage['BulkPutBytes'] == usage['Table']['BulkPutBytes']+usage['GlobalSecondaryIndexes']['bygroup']['BulkPutBytes']


def test_bulk_many_small_objects_finish_within_bounded_rounds(emulator):
    _, endpoint, _ = emulator(); ddb, s3 = prepare(endpoint)
    for n in range(10):
        s3.put_object(Bucket='imports', Key=f'data/{n:03}.gz', Body=gzip.compress(data([item(str(n*100+i)) for i in range(100)])))
    started = time.monotonic()
    job = start(ddb, InputS3Configuration=dict(S3Bucket='imports', S3KeyPrefix='data/', InputFormat='DYNAMODB_JSON', InputCompressionType='GZIP'))
    result = done(ddb, job)
    assert result['ProcessedItemCount'] == 1000 and result['BulkOperationStatus'] == 'COMPLETED'
    assert time.monotonic()-started < 6  # No one-second sleep per object.
    assert len(outputs(s3, job)['manifest-files.json']) == 10


def test_bulk_pitr_history_is_timestamped_with_the_write_checkpoint(emulator):
    _, endpoint, database = emulator(); ddb, s3 = prepare(endpoint)
    ddb.update_continuous_backups(TableName='records', PointInTimeRecoverySpecification={'PointInTimeRecoveryEnabled': True})
    s3.put_object(Bucket='imports', Key='data/rows', Body=data([item('history')]))
    job = start(ddb)
    def journal():
        with sqlite3.connect(database) as db:
            return db.execute('SELECT count(*),count(created) FROM dynamodb_pitr_items').fetchone()
    assert until(journal, lambda counts: counts[0] == 1) == (1, 1)
    assert done(ddb, job)['BulkOperationStatus'] == 'COMPLETED'


def test_bulk_only_condition_failures_complete_and_missing_image_is_not_fabricated(emulator):
    _, endpoint, _ = emulator(); ddb, s3 = prepare(endpoint)
    ddb.put_item(TableName='records', Item={'pk': {'S': 'existing'}})
    rows = [dict(item('existing'), ConditionExpression='attribute_not_exists(pk)'), dict(item('missing'), ConditionExpression='attribute_exists(pk)')]
    s3.put_object(Bucket='imports', Key='data/rows', Body=data(rows))
    job = start(ddb); result = done(ddb, job)
    assert result['BulkOperationStatus'] == 'COMPLETED' and result['FailedItemCount'] == 0 and result['ProcessedItemCount'] == 2
    reports = outputs(s3, job)
    conflicts = next(v for k, v in reports.items() if '/condition-check-failures/' in k)
    assert conflicts[0]['oldImage'] == {'pk': {'S': 'existing'}}
    assert 'oldImage' not in conflicts[1]
    assert result['BulkOperationUsage'][0]['Table']['BulkPutBytes'] == 1024+len('pk')+len('existing')
