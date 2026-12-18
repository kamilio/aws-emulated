"""Provisioned sharded snapshot exports commit all native S3 objects together."""
from concurrent.futures import ThreadPoolExecutor
import json
import sqlite3
from threading import Barrier

import pytest
from botocore.exceptions import ClientError

from test_ec2_acls import failure
from test_elasticache_snapshots import snapshot
from test_elasticache_streams import streams
from test_sns import client


@pytest.mark.parametrize('streams', ['cluster'], indirect=True)
def test_snapshot_export_collision_validation_and_second_write_rollback(streams):
    api = streams['api']
    s3 = client(api.meta.endpoint_url, 's3')
    streams['connect']().set('other:key', 'snapshot data')
    api.create_snapshot(SnapshotName='saved', ReplicationGroupId='streams')
    saved = snapshot(api, 'saved')
    assert len(saved['NodeSnapshots']) == 2
    request = dict(SourceSnapshotName='saved', TargetSnapshotName='exported', TargetBucket='cluster-export')
    failure('InvalidParameterValue', api.copy_snapshot, **request)
    foreign = client(api.meta.endpoint_url, 's3', region='us-west-2')
    foreign.create_bucket(Bucket='wrong-region', CreateBucketConfiguration={'LocationConstraint': 'us-west-2'})
    failure('InvalidParameterValue', api.copy_snapshot, **dict(request, TargetBucket='wrong-region'))
    assert foreign.list_objects_v2(Bucket='wrong-region')['KeyCount'] == 0

    s3.create_bucket(Bucket='cluster-export')
    s3.put_bucket_versioning(Bucket='cluster-export', VersioningConfiguration={'Status': 'Enabled'})
    with sqlite3.connect(streams['state']) as db:
        doc = json.loads(db.execute("SELECT document FROM elasticache_resources WHERE kind='snapshot' AND name='saved'").fetchone()[0])
    directory = streams['state'].with_suffix('.elasticache') / doc['Local']['Id']
    archive = directory / f"snapshot-{saved['NodeSnapshots'][1]['NodeGroupId']}.rdb"
    original = archive.read_bytes()
    try:
        archive.write_bytes(original[:-1])
        failure('CacheRuntimeError', api.copy_snapshot, **request)
        assert s3.list_objects_v2(Bucket='cluster-export')['KeyCount'] == 0
    finally:
        archive.write_bytes(original)

    existing = s3.put_object(Bucket='cluster-export', Key='exported-0002.rdb', Body=b'keep existing object')
    failure('SnapshotAlreadyExistsFault', api.copy_snapshot, **request)
    assert [o['Key'] for o in s3.list_objects_v2(Bucket='cluster-export')['Contents']] == ['exported-0002.rdb']
    assert s3.get_object(Bucket='cluster-export', Key='exported-0002.rdb')['Body'].read() == b'keep existing object'
    versions = s3.list_object_versions(Bucket='cluster-export')['Versions']
    assert len(versions) == 1 and versions[0]['VersionId'] == existing['VersionId']
    s3.delete_object(Bucket='cluster-export', Key='exported-0002.rdb', VersionId=existing['VersionId'])

    with sqlite3.connect(streams['state']) as db:
        db.execute("""CREATE TRIGGER reject_second_export BEFORE INSERT ON s3_objects
                      WHEN NEW.bucket='cluster-export' AND NEW.key='exported-0002.rdb'
                      BEGIN SELECT RAISE(FAIL,'injected second export write failure'); END""")
    try:
        failure('InvalidParameterValue', api.copy_snapshot, **request)
        assert s3.list_objects_v2(Bucket='cluster-export')['KeyCount'] == 0
        assert not s3.list_object_versions(Bucket='cluster-export').get('Versions')
        assert snapshot(api, 'saved')['SnapshotStatus'] == 'available'
        assert [s['SnapshotName'] for s in api.describe_snapshots()['Snapshots']] == ['saved']
    finally:
        with sqlite3.connect(streams['state']) as db:
            db.execute('DROP TRIGGER reject_second_export')

    api.copy_snapshot(**request)
    assert [o['Key'] for o in s3.list_objects_v2(Bucket='cluster-export')['Contents']] == [
        'exported-0001.rdb', 'exported-0002.rdb']
    for key in ['exported-0001.rdb', 'exported-0002.rdb']:
        assert s3.get_object(Bucket='cluster-export', Key=key)['Body'].read().startswith((b'REDIS', b'VALKEY'))
    failure('SnapshotAlreadyExistsFault', api.copy_snapshot, **request)
    assert len(s3.list_object_versions(Bucket='cluster-export')['Versions']) == 2


@pytest.mark.parametrize('streams', ['cluster'], indirect=True)
def test_concurrent_snapshot_exports_have_one_winner(streams):
    api = streams['api']
    s3 = client(api.meta.endpoint_url, 's3')
    api.create_snapshot(SnapshotName='saved', ReplicationGroupId='streams')
    assert len(snapshot(api, 'saved')['NodeSnapshots']) == 2
    s3.create_bucket(Bucket='concurrent-export')
    s3.put_bucket_versioning(Bucket='concurrent-export', VersioningConfiguration={'Status': 'Enabled'})
    barrier = Barrier(2)

    def export():
        barrier.wait(timeout=10)
        try:
            api.copy_snapshot(SourceSnapshotName='saved', TargetSnapshotName='exported', TargetBucket='concurrent-export')
            return 'success'
        except ClientError as error:
            return error.response['Error']['Code']

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(export) for _ in range(2)]
        assert sorted(f.result(timeout=30) for f in futures) == ['SnapshotAlreadyExistsFault', 'success']
    versions = s3.list_object_versions(Bucket='concurrent-export')['Versions']
    assert sorted(v['Key'] for v in versions) == ['exported-0001.rdb', 'exported-0002.rdb']
    assert all(v['IsLatest'] for v in versions)
