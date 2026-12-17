import json
import os
from pathlib import Path
import sqlite3
import subprocess
import time
import uuid

import pytest
import redis
from botocore.exceptions import ClientError
from test_elasticache_streams import streams
from test_elasticache_serverless_snapshots import snapshot
from test_sns import client


def export(api,bucket,name='saved'):
    return api.export_serverless_cache_snapshot(ServerlessCacheSnapshotName=name,S3BucketName=bucket)['ServerlessCacheSnapshot']


def restore_rdb(data,directory):
    directory.mkdir()
    (directory/'dump.rdb').write_bytes(data)
    socket=Path('.work').resolve()/f'export-restore-{uuid.uuid4().hex[:12]}.sock'
    log=directory/'valkey.log'
    with log.open('wb') as output:
        process=subprocess.Popen([os.environ['AWS_MOCK_VALKEY_SERVER'],'--port','0','--unixsocket',str(socket),
            '--dir',str(directory),'--dbfilename','dump.rdb','--appendonly','no','--save',''],stdout=output,stderr=subprocess.STDOUT)
    connection=redis.Redis(unix_socket_path=str(socket),socket_timeout=3)
    try:
        deadline=time.monotonic()+10
        while True:
            assert process.poll() is None,log.read_text()
            try:
                if connection.ping():break
            except redis.ConnectionError:pass
            assert time.monotonic()<deadline,log.read_text()
            time.sleep(.03)
        yield connection
    finally:
        connection.close()
        process.terminate()
        try:process.wait(timeout=10)
        except subprocess.TimeoutExpired:process.kill();process.wait(timeout=5)
        socket.unlink(missing_ok=True)


@pytest.mark.parametrize('streams',['serverless'],indirect=True)
def test_export_rdb_restores_valkey_streams_and_survives_source_deletion(streams,tmp_path):
    api=streams['api'];source=streams['connect']();s3=client(api.meta.endpoint_url,'s3')
    s3.create_bucket(Bucket='serverless-export')
    s3.put_bucket_versioning(Bucket='serverless-export',VersioningConfiguration={'Status':'Enabled'})
    key='{jobs}:queue';source.xgroup_create(key,'workers',id='0',mkstream=True)
    message=source.xadd(key,{'payload':b'work\x00\xff'},id='123-0')
    source.xreadgroup('workers','lost-worker',{key:'>'})
    source.set('other:ttl',b'durable\x00',ex=300)
    api.create_serverless_cache_snapshot(ServerlessCacheName='streams',ServerlessCacheSnapshotName='saved')
    saved=snapshot(api,'saved')
    source.xadd(key,{'payload':'later'},id='124-0');source.set('other:later','excluded')
    result=export(api,'serverless-export')
    assert result['ARN']==saved['ARN'] and result['Status']=='available'
    listing=s3.list_objects_v2(Bucket='serverless-export')['Contents']
    assert [o['Key'] for o in listing]==['saved-0001.rdb']
    data=s3.get_object(Bucket='serverless-export',Key='saved-0001.rdb')['Body'].read()
    assert data.startswith((b'REDIS',b'VALKEY'))
    streams['process'].kill();streams['process'].wait(timeout=15);streams['process'],_,_=streams['restart']()
    export(api,'serverless-export')
    assert s3.get_object(Bucket='serverless-export',Key='saved-0001.rdb')['Body'].read()==data
    assert len(s3.list_object_versions(Bucket='serverless-export')['Versions'])==2
    api.delete_serverless_cache_snapshot(ServerlessCacheSnapshotName='saved')
    assert s3.get_object(Bucket='serverless-export',Key='saved-0001.rdb')['Body'].read()==data
    restored=restore_rdb(data,tmp_path/'restored')
    try:
        target=next(restored)
        assert target.get('other:ttl')==b'durable\x00' and 0<target.ttl('other:ttl')<=300
        assert target.get('other:later') is None
        assert target.xrange(key)==[(message,{b'payload':b'work\x00\xff'})]
        assert target.xpending(key,'workers')['pending']==1
        pending=target.xpending_range(key,'workers','-','+',10)
        assert pending[0]['consumer']==b'lost-worker' and pending[0]['message_id']==message
        claimed=target.xautoclaim(key,'workers','replacement',0,'0-0')
        assert claimed[1]==[(message,{b'payload':b'work\x00\xff'})]
        assert target.xack(key,'workers',message)==1
    finally:restored.close()


@pytest.mark.parametrize('streams',['serverless'],indirect=True)
def test_export_errors_scope_and_atomic_failure(streams):
    api=streams['api'];s3=client(api.meta.endpoint_url,'s3')
    streams['connect']().set('other:key','value')
    api.create_serverless_cache_snapshot(ServerlessCacheName='streams',ServerlessCacheSnapshotName='saved');snapshot(api,'saved')
    s3.create_bucket(Bucket='export-errors')
    with pytest.raises(ClientError,match='ServerlessCacheSnapshotNotFoundFault'):export(api,'export-errors','missing')
    with pytest.raises(api.exceptions.InvalidParameterValueException) as invalid:export(api,'missing-bucket')
    assert invalid.value.response['Error']['Code']=='InvalidParameterValue'
    with pytest.raises(api.exceptions.InvalidParameterValueException) as empty:export(api,'')
    assert empty.value.response['Error']['Code']=='InvalidParameterValue'
    for options in [{'account':'111111111111'},{'region':'us-west-2'}]:
        other=client(api.meta.endpoint_url,'elasticache',**options)
        with pytest.raises(ClientError,match='ServerlessCacheSnapshotNotFoundFault'):export(other,'export-errors')
    foreign=client(api.meta.endpoint_url,'s3',region='us-west-2')
    foreign.create_bucket(Bucket='wrong-region',CreateBucketConfiguration={'LocationConstraint':'us-west-2'})
    with pytest.raises(api.exceptions.InvalidParameterValueException):export(api,'wrong-region')
    with sqlite3.connect(streams['state']) as db:
        row=db.execute("SELECT name,document FROM elasticache_resources WHERE kind='snapshot' AND json_extract(document,'$.ServerlessCacheSnapshotName')='saved'").fetchone()
        doc=json.loads(row[1]);doc['SnapshotStatus']='exporting'
        db.execute("UPDATE elasticache_resources SET document=? WHERE kind='snapshot' AND name=?",(json.dumps(doc),row[0]))
    try:
        with pytest.raises(ClientError,match='InvalidServerlessCacheSnapshotStateFault'):export(api,'export-errors')
    finally:
        with sqlite3.connect(streams['state']) as db:db.execute("UPDATE elasticache_resources SET document=? WHERE kind='snapshot' AND name=?",(row[1],row[0]))
    doc=json.loads(row[1]);archive=next((streams['state'].with_suffix('.elasticache-secure')/doc['Local']['Id']).glob('*.rdb'))
    original=archive.read_bytes()
    try:
        archive.write_bytes(b'corrupted RDB')
        with pytest.raises(ClientError,match='CacheRuntimeError'):export(api,'export-errors')
        assert s3.list_objects_v2(Bucket='export-errors')['KeyCount']==0
    finally:archive.write_bytes(original)
    with sqlite3.connect(streams['state']) as db:
        db.execute("CREATE TRIGGER reject_export BEFORE INSERT ON s3_objects BEGIN SELECT RAISE(FAIL,'injected export failure'); END")
    try:
        with pytest.raises(api.exceptions.InvalidParameterValueException):export(api,'export-errors')
        assert s3.list_objects_v2(Bucket='export-errors')['KeyCount']==0
        assert snapshot(api,'saved')['Status']=='available'
    finally:
        with sqlite3.connect(streams['state']) as db:db.execute('DROP TRIGGER reject_export')
    export(api,'export-errors')
    assert s3.get_object(Bucket='export-errors',Key='saved-0001.rdb')['Body'].read()==original
