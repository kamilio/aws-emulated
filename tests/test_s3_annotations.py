import base64
import hashlib
import sqlite3

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError


def client(endpoint):
    return boto3.client('s3',endpoint_url=endpoint,region_name='us-east-1',aws_access_key_id='test',aws_secret_access_key='test',config=Config(s3={'addressing_style':'path'},retries={'max_attempts':0},request_checksum_calculation='when_required',response_checksum_validation='when_required'))


def test_annotations_versioning_copy_delete_restart_and_utf8(emulator):
    process,endpoint,database=emulator();api=client(endpoint);bucket='annotations'
    api.create_bucket(Bucket=bucket)
    first=api.put_object(Bucket=bucket,Key='object',Body=b'original')
    request=dict(Bucket=bucket,Key='object',AnnotationName='分析_result')
    payload='{"label":"café"}'.encode()
    written=api.put_object_annotation(**request,AnnotationPayload=payload,ObjectIfMatch=first['ETag'],ChecksumAlgorithm='SHA256')
    assert written['AnnotationName']=='分析_result' and written['Key']=='object'
    assert written['ObjectVersionId']=='null' and written['ChecksumSHA256']==base64.b64encode(hashlib.sha256(payload).digest()).decode()
    assert api.head_object(Bucket=bucket,Key='object')['ETag']==first['ETag']
    read=api.get_object_annotation(**request,ChecksumMode='ENABLED')
    assert read['AnnotationPayload'].read()==payload and read['ETag']==written['ETag']
    assert read['ServerSideEncryption']=='AES256' and read['ContentLength']==len(payload)
    with pytest.raises(ClientError) as error:api.put_object_annotation(**request,AnnotationPayload=b'\xff')
    assert error.value.response['ResponseMetadata']['HTTPStatusCode']==415
    with pytest.raises(ClientError):api.put_object_annotation(**request,AnnotationPayload=b'new',ObjectIfMatch='"wrong"')
    with pytest.raises(ClientError):api.delete_object_annotation(**request,ObjectIfMatch='"wrong"')
    api.copy_object(Bucket=bucket,Key='copied',CopySource={'Bucket':bucket,'Key':'object'})
    assert api.get_object_annotation(**{**request,'Key':'copied'})['AnnotationPayload'].read()==payload
    api.copy_object(Bucket=bucket,Key='excluded',CopySource={'Bucket':bucket,'Key':'object'},AnnotationDirective='EXCLUDE')
    assert api.list_object_annotations(Bucket=bucket,Key='excluded')['Annotations']==[]
    api.copy_object(Bucket=bucket,Key='object',CopySource={'Bucket':bucket,'Key':'object'},MetadataDirective='REPLACE',Metadata={'new':'value'})
    assert api.get_object_annotation(**request)['AnnotationPayload'].read()==payload
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_annotation_copy BEFORE INSERT ON s3_annotations BEGIN SELECT RAISE(ABORT,'copy failure'); END")
    with pytest.raises(ClientError):api.copy_object(Bucket=bucket,Key='object',CopySource={'Bucket':bucket,'Key':'object'},MetadataDirective='REPLACE',Metadata={'new':'rollback'})
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_annotation_copy')
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='s3_annotation_copy'").fetchall()
    assert api.get_object_annotation(**request)['AnnotationPayload'].read()==payload
    assert api.head_object(Bucket=bucket,Key='object')['Metadata']=={'new':'value'}
    api.put_bucket_versioning(Bucket=bucket,VersioningConfiguration={'Status':'Enabled'})
    version=api.put_object(Bucket=bucket,Key='object',Body=b'new')['VersionId']
    assert api.list_object_annotations(Bucket=bucket,Key='object')['Annotations']==[]
    assert api.get_object_annotation(**request,VersionId='null')['AnnotationPayload'].read()==payload
    api.put_object_annotation(**request,AnnotationPayload=b'new annotation',VersionId=version)
    marker=api.delete_object(Bucket=bucket,Key='object')['VersionId']
    with pytest.raises(ClientError):api.get_object_annotation(**request)
    assert api.get_object_annotation(**request,VersionId=version)['AnnotationPayload'].read()==b'new annotation'
    process.kill();process.wait(timeout=15);emulator()
    assert api.get_object_annotation(**request,VersionId='null')['AnnotationPayload'].read()==payload
    api.delete_object(Bucket=bucket,Key='object',VersionId=version)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM s3_annotations a LEFT JOIN s3_objects o ON a.object_id=o.id WHERE o.id IS NULL').fetchone()[0]==0
    api.delete_object(Bucket=bucket,Key='object',VersionId=marker)
    api.delete_object_annotation(**request,VersionId='null')
    with pytest.raises(ClientError):api.get_object_annotation(**request,VersionId='null')
    api.put_object(Bucket=bucket,Key='copied',Body=b'overwrite')
    assert api.list_object_annotations(Bucket=bucket,Key='copied')['Annotations']==[]


def test_annotation_names_quota_checksum_and_keyset_pagination(emulator):
    _,endpoint,_=emulator();api=client(endpoint);bucket='annotations'
    api.create_bucket(Bucket=bucket)
    api.put_object(Bucket=bucket,Key='object',Body=b'parent')
    request=dict(Bucket=bucket,Key='object')
    for name in ['awsReserved','S3reserved','space name','a/b','x'*513]:
        with pytest.raises(ClientError):api.put_object_annotation(**request,AnnotationName=name,AnnotationPayload=b'payload')
    for payload in [b'',b'x'*(1024*1024+1)]:
        with pytest.raises(ClientError):api.put_object_annotation(**request,AnnotationName='bad',AnnotationPayload=payload)
    with pytest.raises(ClientError):api.put_object_annotation(**request,AnnotationName='bad',AnnotationPayload=b'body',ChecksumSHA256=base64.b64encode(b'\x00'*32).decode())
    for algorithm in ['CRC32','CRC32C','CRC64NVME','SHA1','SHA256','SHA512','MD5','XXHASH64','XXHASH3','XXHASH128']:
        def checksum_header(request, **kwargs):
            request.headers['x-amz-sdk-checksum-algorithm']=algorithm
        api.meta.events.register('before-sign.s3.PutObjectAnnotation',checksum_header)
        try:
            put=api.put_object_annotation(**request,AnnotationName=algorithm,AnnotationPayload=b'body')
        finally:
            api.meta.events.unregister('before-sign.s3.PutObjectAnnotation',checksum_header)
        got=api.get_object_annotation(**request,AnnotationName=algorithm,ChecksumMode='ENABLED')
        assert got['AnnotationPayload'].read()==b'body'
        assert got['Checksum'+algorithm]==put['Checksum'+algorithm]
    for i in range(990):api.put_object_annotation(**request,AnnotationName=f'item-{i:04}',AnnotationPayload=b'x')
    with pytest.raises(ClientError) as error:api.put_object_annotation(**request,AnnotationName='overflow',AnnotationPayload=b'x')
    assert error.value.response['Error']['Code']=='TooManyAnnotations'
    api.put_object_annotation(**request,AnnotationName='item-0000',AnnotationPayload=b'updated')
    page=api.list_object_annotations(**request,AnnotationPrefix='item-',MaxAnnotationResults=2)
    assert page['AnnotationCount']==2 and [v['AnnotationName'] for v in page['Annotations']]==['item-0000','item-0001']
    api.delete_object_annotation(**request,AnnotationName='item-0001')
    next_page=api.list_object_annotations(**request,AnnotationPrefix='item-',MaxAnnotationResults=1,ContinuationToken=page['NextContinuationToken'])
    assert next_page['Annotations'][0]['AnnotationName']=='item-0002'
    with pytest.raises(ClientError):api.list_object_annotations(**request,AnnotationPrefix='other',ContinuationToken=page['NextContinuationToken'])
    api.put_object_annotation(**request,AnnotationName='overflow',AnnotationPayload=b'x')
