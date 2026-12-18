"""Storage classes and version-specific archive restoration use native S3 state."""
import datetime
import json
import sqlite3
from email.utils import parsedate_to_datetime

import pytest
import requests
from botocore.exceptions import ClientError

from test_s3_bucket_acl import rejected
from test_sns import client
from test_logs_cli import cli
from test_discovered_logs import services


@pytest.mark.parametrize('storage', ['STANDARD','STANDARD_IA','ONEZONE_IA','INTELLIGENT_TIERING','GLACIER_IR','REDUCED_REDUNDANCY','OUTPOSTS','SNOW','EXPRESS_ONEZONE'])
def test_active_storage_classes_survive_upload_copy_multipart_and_restart(emulator,storage):
    process, endpoint, _ = emulator(); api=client(endpoint,'s3'); api.create_bucket(Bucket='storage-bucket')
    api.put_object(Bucket='storage-bucket',Key='direct',Body=b'data',StorageClass=storage,Metadata={'keep':'yes'})
    assert api.head_object(Bucket='storage-bucket',Key='direct').get('StorageClass','STANDARD')==storage
    assert api.get_object_attributes(Bucket='storage-bucket',Key='direct',ObjectAttributes=['StorageClass'])['StorageClass']==storage
    api.copy_object(Bucket='storage-bucket',Key='copy',CopySource='storage-bucket/direct',MetadataDirective='REPLACE',Metadata={'new':'yes'})
    assert api.head_object(Bucket='storage-bucket',Key='copy').get('StorageClass','STANDARD')==storage
    api.copy_object(Bucket='storage-bucket',Key='reset',CopySource='storage-bucket/direct',StorageClass='STANDARD')
    assert api.head_object(Bucket='storage-bucket',Key='reset').get('StorageClass','STANDARD')=='STANDARD'
    upload=api.create_multipart_upload(Bucket='storage-bucket',Key='multipart',StorageClass=storage)['UploadId']
    part=api.upload_part(Bucket='storage-bucket',Key='multipart',UploadId=upload,PartNumber=1,Body=b'multipart')
    assert api.list_multipart_uploads(Bucket='storage-bucket')['Uploads'][0]['StorageClass']==storage
    assert api.list_parts(Bucket='storage-bucket',Key='multipart',UploadId=upload)['StorageClass']==storage
    process.kill();process.wait(timeout=10);emulator()
    api.complete_multipart_upload(Bucket='storage-bucket',Key='multipart',UploadId=upload,MultipartUpload={'Parts':[{'PartNumber':1,'ETag':part['ETag']}]})
    expected={'direct':storage,'copy':storage,'reset':'STANDARD','multipart':storage}
    for operation in [api.list_objects,api.list_objects_v2]:
        assert {item['Key']:item['StorageClass'] for item in operation(Bucket='storage-bucket')['Contents']}==expected
    assert {item['Key']:item['StorageClass'] for item in api.list_object_versions(Bucket='storage-bucket')['Versions']}==expected
    assert api.get_object(Bucket='storage-bucket',Key='multipart')['Body'].read()==b'multipart'
    assert api.get_object(Bucket='storage-bucket',Key='copy')['Metadata']=={'new':'yes'}


@pytest.mark.parametrize('storage',['GLACIER','DEEP_ARCHIVE'])
def test_archive_restore_versions_expiry_copy_and_restart(emulator,storage):
    process, endpoint, database=emulator();api=client(endpoint,'s3');api.create_bucket(Bucket='archive-bucket')
    api.put_bucket_versioning(Bucket='archive-bucket',VersioningConfiguration={'Status':'Enabled'})
    versions=[api.put_object(Bucket='archive-bucket',Key='data',Body=value,StorageClass=storage)['VersionId'] for value in [b'older',b'newer']]
    old=dict(Bucket='archive-bucket',Key='data',VersionId=versions[0]); current=dict(Bucket='archive-bucket',Key='data')
    for request in [old,current]:
        assert 'Restore' not in api.head_object(**request)
        for extra in [{},{'Range':'bytes=0-1'},{'PartNumber':1}]: rejected('InvalidObjectState',api.get_object,**request,**extra)
    rejected('InvalidObjectState',api.copy_object,Bucket='archive-bucket',Key='copy',CopySource={'Bucket':'archive-bucket','Key':'data','VersionId':versions[0]})
    assert api.get_object_attributes(**old,ObjectAttributes=['StorageClass'])['StorageClass']==storage
    assert api.get_object_acl(**old)['Grants']
    assert api.restore_object(**old,RestoreRequest={'Days':1,'GlacierJobParameters':{'Tier':'Standard'}})['ResponseMetadata']['HTTPStatusCode']==202
    head=api.head_object(**old);expiry=parsedate_to_datetime(head['Restore'].split('expiry-date="')[1].rstrip('"'))
    assert expiry.hour==expiry.minute==expiry.second==0 and expiry>datetime.datetime.now(datetime.timezone.utc)
    assert head['StorageClass']==storage and api.get_object(**old,Range='bytes=1-3')['Body'].read()==b'lde'
    rejected('InvalidObjectState',api.get_object,**current)
    for operation,key in [(api.list_objects,'Contents'),(api.list_objects_v2,'Contents'),(api.list_object_versions,'Versions')]:
        result=operation(Bucket='archive-bucket',OptionalObjectAttributes=['RestoreStatus'])[key]
        restored=[row for row in result if 'RestoreStatus' in row]
        assert len(restored)==(1 if key=='Versions' else 0)
        if restored: assert restored[0]['RestoreStatus']=={'IsRestoreInProgress':False,'RestoreExpiryDate':expiry}
        assert all('RestoreStatus' not in row for row in operation(Bucket='archive-bucket')[key])
    assert api.restore_object(**old,RestoreRequest={'Days':3})['ResponseMetadata']['HTTPStatusCode']==200
    process.kill();process.wait(timeout=10);emulator()
    assert api.get_object(**old)['Body'].read()==b'older'
    api.copy_object(Bucket='archive-bucket',Key='copy',CopySource={'Bucket':'archive-bucket','Key':'data','VersionId':versions[0]},StorageClass='STANDARD')
    assert 'Restore' not in api.head_object(Bucket='archive-bucket',Key='copy')
    assert api.get_object(Bucket='archive-bucket',Key='copy')['Body'].read()==b'older'
    # Copying into an archive class creates a fresh, unrestored version.
    api.copy_object(Bucket='archive-bucket',Key='archive-copy',CopySource={'Bucket':'archive-bucket','Key':'data','VersionId':versions[0]})
    rejected('InvalidObjectState',api.get_object,Bucket='archive-bucket',Key='archive-copy')
    with sqlite3.connect(database) as db: db.execute('UPDATE s3_objects SET restored_until=0 WHERE version=?',[versions[0]])
    assert 'Restore' not in api.head_object(**old)
    rejected('InvalidObjectState',api.get_object,**old)
    assert api.restore_object(**old,RestoreRequest={'Days':1})['ResponseMetadata']['HTTPStatusCode']==202
    cli(endpoint,'s3api','restore-object','--bucket','archive-bucket','--key','data','--restore-request','{"Days":1}')
    assert api.get_object(**current)['Body'].read()==b'newer'
    marker=api.delete_object(**current)['VersionId']
    rejected('NoSuchKey',api.restore_object,**current,RestoreRequest={'Days':1})
    rejected('MethodNotAllowed',api.restore_object,**current,VersionId=marker,RestoreRequest={'Days':1})


def test_restore_validation_and_failed_writes_preserve_metadata(emulator):
    _, endpoint, database=emulator();api=client(endpoint,'s3');api.create_bucket(Bucket='archive-bucket')
    api.put_object(Bucket='archive-bucket',Key='data',Body=b'archive',StorageClass='DEEP_ARCHIVE')
    target=dict(Bucket='archive-bucket',Key='data')
    for body in ['<RestoreRequest/>','<RestoreRequest><Days>0</Days></RestoreRequest>',
                 '<RestoreRequest><Days>-1</Days></RestoreRequest>','<RestoreRequest><Days>2147483648</Days></RestoreRequest>',
                 '<RestoreRequest><Days>1</Days><Days>2</Days></RestoreRequest>',
                 '<RestoreRequest><Days>1</Days><GlacierJobParameters/></RestoreRequest>',
                 '<RestoreRequest><Days>1</Days><Tier>invalid</Tier></RestoreRequest>',
                 '<RestoreRequest><Days>1</Days><Description><Bad/></Description></RestoreRequest>',
                 '<RestoreRequest><Days>1</Days><Unknown>value</Unknown></RestoreRequest>']:
        response=requests.post(endpoint+'/archive-bucket/data?restore',data=body,timeout=5)
        assert response.status_code==400 and 'MalformedXML' in response.text
    rejected('InvalidArgument',api.restore_object,**target,RestoreRequest={'Days':1,'GlacierJobParameters':{'Tier':'Expedited'}})
    rejected('NoSuchVersion',api.restore_object,**target,VersionId='missing',RestoreRequest={'Days':1})
    rejected('AccessDenied',client(endpoint,'s3',account='111122223333').restore_object,**target,RestoreRequest={'Days':1})
    rejected('AccessDenied',api.restore_object,**target,ExpectedBucketOwner='111122223333',RestoreRequest={'Days':1})
    with sqlite3.connect(database) as db:
        before=db.execute('SELECT body,headers,etag,modified,acl,tags FROM s3_objects').fetchall()
        db.execute("CREATE TRIGGER fail_restore BEFORE UPDATE OF restored_until ON s3_objects BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    rejected('InternalError',api.restore_object,**target,RestoreRequest={'Days':1})
    assert 'Restore' not in api.head_object(**target)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_restore')
    api.restore_object(**target,RestoreRequest={'Days':1,'GlacierJobParameters':{'Tier':'Bulk'}})
    with sqlite3.connect(database) as db: assert db.execute('SELECT body,headers,etag,modified,acl,tags FROM s3_objects').fetchall()==before
    api.put_object(**target,Body=b'new active data')
    assert 'Restore' not in api.head_object(**target)
    rejected('ObjectAlreadyInActiveTierError',api.restore_object,**target,RestoreRequest={'Days':1})
    rejected('InvalidStorageClass',api.put_object,**target,Body=b'wrong',StorageClass='INVALID')
    rejected('InvalidStorageClass',api.create_multipart_upload,**target,StorageClass='INVALID')
    rejected('InvalidStorageClass',api.copy_object,**target,CopySource='archive-bucket/data',StorageClass='INVALID')
    assert api.get_object(**target)['Body'].read()==b'new active data'


def test_legacy_storage_state_upgrade_preserves_objects_and_unfinished_uploads(emulator):
    process,endpoint,database=emulator();api=client(endpoint,'s3');api.create_bucket(Bucket='storage-bucket')
    api.put_object(Bucket='storage-bucket',Key='data',Body=b'old data')
    upload=api.create_multipart_upload(Bucket='storage-bucket',Key='pending')['UploadId']
    part=api.upload_part(Bucket='storage-bucket',Key='pending',UploadId=upload,PartNumber=1,Body=b'part')
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('DROP INDEX s3_restore_expiry')
        db.execute('ALTER TABLE s3_objects DROP COLUMN restored_until')
    emulator()
    assert api.get_object(Bucket='storage-bucket',Key='data')['Body'].read()==b'old data'
    api.complete_multipart_upload(Bucket='storage-bucket',Key='pending',UploadId=upload,MultipartUpload={'Parts':[{'PartNumber':1,'ETag':part['ETag']}]})
    assert all(row['StorageClass']=='STANDARD' for row in api.list_objects_v2(Bucket='storage-bucket')['Contents'])


def test_archive_restore_metadata_works_without_independent_kms(services):
    kp,endpoint,_=services('kms');kms=client(endpoint,'kms');key=kms.create_key()['KeyMetadata']['Arn']
    _,endpoint,database=services('s3');api=client(endpoint,'s3');api.create_bucket(Bucket='archive-bucket')
    target=dict(Bucket='archive-bucket',Key='encrypted')
    api.put_object(**target,Body=b'protected',StorageClass='GLACIER',ServerSideEncryption='aws:kms',SSEKMSKeyId=key)
    kp.kill();kp.wait(timeout=10)
    rejected('InvalidObjectState',api.get_object,**target)
    assert api.head_object(**target)['StorageClass']=='GLACIER'
    api.restore_object(**target,RestoreRequest={'Days':1})
    assert 'Restore' in api.head_object(**target)
    with pytest.raises(ClientError):api.get_object(**target)
    services('kms')
    assert api.get_object(**target)['Body'].read()==b'protected'
    with sqlite3.connect(database) as db: assert db.execute('SELECT body FROM s3_objects').fetchone()[0]!=b'protected'


@pytest.mark.parametrize('storage',['GLACIER','DEEP_ARCHIVE'])
def test_archived_multipart_and_part_copy_require_restore_without_losing_parts(emulator,storage):
    _,endpoint,database=emulator();api=client(endpoint,'s3');api.create_bucket(Bucket='archive-bucket')
    target=dict(Bucket='archive-bucket',Key='source')
    upload=api.create_multipart_upload(**target,StorageClass=storage)['UploadId']
    part=api.upload_part(**target,UploadId=upload,PartNumber=1,Body=b'archived multipart')
    api.complete_multipart_upload(**target,UploadId=upload,MultipartUpload={'Parts':[{'PartNumber':1,'ETag':part['ETag']}]})
    rejected('InvalidObjectState',api.get_object,**target,PartNumber=1)
    destination=dict(Bucket='archive-bucket',Key='copied')
    upload=api.create_multipart_upload(**destination)['UploadId']
    previous=api.upload_part(**destination,UploadId=upload,PartNumber=1,Body=b'preserve me')
    rejected('InvalidObjectState',api.upload_part_copy,**destination,UploadId=upload,PartNumber=1,CopySource='archive-bucket/source')
    assert api.list_parts(**destination,UploadId=upload)['Parts'][0]['ETag']==previous['ETag']
    api.restore_object(**target,RestoreRequest={'Days':1})
    assert api.get_object(**target,PartNumber=1)['Body'].read()==b'archived multipart'
    copied=api.upload_part_copy(**destination,UploadId=upload,PartNumber=1,CopySource='archive-bucket/source')['CopyPartResult']
    api.complete_multipart_upload(**destination,UploadId=upload,MultipartUpload={'Parts':[{'PartNumber':1,'ETag':copied['ETag']}]})
    assert api.get_object(**destination)['Body'].read()==b'archived multipart'
    assert 'Restore' not in api.head_object(**destination)
