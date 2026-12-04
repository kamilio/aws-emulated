"""Version-specific ACLs preserve payloads and validate every upload path."""
import copy
import json
import sqlite3

import pytest
import requests
from botocore.exceptions import ClientError

from test_s3_bucket_acl import GROUP, DELIVERY, ownership, rejected
from test_sns import client
from test_logs_cli import cli
from test_discovered_logs import services


def acl(api, bucket='object-acl', key='data', **kwargs):
    value = api.get_object_acl(Bucket=bucket, Key=key, **kwargs)
    return {k:value[k] for k in ['Owner', 'Grants']}


def test_version_acl_updates_preserve_data_metadata_and_atomicity(emulator):
    process, endpoint, database = emulator(); api = client(endpoint, 's3')
    api.create_bucket(Bucket='object-acl', ObjectOwnership='ObjectWriter')
    api.put_bucket_versioning(Bucket='object-acl', VersioningConfiguration={'Status':'Enabled'})
    old = api.put_object(Bucket='object-acl', Key='data', Body=b'old', ACL='public-read')['VersionId']
    new = api.put_object(Bucket='object-acl', Key='data', Body=b'new', Metadata={'keep':'yes'}, Tagging='keep=yes')['VersionId']
    original = acl(api); desired = copy.deepcopy(original)
    desired['Grants'].append({'Grantee':{'Type':'CanonicalUser','ID':DELIVERY},'Permission':'READ_ACP'})
    with sqlite3.connect(database) as db:
        before = db.execute('SELECT version,body,modified,etag,headers,tags FROM s3_objects ORDER BY id').fetchall()
    api.put_object_acl(Bucket='object-acl', Key='data', VersionId=old, AccessControlPolicy=desired)
    assert acl(api, VersionId=old) == desired and acl(api) == original
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT version,body,modified,etag,headers,tags FROM s3_objects ORDER BY id').fetchall() == before
        db.execute("CREATE TRIGGER fail_acl BEFORE UPDATE OF acl ON s3_objects BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    rejected('InternalError', api.put_object_acl, Bucket='object-acl', Key='data', VersionId=old, ACL='private')
    assert acl(api, VersionId=old) == desired
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_acl')
    process.kill(); process.wait(timeout=10); emulator()
    assert acl(api, VersionId=old) == desired
    assert json.loads(cli(endpoint, 's3api', 'get-object-acl', '--bucket', 'object-acl', '--key', 'data', '--version-id', old))['Grants'] == desired['Grants']
    assert api.get_object(Bucket='object-acl', Key='data', VersionId=old)['Body'].read() == b'old'
    assert api.get_object(Bucket='object-acl', Key='data')['Body'].read() == b'new'
    rejected('AccessDenied', api.put_object_acl, Bucket='object-acl', Key='data', ExpectedBucketOwner='111122223333', ACL='private')
    rejected('AccessDenied', client(endpoint,'s3',account='111122223333').get_object_acl, Bucket='object-acl', Key='data')
    rejected('NoSuchVersion', api.get_object_acl, Bucket='object-acl', Key='data', VersionId='absent')
    rejected('NoSuchKey', api.put_object_acl, Bucket='object-acl', Key='absent', ACL='private')
    marker = api.delete_object(Bucket='object-acl', Key='data')['VersionId']
    for operation in [api.get_object_acl, api.put_object_acl]:
        extra = {'ACL':'private'} if operation == api.put_object_acl else {}
        rejected('NoSuchKey', operation, Bucket='object-acl', Key='data', **extra)
        rejected('MethodNotAllowed', operation, Bucket='object-acl', Key='data', VersionId=marker, **extra)
    assert acl(api, VersionId=old) == desired
    api.delete_object(Bucket='object-acl',Key='data',VersionId=marker)
    assert acl(api) == original
    assert new != old


@pytest.mark.parametrize('canned,expected', [
    ('private',[]), ('bucket-owner-read',[]), ('bucket-owner-full-control',[]), ('aws-exec-read',[]),
    ('public-read',[('global/AllUsers','READ')]),
    ('public-read-write',[('global/AllUsers','READ'),('global/AllUsers','WRITE')]),
    ('authenticated-read',[('global/AuthenticatedUsers','READ')]),
    ('log-delivery-write',[('s3/LogDelivery','WRITE'),('s3/LogDelivery','READ_ACP')]),
])
def test_canned_acls_apply_to_uploads_and_updates(emulator, canned, expected):
    _, endpoint, _ = emulator(); api = client(endpoint,'s3')
    api.create_bucket(Bucket='object-acl',ObjectOwnership='ObjectWriter')
    api.put_object(Bucket='object-acl',Key='data',Body=b'payload',ACL=canned)
    initial = acl(api); owner = initial['Owner']['ID']
    assert initial['Grants'] == [{'Grantee':{'Type':'CanonicalUser','ID':owner},'Permission':'FULL_CONTROL'}] + [
        {'Grantee':{'Type':'Group','URI':GROUP+uri},'Permission':permission} for uri,permission in expected]
    api.put_object_acl(Bucket='object-acl',Key='data',ACL='private')
    api.put_object_acl(Bucket='object-acl',Key='data',ACL=canned)
    assert acl(api) == initial


def test_ownership_public_access_and_invalid_requests_preserve_objects(emulator):
    _, endpoint, database = emulator(); api = client(endpoint,'s3')
    api.create_bucket(Bucket='object-acl')
    for extra in [{}, {'ACL':'private'}, {'ACL':'bucket-owner-full-control'}, {'GrantFullControl':'id="000000000000"'}]:
        api.put_object(Bucket='object-acl',Key='data',Body=b'original',**extra)
    for extra in [{'ACL':'public-read'},{'ACL':'aws-exec-read'},{'GrantRead':'id="000000000000"'}]:
        rejected('AccessControlListNotSupported',api.put_object,Bucket='object-acl',Key='data',Body=b'wrong',**extra)
        rejected('AccessControlListNotSupported',api.create_multipart_upload,Bucket='object-acl',Key='multipart',**extra)
    rejected('AccessControlListNotSupported',api.put_object_acl,Bucket='object-acl',Key='data',ACL='private')
    ownership(api,'object-acl','ObjectWriter')
    api.put_object_acl(Bucket='object-acl',Key='data',ACL='public-read'); saved = acl(api)
    ownership(api,'object-acl','BucketOwnerEnforced'); assert len(acl(api)['Grants']) == 1
    ownership(api,'object-acl','ObjectWriter'); assert acl(api) == saved
    api.put_public_access_block(Bucket='object-acl',PublicAccessBlockConfiguration={'BlockPublicAcls':True})
    rejected('AccessDenied',api.put_object,Bucket='object-acl',Key='data',Body=b'wrong',ACL='public-read')
    rejected('AccessDenied',api.copy_object,Bucket='object-acl',Key='copy',CopySource='object-acl/data',ACL='public-read')
    rejected('AccessDenied',api.put_object_acl,Bucket='object-acl',Key='data',ACL='authenticated-read')
    rejected('InvalidRequest',api.put_object_acl,Bucket='object-acl',Key='data',ACL='private',GrantRead=f'id="{DELIVERY}"')
    wrong = copy.deepcopy(saved); wrong['Owner']['ID'] = 'wrong-owner'
    rejected('InvalidArgument',api.put_object_acl,Bucket='object-acl',Key='data',AccessControlPolicy=wrong)
    response=requests.put(endpoint+'/object-acl/data?acl',data='<AccessControlPolicy/>',timeout=5)
    assert response.status_code == 400 and 'MalformedXML' in response.text
    response=requests.delete(endpoint+'/object-acl/data?acl',timeout=5)
    assert response.status_code == 501
    assert acl(api) == saved and api.get_object(Bucket='object-acl',Key='data')['Body'].read() == b'original'
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM s3_uploads').fetchone()[0] == 0
        assert db.execute('SELECT count(*) FROM s3_objects').fetchone()[0] == 1


def test_copy_resets_acl_and_keeps_requested_acl_with_copied_metadata(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint,'s3')
    api.create_bucket(Bucket='object-acl',ObjectOwnership='ObjectWriter')
    api.put_object(Bucket='object-acl',Key='data',Body=b'original',ACL='public-read',Metadata={'keep':'yes'})
    api.copy_object(Bucket='object-acl',Key='private',CopySource='object-acl/data')
    assert len(acl(api,key='private')['Grants']) == 1
    api.copy_object(Bucket='object-acl',Key='granted',CopySource='object-acl/data',GrantRead=f'id="{DELIVERY}"')
    assert acl(api,key='granted')['Grants'][-1]['Grantee']['ID'] == DELIVERY
    result = api.get_object(Bucket='object-acl',Key='granted')
    assert result['Metadata'] == {'keep':'yes'} and result['Body'].read() == b'original'
    assert not any('acl' in name or 'grant' in name for name in result['ResponseMetadata']['HTTPHeaders'])
    api.copy_object(Bucket='object-acl',Key='private',CopySource='object-acl/data',MetadataDirective='REPLACE',Metadata={'new':'yes'},ACL='authenticated-read')
    assert acl(api,key='private')['Grants'][-1]['Grantee']['URI'] == GROUP+'global/AuthenticatedUsers'


@pytest.mark.parametrize('setting', ['ownership','block'])
def test_multipart_rechecks_original_acl_after_restart_and_failed_completion(emulator,setting):
    process, endpoint, database = emulator(); api = client(endpoint,'s3')
    api.create_bucket(Bucket='object-acl',ObjectOwnership='ObjectWriter')
    upload = api.create_multipart_upload(Bucket='object-acl',Key='data',ACL='public-read',Metadata={'kept':'yes'})['UploadId']
    etag = api.upload_part(Bucket='object-acl',Key='data',UploadId=upload,PartNumber=1,Body=b'multipart')['ETag']
    complete = dict(Bucket='object-acl',Key='data',UploadId=upload,MultipartUpload={'Parts':[{'PartNumber':1,'ETag':etag}]})
    if setting == 'ownership': ownership(api,'object-acl','BucketOwnerEnforced')
    else: api.put_public_access_block(Bucket='object-acl',PublicAccessBlockConfiguration={'BlockPublicAcls':True})
    process.kill(); process.wait(timeout=10); emulator()
    rejected('AccessControlListNotSupported' if setting=='ownership' else 'AccessDenied',api.complete_multipart_upload,**complete)
    assert len(api.list_parts(Bucket='object-acl',Key='data',UploadId=upload)['Parts']) == 1
    rejected('NoSuchKey',api.get_object_acl,Bucket='object-acl',Key='data')
    ownership(api,'object-acl','ObjectWriter'); api.delete_public_access_block(Bucket='object-acl')
    api.complete_multipart_upload(**complete)
    assert acl(api)['Grants'][-1]['Grantee']['URI'] == GROUP+'global/AllUsers'
    result = api.get_object(Bucket='object-acl',Key='data')
    assert result['Body'].read() == b'multipart' and result['Metadata'] == {'kept':'yes'}
    assert not any('acl' in name or 'grant' in name for name in result['ResponseMetadata']['HTTPHeaders'])
    with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM s3_uploads').fetchone()[0] == 0


def test_legacy_objects_and_uploads_upgrade_without_rewriting_payloads(emulator):
    process, endpoint, database = emulator(); api = client(endpoint,'s3')
    api.create_bucket(Bucket='object-acl',ObjectOwnership='ObjectWriter')
    api.put_object(Bucket='object-acl',Key='data',Body=b'legacy')
    upload = api.create_multipart_upload(Bucket='object-acl',Key='pending')['UploadId']
    etag = api.upload_part(Bucket='object-acl',Key='pending',UploadId=upload,PartNumber=1,Body=b'old-upload')['ETag']
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('ALTER TABLE s3_objects DROP COLUMN acl')
    emulator()
    assert len(acl(api)['Grants']) == 1 and api.get_object(Bucket='object-acl',Key='data')['Body'].read() == b'legacy'
    api.complete_multipart_upload(Bucket='object-acl',Key='pending',UploadId=upload,MultipartUpload={'Parts':[{'PartNumber':1,'ETag':etag}]})
    assert len(acl(api,key='pending')['Grants']) == 1
    api.put_object_acl(Bucket='object-acl',Key='data',GrantRead=f'id="{DELIVERY}"')
    assert acl(api)['Grants'][-1]['Grantee']['ID'] == DELIVERY


def test_encrypted_object_acl_does_not_require_independent_kms(services):
    kp, endpoint, _ = services('kms'); kms = client(endpoint,'kms'); key = kms.create_key()['KeyMetadata']['Arn']
    _, endpoint, database = services('s3'); api = client(endpoint,'s3')
    api.create_bucket(Bucket='object-acl',ObjectOwnership='ObjectWriter')
    api.put_object(Bucket='object-acl',Key='data',Body=b'encrypted',ServerSideEncryption='aws:kms',SSEKMSKeyId=key)
    with sqlite3.connect(database) as db: before = db.execute('SELECT body,headers FROM s3_objects').fetchall()
    kp.kill(); kp.wait(timeout=10)
    api.put_object_acl(Bucket='object-acl',Key='data',ACL='public-read')
    assert acl(api)['Grants'][-1]['Grantee']['URI'] == GROUP+'global/AllUsers'
    with sqlite3.connect(database) as db: assert db.execute('SELECT body,headers FROM s3_objects').fetchall() == before
    with pytest.raises(ClientError): api.get_object(Bucket='object-acl',Key='data')
    services('kms')
    assert api.get_object(Bucket='object-acl',Key='data')['Body'].read() == b'encrypted'


@pytest.mark.parametrize('grant', ['read','write','read-acp','write-acp','full-control'])
def test_blank_acl_headers_and_mixed_representations_match_floci(emulator,grant):
    _, endpoint, _ = emulator(); api = client(endpoint,'s3')
    api.create_bucket(Bucket='object-acl',ObjectOwnership='ObjectWriter')
    api.put_object(Bucket='object-acl',Key='data',Body=b'original')
    headers = {'x-amz-acl':'public-read','x-amz-grant-'+grant:''}
    response = requests.put(endpoint+'/object-acl/data?acl',headers=headers,timeout=5)
    assert response.status_code == 200, response.text
    assert acl(api)['Grants'][-1]['Grantee']['URI'] == GROUP+'global/AllUsers'
    headers['x-amz-grant-'+grant] = 'id="000000000000"'
    for path in ['/object-acl/data?acl','/object-acl/data']:
        response = requests.put(endpoint+path,headers=headers,data=b'',timeout=5)
        assert response.status_code == 400 and 'Specifying both Canned ACLs and Header Grants is not allowed' in response.text
    assert api.get_object(Bucket='object-acl',Key='data')['Body'].read() == b'original'
    response = requests.put(endpoint+'/object-acl/data?acl',timeout=5)
    assert response.status_code == 200 and len(acl(api)['Grants']) == 1


def test_locked_null_version_acl_changes_do_not_remove_retention(emulator):
    import datetime
    _, endpoint, _ = emulator(); api = client(endpoint,'s3')
    api.create_bucket(Bucket='object-acl',ObjectOwnership='ObjectWriter')
    api.put_object(Bucket='object-acl',Key='data',Body=b'protected')
    api.put_bucket_versioning(Bucket='object-acl',VersioningConfiguration={'Status':'Enabled'})
    api.put_object(Bucket='object-acl',Key='data',Body=b'new version')
    api.put_object_acl(Bucket='object-acl',Key='data',VersionId='null',ACL='public-read')
    assert acl(api,VersionId='null')['Grants'][-1]['Grantee']['URI'] == GROUP+'global/AllUsers'
    assert len(acl(api)['Grants']) == 1
    api.put_object_lock_configuration(Bucket='object-acl',ObjectLockConfiguration={'ObjectLockEnabled':'Enabled'})
    api.put_object_retention(Bucket='object-acl',Key='data',VersionId='null',Retention={'Mode':'COMPLIANCE','RetainUntilDate':datetime.datetime.now(datetime.timezone.utc)+datetime.timedelta(days=1)})
    api.put_object_acl(Bucket='object-acl',Key='data',VersionId='null',ACL='private')
    rejected('AccessDenied',api.delete_object,Bucket='object-acl',Key='data',VersionId='null')
    assert len(acl(api,VersionId='null')['Grants']) == 1
    assert api.get_object(Bucket='object-acl',Key='data',VersionId='null')['Body'].read() == b'protected'
