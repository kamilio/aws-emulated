import datetime
import json
import os
import sqlite3
import time

import pytest
import requests
from botocore.exceptions import ClientError
from test_sts import client


def future(days=1,seconds=0):return datetime.datetime.now(datetime.timezone.utc)+datetime.timedelta(days=days,seconds=seconds)


def rejected(call,code='AccessDenied',**kwargs):
    with pytest.raises(ClientError) as error:call(**kwargs)
    assert error.value.response['Error']['Code']==code,error.value.response


def locked(endpoint,name='locked-bucket',default=None):
    s3=client('s3',endpoint);s3.create_bucket(Bucket=name,ObjectLockEnabledForBucket=True)
    if default:s3.put_object_lock_configuration(Bucket=name,ObjectLockConfiguration={'ObjectLockEnabled':'Enabled','Rule':{'DefaultRetention':default}})
    return s3,name


def test_object_lock_enabling_existing_bucket_preserves_null_version_and_requires_versioning(emulator):
    _,endpoint,_=emulator();s3=client('s3',endpoint);bucket='existing-lock-bucket'
    s3.create_bucket(Bucket=bucket);s3.put_object(Bucket=bucket,Key='old',Body=b'original null version')
    rejected(s3.put_object_lock_configuration,code='InvalidBucketState',Bucket=bucket,ObjectLockConfiguration={'ObjectLockEnabled':'Enabled'})
    s3.put_bucket_versioning(Bucket=bucket,VersioningConfiguration={'Status':'Enabled'})
    s3.put_object_lock_configuration(Bucket=bucket,ObjectLockConfiguration={'ObjectLockEnabled':'Enabled'})
    assert s3.get_object_lock_configuration(Bucket=bucket)['ObjectLockConfiguration']=={'ObjectLockEnabled':'Enabled'}
    rejected(s3.put_bucket_versioning,code='InvalidBucketState',Bucket=bucket,VersioningConfiguration={'Status':'Suspended'})
    assert s3.get_bucket_versioning(Bucket=bucket)['Status']=='Enabled'
    s3.put_object_legal_hold(Bucket=bucket,Key='old',VersionId='null',LegalHold={'Status':'ON'})
    newer=s3.put_object(Bucket=bucket,Key='old',Body=b'new version')['VersionId']
    s3.delete_object(Bucket=bucket,Key='old',VersionId=newer)
    assert s3.get_object(Bucket=bucket,Key='old')['Body'].read()==b'original null version'
    assert s3.get_object_legal_hold(Bucket=bucket,Key='old',VersionId='null')['LegalHold']['Status']=='ON'
    rejected(s3.delete_object,Bucket=bucket,Key='old',VersionId='null',BypassGovernanceRetention=True)


def test_default_and_explicit_retention_apply_only_to_new_versions(emulator):
    _,endpoint,_=emulator();s3,bucket=locked(endpoint)
    assert s3.get_bucket_versioning(Bucket=bucket)['Status']=='Enabled'
    old=s3.put_object(Bucket=bucket,Key='document',Body=b'before default')['VersionId']
    assert s3.get_object_retention(Bucket=bucket,Key='document',VersionId=old).get('Retention',{})=={}
    s3.put_object_lock_configuration(Bucket=bucket,ObjectLockConfiguration={'ObjectLockEnabled':'Enabled','Rule':{'DefaultRetention':{'Mode':'GOVERNANCE','Days':2}}})
    new=s3.put_object(Bucket=bucket,Key='document',Body=b'protected')['VersionId']
    retained=s3.head_object(Bucket=bucket,Key='document',VersionId=new)
    assert retained['ObjectLockMode']=='GOVERNANCE'
    assert abs((retained['ObjectLockRetainUntilDate']-future(2)).total_seconds())<5
    assert 'ObjectLockMode' not in s3.head_object(Bucket=bucket,Key='document',VersionId=old)
    date=future(4)
    explicit=s3.put_object(Bucket=bucket,Key='explicit',Body=b'explicit',ObjectLockMode='COMPLIANCE',ObjectLockRetainUntilDate=date,ObjectLockLegalHoldStatus='ON')['VersionId']
    assert s3.get_object_retention(Bucket=bucket,Key='explicit',VersionId=explicit)['Retention']['Mode']=='COMPLIANCE'
    assert s3.get_object_legal_hold(Bucket=bucket,Key='explicit',VersionId=explicit)['LegalHold']=={'Status':'ON'}
    s3.put_object_lock_configuration(Bucket=bucket,ObjectLockConfiguration={'ObjectLockEnabled':'Enabled'})
    assert s3.head_object(Bucket=bucket,Key='document',VersionId=new)['ObjectLockMode']=='GOVERNANCE'
    assert 'VersionId' in s3.put_object(Bucket=bucket,Key='unlocked',Body=b'new')
    assert 'ObjectLockMode' not in s3.head_object(Bucket=bucket,Key='unlocked')


@pytest.mark.parametrize('mode',['GOVERNANCE','COMPLIANCE'])
def test_locked_versions_survive_overwrites_copies_and_delete_markers(emulator,mode):
    _,endpoint,_=emulator();s3,bucket=locked(endpoint)
    original=s3.put_object(Bucket=bucket,Key='document',Body=b'protected original',ObjectLockMode=mode,ObjectLockRetainUntilDate=future())['VersionId']
    rejected(s3.delete_object,Bucket=bucket,Key='document',VersionId=original)
    marker=s3.delete_object(Bucket=bucket,Key='document');assert marker['DeleteMarker'] and marker['VersionId']!=original
    assert s3.get_object(Bucket=bucket,Key='document',VersionId=original)['Body'].read()==b'protected original'
    s3.delete_object(Bucket=bucket,Key='document',VersionId=marker['VersionId'])
    newest=s3.put_object(Bucket=bucket,Key='document',Body=b'new current')['VersionId'];assert newest!=original
    s3.copy_object(Bucket=bucket,Key='document',CopySource={'Bucket':bucket,'Key':'document','VersionId':original})
    assert s3.get_object(Bucket=bucket,Key='document')['Body'].read()==b'protected original'
    assert 'ObjectLockMode' not in s3.head_object(Bucket=bucket,Key='document')
    assert s3.head_object(Bucket=bucket,Key='document',VersionId=original)['ObjectLockMode']==mode
    if mode=='GOVERNANCE':s3.delete_object(Bucket=bucket,Key='document',VersionId=original,BypassGovernanceRetention=True)
    else:rejected(s3.delete_object,Bucket=bucket,Key='document',VersionId=original,BypassGovernanceRetention=True)


def test_governance_shortening_removal_upgrade_and_compliance_immutability(emulator):
    _,endpoint,_=emulator();s3,bucket=locked(endpoint)
    version=s3.put_object(Bucket=bucket,Key='document',Body=b'data',ObjectLockMode='GOVERNANCE',ObjectLockRetainUntilDate=future(3))['VersionId']
    target={'Bucket':bucket,'Key':'document','VersionId':version}
    rejected(s3.put_object_retention,**target,Retention={'Mode':'GOVERNANCE','RetainUntilDate':future(1)})
    rejected(s3.put_object_retention,**target,Retention={})
    s3.put_object_retention(**target,Retention={'Mode':'GOVERNANCE','RetainUntilDate':future(1)},BypassGovernanceRetention=True)
    s3.put_object_retention(**target,Retention={},BypassGovernanceRetention=True)
    assert s3.get_object_retention(**target).get('Retention',{})=={}
    s3.put_object_retention(**target,Retention={'Mode':'GOVERNANCE','RetainUntilDate':future(1)})
    s3.put_object_retention(**target,Retention={'Mode':'COMPLIANCE','RetainUntilDate':future(2)})
    for retention in ({},{'Mode':'COMPLIANCE','RetainUntilDate':future(1)},{'Mode':'GOVERNANCE','RetainUntilDate':future(4)}):
        rejected(s3.put_object_retention,**target,Retention=retention,BypassGovernanceRetention=True)
    s3.put_object_retention(**target,Retention={'Mode':'COMPLIANCE','RetainUntilDate':future(4)})
    assert s3.get_object_retention(**target)['Retention']['Mode']=='COMPLIANCE'


def test_legal_hold_blocks_bypass_but_does_not_prevent_retention_or_tag_updates(emulator):
    _,endpoint,_=emulator();s3,bucket=locked(endpoint)
    version=s3.put_object(Bucket=bucket,Key='held',Body=b'held',ObjectLockLegalHoldStatus='ON',ObjectLockMode='GOVERNANCE',ObjectLockRetainUntilDate=future())['VersionId']
    target={'Bucket':bucket,'Key':'held','VersionId':version}
    s3.put_object_retention(**target,Retention={},BypassGovernanceRetention=True)
    s3.put_object_tagging(**target,Tagging={'TagSet':[{'Key':'review','Value':'open'}]})
    rejected(s3.delete_object,**target,BypassGovernanceRetention=True)
    s3.put_object_legal_hold(**target,LegalHold={'Status':'OFF'})
    assert s3.get_object_tagging(**target)['TagSet']==[{'Key':'review','Value':'open'}]
    s3.delete_object(**target)
    rejected(s3.head_object,code='404',**target)


def test_batch_deletion_reports_protected_versions_and_commits_other_entries(emulator):
    _,endpoint,_=emulator();s3,bucket=locked(endpoint);entries=[]
    for key,args in [('free',{}),('governed',{'ObjectLockMode':'GOVERNANCE','ObjectLockRetainUntilDate':future()}),('compliance',{'ObjectLockMode':'COMPLIANCE','ObjectLockRetainUntilDate':future()}),('held',{'ObjectLockLegalHoldStatus':'ON'})]:
        version=s3.put_object(Bucket=bucket,Key=key,Body=key.encode(),**args)['VersionId'];entries.append({'Key':key,'VersionId':version})
    response=s3.delete_objects(Bucket=bucket,Delete={'Objects':entries})
    assert [v['Key'] for v in response['Deleted']]==['free']
    assert {v['Key'] for v in response['Errors']}=={'governed','compliance','held'}
    assert all(v['Code']=='AccessDenied' for v in response['Errors'])
    response=s3.delete_objects(Bucket=bucket,Delete={'Objects':entries,'Quiet':True},BypassGovernanceRetention=True)
    assert response.get('Deleted',[])==[]
    assert {v['Key'] for v in response['Errors']}=={'compliance','held'}
    assert {v['Key'] for v in s3.list_object_versions(Bucket=bucket)['Versions']}=={'compliance','held'}


def test_multipart_retention_is_applied_at_completion_and_explicit_copy_headers_win(emulator):
    _,endpoint,_=emulator();s3,bucket=locked(endpoint,default={'Mode':'GOVERNANCE','Days':1})
    upload=s3.create_multipart_upload(Bucket=bucket,Key='assembled')['UploadId']
    part=s3.upload_part(Bucket=bucket,Key='assembled',UploadId=upload,PartNumber=1,Body=b'assembled data')['ETag']
    s3.put_object_lock_configuration(Bucket=bucket,ObjectLockConfiguration={'ObjectLockEnabled':'Enabled','Rule':{'DefaultRetention':{'Mode':'GOVERNANCE','Days':2}}})
    version=s3.complete_multipart_upload(Bucket=bucket,Key='assembled',UploadId=upload,MultipartUpload={'Parts':[{'ETag':part,'PartNumber':1}]})['VersionId']
    assert abs((s3.head_object(Bucket=bucket,Key='assembled',VersionId=version)['ObjectLockRetainUntilDate']-future(2)).total_seconds())<5
    s3.copy_object(Bucket=bucket,Key='copied',CopySource={'Bucket':bucket,'Key':'assembled','VersionId':version},ObjectLockMode='COMPLIANCE',ObjectLockRetainUntilDate=future(4),ObjectLockLegalHoldStatus='ON')
    copied=s3.head_object(Bucket=bucket,Key='copied');assert copied['ObjectLockMode']=='COMPLIANCE' and copied['ObjectLockLegalHoldStatus']=='ON'
    assert abs((copied['ObjectLockRetainUntilDate']-future(4)).total_seconds())<5


def test_expired_retention_allows_deletion_with_real_clock(emulator):
    _,endpoint,_=emulator();s3,bucket=locked(endpoint)
    until=future(0,seconds=2)
    version=s3.put_object(Bucket=bucket,Key='expires',Body=b'expiring',ObjectLockMode='COMPLIANCE',ObjectLockRetainUntilDate=until)['VersionId']
    rejected(s3.delete_object,Bucket=bucket,Key='expires',VersionId=version,BypassGovernanceRetention=True)
    time.sleep(max(0,(until-datetime.datetime.now(datetime.timezone.utc)).total_seconds())+.1)
    s3.delete_object(Bucket=bucket,Key='expires',VersionId=version)
    assert s3.list_object_versions(Bucket=bucket).get('Versions',[])==[]


def test_lifecycle_skips_locked_noncurrent_versions_and_can_create_delete_markers(emulator):
    _,endpoint,database=emulator();s3,bucket=locked(endpoint)
    retained=s3.put_object(Bucket=bucket,Key='retained',Body=b'protected',ObjectLockMode='GOVERNANCE',ObjectLockRetainUntilDate=future())['VersionId']
    free=s3.put_object(Bucket=bucket,Key='free',Body=b'old free')['VersionId']
    for key in ('retained','free'):s3.put_object(Bucket=bucket,Key=key,Body=b'current')
    current=s3.put_object(Bucket=bucket,Key='current-expiration',Body=b'protected current',ObjectLockLegalHoldStatus='ON')['VersionId']
    with sqlite3.connect(database) as db:
        db.execute('UPDATE s3_objects SET noncurrent_at=? WHERE version IN (?,?)',[int(time.time())-5*86400,retained,free])
        db.execute('UPDATE s3_objects SET modified=? WHERE version=?',[int(time.time())-5*86400,current])
    s3.put_bucket_lifecycle_configuration(Bucket=bucket,LifecycleConfiguration={'Rules':[
        {'ID':'old versions','Status':'Enabled','Filter':{'Prefix':''},'NoncurrentVersionExpiration':{'NoncurrentDays':1}},
        {'ID':'current','Status':'Enabled','Filter':{'Prefix':'current-expiration'},'Expiration':{'Days':1}},
    ]})
    versions=s3.list_object_versions(Bucket=bucket)
    assert free not in {v['VersionId'] for v in versions['Versions']}
    assert retained in {v['VersionId'] for v in versions['Versions']}
    assert any(v['Key']=='current-expiration' for v in versions['DeleteMarkers'])
    assert s3.get_object(Bucket=bucket,Key='current-expiration',VersionId=current)['Body'].read()==b'protected current'
    s3.put_object_retention(Bucket=bucket,Key='retained',VersionId=retained,Retention={},BypassGovernanceRetention=True)
    assert retained not in {v['VersionId'] for v in s3.list_object_versions(Bucket=bucket)['Versions']}


def test_lock_survives_restart_module_removal_and_failed_updates(emulator):
    process,endpoint,database=emulator();s3,bucket=locked(endpoint)
    version=s3.put_object(Bucket=bucket,Key='held',Body=b'persisted',ObjectLockLegalHoldStatus='ON')['VersionId']
    target={'Bucket':bucket,'Key':'held','VersionId':version}
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER reject_lock_change BEFORE UPDATE OF headers ON s3_objects BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    with pytest.raises(ClientError):s3.put_object_legal_hold(**target,LegalHold={'Status':'OFF'})
    assert s3.get_object_legal_hold(**target)['LegalHold']['Status']=='ON'
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_lock_change')
    process.kill();process.wait(timeout=10)
    if binary:=os.environ.get('AWS_MOCK_NO_S3_BINARY'):
        reduced,_,_=emulator(executable=binary)
        with sqlite3.connect(database) as db:assert json.loads(db.execute('SELECT headers FROM s3_objects WHERE version=?',[version]).fetchone()[0])['x-amz-object-lock-legal-hold']=='ON'
        reduced.kill();reduced.wait(timeout=10)
    emulator();rejected(s3.delete_object,**target,BypassGovernanceRetention=True)
    assert s3.get_object(**target)['Body'].read()==b'persisted'


def test_invalid_configuration_and_metadata_do_not_change_data(emulator):
    _,endpoint,_=emulator();s3,bucket=locked(endpoint,default={'Mode':'GOVERNANCE','Days':1})
    for config in ({},{'ObjectLockEnabled':'Disabled'},{'ObjectLockEnabled':'Enabled','Rule':{'DefaultRetention':{'Mode':'GOVERNANCE','Days':1,'Years':1}}},{'ObjectLockEnabled':'Enabled','Rule':{'DefaultRetention':{'Mode':'INVALID','Days':1}}}):
        with pytest.raises(ClientError):s3.put_object_lock_configuration(Bucket=bucket,ObjectLockConfiguration=config)
    assert s3.get_object_lock_configuration(Bucket=bucket)['ObjectLockConfiguration']['Rule']['DefaultRetention']=={'Mode':'GOVERNANCE','Days':1}
    for args in ({'ObjectLockMode':'GOVERNANCE'},{'ObjectLockRetainUntilDate':future()},{'ObjectLockMode':'INVALID','ObjectLockRetainUntilDate':future()},{'ObjectLockMode':'GOVERNANCE','ObjectLockRetainUntilDate':future(-1)},{'ObjectLockLegalHoldStatus':'INVALID'}):
        with pytest.raises(ClientError):s3.put_object(Bucket=bucket,Key='invalid',Body=b'invalid',**args)
    assert s3.list_object_versions(Bucket=bucket).get('Versions',[])==[]
    s3.create_bucket(Bucket='unlocked-bucket')
    rejected(s3.put_object,code='InvalidRequest',Bucket='unlocked-bucket',Key='invalid',Body=b'bad',ObjectLockLegalHoldStatus='ON')


def test_legal_hold_races_with_deletion_without_losing_acknowledged_protection(emulator):
    from concurrent.futures import ThreadPoolExecutor
    _,endpoint,_=emulator();s3,bucket=locked(endpoint)
    def operation(call,**args):
        try:call(**args);return 'ok'
        except ClientError as error:return error.response['Error']['Code']
    with ThreadPoolExecutor(max_workers=2) as executor:
        for index in range(8):
            key=f'race-{index}';version=s3.put_object(Bucket=bucket,Key=key,Body=b'protected if acknowledged')['VersionId']
            args={'Bucket':bucket,'Key':key,'VersionId':version}
            held=executor.submit(operation,s3.put_object_legal_hold,**args,LegalHold={'Status':'ON'})
            deleted=executor.submit(operation,s3.delete_object,**args)
            result=(held.result(),deleted.result())
            assert result in [('ok','AccessDenied'),('NoSuchVersion','ok')],result
            if result[0]=='ok':assert s3.get_object(**args)['Body'].read()==b'protected if acknowledged'


def test_storage_failure_rolls_back_batch_deletions_and_invalid_bypass_is_rejected(emulator):
    _,endpoint,database=emulator();s3,bucket=locked(endpoint)
    entries=[{'Key':key,'VersionId':s3.put_object(Bucket=bucket,Key=key,Body=key.encode())['VersionId']} for key in ('first','reject-delete')]
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER reject_batch_delete BEFORE DELETE ON s3_objects WHEN OLD.key='reject-delete' BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    with pytest.raises(ClientError):s3.delete_objects(Bucket=bucket,Delete={'Objects':entries})
    for entry in entries:assert s3.get_object(Bucket=bucket,**entry)['Body'].read()==entry['Key'].encode()
    response=requests.delete(endpoint+'/'+bucket+'/first',params={'versionId':entries[0]['VersionId']},headers={'x-amz-bypass-governance-retention':'yes'},timeout=5)
    assert response.status_code==400
    assert s3.get_object(Bucket=bucket,**entries[0])['Body'].read()==b'first'


@pytest.mark.skipif(not os.environ.get('AWS_MOCK_TEST_LOCK_KMS'),reason='Requires KMS and current S3-only binaries')
def test_encrypted_locked_versions_remain_protected_with_kms_module_removed(emulator):
    process,endpoint,_=emulator();s3,bucket=locked(endpoint)
    key=client('kms',endpoint).create_key()['KeyMetadata']['KeyId']
    version=s3.put_object(Bucket=bucket,Key='encrypted',Body=b'encrypted protected data',ServerSideEncryption='aws:kms',SSEKMSKeyId=key,ObjectLockMode='GOVERNANCE',ObjectLockRetainUntilDate=future(),ObjectLockLegalHoldStatus='ON')['VersionId']
    target={'Bucket':bucket,'Key':'encrypted','VersionId':version}
    assert s3.get_object(**target)['Body'].read()==b'encrypted protected data'
    process.kill();process.wait(timeout=10);emulator(executable=os.environ['AWS_MOCK_LOCK_S3_BINARY'])
    assert s3.head_object(**target)['ObjectLockLegalHoldStatus']=='ON'
    rejected(s3.delete_object,**target,BypassGovernanceRetention=True)
    s3.put_object_legal_hold(**target,LegalHold={'Status':'OFF'})
    rejected(s3.delete_object,**target)
    s3.delete_object(**target,BypassGovernanceRetention=True)
    assert s3.list_object_versions(Bucket=bucket).get('Versions',[])==[]
