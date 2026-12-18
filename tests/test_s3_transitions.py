"""Lifecycle transitions change persisted versions, not merely configuration XML."""
import datetime
import json
import sqlite3
import time

import pytest
import requests

from botocore.exceptions import ClientError

from test_s3_lifecycle import setup, rule, configure, age
from test_s3_bucket_acl import rejected
from test_sns import client, queue
from test_s3_notifications import configuration, records
from test_discovered_logs import services


def classes(api, bucket):
    return {r['Key']: r['StorageClass'] for r in api.list_objects_v2(Bucket=bucket).get('Contents', [])}


def snapshot(database):
    with sqlite3.connect(database) as db:
        return db.execute('SELECT version,body,etag,modified,noncurrent_at,tags,acl FROM s3_objects ORDER BY id').fetchall()


@pytest.mark.parametrize('storage',['STANDARD_IA','ONEZONE_IA','INTELLIGENT_TIERING','GLACIER_IR','GLACIER','DEEP_ARCHIVE'])
def test_transition_preserves_versions_content_metadata_and_restart(emulator,name,storage):
    process, endpoint, database=emulator();api=setup(endpoint,name,'Enabled')
    api.put_bucket_ownership_controls(Bucket=name,OwnershipControls={'Rules':[{'ObjectOwnership':'BucketOwnerPreferred'}]})
    body=b'preserved content'*9000
    target=dict(Bucket=name,Key='data')
    version=api.put_object(**target,Body=body,Metadata={'keep':'yes'},Tagging='kind=archive',ACL='public-read')['VersionId']
    api.put_object(Bucket=name,Key='keep',Body=body)
    age(database,name,200);before=snapshot(database)
    configure(api,name,rule(filter={'And':{'Prefix':'data','Tags':[{'Key':'kind','Value':'archive'}]}},Transitions=[{'Days':1,'StorageClass':storage}]))
    assert classes(api,name)=={'data':storage,'keep':'STANDARD'}
    head=api.head_object(**target);assert head['VersionId']==version and head['Metadata']=={'keep':'yes'}
    assert len(api.get_object_acl(**target)['Grants'])==2
    assert snapshot(database)==before
    if storage in ['GLACIER','DEEP_ARCHIVE']:
        rejected('InvalidObjectState',api.get_object,**target)
        api.restore_object(**target,RestoreRequest={'Days':1})
    assert api.get_object(**target)['Body'].read()==body
    assert api.get_object(**target,Range='bytes=1-3')['Body'].read()==body[1:4]
    process.kill();process.wait(timeout=10);emulator()
    assert classes(api,name)=={'data':storage,'keep':'STANDARD'}
    assert api.get_object(**target)['Body'].read()==body
    assert snapshot(database)==before


@pytest.mark.parametrize('minimum,small_archive', [('all_storage_classes_128K',False),('varies_by_storage_class',True)])
def test_size_defaults_overrides_dates_and_midnight_cutoffs(emulator,name,minimum,small_archive):
    _,endpoint,database=emulator();api=setup(endpoint,name)
    sizes={'default/small':131071,'default/exact':131072,'instant/small':12,'custom/tiny':3,'custom/min':2,'custom/max':5,'date/tiny':1,'future/tiny':1,'young/data':131072,'disabled/data':131072}
    for key,size in sizes.items():api.put_object(Bucket=name,Key=key,Body=b'x'*size)
    cutoff=(int(time.time())//86400)*86400
    with sqlite3.connect(database) as db:
        db.execute('UPDATE s3_objects SET modified=?',[cutoff-1])
        db.execute("UPDATE s3_objects SET modified=? WHERE key='young/data'",[cutoff])
    today=datetime.datetime.now(datetime.timezone.utc).replace(hour=0,minute=0,second=0,microsecond=0)
    configure(api,name,
        rule('default',filter={'Prefix':'default/'},Transitions=[{'Days':0,'StorageClass':'GLACIER'}]),
        rule('instant',filter={'Prefix':'instant/'},Transitions=[{'Days':0,'StorageClass':'GLACIER_IR'}]),
        rule('custom',filter={'And':{'Prefix':'custom/','ObjectSizeGreaterThan':2,'ObjectSizeLessThan':5}},Transitions=[{'Days':0,'StorageClass':'STANDARD_IA'}]),
        rule('date',filter={'And':{'Prefix':'date/','ObjectSizeLessThan':10}},Transitions=[{'Date':today,'StorageClass':'GLACIER_IR'}]),
        rule('future',filter={'And':{'Prefix':'future/','ObjectSizeLessThan':10}},Transitions=[{'Date':today+datetime.timedelta(days=1),'StorageClass':'GLACIER_IR'}]),
        rule('young',filter={'Prefix':'young/'},Transitions=[{'Days':0,'StorageClass':'GLACIER'}]),
        rule('disabled',status='Disabled',Transitions=[{'Days':0,'StorageClass':'DEEP_ARCHIVE'}]),
        TransitionDefaultMinimumObjectSize=minimum)
    expected={k:'STANDARD' for k in sizes};expected.update({'default/exact':'GLACIER','custom/tiny':'STANDARD_IA','date/tiny':'GLACIER_IR'})
    if small_archive:expected['default/small']='GLACIER'
    assert classes(api,name)==expected


def test_noncurrent_age_retained_count_markers_and_promotion(emulator,name):
    _,endpoint,database=emulator();api=setup(endpoint,name,'Enabled')
    versions=[api.put_object(Bucket=name,Key='data',Body=str(i).encode())['VersionId'] for i in range(5)]
    marker=api.delete_object(Bucket=name,Key='data')['VersionId']
    age(database,name,200)
    cutoff=(int(time.time())//86400-1)*86400
    with sqlite3.connect(database) as db:db.execute('UPDATE s3_objects SET noncurrent_at=? WHERE version=?',[cutoff,versions[1]])
    before=snapshot(database)
    configure(api,name,rule(filter={'ObjectSizeGreaterThan':0},NoncurrentVersionTransitions=[{'NoncurrentDays':1,'NewerNoncurrentVersions':1,'StorageClass':'GLACIER'}]))
    listed=api.list_object_versions(Bucket=name)
    result={v['VersionId']:v['StorageClass'] for v in listed['Versions']}
    assert result=={v:('STANDARD' if i in [1,4] else 'GLACIER') for i,v in enumerate(versions)}
    assert listed['DeleteMarkers'][0]['VersionId']==marker
    assert snapshot(database)==before
    api.delete_object(Bucket=name,Key='data',VersionId=marker)
    assert api.get_object(Bucket=name,Key='data')['Body'].read()==b'4'
    api.delete_object(Bucket=name,Key='data',VersionId=versions[4])
    rejected('InvalidObjectState',api.get_object,Bucket=name,Key='data')
    api.restore_object(Bucket=name,Key='data',RestoreRequest={'Days':1})
    assert api.get_object(Bucket=name,Key='data')['Body'].read()==b'3'


@pytest.mark.parametrize('source,target,expected',[
    ('STANDARD_IA','INTELLIGENT_TIERING','INTELLIGENT_TIERING'),
    ('INTELLIGENT_TIERING','ONEZONE_IA','ONEZONE_IA'),
    ('ONEZONE_IA','GLACIER_IR','ONEZONE_IA'),
    ('GLACIER_IR','GLACIER','GLACIER'),
    ('GLACIER','DEEP_ARCHIVE','DEEP_ARCHIVE'),
    ('DEEP_ARCHIVE','GLACIER','DEEP_ARCHIVE'),
    ('GLACIER','STANDARD_IA','GLACIER'),
])
def test_forward_transitions_never_reheat_or_reuse_archive_restore(emulator,name,source,target,expected):
    _,endpoint,database=emulator();api=setup(endpoint,name)
    request=dict(Bucket=name,Key='data');api.put_object(**request,Body=b'data',StorageClass=source)
    if source in ['GLACIER','DEEP_ARCHIVE']:api.restore_object(**request,RestoreRequest={'Days':1})
    age(database,name,200)
    configure(api,name,rule(filter={'ObjectSizeGreaterThan':0},Transitions=[{'Days':1,'StorageClass':target}]))
    head=api.head_object(**request);assert head.get('StorageClass')==expected
    if expected!=source:assert 'Restore' not in head
    if expected in ['GLACIER','DEEP_ARCHIVE'] and expected!=source:rejected('InvalidObjectState',api.get_object,**request)


@pytest.mark.parametrize('versioning',[None,'Enabled','Suspended'])
def test_expiration_precedence_and_transition_conflicts_are_stable(emulator,name,versioning):
    _,endpoint,database=emulator();api=setup(endpoint,name,versioning)
    api.put_object(Bucket=name,Key='same',Body=b'data')
    api.put_object(Bucket=name,Key='later',Body=b'data')
    api.put_object(Bucket=name,Key='class',Body=b'data')
    age(database,name,200)
    configure(api,name,
        rule('transition',filter={'ObjectSizeGreaterThan':0},Transitions=[{'Days':1,'StorageClass':'STANDARD_IA'}]),
        rule('same',filter={'Prefix':'same'},Expiration={'Days':1}),
        rule('later',filter={'Prefix':'later'},Expiration={'Days':2}),
        rule('class-one',filter={'And':{'Prefix':'class','ObjectSizeGreaterThan':0}},Transitions=[{'Days':1,'StorageClass':'ONEZONE_IA'}]),
        rule('class-intelligent',filter={'And':{'Prefix':'class','ObjectSizeGreaterThan':0}},Transitions=[{'Days':1,'StorageClass':'INTELLIGENT_TIERING'}]))
    expected={'class':'INTELLIGENT_TIERING'}
    if versioning:expected['same']='STANDARD_IA'
    for _ in range(3):assert classes(api,name)==expected
    listed=api.list_object_versions(Bucket=name)
    assert len(listed.get('DeleteMarkers',[]))==(1 if versioning else 0)


def test_object_lock_allows_transitions_but_blocks_noncurrent_deletion(emulator,name):
    _,endpoint,database=emulator();api=client(endpoint,'s3');api.create_bucket(Bucket=name,ObjectLockEnabledForBucket=True)
    target=dict(Bucket=name,Key='locked')
    version=api.put_object(**target,Body=b'protected',ObjectLockLegalHoldStatus='ON')['VersionId']
    api.put_object(**target,Body=b'current');age(database,name,200)
    configure(api,name,rule(filter={'ObjectSizeGreaterThan':0},NoncurrentVersionExpiration={'NoncurrentDays':1},NoncurrentVersionTransitions=[{'NoncurrentDays':1,'StorageClass':'GLACIER'}]))
    assert api.head_object(**target,VersionId=version)['StorageClass']=='GLACIER'
    assert api.get_object_legal_hold(**target,VersionId=version)['LegalHold']['Status']=='ON'
    api.restore_object(**target,VersionId=version,RestoreRequest={'Days':1})
    assert api.get_object(**target,VersionId=version)['Body'].read()==b'protected'


@pytest.mark.parametrize('action',[
    {'Transitions':[{'Days':-1,'StorageClass':'GLACIER'}]},
    {'Transitions':[{'Days':1,'StorageClass':'STANDARD'}]},
    {'Transitions':[{'Days':1}]},
    {'Transitions':[{'StorageClass':'GLACIER'}]},
    {'Transitions':[{'Days':1,'Date':'2030-01-01T00:00:00Z','StorageClass':'GLACIER'}]},
    {'Transitions':[{'Date':'2030-01-01T01:00:00Z','StorageClass':'GLACIER'}]},
    {'Transitions':[{'Days':1,'StorageClass':'GLACIER'},{'Days':100,'StorageClass':'STANDARD_IA'}]},
    {'Transitions':[{'Days':1,'StorageClass':'GLACIER'},{'Days':2,'StorageClass':'DEEP_ARCHIVE'}]},
    {'Transitions':[{'Days':1,'StorageClass':'STANDARD_IA'},{'Days':31,'StorageClass':'STANDARD_IA'}]},
    {'Transitions':[{'Days':1,'StorageClass':'ONEZONE_IA'},{'Days':31,'StorageClass':'GLACIER_IR'}]},
    {'Transitions':[{'Days':1,'StorageClass':'GLACIER'}],'Expiration':{'Days':1}},
    {'Transitions':[{'Days':1,'StorageClass':'GLACIER'}],'Expiration':{'Date':'2030-01-01T00:00:00Z'}},
    {'NoncurrentVersionTransitions':[{'NoncurrentDays':0,'StorageClass':'GLACIER'}]},
    {'NoncurrentVersionTransitions':[{'NoncurrentDays':1,'NewerNoncurrentVersions':101,'StorageClass':'GLACIER'}]},
    {'NoncurrentVersionTransitions':[{'StorageClass':'GLACIER'}]},
])
def test_invalid_transition_rules_leave_configuration_and_data_intact(emulator,name,action):
    _,endpoint,database=emulator();api=setup(endpoint,name)
    api.put_object(Bucket=name,Key='safe',Body=b'keep');good=rule(status='Disabled');configure(api,name,good)
    with pytest.raises(ClientError) as failure:configure(api,name,rule(**action))
    assert getattr(failure.value,'response',{}).get('ResponseMetadata',{}).get('HTTPStatusCode')==400
    assert api.get_bucket_lifecycle_configuration(Bucket=name)['Rules']==[good]
    assert api.get_object(Bucket=name,Key='safe')['Body'].read()==b'keep'


def test_transition_xml_scalars_and_duplicate_fields_cannot_broaden_scope(emulator,name):
    _,endpoint,_=emulator();api=setup(endpoint,name);good=rule(status='Disabled');configure(api,name,good)
    for action in [
        '<Transition><Days>1</Days><StorageClass><Nested>GLACIER</Nested></StorageClass></Transition>',
        '<Transition><Days>1</Days><StorageClass>GLACIER</StorageClass><Days>2</Days></Transition>',
        '<Transition><Days>1</Days><StorageClass>GLACIER</StorageClass><Unknown/></Transition>',
        '<NoncurrentVersionTransition><NoncurrentDays>1</NoncurrentDays><NewerNoncurrentVersions>1</NewerNoncurrentVersions><StorageClass>GLACIER</StorageClass></NoncurrentVersionTransition>',
    ]:
        body='<LifecycleConfiguration><Rule><Status>Enabled</Status><Prefix/>'+action+'</Rule></LifecycleConfiguration>'
        assert requests.put(endpoint+'/'+name+'?lifecycle',data=body,timeout=5).status_code==400
    assert api.get_bucket_lifecycle_configuration(Bucket=name)['Rules']==[good]


def test_transition_write_and_notification_failures_roll_back_atomically(emulator,name):
    _,endpoint,database=emulator();api=setup(endpoint,name)
    api.put_bucket_notification_configuration(Bucket=name,NotificationConfiguration={'QueueConfigurations':[configuration('arn:aws:sqs:us-east-1:000000000000:transitions',events=['s3:LifecycleTransition'])],'EventBridgeConfiguration':{}},SkipDestinationValidation=True)
    api.put_object(Bucket=name,Key='data',Body=b'preserved');age(database,name,200)
    with sqlite3.connect(database) as db:
        # The delivery worker can drain the outbox between assertions. Capture
        # each insert in the same transaction so failed writes roll back too.
        db.execute('CREATE TABLE committed_events(document TEXT NOT NULL)')
        db.execute('CREATE TRIGGER capture_transition AFTER INSERT ON s3_notifications '
                   'BEGIN INSERT INTO committed_events VALUES(NEW.document); END')
        db.execute("CREATE TRIGGER fail_transition BEFORE UPDATE OF headers ON s3_objects BEGIN SELECT RAISE(ABORT,'injected transition failure'); END")
    configure(api,name,rule(filter={'ObjectSizeGreaterThan':0},Transitions=[{'Days':1,'StorageClass':'GLACIER'}]))
    rejected('InternalError',api.list_objects_v2,Bucket=name)
    with sqlite3.connect(database) as db:
        assert 'x-amz-storage-class' not in json.loads(db.execute('SELECT headers FROM s3_objects').fetchone()[0])
        assert db.execute('SELECT count(*) FROM committed_events').fetchone()[0]==0
        db.execute('DROP TRIGGER fail_transition')
        db.execute("CREATE TRIGGER fail_transition BEFORE INSERT ON s3_notifications BEGIN SELECT RAISE(ABORT,'injected notification failure'); END")
    rejected('InternalError',api.list_objects_v2,Bucket=name)
    with sqlite3.connect(database) as db:
        assert 'x-amz-storage-class' not in json.loads(db.execute('SELECT headers FROM s3_objects').fetchone()[0])
        assert db.execute('SELECT count(*) FROM committed_events').fetchone()[0]==0
        db.execute('DROP TRIGGER fail_transition')
    assert classes(api,name)=={'data':'GLACIER'}
    with sqlite3.connect(database) as db:events=[json.loads(r[0]) for r in db.execute('SELECT document FROM committed_events')]
    assert len(events)==2
    event=next(e for e in events if 'Records' in e)['Records'][0]
    assert event['eventName']=='LifecycleTransition' and event['eventVersion']=='2.7'
    assert event['lifecycleEventData']['transitionEventData']['destinationStorageClass']=='GLACIER'
    assert event['userIdentity']['principalId']=='s3.amazonaws.com'
    bridge=next(e for e in events if 'detail-type' in e)
    assert bridge['detail-type']=='Object Storage Class Changed'
    assert bridge['detail']['destination-storage-class']=='GLACIER' and 'deletion-type' not in bridge['detail']
    assert classes(api,name)=={'data':'GLACIER'}
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM committed_events').fetchone()[0]==2


def test_encrypted_transition_and_durable_delivery_to_independent_sqs(services,name):
    kp,endpoint,_=services('kms');kms=client(endpoint,'kms');key=kms.create_key()['KeyMetadata']['Arn']
    qp,endpoint,_=services('sqs');sqs=client(endpoint,'sqs');url,arn=queue(sqs,name)
    process,endpoint,database=services('s3');api=setup(endpoint,name,'Enabled')
    api.put_bucket_notification_configuration(Bucket=name,NotificationConfiguration={'QueueConfigurations':[configuration(arn,events=['s3:LifecycleTransition'])]},SkipDestinationValidation=True)
    target=dict(Bucket=name,Key='encrypted')
    version=api.put_object(**target,Body=b'private data',ServerSideEncryption='aws:kms',SSEKMSKeyId=key)['VersionId']
    age(database,name,200);before=snapshot(database)
    kp.kill();kp.wait(timeout=10);qp.kill();qp.wait(timeout=10)
    configure(api,name,rule(filter={'ObjectSizeGreaterThan':0},Transitions=[{'Days':1,'StorageClass':'GLACIER'}]))
    assert api.head_object(**target)['StorageClass']=='GLACIER'
    assert snapshot(database)==before
    api.restore_object(**target,RestoreRequest={'Days':1})
    with pytest.raises(ClientError):api.get_object(**target)
    process.kill();process.wait(timeout=10);services('s3');services('kms');services('sqs')
    assert api.get_object(**target)['Body'].read()==b'private data'
    event=records(sqs,url)[0]
    assert event['eventName']=='LifecycleTransition' and event['s3']['object']['versionId']==version
    assert event['lifecycleEventData']['transitionEventData']['destinationStorageClass']=='GLACIER'


def test_multiple_transition_schedules_use_age_not_document_order(emulator,name):
    process,endpoint,database=emulator();api=setup(endpoint,name,'Enabled')
    target=dict(Bucket=name,Key='data')
    api.put_object(**target,Body=b'preserved');age(database,name,2)
    schedule=[{'Days':91,'StorageClass':'DEEP_ARCHIVE'},{'Days':1,'StorageClass':'GLACIER'}]
    configure(api,name,rule(filter={'ObjectSizeGreaterThan':0},Transitions=schedule))
    assert api.get_bucket_lifecycle_configuration(Bucket=name)['Rules'][0]['Transitions']==schedule
    assert api.head_object(**target)['StorageClass']=='GLACIER'
    api.restore_object(**target,RestoreRequest={'Days':1})
    assert api.get_object(**target)['Body'].read()==b'preserved'
    age(database,name,91)
    assert api.head_object(**target)['StorageClass']=='DEEP_ARCHIVE'
    assert 'Restore' not in api.head_object(**target)
    rejected('InvalidObjectState',api.get_object,**target)
    api.restore_object(**target,RestoreRequest={'Days':1})
    process.kill();process.wait(timeout=10);emulator()
    assert api.get_object(**target)['Body'].read()==b'preserved'


def test_later_expiration_still_runs_after_same_day_transition_wins(emulator,name):
    _,endpoint,database=emulator();api=setup(endpoint,name,'Enabled')
    target=dict(Bucket=name,Key='data');version=api.put_object(**target,Body=b'preserved')['VersionId']
    age(database,name,2)
    configure(api,name,
        rule('transition',filter={'ObjectSizeGreaterThan':0},Transitions=[{'Days':1,'StorageClass':'GLACIER'}]),
        rule('same-day',Expiration={'Days':1}),rule('later',Expiration={'Days':10}))
    assert classes(api,name)=={'data':'GLACIER'}
    assert classes(api,name)=={'data':'GLACIER'}
    age(database,name,10)
    assert classes(api,name)=={}
    assert api.head_object(**target,VersionId=version)['StorageClass']=='GLACIER'
    assert len(api.list_object_versions(Bucket=name)['DeleteMarkers'])==1


def test_intelligent_tiering_precedence_does_not_block_later_one_zone_transition(emulator,name):
    _,endpoint,database=emulator();api=setup(endpoint,name)
    target=dict(Bucket=name,Key='data');api.put_object(**target,Body=b'preserved');age(database,name,2)
    configure(api,name,rule(filter={'ObjectSizeGreaterThan':0},Transitions=[{'Days':1,'StorageClass':'INTELLIGENT_TIERING'},{'Days':30,'StorageClass':'ONEZONE_IA'}]))
    assert classes(api,name)=={'data':'INTELLIGENT_TIERING'}
    age(database,name,30)
    assert classes(api,name)=={'data':'ONEZONE_IA'}
    assert classes(api,name)=={'data':'ONEZONE_IA'}
    assert api.get_object(**target)['Body'].read()==b'preserved'
