import datetime
import json
import os
import sqlite3
import time
from email.utils import parsedate_to_datetime

import pytest
import requests
from botocore.exceptions import ClientError
from test_sns import client,queue,messages
from test_s3_notifications import configuration,records


def setup(endpoint,name,versioning=None):
    s3=client(endpoint,'s3');s3.create_bucket(Bucket=name)
    if versioning:s3.put_bucket_versioning(Bucket=name,VersioningConfiguration={'Status':versioning})
    return s3


def rule(id='expiry',filter=None,status='Enabled',**action):
    return {'ID':id,'Status':status,'Filter':filter or {},**(action or {'Expiration':{'Days':1}})}


def configure(s3,name,*rules,**options):
    return s3.put_bucket_lifecycle_configuration(Bucket=name,LifecycleConfiguration={'Rules':list(rules)},**options)


def age(database,name,days=3):
    with sqlite3.connect(database) as db:
        db.execute('UPDATE s3_objects SET modified=modified-? WHERE bucket=?',[days*86400,name])
        db.execute('UPDATE s3_objects SET noncurrent_at=noncurrent_at-? WHERE bucket=?',[days*86400,name])
        db.execute('UPDATE s3_uploads SET created=created-? WHERE bucket=?',[days*86400,name])


def stored(database,name,count):
    deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        with sqlite3.connect(database) as db:
            rows=db.execute('SELECT key,version,deleted FROM s3_objects WHERE bucket=? ORDER BY key,id DESC',[name]).fetchall()
        if len(rows)==count:return rows
        time.sleep(.05)
    raise AssertionError(rows)


def test_s3_lifecycle_configuration_restart_scope_and_deletion(emulator,name):
    process,endpoint,_=emulator();s3=setup(endpoint,name)
    with pytest.raises(ClientError,match='NoSuchLifecycleConfiguration'):s3.get_bucket_lifecycle_configuration(Bucket=name)
    rules=[rule(filter={'And':{'Prefix':'logs/','Tags':[{'Key':'kind','Value':'temp'}],'ObjectSizeGreaterThan':2,'ObjectSizeLessThan':20}},Expiration={'Days':3}),rule('old',NoncurrentVersionExpiration={'NoncurrentDays':2,'NewerNoncurrentVersions':2}),rule('uploads',filter={'Prefix':'uploads/'},AbortIncompleteMultipartUpload={'DaysAfterInitiation':1})]
    configured=configure(s3,name,*rules,TransitionDefaultMinimumObjectSize='varies_by_storage_class')
    assert configured['TransitionDefaultMinimumObjectSize']=='varies_by_storage_class'
    response=s3.get_bucket_lifecycle_configuration(Bucket=name)
    assert response['Rules']==rules and response['TransitionDefaultMinimumObjectSize']=='varies_by_storage_class'
    process.kill();process.wait(timeout=10);emulator()
    assert s3.get_bucket_lifecycle_configuration(Bucket=name)['Rules']==rules
    with pytest.raises(ClientError):client(endpoint,'s3',account='111111111111').get_bucket_lifecycle_configuration(Bucket=name)
    s3.delete_bucket_lifecycle(Bucket=name);s3.delete_bucket_lifecycle(Bucket=name)
    with pytest.raises(ClientError,match='NoSuchLifecycleConfiguration'):s3.get_bucket_lifecycle_configuration(Bucket=name)


@pytest.mark.parametrize('bad',[
    rule(Expiration={'Days':0}),rule(Expiration={'Days':-1}),rule(status='Invalid'),
    rule(Expiration={'Days':1,'ExpiredObjectDeleteMarker':True}),
    rule(filter={'Tag':{'Key':'kind','Value':'temp'}},Expiration={'ExpiredObjectDeleteMarker':True}),
    rule(filter={'Tag':{'Key':'kind','Value':'temp'}},AbortIncompleteMultipartUpload={'DaysAfterInitiation':1}),
    rule(filter={'ObjectSizeGreaterThan':3},AbortIncompleteMultipartUpload={'DaysAfterInitiation':1}),
    rule(filter={'And':{'ObjectSizeGreaterThan':5,'ObjectSizeLessThan':5}}),
    rule(NoncurrentVersionExpiration={'NoncurrentDays':1,'NewerNoncurrentVersions':0}),
    rule(NoncurrentVersionExpiration={'NoncurrentDays':1,'NewerNoncurrentVersions':101}),
    rule(Expiration={'Date':datetime.datetime(2030,1,1,1,tzinfo=datetime.timezone.utc)}),
    rule(Transitions=[{'Days':1,'StorageClass':'STANDARD'}]),
])
def test_s3_lifecycle_invalid_config_preserves_existing_rules(emulator,name,bad):
    _,endpoint,_=emulator();s3=setup(endpoint,name);good=rule(status='Disabled')
    configure(s3,name,good)
    with pytest.raises(ClientError):configure(s3,name,bad)
    assert s3.get_bucket_lifecycle_configuration(Bucket=name)['Rules']==[good]


def test_s3_lifecycle_malformed_nested_filters_cannot_widen_deletions(emulator,name):
    _,endpoint,database=emulator();s3=setup(endpoint,name);s3.put_object(Bucket=name,Key='safe',Body=b'keep');age(database,name)
    bad=[
        '<Prefix><Invalid/></Prefix>',
        '<Filter><Unknown/></Filter>',
        '<Filter>not-a-valid-filter</Filter>',
        '<Filter><Prefix>safe</Prefix><Prefix>other</Prefix></Filter>',
        '<Filter><And><Tag><Key>a</Key><Value>1</Value></Tag><Tag><Key>a</Key><Value>2</Value></Tag></And></Filter>',
    ]
    for filter in bad:
        body='<LifecycleConfiguration><Rule><Status>Enabled</Status>'+filter+'<Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>'
        response=requests.put(endpoint+'/'+name+'?lifecycle',data=body,timeout=5)
        assert response.status_code==400,response.text
        assert s3.get_object(Bucket=name,Key='safe')['Body'].read()==b'keep'


@pytest.mark.parametrize('versioning',[None,'Enabled','Suspended'])
def test_s3_lifecycle_current_expiration_and_single_delete_marker(emulator,name,versioning):
    _,endpoint,database=emulator();s3=setup(endpoint,name,versioning)
    item=s3.put_object(Bucket=name,Key='old',Body=b'old')
    age(database,name);configure(s3,name,rule())
    with pytest.raises(ClientError,match='NoSuchKey'):s3.get_object(Bucket=name,Key='old')
    rows=stored(database,name,0 if versioning is None else 2 if versioning=='Enabled' else 1)
    if versioning:
        assert rows[0][2]==1
        if versioning=='Enabled':assert s3.get_object(Bucket=name,Key='old',VersionId=item['VersionId'])['Body'].read()==b'old'
        else:assert rows[0][1]=='null'
    with pytest.raises(ClientError,match='NoSuchKey'):s3.get_object(Bucket=name,Key='old')
    if versioning:
        assert len(s3.list_object_versions(Bucket=name).get('DeleteMarkers',[]))==1
        if versioning=='Enabled':s3.delete_object(Bucket=name,Key='old',VersionId=item['VersionId'])
        configure(s3,name,rule(Expiration={'ExpiredObjectDeleteMarker':True}))
        stored(database,name,0)


def test_s3_lifecycle_filter_size_tag_prefix_disabled_and_headers(emulator,name):
    _,endpoint,database=emulator();s3=setup(endpoint,name)
    for key,size,tag in [('logs/expired',3,'temp'),('logs/min',2,'temp'),('logs/max',5,'temp'),('logs/tag',3,'keep'),('other/prefix',3,'temp')]:
        s3.put_object(Bucket=name,Key=key,Body=b'x'*size,Tagging='kind='+tag)
    age(database,name)
    target=rule('rule + ü',filter={'And':{'Prefix':'logs/','Tags':[{'Key':'kind','Value':'temp'}],'ObjectSizeGreaterThan':2,'ObjectSizeLessThan':5}})
    configure(s3,name,{**target,'Status':'Disabled'})
    assert 'Expiration' not in s3.head_object(Bucket=name,Key='logs/expired')
    configure(s3,name,target)
    assert {r[0] for r in stored(database,name,4)}=={'logs/min','logs/max','logs/tag','other/prefix'}
    result=s3.put_object(Bucket=name,Key='logs/new',Body=b'new',Tagging='kind=temp')
    expiry=result['Expiration'];assert 'rule-id="rule%20%2B%20%C3%BC"' in expiry
    at=parsedate_to_datetime(expiry.split('"')[1]);expected=(int(time.time())//86400+2)*86400
    assert int(at.timestamp())==expected
    assert s3.head_object(Bucket=name,Key='logs/new')['Expiration']==expiry
    assert s3.get_object(Bucket=name,Key='logs/new')['Expiration']==expiry


def test_s3_lifecycle_noncurrent_age_kept_versions_and_promotion(emulator,name):
    _,endpoint,database=emulator();s3=setup(endpoint,name,'Enabled')
    versions=[s3.put_object(Bucket=name,Key='key',Body=str(i).encode())['VersionId'] for i in range(5)]
    age(database,name)
    with sqlite3.connect(database) as db:original=db.execute('SELECT noncurrent_at FROM s3_objects WHERE version=?',[versions[1]]).fetchone()[0]
    s3.delete_object(Bucket=name,Key='key',VersionId=versions[2])
    with sqlite3.connect(database) as db:assert db.execute('SELECT noncurrent_at FROM s3_objects WHERE version=?',[versions[1]]).fetchone()[0]==original
    configure(s3,name,rule(NoncurrentVersionExpiration={'NoncurrentDays':1,'NewerNoncurrentVersions':1}))
    assert {r[1] for r in stored(database,name,2)}=={versions[3],versions[4]}
    s3.delete_object(Bucket=name,Key='key',VersionId=versions[4])
    assert s3.get_object(Bucket=name,Key='key')['Body'].read()==b'3'
    with sqlite3.connect(database) as db:assert db.execute('SELECT noncurrent_at FROM s3_objects WHERE version=?',[versions[3]]).fetchone()[0] is None
    s3.put_object(Bucket=name,Key='key',Body=b'new')
    with sqlite3.connect(database) as db:assert db.execute('SELECT noncurrent_at FROM s3_objects WHERE version=?',[versions[3]]).fetchone()[0]>original


def test_s3_lifecycle_multipart_abort_is_prefix_scoped_and_cascades_parts(emulator,name):
    _,endpoint,database=emulator();s3=setup(endpoint,name)
    for key in ['expire/upload','keep/upload']:
        upload=s3.create_multipart_upload(Bucket=name,Key=key)['UploadId']
        s3.upload_part(Bucket=name,Key=key,UploadId=upload,PartNumber=1,Body=b'part')
    age(database,name)
    configure(s3,name,rule(filter={'Prefix':'expire/'},AbortIncompleteMultipartUpload={'DaysAfterInitiation':1}))
    deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        with sqlite3.connect(database) as db:
            remaining=db.execute('SELECT key FROM s3_uploads').fetchall()
            parts=db.execute('SELECT count(*) FROM s3_upload_parts').fetchone()[0]
        if remaining==[('keep/upload',)]:break
        time.sleep(.05)
    assert remaining==[('keep/upload',)] and parts==1
    assert s3.list_multipart_uploads(Bucket=name)['Uploads'][0]['Key']=='keep/upload'


@pytest.mark.parametrize('days', [0, 1])
def test_s3_lifecycle_multipart_cutoff_preserves_boundary_prefix_and_disabled_rules(emulator, name, days):
    process, endpoint, database = emulator(); s3 = setup(endpoint, name)
    keys = ['short/due', 'short/boundary', 'short/new', 'long/keep', 'disabled/keep', 'unmatched/keep']
    uploads = {}
    for key in keys:
        upload = s3.create_multipart_upload(Bucket=name, Key=key)['UploadId']
        uploads[key] = upload
        s3.upload_part(Bucket=name, Key=key, UploadId=upload, PartNumber=1, Body=b'preserved part')
    cutoff = (int(time.time()) // 86400 - days) * 86400
    with sqlite3.connect(database) as db:
        db.execute('UPDATE s3_uploads SET created=? WHERE bucket=?', [cutoff - 1, name])
        db.execute('UPDATE s3_uploads SET created=? WHERE id=?', [cutoff, uploads['short/boundary']])
        db.execute('UPDATE s3_uploads SET created=? WHERE id=?', [int(time.time()), uploads['short/new']])
    configure(s3, name,
              rule('short', filter={'Prefix': 'short/'}, AbortIncompleteMultipartUpload={'DaysAfterInitiation': days}),
              rule('long', filter={'Prefix': 'long/'}, AbortIncompleteMultipartUpload={'DaysAfterInitiation': 90}),
              rule('disabled', filter={'Prefix': 'disabled/'}, status='Disabled', AbortIncompleteMultipartUpload={'DaysAfterInitiation': 0}))
    expected = set(keys) - {'short/due'}
    assert {u['Key'] for u in s3.list_multipart_uploads(Bucket=name)['Uploads']} == expected
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM s3_upload_parts').fetchone()[0] == len(expected)
    process.kill(); process.wait(timeout=15); emulator()
    assert {u['Key'] for u in s3.list_multipart_uploads(Bucket=name)['Uploads']} == expected
    for key in expected:
        assert s3.list_parts(Bucket=name, Key=key, UploadId=uploads[key])['Parts'][0]['Size'] == len(b'preserved part')


def test_s3_lifecycle_noncurrent_candidate_cutoff_preserves_rule_boundaries(emulator,name):
    _,endpoint,database=emulator();s3=setup(endpoint,name,'Enabled')
    old={}
    for key in ['short/due','short/boundary','long/retained','disabled/retained']:
        old[key]=s3.put_object(Bucket=name,Key=key,Body=b'old')['VersionId']
        s3.put_object(Bucket=name,Key=key,Body=b'current')
    cutoff=(int(time.time())//86400-1)*86400
    with sqlite3.connect(database) as db:
        db.execute('UPDATE s3_objects SET modified=modified-? WHERE bucket=?',[200*86400,name])
        db.execute('UPDATE s3_objects SET noncurrent_at=? WHERE bucket=? AND noncurrent_at IS NOT NULL',[cutoff-1,name])
        db.execute('UPDATE s3_objects SET noncurrent_at=? WHERE bucket=? AND version=?',[cutoff,name,old['short/boundary']])
    configure(s3,name,
        rule('short',filter={'Prefix':'short/'},NoncurrentVersionExpiration={'NoncurrentDays':1}),
        rule('long',filter={'Prefix':'long/'},NoncurrentVersionExpiration={'NoncurrentDays':90}),
        rule('disabled',status='Disabled',NoncurrentVersionExpiration={'NoncurrentDays':1}))
    stored(database,name,7)
    for key,version in old.items():
        assert s3.get_object(Bucket=name,Key=key)['Body'].read()==b'current'
        if key=='short/due':
            with pytest.raises(ClientError,match='NoSuchVersion'):s3.get_object(Bucket=name,Key=key,VersionId=version)
        else:
            assert s3.get_object(Bucket=name,Key=key,VersionId=version)['Body'].read()==b'old'


def test_s3_lifecycle_current_candidates_preserve_midnight_and_future_date_boundaries(emulator, name):
    _, endpoint, database = emulator()
    s3 = setup(endpoint, name)
    for key in ['age/due', 'age/boundary', 'future/keep', 'marker-rule/keep']:
        s3.put_object(Bucket=name, Key=key, Body=b'preserve until due')
    cutoff = (int(time.time()) // 86400 - 1) * 86400
    with sqlite3.connect(database) as db:
        db.execute('UPDATE s3_objects SET modified=? WHERE bucket=?', [cutoff - 1, name])
        db.execute('UPDATE s3_objects SET modified=? WHERE bucket=? AND key=?', [cutoff, name, 'age/boundary'])
    future = datetime.datetime.now(datetime.timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0) + datetime.timedelta(days=30)
    configure(s3, name,
              rule('age', filter={'Prefix': 'age/'}, Expiration={'Days': 1}),
              rule('future', filter={'Prefix': 'future/'}, Expiration={'Date': future}),
              rule('markers', filter={'Prefix': 'marker-rule/'}, Expiration={'ExpiredObjectDeleteMarker': True}))
    stored(database, name, 3)
    with pytest.raises(ClientError, match='NoSuchKey'):
        s3.get_object(Bucket=name, Key='age/due')
    for key in ['age/boundary', 'future/keep', 'marker-rule/keep']:
        assert s3.get_object(Bucket=name, Key=key)['Body'].read() == b'preserve until due'


@pytest.mark.parametrize('expiration,retained', [({'NewerNoncurrentVersions': 2}, 3), ({}, 5)])
def test_s3_lifecycle_noncurrent_retention_without_an_age_threshold(emulator, name, expiration, retained):
    _, endpoint, database = emulator()
    s3 = setup(endpoint, name, 'Enabled')
    versions = {}
    for key in ['expire/object', 'keep/object']:
        versions[key] = [s3.put_object(Bucket=name, Key=key, Body=str(index).encode())['VersionId']
                         for index in range(5)]
    configured = rule(filter={'Prefix': 'expire/'}, NoncurrentVersionExpiration=expiration)
    configure(s3, name, configured)
    assert s3.get_bucket_lifecycle_configuration(Bucket=name)['Rules'] == [configured]
    stored(database, name, retained + 5)
    for key, ids in versions.items():
        for index, version in enumerate(ids):
            if key == 'expire/object' and index < 5 - retained:
                with pytest.raises(ClientError, match='NoSuchVersion'):
                    s3.get_object(Bucket=name, Key=key, VersionId=version)
            else:
                assert s3.get_object(Bucket=name, Key=key, VersionId=version)['Body'].read() == str(index).encode()
        assert s3.get_object(Bucket=name, Key=key)['Body'].read() == b'4'


def test_s3_lifecycle_notifications_use_service_identity_and_separate_event_types(emulator,name):
    from test_s3_eventbridge import listen,received
    _,endpoint,database=emulator();s3=setup(endpoint,name,'Enabled');sqs=client(endpoint,'sqs');events=client(endpoint,'events')
    direct,arn=queue(sqs,name+'-lifecycle');manual,manual_arn=queue(sqs,name+'-manual')
    bridge=listen(events,sqs,name+'-bridge',{'source':['aws.s3'],'detail':{'reason':['Lifecycle Expiration']}})
    s3.put_bucket_notification_configuration(Bucket=name,NotificationConfiguration={'EventBridgeConfiguration':{},'QueueConfigurations':[configuration(arn,events=['s3:LifecycleExpiration:*']),configuration(manual_arn,events=['s3:ObjectRemoved:*'],id='manual')]},SkipDestinationValidation=True)
    value=s3.put_object(Bucket=name,Key='object + ü',Body=b'data')['VersionId'];age(database,name)
    configure(s3,name,rule())
    event=records(sqs,direct)[0]
    assert event['eventName']=='LifecycleExpiration:DeleteMarkerCreated' and event['eventVersion']=='2.3'
    assert event['userIdentity']['principalId']=='s3.amazonaws.com'
    assert event['requestParameters']['sourceIPAddress']=='s3.amazonaws.com'
    envelope=received(sqs,bridge)
    assert envelope['detail-type']=='Object Deleted'
    assert envelope['detail']['reason']=='Lifecycle Expiration' and envelope['detail']['requester']=='s3.amazonaws.com'
    assert envelope['detail']['deletion-type']=='Delete Marker Created' and 'source-ip-address' not in envelope['detail']
    assert messages(sqs,manual,wait=1)==[]
    s3.delete_object(Bucket=name,Key='object + ü',VersionId=value)
    assert records(sqs,manual)[0]['eventName']=='ObjectRemoved:Delete'
    configure(s3,name,rule(Expiration={'ExpiredObjectDeleteMarker':True}))
    assert records(sqs,direct)[0]['eventName']=='LifecycleExpiration:Delete'
    assert received(sqs,bridge)['detail']['deletion-type']=='Permanently Deleted'


def test_s3_lifecycle_failed_notification_rolls_back_expiration_and_aging(emulator,name):
    _,endpoint,database=emulator();s3=setup(endpoint,name,'Enabled');sqs=client(endpoint,'sqs');_,arn=queue(sqs,name)
    s3.put_bucket_notification_configuration(Bucket=name,NotificationConfiguration={'QueueConfigurations':[configuration(arn,events=['s3:LifecycleExpiration:*'])]},SkipDestinationValidation=True)
    version=s3.put_object(Bucket=name,Key='rollback',Body=b'data')['VersionId'];age(database,name)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_lifecycle BEFORE INSERT ON s3_notifications BEGIN SELECT RAISE(ABORT,'injected lifecycle notification failure'); END")
    configure(s3,name,rule())
    with pytest.raises(ClientError):s3.list_objects_v2(Bucket=name)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT version,deleted,noncurrent_at FROM s3_objects').fetchall()==[(version,0,None)]
        assert db.execute('SELECT count(*) FROM s3_notifications').fetchone()[0]==0
        db.execute('DROP TRIGGER fail_lifecycle')
    with pytest.raises(ClientError,match='NoSuchKey'):s3.get_object(Bucket=name,Key='rollback')
    assert len(s3.list_object_versions(Bucket=name)['DeleteMarkers'])==1


def test_s3_lifecycle_notification_failure_isolated_across_buckets_and_restart(emulator,name):
    process,endpoint,database=emulator()
    failing=name+'-a-failing';healthy=name+'-z-healthy'
    s3=setup(endpoint,failing,'Enabled');setup(endpoint,healthy)
    sqs=client(endpoint,'sqs');_,arn=queue(sqs,name)
    s3.put_bucket_notification_configuration(Bucket=failing,NotificationConfiguration={'QueueConfigurations':[configuration(arn,events=['s3:LifecycleExpiration:*'])]},SkipDestinationValidation=True)
    version=s3.put_object(Bucket=failing,Key='rollback',Body=b'data')['VersionId']
    s3.put_object(Bucket=healthy,Key='expire',Body=b'old')
    s3.put_object(Bucket=healthy,Key='keep',Body=b'healthy')
    configure(s3,failing,rule())
    configure(s3,healthy,rule(filter={'Prefix':'expire'}))
    with sqlite3.connect(database) as db:
        db.execute('BEGIN IMMEDIATE')
        db.execute("CREATE TRIGGER fail_lifecycle BEFORE INSERT ON s3_notifications BEGIN SELECT RAISE(ABORT,'injected lifecycle notification failure'); END")
        db.execute('UPDATE s3_objects SET modified=modified-? WHERE bucket IN (?,?)',[3*86400,failing,healthy])
    # Observe background progress before any API request can run a lifecycle sweep.
    assert [row[0] for row in stored(database,healthy,1)]==['keep']
    assert s3.get_object(Bucket=healthy,Key='keep')['Body'].read()==b'healthy'
    assert [item['Key'] for item in s3.list_objects_v2(Bucket=healthy)['Contents']]==['keep']
    with pytest.raises(ClientError,match='NoSuchKey'):s3.get_object(Bucket=healthy,Key='expire')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT version,deleted,noncurrent_at FROM s3_objects WHERE bucket=?',[failing]).fetchall()==[(version,0,None)]
        assert db.execute('SELECT count(*) FROM s3_notifications').fetchone()[0]==0
    process.kill();process.wait(timeout=10);emulator()
    assert s3.get_object(Bucket=healthy,Key='keep')['Body'].read()==b'healthy'
    assert [item['Key'] for item in s3.list_objects_v2(Bucket=healthy)['Contents']]==['keep']
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT version,deleted,noncurrent_at FROM s3_objects WHERE bucket=?',[failing]).fetchall()==[(version,0,None)]
        db.execute('DROP TRIGGER fail_lifecycle')
    rows=stored(database,failing,2)
    assert sum(row[2] for row in rows)==1
    for _ in range(2):
        with pytest.raises(ClientError,match='NoSuchKey'):s3.get_object(Bucket=failing,Key='rollback')
        assert len(s3.list_object_versions(Bucket=failing)['DeleteMarkers'])==1
    assert s3.get_object(Bucket=failing,Key='rollback',VersionId=version)['Body'].read()==b'data'


def test_s3_lifecycle_absolute_dates_legacy_prefix_and_day_rounding(emulator,name):
    _,endpoint,database=emulator();s3=setup(endpoint,name)
    s3.put_object(Bucket=name,Key='past/object',Body=b'expire')
    past=datetime.datetime.now(datetime.timezone.utc).replace(hour=0,minute=0,second=0,microsecond=0)-datetime.timedelta(days=1)
    legacy={'ID':'legacy','Status':'Enabled','Prefix':'past/','Expiration':{'Date':past}}
    configure(s3,name,legacy);stored(database,name,0)
    configure(s3,name,rule())
    s3.put_object(Bucket=name,Key='rounding',Body=b'wait')
    # Yesterday at 00:00 still expires at tomorrow's midnight under Days=1.
    yesterday=(int(time.time())//86400-1)*86400
    with sqlite3.connect(database) as db:db.execute('UPDATE s3_objects SET modified=? WHERE key=?',[yesterday,'rounding'])
    assert s3.get_object(Bucket=name,Key='rounding')['Body'].read()==b'wait'
    with sqlite3.connect(database) as db:db.execute('UPDATE s3_objects SET modified=? WHERE key=?',[yesterday-1,'rounding'])
    with pytest.raises(ClientError,match='NoSuchKey'):s3.get_object(Bucket=name,Key='rounding')


def test_s3_lifecycle_noncurrent_migration_restart_and_independent_build(emulator,name):
    binary=os.environ.get('AWS_MOCK_S3_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_S3_BINARY')
    process,endpoint,database=emulator(executable=binary);s3=setup(endpoint,name,'Enabled')
    older=s3.put_object(Bucket=name,Key='key',Body=b'old')['VersionId']
    newer=s3.put_object(Bucket=name,Key='key',Body=b'new')['VersionId']
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('DROP INDEX s3_noncurrent_expiration')
        db.execute('ALTER TABLE s3_objects DROP COLUMN noncurrent_at')
        db.execute('UPDATE s3_objects SET modified=modified-?', [3*86400])
    process,_,_=emulator(executable=binary)
    with sqlite3.connect(database) as db:
        since=db.execute('SELECT noncurrent_at FROM s3_objects WHERE version=?',[older]).fetchone()[0]
        assert since==db.execute('SELECT modified FROM s3_objects WHERE version=?',[newer]).fetchone()[0]
        assert db.execute('SELECT noncurrent_at FROM s3_objects WHERE version=?',[newer]).fetchone()[0] is None
        tables={r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert not {'queues','lambda_functions','msk_clusters','dynamodb_tables'} & tables
    response=configure(s3,name,rule(NoncurrentVersionExpiration={'NoncurrentDays':1}))
    assert response['TransitionDefaultMinimumObjectSize']=='all_storage_classes_128K'
    malformed='<LifecycleConfiguration><Rule><Status>Enabled</Status><Filter>invalid</Filter><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>'
    assert requests.put(endpoint+'/'+name+'?lifecycle',data=malformed,timeout=5).status_code==400
    assert stored(database,name,1)[0][1]==newer
    process.kill();process.wait(timeout=10);emulator()
    assert s3.get_bucket_lifecycle_configuration(Bucket=name)['Rules']==[rule(NoncurrentVersionExpiration={'NoncurrentDays':1})]
    assert s3.get_object(Bucket=name,Key='key')['Body'].read()==b'new'


def test_s3_lifecycle_expiration_headers_copy_multipart_current_and_old_versions(emulator,name):
    _,endpoint,_=emulator();s3=setup(endpoint,name,'Enabled')
    configure(s3,name,rule('later',Expiration={'Days':5}),rule('earlier',Expiration={'Days':2}))
    first=s3.put_object(Bucket=name,Key='key',Body=b'first')
    assert 'rule-id="earlier"' in first['Expiration']
    copied=s3.copy_object(Bucket=name,Key='copy',CopySource={'Bucket':name,'Key':'key'})
    assert copied['Expiration']==first['Expiration']
    newer=s3.put_object(Bucket=name,Key='key',Body=b'second')
    assert 'Expiration' not in s3.head_object(Bucket=name,Key='key',VersionId=first['VersionId'])
    assert s3.head_object(Bucket=name,Key='key',VersionId=newer['VersionId'])['Expiration']==newer['Expiration']
    upload=s3.create_multipart_upload(Bucket=name,Key='multipart')['UploadId']
    part=s3.upload_part(Bucket=name,Key='multipart',UploadId=upload,PartNumber=1,Body=b'part')
    completed=s3.complete_multipart_upload(Bucket=name,Key='multipart',UploadId=upload,MultipartUpload={'Parts':[{'PartNumber':1,'ETag':part['ETag']}]})
    assert completed['Expiration']==first['Expiration']
    assert s3.head_object(Bucket=name,Key='multipart')['Expiration']==completed['Expiration']


def test_s3_lifecycle_embedded_s3_router_expires_without_cli_or_other_services(tmp_path,name):
    import subprocess
    binary=os.environ.get('AWS_MOCK_S3_EMBEDDED')
    if not binary:pytest.skip('Set AWS_MOCK_S3_EMBEDDED to the S3-only example')
    database=tmp_path/'embedded.sqlite'
    process=subprocess.Popen([binary],env={**os.environ,'AWS_MOCK_BIND':'127.0.0.1:0','AWS_MOCK_DATA':str(database)},stdout=subprocess.PIPE,text=True)
    try:
        line=process.stdout.readline().strip();assert 'address=' in line,line
        endpoint='http://'+line.split('address=')[1]
        s3=setup(endpoint,name);s3.put_object(Bucket=name,Key='old',Body=b'expire');age(database,name)
        configure(s3,name,rule())
        with sqlite3.connect(database) as db:
            assert db.execute('SELECT count(*) FROM s3_objects').fetchone()[0]==1
            tables={r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            # S3 request metrics use the shared durable metric outbox.
            assert all(table.startswith(('s3_','sqlite_')) or table in {'service_metric_owners','service_metric_pending'} for table in tables)
        destination=name+'-destination'
        s3.create_bucket(Bucket=destination)
        s3.list_buckets()
        # An unrelated request leaves this embedded bucket alone. Copy must
        # expire its source before reading it, even across bucket boundaries.
        with sqlite3.connect(database) as db:
            assert db.execute('SELECT count(*) FROM s3_objects').fetchone()[0]==1
        with pytest.raises(ClientError,match='NoSuchKey'):
            s3.copy_object(Bucket=destination,Key='copy',CopySource={'Bucket':name,'Key':'old'})
        assert s3.list_objects_v2(Bucket=destination)['KeyCount']==0
        with pytest.raises(ClientError,match='NoSuchKey'):s3.get_object(Bucket=name,Key='old')
        with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM s3_objects').fetchone()[0]==0
    finally:
        process.terminate();process.wait(timeout=10)


def test_legacy_lifecycle_round_trip_and_expiration_after_restart(emulator, name):
    process, endpoint, database = emulator()
    s3 = setup(endpoint, name)
    for key in ['expiry/item', 'keep/item']:
        s3.put_object(Bucket=name, Key=key, Body=b'data')
    rules = [{'ID': 'legacy', 'Status': 'Enabled', 'Prefix': 'expiry/', 'Expiration': {'Days': 2}}]
    s3.put_bucket_lifecycle(Bucket=name, LifecycleConfiguration={'Rules': rules})
    assert s3.get_bucket_lifecycle(Bucket=name)['Rules'] == rules
    process.terminate()
    process.wait(timeout=10)
    age(database, name, days=4)
    emulator()
    assert s3.get_bucket_lifecycle(Bucket=name)['Rules'] == rules
    assert s3.get_bucket_lifecycle_configuration(Bucket=name)['Rules'] == rules
    assert [row['Key'] for row in s3.list_objects_v2(Bucket=name)['Contents']] == ['keep/item']
    s3.delete_bucket_lifecycle(Bucket=name)
    with pytest.raises(ClientError, match='NoSuchLifecycleConfiguration'):
        s3.get_bucket_lifecycle(Bucket=name)
