"""Optional archive tier changes atomically enqueue native S3 and EventBridge events."""
import json
import sqlite3
import time
from urllib.parse import unquote_plus

import pytest
from botocore.exceptions import ClientError
from test_sns import client, queue, messages
from test_s3_notifications import configuration, records
from test_s3_eventbridge import listen, received
from test_scheduler import wait


def test_archive_tier_events_are_atomic_versioned_and_not_repeated(emulator,name):
    process,endpoint,state=emulator()
    api,sqs,events=[client(endpoint,kind) for kind in ['s3','sqs','events']]
    api.create_bucket(Bucket=name)
    api.put_bucket_versioning(Bucket=name,VersioningConfiguration={'Status':'Enabled'})
    url,arn=queue(sqs,'tier-events')
    event_url=listen(events,sqs,'tier-events-bus',{'source':['aws.s3'],
        'detail-type':['Object Access Tier Changed'],'detail':{'bucket':{'name':[name]}}})
    api.put_bucket_notification_configuration(Bucket=name,NotificationConfiguration={
        'QueueConfigurations':[configuration(arn,events=['s3:IntelligentTiering'],prefix='data/')],
        'EventBridgeConfiguration':{}},SkipDestinationValidation=True)
    api.put_bucket_intelligent_tiering_configuration(Bucket=name,Id='archive',IntelligentTieringConfiguration={
        'Id':'archive','Status':'Enabled','Filter':{'Prefix':'data/'},
        'Tierings':[{'Days':90,'AccessTier':'ARCHIVE_ACCESS'},{'Days':180,'AccessTier':'DEEP_ARCHIVE_ACCESS'}]})
    key='data/space + ü'
    result=api.put_object(Bucket=name,Key=key,Body=b'x'*131072,StorageClass='INTELLIGENT_TIERING')
    version=result['VersionId']
    api.put_object(Bucket=name,Key='other',Body=b'x'*131072,StorageClass='INTELLIGENT_TIERING')
    # Advance only stored access ages, leaving the native background worker to do the transition.
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER reject_tier_event BEFORE INSERT ON s3_notifications WHEN json_extract(NEW.document,'$.Records[0].eventName')='IntelligentTiering' BEGIN SELECT RAISE(ABORT,'notification unavailable'); END")
        db.execute('UPDATE s3_objects SET accessed=? WHERE bucket=?',(int(time.time())-100*86400,name))
        db.execute("UPDATE s3_buckets SET configuration=json_set(configuration,'$.tieringScannedAt',0) WHERE name=?",(name,))
    with pytest.raises(ClientError):api.head_object(Bucket=name,Key=key)
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT access_tier FROM s3_objects WHERE bucket=? AND key=?',(name,key)).fetchone()[0] not in ['ARCHIVE_ACCESS','DEEP_ARCHIVE_ACCESS']
        assert db.execute("SELECT count(*) FROM s3_notifications WHERE json_extract(document,'$.detail-type')='Object Access Tier Changed'").fetchone()[0]==0
        db.execute('DROP TRIGGER reject_tier_event')
    previous=None
    for days,tier in [(100,'ARCHIVE_ACCESS'),(200,'DEEP_ARCHIVE_ACCESS')]:
        with sqlite3.connect(state) as db:
            db.execute('UPDATE s3_objects SET accessed=? WHERE bucket=?',(int(time.time())-days*86400,name))
            db.execute("UPDATE s3_buckets SET configuration=json_set(configuration,'$.tieringScannedAt',0) WHERE name=?",(name,))
        wait(lambda:api.head_object(Bucket=name,Key=key).get('ArchiveStatus')==tier)
        direct=records(sqs,url)[0];event=received(sqs,event_url)
        assert direct['eventName']=='IntelligentTiering'
        assert direct['eventVersion']=='2.3'
        assert direct['intelligentTieringEventData']=={'destinationAccessTier':tier}
        assert 'lifecycleEventData' not in direct
        obj=direct['s3']['object']
        assert unquote_plus(obj['key'])==key and obj['versionId']==version
        assert obj['size']==131072 and obj['eTag']==result['ETag'].strip('"')
        if previous:assert int(obj['sequencer'],16)>int(previous,16)
        previous=obj['sequencer']
        assert event['detail-type']=='Object Access Tier Changed'
        assert event['detail']['destination-access-tier']==tier
        assert event['detail']['requester']=='s3.amazonaws.com'
        assert event['detail']['object']=={'key':key,'size':131072,'etag':result['ETag'].strip('"'),
            'version-id':version,'sequencer':obj['sequencer']}
        assert 'destination-storage-class' not in event['detail']
        process.kill();process.wait(timeout=10);process,_,_=emulator()
        api.head_object(Bucket=name,Key=key)
        assert messages(sqs,url,wait=1)==[]
        assert messages(sqs,event_url,wait=1)==[]
    # Restoring to the frequent tier must not emit a new archive-transition event.
    api.restore_object(Bucket=name,Key=key,RestoreRequest={})
    assert api.get_object(Bucket=name,Key=key)['Body'].read()==b'x'*131072
    assert messages(sqs,url,wait=1)==[]
    assert messages(sqs,event_url,wait=1)==[]
