"""Metric filters publish to independent CloudWatch with replay-safe per-event samples."""
import datetime as dt
import json
import os
import sqlite3
import time

import pytest
import requests
from botocore.exceptions import ClientError

from test_discovered_logs import services, until
from test_logs_metrics import definition, put, points
from test_logs import setup
from test_sns import client
from test_cloudwatch_alarms import recent, state
from test_cloudwatch_streams import put as stream
from test_service_discovery import publish
from test_firehose_discovered_s3 import rows
from test_secretsmanager_discovered_writes import delayed_kms


def stack(services,**transformation):
    target,endpoint,cdb=services('cloudwatch');cw=client(endpoint,'cloudwatch')
    source,endpoint,db=services('logs');logs=client(endpoint,'logs');setup(logs,'application')
    logs.put_metric_filter(**definition(**transformation))
    return source,target,logs,cw,db,cdb


def pending(db):return rows(db,'SELECT id,attempts,last_error,remote_sample,document FROM logs_metric_pending ORDER BY id')
def resume(db):
    with sqlite3.connect(db) as sql:sql.execute('UPDATE logs_metric_pending SET available=0')

def sample(cw,value,count=1,**fields):
    def found():
        values=points(cw,**fields)
        return values if len(values)==1 and values[0]['Sum']==value and values[0]['SampleCount']==count else None
    return until(found)[0]


def private(cw,key,datum,account='000000000000',region='us-east-1'):
    with requests.Session() as http:
        http.trust_env=False
        return http.post(cw.meta.endpoint_url,headers={'x-amz-target':'AwsEmulatedCloudWatch.PublishLogSample','authorization':f'AWS4-HMAC-SHA256 Credential={account}/19700101/{region}/cloudwatch/aws4_request, SignedHeaders=host, Signature=local'},json={'SampleId':key,'Datum':datum},timeout=5)


def test_independent_counts_dimensions_scope_alarms_and_restart(services):
    source,target,logs,cw,db,cdb=stack(services)
    at=int(recent().timestamp()*1000)
    assert not rows(db,"SELECT 1 FROM sqlite_master WHERE name='cloudwatch_samples'")
    assert not rows(cdb,"SELECT 1 FROM sqlite_master WHERE name='logs_groups'")
    cw.put_metric_alarm(AlarmName='errors',Namespace='Application',MetricName='Errors',Statistic='Sum',Period=60,EvaluationPeriods=1,ComparisonOperator='GreaterThanThreshold',Threshold=1)
    put(logs,['INFO skip','ERROR first','ERROR second'],at=at);sample(cw,2,2);state(cw,'ALARM','errors')
    config=definition(name='bytes',pattern='{ $.amount = * && $.region = * }',dimensions={'Region':'$.region'},unit='Bytes')
    config['metricTransformations'][0].update(metricValue='$.amount',metricName='Bytes')
    logs.put_metric_filter(**config);put(logs,['{"amount":2.5,"region":"界"}','{"amount":3,"region":"界"}','{"amount":"bad","region":"界"}'])
    sample(cw,5.5,2,name='Bytes',dimensions=[{'Name':'Region','Value':'界'}],unit='Bytes')
    for account,region in [('111122223333','us-east-1'),('000000000000','eu-west-1')]:
        other=client(logs.meta.endpoint_url,'logs',account=account,region=region);setup(other,'application');other.put_metric_filter(**definition());put(other,['ERROR scoped'])
        sample(client(cw.meta.endpoint_url,'cloudwatch',account=account,region=region),1)
    until(lambda:not pending(db))
    source.kill();source.wait(timeout=10);target.kill();target.wait(timeout=10)
    services('cloudwatch');services('logs');sample(cw,2,2)
    put(logs,['ERROR restart'],at=at+3);sample(cw,3,3)


def test_defaults_and_matches_accumulate_across_batches_and_restarts(services):
    source,target,logs,cw,db,_=stack(services,defaultValue=7)
    at=int(recent().timestamp()*1000)
    put(logs,['INFO first','INFO second'],at=at);sample(cw,14,2)
    put(logs,['INFO another'],at=at+2);sample(cw,21,3)
    until(lambda:not pending(db));source.kill();source.wait(timeout=10);target.kill();target.wait(timeout=10)
    services('logs');services('cloudwatch')
    put(logs,['ERROR later'],at=at+3);sample(cw,22,4)
    put(logs,['INFO default','ERROR again'],at=at+4);sample(cw,30,6)
    assert rows(db,'SELECT remote_sample,pending_id,sample_id FROM logs_metric_windows')==[]


def test_missing_discovery_outage_and_deleted_source_preserve_samples(services,tmp_path):
    source,target,logs,cw,db,_=stack(services)
    publish(tmp_path,{'logs':logs.meta.endpoint_url});put(logs,['ERROR retained'])
    until(lambda:pending(db) and pending(db)[0][1]>0)
    changed=definition();changed['metricTransformations'][0]['metricName']='Updated'
    logs.put_metric_filter(**changed);put(logs,['ERROR new definition'])
    logs.delete_log_group(logGroupName='application')
    source.kill();source.wait(timeout=10);target.kill();target.wait(timeout=10)
    process,_,_=services('logs',discovery=False)
    assert len(pending(db))==2
    process.kill();process.wait(timeout=10);services('cloudwatch');services('logs');resume(db)
    sample(cw,1);sample(cw,1,name='Updated');until(lambda:not pending(db))


def test_atomic_ingestion_and_failed_remote_publication(services):
    _,_,logs,cw,db,cdb=stack(services,defaultValue=7)
    at=int(recent().timestamp()*1000);put(logs,['INFO default'],at=at);sample(cw,7);until(lambda:not pending(db))
    with sqlite3.connect(db) as sql:sql.execute("CREATE TRIGGER refuse BEFORE INSERT ON logs_metric_pending BEGIN SELECT RAISE(ABORT,'ingestion failed'); END")
    with pytest.raises(ClientError):put(logs,['ERROR rolled back'],at=at+1)
    assert len(logs.filter_log_events(logGroupName='application')['events'])==1
    assert rows(db,'SELECT count(*) FROM logs_metric_windows')==[(0,)]
    with sqlite3.connect(db) as sql:sql.execute('DROP TRIGGER refuse')
    with sqlite3.connect(cdb) as sql:sql.execute("CREATE TRIGGER refuse BEFORE INSERT ON cloudwatch_log_samples WHEN NEW.document IS NOT NULL BEGIN SELECT RAISE(ABORT,'receipt failed'); END")
    put(logs,['ERROR measured'],at=at+2);until(lambda:pending(db) and pending(db)[0][1]>0)
    sample(cw,7)
    assert rows(cdb,'SELECT count(*) FROM cloudwatch_log_samples')==[(1,)]
    with sqlite3.connect(cdb) as sql:sql.execute('DROP TRIGGER refuse')
    resume(db);sample(cw,8,2);until(lambda:not pending(db))


def test_lost_ack_does_not_duplicate_metric_or_stream_records(services):
    source,target,logs,cw,db,cdb=stack(services)
    stream(cw)
    with sqlite3.connect(db) as sql:sql.execute("CREATE TRIGGER refuse BEFORE DELETE ON logs_metric_pending BEGIN SELECT RAISE(ABORT,'ack lost'); END")
    put(logs,['ERROR only once']);sample(cw,1);until(lambda:pending(db) and pending(db)[0][1]>0)
    stream_count=rows(cdb,'SELECT count(*) FROM cloudwatch_stream_records')[0][0]
    assert stream_count==1
    source.kill();source.wait(timeout=10);target.kill();target.wait(timeout=10)
    with sqlite3.connect(db) as sql:sql.execute('DROP TRIGGER refuse')
    services('cloudwatch');services('logs');resume(db);until(lambda:not pending(db))
    sample(cw,1)
    assert rows(cdb,'SELECT count(*) FROM cloudwatch_stream_records')==[(stream_count,)]


def test_late_original_default_does_not_duplicate_retained_sample(services,tmp_path):
    _,_,logs,cw,db,cdb=stack(services,defaultValue=7)
    publish(tmp_path,{'logs':logs.meta.endpoint_url})
    at=int(recent().timestamp()*1000);put(logs,['INFO default'],at=at)
    original=pending(db)[0];key,datum=original[3],json.loads(original[4])
    put(logs,['ERROR measurement'],at=at+1)
    publish(tmp_path,services.endpoints);resume(db);sample(cw,8,2);until(lambda:not pending(db))
    for _ in range(2):assert private(cw,key,datum).status_code==200
    sample(cw,8,2)
    assert rows(cdb,'SELECT sample IS NOT NULL,document IS NOT NULL FROM cloudwatch_log_samples WHERE id=?',[key])==[(1,1)]
    # The same opaque ID in another account has its own receipt.
    assert private(cw,key,datum,account='111122223333').status_code==200
    sample(client(cw.meta.endpoint_url,'cloudwatch',account='111122223333'),7)


def test_inflight_default_response_and_concurrent_matching_logs(services,tmp_path):
    _,_,logs,cw,db,_=stack(services,defaultValue=7)
    at=int(recent().timestamp()*1000)
    with delayed_kms(services,tmp_path,cw.meta.endpoint_url,action='PublishLogSample',service='cloudwatch') as (accepted,release):
        put(logs,['INFO default'],at=at);assert accepted.wait(5)
        sample(cw,7)
        put(logs,['ERROR while publishing'],at=at+1)
        logs.tag_log_group(logGroupName='application',tags={'concurrent':'saved'})
        release.set()
    sample(cw,8,2);until(lambda:not pending(db))
    assert logs.list_tags_log_group(logGroupName='application')['tags']=={'concurrent':'saved'}


def test_two_independent_log_databases_cannot_collide(emulator,services,tmp_path):
    _,_,logs,cw,db,cdb=stack(services)
    _,endpoint,second=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ['AWS_MOCK_LOGS_BINARY'])
    other=client(endpoint,'logs');setup(other,'application');other.put_metric_filter(**definition())
    put(logs,['ERROR first database']);put(other,['ERROR second database']);sample(cw,2,2)
    until(lambda:not pending(db) and not pending(second))
    assert rows(cdb,'SELECT count(DISTINCT id) FROM cloudwatch_log_samples')==[(2,)]


def test_backlogged_old_timestamps_publish_without_public_api_time_limit(services,tmp_path):
    _,_,logs,cw,db,_=stack(services)
    publish(tmp_path,{'logs':logs.meta.endpoint_url});put(logs,['ERROR delayed'])
    row=pending(db)[0];datum=json.loads(row[4]);datum['Timestamp']=time.time()-30*86400
    with sqlite3.connect(db) as sql:sql.execute('UPDATE logs_metric_pending SET document=? WHERE id=?',[json.dumps(datum),row[0]])
    publish(tmp_path,services.endpoints);resume(db);until(lambda:not pending(db))
    start=dt.datetime.fromtimestamp(datum['Timestamp'],dt.timezone.utc)-dt.timedelta(minutes=1)
    values=cw.get_metric_statistics(Namespace='Application',MetricName='Errors',StartTime=start,EndTime=start+dt.timedelta(minutes=3),Period=60,Statistics=['Sum','SampleCount'])['Datapoints']
    assert len(values)==1 and values[0]['Sum']==1 and values[0]['SampleCount']==1


def test_remote_filter_remains_remote_when_cloudwatch_is_added(emulator,services,tmp_path):
    full=os.environ.get('AWS_MOCK_METRICS_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_METRICS_FULL_BINARY')
    _,endpoint,_=services('cloudwatch');cw=client(endpoint,'cloudwatch')
    process,endpoint,db=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ['AWS_MOCK_LOGS_BINARY'])
    logs=client(endpoint,'logs');setup(logs,'application');logs.put_metric_filter(**definition(defaultValue=7))
    at=int(recent().timestamp()*1000);put(logs,['INFO default'],at=at);sample(cw,7);until(lambda:not pending(db))
    process.kill();process.wait(timeout=10);emulator(executable=full)
    logs.put_metric_filter(**definition(defaultValue=7))
    put(logs,['ERROR additional'],at=at+1);sample(cw,8,2);until(lambda:not pending(db))
    assert points(client(endpoint,'cloudwatch'))==[]
    assert rows(db,'SELECT remote FROM logs_metric_filters')==[(1,)]


def test_legacy_filter_and_published_default_stay_local_through_module_removal(emulator,services,tmp_path):
    full=os.environ.get('AWS_MOCK_METRICS_FULL_BINARY');legacy=os.environ.get('AWS_MOCK_METRICS_LEGACY_BINARY')
    if not full or not legacy:pytest.skip('Set full and legacy executables')
    _,endpoint,_=services('cloudwatch');remote=client(endpoint,'cloudwatch')
    process,endpoint,db=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=legacy)
    logs,cw=client(endpoint,'logs'),client(endpoint,'cloudwatch');setup(logs,'application');logs.put_metric_filter(**definition(defaultValue=7))
    at=int(recent().timestamp()*1000);put(logs,['INFO original'],at=at);sample(cw,7)
    process.kill();process.wait(timeout=10)
    process,_,_=emulator(executable=os.environ['AWS_MOCK_LOGS_BINARY'])
    logs.put_metric_filter(**definition(defaultValue=7));put(logs,['ERROR additional'],at=at+1)
    assert len(pending(db))==1 and all(v[3] is None for v in pending(db))
    assert rows(db,'SELECT remote FROM logs_metric_filters')==[(0,)]
    assert points(remote)==[]
    process.kill();process.wait(timeout=10);emulator(executable=full)
    sample(cw,8,2);assert points(remote)==[]


def test_receiver_failure_does_not_block_other_accounts(services):
    _,_,logs,cw,db,cdb=stack(services)
    other=client(logs.meta.endpoint_url,'logs',account='111122223333');setup(other,'application');other.put_metric_filter(**definition())
    with sqlite3.connect(cdb) as sql:sql.execute("CREATE TRIGGER refuse BEFORE INSERT ON cloudwatch_log_samples WHEN NEW.account='000000000000' BEGIN SELECT RAISE(ABORT,'first account unavailable'); END")
    put(logs,['ERROR pending','ERROR second']);put(other,['ERROR healthy'])
    sample(client(cw.meta.endpoint_url,'cloudwatch',account='111122223333'),1)
    assert points(cw)==[]
    assert len(pending(db))==2
    with sqlite3.connect(cdb) as sql:sql.execute('DROP TRIGGER refuse')
    resume(db);sample(cw,2,2);until(lambda:not pending(db))


def test_sample_ids_reject_changed_payload_and_bad_private_requests(services):
    _,_,logs,cw,db,cdb=stack(services,defaultValue=7)
    put(logs,['INFO default','ERROR same batch']);sample(cw,8,2);until(lambda:not pending(db))
    key,raw=rows(cdb,'SELECT id,document FROM cloudwatch_log_samples WHERE document IS NOT NULL')[0]
    datum=json.loads(raw)
    assert private(cw,key,datum).status_code==200
    assert private(cw,key,dict(datum,Value=99)).status_code==400
    for invalid in [dict(datum,Dimensions=[{'Name':'x','Value':'a'},{'Name':'x','Value':'b'}]),dict(datum,Timestamp=-1),dict(datum,RemoveRemoteSample=key),dict(datum,Unit='invalid')]:
        assert private(cw,key,invalid).status_code==400
    sample(cw,8,2)
    assert rows(cdb,'SELECT count(*) FROM cloudwatch_samples')==[(2,)]


def test_filter_replacement_while_default_is_inflight_preserves_both_generations(services,tmp_path):
    _,_,logs,cw,db,_=stack(services,defaultValue=7)
    at=int(recent().timestamp()*1000)
    with delayed_kms(services,tmp_path,cw.meta.endpoint_url,action='PublishLogSample',service='cloudwatch') as (accepted,release):
        put(logs,['INFO original default'],at=at);assert accepted.wait(5)
        logs.delete_metric_filter(logGroupName='application',filterName='errors')
        logs.put_metric_filter(**definition(defaultValue=9))
        put(logs,['INFO new default','ERROR new measurement'],at=at+1)
        release.set()
    sample(cw,17,3);until(lambda:not pending(db))
    put(logs,['INFO after measurement'],at=at+3);sample(cw,26,4)


def test_remote_receipts_survive_destination_feature_upgrade(emulator,services,tmp_path):
    full=os.environ.get('AWS_MOCK_METRICS_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_METRICS_FULL_BINARY')
    target,endpoint,cdb=emulator(executable=os.environ['AWS_MOCK_CLOUDWATCH_BINARY']);cw=client(endpoint,'cloudwatch')
    _,endpoint,db=services('logs');logs=client(endpoint,'logs');setup(logs,'application')
    publish(tmp_path,dict(services.endpoints,cloudwatch=cw.meta.endpoint_url))
    config=definition();config['metricTransformations'][0]['metricValue']='1.23456789012345e-90'
    logs.put_metric_filter(**config)
    with sqlite3.connect(db) as sql:sql.execute("CREATE TRIGGER refuse BEFORE DELETE ON logs_metric_pending BEGIN SELECT RAISE(ABORT,'lost acknowledgement'); END")
    put(logs,['ERROR once']);sample(cw,1.23456789012345e-90)
    until(lambda:pending(db) and pending(db)[0][1]>0)
    target.kill();target.wait(timeout=10);emulator(executable=full)
    with sqlite3.connect(db) as sql:sql.execute('DROP TRIGGER refuse')
    resume(db);until(lambda:not pending(db));sample(cw,1.23456789012345e-90)
    assert rows(cdb,'SELECT count(*) FROM cloudwatch_samples')==[(1,)]


@pytest.mark.parametrize('published',[False,True])
def test_legacy_remote_replacement_queue_and_tombstone_survive_upgrade(emulator,services,tmp_path,published):
    legacy=os.environ.get('AWS_MOCK_LOGS_LEGACY_BINARY')
    if not legacy:pytest.skip('Set AWS_MOCK_LOGS_LEGACY_BINARY')
    _,endpoint,cdb=services('cloudwatch');cw=client(endpoint,'cloudwatch')
    source,endpoint,db=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=legacy)
    logs=client(endpoint,'logs');setup(logs,'application');logs.put_metric_filter(**definition(defaultValue=7))
    if not published:publish(tmp_path,{'logs':endpoint})
    at=int(recent().timestamp()*1000);put(logs,['INFO legacy default'],at=at)
    if published:
        sample(cw,7);until(lambda:not pending(db))
        key,raw=rows(cdb,'SELECT id,document FROM cloudwatch_log_samples')[0]
        publish(tmp_path,{'logs':endpoint})
    else:
        original=pending(db)[0];key,raw=original[3],original[4]
    put(logs,['ERROR legacy replacement'],at=at+1)
    queued=pending(db)
    assert len(queued)==1 and json.loads(queued[0][4])['RemoveRemoteSample']==key
    source.kill();source.wait(timeout=10)
    emulator(executable=os.environ['AWS_MOCK_LOGS_BINARY'])
    publish(tmp_path,services.endpoints);resume(db);sample(cw,1);until(lambda:not pending(db))
    for _ in range(2):assert private(cw,key,json.loads(raw)).status_code==200
    sample(cw,1)
    assert rows(cdb,'SELECT sample FROM cloudwatch_log_samples WHERE id=?',[key])==[(None,)]
    put(logs,['INFO new default'],at=at+2);sample(cw,8,2)


def test_system_dimensions_scope_fallback_updates_and_lost_ack(services):
    source,target,logs,cw,db,cdb=stack(services)
    config=dict(definition(pattern='{ $.amount = * || $.region = * }',dimensions={'Region':'$.region'}),emitSystemFieldDimensions=['@aws.region','@aws.account'])
    config['metricTransformations'][0]['metricValue']='$.amount'
    logs.put_metric_filter(**config)
    with sqlite3.connect(db) as sql:sql.execute("CREATE TRIGGER refuse BEFORE DELETE ON logs_metric_pending BEGIN SELECT RAISE(ABORT,'ack lost'); END")
    put(logs,['{"amount":3,"region":"eu"}','{"amount":2}'])
    dimensions=[{'Name':'Region','Value':'eu'},{'Name':'@aws.region','Value':'us-east-1'},{'Name':'@aws.account','Value':'000000000000'}]
    sample(cw,3,dimensions=dimensions)
    # Failed acknowledgement holds later samples in the same account/region.
    until(lambda:pending(db) and pending(db)[0][1]>0)
    source.kill();source.wait(timeout=10);target.kill();target.wait(timeout=10)
    with sqlite3.connect(db) as sql:sql.execute('DROP TRIGGER refuse')
    services('cloudwatch');services('logs');resume(db);until(lambda:not pending(db))
    sample(cw,3,dimensions=list(reversed(dimensions)));sample(cw,2,dimensions=dimensions[1:])
    assert rows(cdb,'SELECT count(*) FROM cloudwatch_samples')==[(2,)]
    for account,region in [('111122223333','us-east-1'),('000000000000','eu-west-1')]:
        other=client(logs.meta.endpoint_url,'logs',account=account,region=region);setup(other,'application')
        other.put_metric_filter(**config);put(other,['{"amount":4,"region":"eu"}'])
        scoped=[{'Name':'Region','Value':'eu'},{'Name':'@aws.region','Value':region},{'Name':'@aws.account','Value':account}]
        sample(client(cw.meta.endpoint_url,'cloudwatch',account=account,region=region),4,dimensions=scoped)
    logs.put_metric_filter(**dict(definition(defaultValue=7),emitSystemFieldDimensions=['@aws.region']))
    put(logs,['ERROR updated','INFO default'])
    sample(cw,1,dimensions=[dimensions[1]]);sample(cw,7)
    sample(cw,3,dimensions=dimensions)
