"""SDK configuration and actual native viewer logs delivered to local Kinesis."""
import copy
import json
import sqlite3
import time
from urllib.parse import unquote

import pytest
from botocore.exceptions import ClientError
from test_cloudfront import client,config,failure
from test_cloudfront_failover import backend,request,update
from test_kinesis import create,iterator
from test_sns import client as aws


def until(read,check=lambda value:bool(value)):
    deadline=time.monotonic()+15
    while True:
        result=read()
        if check(result):return result
        assert time.monotonic()<deadline,result
        time.sleep(.05)


def endpoint(stream):
    return {'StreamType':'Kinesis','KinesisStreamConfig':{'RoleARN':'arn:aws:iam::000000000000:role/local-cloudfront','StreamARN':stream}}


def records(api,name='events'):
    rows=[]
    for shard in api.list_shards(StreamName=name)['Shards']:
        rows.extend(api.get_records(ShardIterator=iterator(api,shard['ShardId'],name=name))['Records'])
    return [r['Data'].decode().rstrip('\n').split('\t') for r in rows]


def setup(emulator):
    process,url,database=emulator();api=client(url);kinesis=aws(url,'kinesis')
    stream=create(kinesis,count=1)['StreamARN']
    return process,url,database,api,kinesis,stream


def logging(api,stream,name='realtime',fields=None,rate=100):
    return api.create_realtime_log_config(Name=name,SamplingRate=rate,Fields=fields or ['timestamp','sc-status'],EndPoints=[endpoint(stream)])['RealtimeLogConfig']


def test_realtime_catalog_pagination_associations_scope_and_restart(emulator):
    process,url,_,api,_,stream=setup(emulator)
    doc=logging(api,stream);arn=doc['ARN']
    assert doc['SamplingRate']==100 and doc['EndPoints']==[endpoint(stream)]
    assert api.get_realtime_log_config(Name='realtime')['RealtimeLogConfig']==doc
    assert api.get_realtime_log_config(ARN=arn)['RealtimeLogConfig']==doc
    failure('RealtimeLogConfigAlreadyExists',logging,api=api,stream=stream)
    failure('InvalidArgument',api.get_realtime_log_config,Name='wrong',ARN=arn)
    failure('NoSuchRealtimeLogConfig',client(url,key='111111111111').get_realtime_log_config,ARN=arn)
    for name in ['aaa','zzz']:logging(api,stream,name)
    page=api.list_realtime_log_configs(MaxItems='1')['RealtimeLogConfigs']
    assert page['IsTruncated'] and page['Items'][0]['Name']=='aaa'
    assert [v['Name'] for v in api.list_realtime_log_configs(Marker=page['NextMarker'])['RealtimeLogConfigs']['Items']]==['realtime','zzz']
    changed=api.update_realtime_log_config(ARN=arn,SamplingRate=25,Fields=['sc-status','cs-method'])['RealtimeLogConfig']
    assert changed['SamplingRate']==25 and changed['Fields']==['sc-status','cs-method']
    distribution=config();distribution['DefaultCacheBehavior']['RealtimeLogConfigArn']=arn
    dist=api.create_distribution(DistributionConfig=distribution)['Distribution']['Id']
    assert api.list_distributions_by_realtime_log_config(RealtimeLogConfigArn=arn)['DistributionList']['Items'][0]['Id']==dist
    assert api.list_distributions_by_realtime_log_config(RealtimeLogConfigName='aaa')['DistributionList']['Quantity']==0
    failure('RealtimeLogConfigInUse',api.delete_realtime_log_config,ARN=arn)
    process.kill();process.wait(timeout=10);emulator()
    assert api.get_realtime_log_config(Name='realtime')['RealtimeLogConfig']==changed
    current=api.get_distribution_config(Id=dist);current['DistributionConfig']['DefaultCacheBehavior'].pop('RealtimeLogConfigArn')
    api.update_distribution(Id=dist,IfMatch=current['ETag'],DistributionConfig=current['DistributionConfig'])
    api.delete_realtime_log_config(ARN=arn)
    failure('NoSuchRealtimeLogConfig',api.get_realtime_log_config,ARN=arn)
    failure('NoSuchRealtimeLogConfig',api.create_distribution,DistributionConfig={**distribution,'CallerReference':'missing'})


def test_realtime_native_fields_fixed_order_and_completion_timestamp(emulator):
    _,url,database,api,kinesis,stream=setup(emulator)
    fields=['cache-behavior-path-pattern','cs-cookie','time-taken','cs-uri-stem','x-host-header','cs-host','x-edge-request-id','sc-bytes','sc-status','timestamp','c-ip','time-to-first-byte']
    doc=logging(api,stream,fields=fields)
    with backend('native') as (port,routes,_,_):
        routes['/asset?q=a%20b']={'chunks':[(.2,b'first'),(.2,b'second')]}
        cfg=config(port=port);cfg['DefaultCacheBehavior']['RealtimeLogConfigArn']=doc['ARN']
        dist=api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
        before=time.time();status,headers,body=request(url,dist,'/asset?q=a%20b',headers={'Host':'viewer.local','Cookie':'session=dummy'})
        after=time.time();assert status==200 and body==b'firstsecond'
        row=until(lambda:records(kinesis))[0]
        # The output order is AWS's documented order, not Fields input order.
        assert len(row)==len(fields)
        timestamp,ip,first,status,size,host,path,requestid,distribution,total,cookie,pattern=map(unquote,row)
        assert before+.3<=float(timestamp)<=after+.1
        assert ip=='127.0.0.1' and status=='200' and size==str(len(body))
        assert host=='viewer.local' and path=='/asset?q=a%20b'
        assert requestid==headers['x-amz-cf-id'] and distribution==dist.lower()+'.cloudfront.net'
        assert float(total)>=.35 and 0<=float(first)<=float(total)
        assert cookie=='session=dummy' and pattern=='*'
        with sqlite3.connect(database) as db:
            assert db.execute('SELECT count(*) FROM cloudfront_log_deliveries').fetchone()[0]==0
            assert db.execute('SELECT count(*) FROM cloudfront_realtime_deliveries').fetchone()[0]==0


def test_realtime_sampling_and_ordered_cache_behavior_selection(emulator):
    _,url,_,api,kinesis,stream=setup(emulator)
    sampled=logging(api,stream,fields=['cs-uri-stem'],rate=25)
    with backend('native') as (port,_,_,_):
        cfg=config(port=port)
        behavior=copy.deepcopy(cfg['DefaultCacheBehavior']);behavior.update(PathPattern='/sample/*',RealtimeLogConfigArn=sampled['ARN'])
        cfg['CacheBehaviors']={'Quantity':1,'Items':[behavior]}
        dist=api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
        for i in range(100):assert request(url,dist,f'/sample/{i}')[0]==200
        for i in range(5):assert request(url,dist,f'/other/{i}')[0]==200
        until(lambda:records(kinesis),lambda rows:len(rows)>=5)
        time.sleep(.4);rows=records(kinesis)
        assert 5<=len(rows)<=50 and all(row[0].startswith('/sample/') for row in rows)
        api.update_realtime_log_config(Name='realtime',SamplingRate=100)
        prior=len(rows)
        for i in range(3):request(url,dist,f'/sample/all-{i}')
        until(lambda:records(kinesis),lambda rows:len(rows)==prior+3)


def test_realtime_rejects_unknown_fields_rates_and_nonlocal_destinations_atomically(emulator):
    _,_,_,api,_,stream=setup(emulator)
    for rate in [0,101]:failure('InvalidArgument',logging,api=api,stream=stream,rate=rate)
    for field in ['not-a-field','cs-bytes','ssl-cipher']:
        with pytest.raises(ClientError,match='Realtime log field'):logging(api,stream,fields=[field])
    with pytest.raises(ClientError,match='colocated'):logging(api,stream.replace('/events','/missing'))
    assert api.list_realtime_log_configs()['RealtimeLogConfigs'].get('Items',[])==[]
    before=logging(api,stream)
    with pytest.raises(ClientError):api.update_realtime_log_config(Name='realtime',EndPoints=[endpoint(stream.replace('/events','/missing'))])
    assert api.get_realtime_log_config(Name='realtime')['RealtimeLogConfig']==before


def test_realtime_failed_destination_does_not_block_other_streams_or_rebind(emulator):
    process,url,database,api,kinesis,stream=setup(emulator)
    other=create(kinesis,name='other',count=1)['StreamARN']
    doc=logging(api,stream,fields=['cs-uri-stem'])
    api.update_realtime_log_config(ARN=doc['ARN'],EndPoints=[endpoint(stream),endpoint(other)])
    with backend('native') as (port,_,_,_):
        cfg=config(port=port);cfg['DefaultCacheBehavior']['RealtimeLogConfigArn']=doc['ARN']
        dist=api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
        kinesis.delete_stream(StreamName='events')
        assert request(url,dist,'/before-replacement')[0]==200
        assert until(lambda:records(kinesis,'other'))==[['/before-replacement']]
        create(kinesis,count=1)
        assert request(url,dist,'/after-replacement')[0]==200
        until(lambda:records(kinesis,'other'),lambda rows:len(rows)==2)
        assert records(kinesis)==[]
        with sqlite3.connect(database) as db:
            assert db.execute('SELECT count(*) FROM cloudfront_realtime_deliveries').fetchone()[0]==0
        process.kill();process.wait(timeout=10);emulator()
        # Explicitly updating binds the replacement for future requests only.
        api.update_realtime_log_config(ARN=doc['ARN'],EndPoints=[endpoint(stream),endpoint(other)])
        assert request(url,dist,'/explicit-rebind')[0]==200
        assert until(lambda:records(kinesis))==[['/explicit-rebind']]
        until(lambda:records(kinesis,'other'),lambda rows:len(rows)==3)
        with sqlite3.connect(database) as db:
            assert db.execute('SELECT count(*) FROM cloudfront_realtime_deliveries').fetchone()[0]==0


def test_realtime_inflight_configuration_is_snapshotted_and_interrupted_requests_recover(emulator):
    import http.client
    from urllib.parse import urlsplit
    process,url,database,api,kinesis,stream=setup(emulator)
    doc=logging(api,stream,fields=['timestamp','sc-status','x-edge-detailed-result-type'])
    with backend('native') as (port,routes,_,_):
        routes['/interrupted']={'stall':True,'length':10}
        cfg=config(port=port);cfg['DefaultCacheBehavior']['RealtimeLogConfigArn']=doc['ARN']
        dist=api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
        parsed=urlsplit(url);conn=http.client.HTTPConnection(parsed.hostname,parsed.port,timeout=5)
        conn.request('GET',f'/_cloudfront/{dist}/interrupted');response=conn.getresponse();assert response.status==200
        def provisional():
            with sqlite3.connect(database) as db:return db.execute('SELECT count(*) FROM cloudfront_realtime_deliveries WHERE ready=0').fetchone()[0]
        until(provisional)
        api.update_realtime_log_config(ARN=doc['ARN'],Fields=['cs-method'])
        process.kill();process.wait(timeout=10);conn.close();emulator()
        assert until(lambda:records(kinesis))==[['-','200','ProcessInterrupted']]
        request(url,dist,'/after')
        assert until(lambda:records(kinesis),lambda rows:len(rows)==2)[1]==['GET']


def test_realtime_transient_delivery_retries_are_bounded_and_timestamp_is_preserved(emulator):
    _,url,database,api,kinesis,stream=setup(emulator)
    doc=logging(api,stream,fields=['timestamp','cs-uri-stem'])
    with backend('native') as (port,_,_,_):
        cfg=config(port=port);cfg['DefaultCacheBehavior']['RealtimeLogConfigArn']=doc['ARN']
        dist=api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER unavailable_local_sink BEFORE INSERT ON kinesis_records BEGIN SELECT RAISE(FAIL,'local test destination temporarily unavailable'); END")
        def pending():
            with sqlite3.connect(database) as db:
                return db.execute('SELECT id,attempts,extra FROM cloudfront_realtime_deliveries').fetchall()
        request(url,dist,'/attempt-limit')
        until(pending,lambda rows:rows and rows[0][1]>0)
        with sqlite3.connect(database) as db:db.execute('UPDATE cloudfront_realtime_deliveries SET attempts=10,due=0')
        until(pending,lambda rows:not rows)
        request(url,dist,'/age-limit')
        until(pending)
        with sqlite3.connect(database) as db:db.execute("UPDATE cloudfront_realtime_deliveries SET extra=json_set(extra,'$._EnqueuedAt',?1),due=0",[int(time.time())-901])
        until(pending,lambda rows:not rows)
        assert records(kinesis)==[]
        request(url,dist,'/retry-success')
        row=until(pending,lambda rows:rows and rows[0][1]>0)[0]
        completion=json.loads(row[2])['timestamp']
        with sqlite3.connect(database) as db:
            db.execute('DROP TRIGGER unavailable_local_sink')
            db.execute('UPDATE cloudfront_realtime_deliveries SET due=0')
        assert until(lambda:records(kinesis))==[[completion,'/retry-success']]
        until(pending,lambda rows:not rows)


def test_realtime_capture_and_completion_failures_preserve_standard_s3_logs(emulator):
    from test_cloudfront_standard_logs import files
    _,url,database,api,kinesis,stream=setup(emulator)
    s3=aws(url,'s3');s3.create_bucket(Bucket='edge-logs',ObjectOwnership='BucketOwnerPreferred')
    doc=logging(api,stream,fields=['cs-uri-stem'])
    with backend('native') as (port,_,_,_):
        cfg=config(port=port);cfg['DefaultCacheBehavior']['RealtimeLogConfigArn']=doc['ARN']
        cfg['Logging']={'Enabled':True,'IncludeCookies':False,'Bucket':'edge-logs.s3.amazonaws.com','Prefix':'native/'}
        dist=api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER realtime_capture_fail BEFORE INSERT ON cloudfront_realtime_deliveries BEGIN SELECT RAISE(FAIL,'test realtime capture failure'); END")
        assert request(url,dist,'/capture-failure')[0]==200
        assert until(lambda:files(s3))[0][1]['cs-uri-stem']=='/capture-failure'
        assert records(kinesis)==[]
        with sqlite3.connect(database) as db:
            db.execute('DROP TRIGGER realtime_capture_fail')
            db.execute("CREATE TRIGGER realtime_completion_fail BEFORE UPDATE OF fields ON cloudfront_realtime_deliveries WHEN NEW.ready=1 BEGIN SELECT RAISE(FAIL,'test realtime completion failure'); END")
        assert request(url,dist,'/completion-failure')[0]==200
        until(lambda:files(s3),lambda rows:len(rows)==2)
        with sqlite3.connect(database) as db:
            db.execute('DROP TRIGGER realtime_completion_fail')
            assert db.execute('SELECT count(*) FROM cloudfront_realtime_deliveries WHERE ready=0').fetchone()[0]==1
            db.execute("UPDATE cloudfront_realtime_deliveries SET extra=json_set(extra,'$._EnqueuedAt',?1)",[int(time.time())-901])
        assert request(url,dist,'/both-recovered')[0]==200
        assert until(lambda:records(kinesis))==[['/both-recovered']]
        until(lambda:files(s3),lambda rows:len(rows)==3)
        with sqlite3.connect(database) as db:
            assert db.execute('SELECT count(*) FROM cloudfront_realtime_deliveries').fetchone()[0]==0
