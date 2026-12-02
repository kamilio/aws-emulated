"""Metric streams export actual bytes through independent Firehose and S3 processes."""
import json
import os
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError

from test_discovered_logs import services, until
from test_cloudwatch_stream_delivery import configure, publish, pending, records, decode_otel, statistics
from test_cloudwatch_streams import FIREHOSE
from test_firehose import create, objects
from test_sns import client
from test_service_discovery import publish as announce
from test_secretsmanager_discovered_writes import delayed_kms


def stack(services, output='json', destination=True):
    s3process,endpoint,s3db=services('s3');s3=client(endpoint,'s3')
    s3.create_bucket(Bucket='independent-metrics')
    target,endpoint,fdb=services('firehose');firehose=client(endpoint,'firehose')
    if destination:create(firehose,'independent-metrics',name='metrics')
    source,endpoint,db=services('cloudwatch');cw=client(endpoint,'cloudwatch')
    configure(cw,output=output,StatisticsConfigurations=statistics(['p99']))
    return source,target,s3process,cw,firehose,s3,db,fdb


def resume(db):
    with sqlite3.connect(db) as sql:sql.execute('UPDATE cloudwatch_stream_records SET available=0')


def attempted(db):return pending(db,'SELECT last_error FROM cloudwatch_stream_records WHERE attempts>0')


@pytest.mark.parametrize('output',['json','opentelemetry0.7','opentelemetry1.0'])
def test_formats_statistics_filters_actual_s3_bytes_and_independent_restarts(services,output):
    source,target,s3process,cw,firehose,s3,db,_=stack(services,output)
    configure(cw,output=output,IncludeFilters=[{'Namespace':'Application','MetricNames':['Latency']}],StatisticsConfigurations=statistics(['p99']))
    publish(cw);publish(cw,name='Excluded');publish(cw,namespace='Excluded')
    item,=objects(s3,'independent-metrics')
    data=s3.get_object(Bucket='independent-metrics',Key=item['Key'])['Body'].read()
    if output=='json':
        record=json.loads(data);assert record['metric_name']=='Latency' and record['value']['p99']==100
        assert record['value']['count']==4 and record['value']['sum']==140
    else:
        version=output.removeprefix('opentelemetry')+'.0';request,=decode_otel(data,version)
        resource,=request.resource_metrics
        scope,=(resource.instrumentation_library_metrics if version=='0.7.0' else resource.scope_metrics)
        metric,=scope.metrics;point,=(metric.double_summary if version=='0.7.0' else metric.summary).data_points
        assert point.count==4 and point.sum==140
        assert [(v.quantile,v.value) for v in point.quantile_values]==[(0,10),(.99,100),(1,100)]
    until(lambda:not pending(db))
    assert not pending(db,"SELECT 1 FROM sqlite_master WHERE name IN ('firehose_streams','buckets')")
    for process,name in [(source,'cloudwatch'),(target,'firehose'),(s3process,'s3')]:
        process.kill();process.wait(timeout=10);services(name)
    assert s3.get_object(Bucket='independent-metrics',Key=item['Key'])['Body'].read()==data
    publish(cw);objects(s3,'independent-metrics',count=2);until(lambda:not pending(db))


def test_missing_destination_stop_update_restart_and_delete(services,tmp_path):
    source,_,_,cw,firehose,s3,db,_=stack(services,destination=False)
    publish(cw);until(lambda:attempted(db));saved=pending(db)[0][0]
    cw.stop_metric_streams(Names=['metrics']);publish(cw);assert len(pending(db))==1
    configure(cw,target=FIREHOSE.replace('/metrics','/changed'),output='opentelemetry1.0')
    create(firehose,'independent-metrics',name='metrics')
    create(firehose,'independent-metrics',name='changed',Prefix='changed/')
    source.kill();source.wait(timeout=10);source,_,_=services('cloudwatch');resume(db)
    time.sleep(.5);assert pending(db)==[(saved,)]
    cw.start_metric_streams(Names=['metrics']);first,=objects(s3,'independent-metrics')
    assert not first['Key'].startswith('changed/')
    assert s3.get_object(Bucket='independent-metrics',Key=first['Key'])['Body'].read()==saved
    publish(cw,name='Changed');second,=[v for v in objects(s3,'independent-metrics',count=2) if v['Key']!=first['Key']]
    assert second['Key'].startswith('changed/')
    decode_otel(s3.get_object(Bucket='independent-metrics',Key=second['Key'])['Body'].read(),'1.0.0')
    until(lambda:not pending(db))
    announce(tmp_path,{});publish(cw);until(lambda:attempted(db))
    source.kill();source.wait(timeout=10);process,_,_=services('cloudwatch',discovery=False)
    assert len(pending(db))==1
    cw.delete_metric_stream(Name='metrics');assert not pending(db)
    process.kill();process.wait(timeout=10);services('cloudwatch')
    assert cw.list_metric_streams()['Entries']==[]


def test_source_admission_firehose_failure_and_lost_acknowledgement(services):
    source,_,_,cw,firehose,s3,db,fdb=stack(services)
    with sqlite3.connect(db) as sql:sql.execute("CREATE TRIGGER refuse BEFORE INSERT ON cloudwatch_stream_records BEGIN SELECT RAISE(ABORT,'source outbox'); END")
    with pytest.raises(ClientError):publish(cw)
    assert cw.list_metrics()['Metrics']==[]
    with sqlite3.connect(db) as sql:sql.execute('DROP TRIGGER refuse')
    with sqlite3.connect(fdb) as sql:sql.execute("CREATE TRIGGER refuse BEFORE INSERT ON firehose_records BEGIN SELECT RAISE(ABORT,'Firehose admission'); END")
    publish(cw);until(lambda:attempted(db))
    assert not pending(fdb,'SELECT data FROM firehose_records')
    with sqlite3.connect(fdb) as sql:sql.execute('DROP TRIGGER refuse')
    with sqlite3.connect(db) as sql:sql.execute("CREATE TRIGGER refuse BEFORE DELETE ON cloudwatch_stream_records BEGIN SELECT RAISE(ABORT,'source acknowledgement'); END")
    attempts=pending(db,'SELECT attempts FROM cloudwatch_stream_records')[0][0]
    resume(db);until(lambda:pending(db,'SELECT attempts FROM cloudwatch_stream_records')[0][0]>attempts)
    source.kill();source.wait(timeout=10)
    objects(s3,'independent-metrics');first=records(s3,'independent-metrics');assert first
    with sqlite3.connect(db) as sql:sql.execute('DROP TRIGGER refuse')
    services('cloudwatch');resume(db);until(lambda:not pending(db))
    until(lambda:len(records(s3,'independent-metrics'))>len(first))
    assert all(v==first[0] for v in records(s3,'independent-metrics'))


@pytest.mark.parametrize('mutation',['stop','delete'])
def test_inflight_delivery_allows_mutations_and_rechecks_remaining_batch(services,tmp_path,mutation):
    _,_,_,cw,firehose,s3,db,_=stack(services)
    with delayed_kms(services,tmp_path,firehose.meta.endpoint_url,action='PutRecord',service='firehose') as (accepted,release):
        cw.put_metric_data(Namespace='Application',MetricData=[{'MetricName':'First','Value':1},{'MetricName':'Second','Value':2}])
        assert accepted.wait(5)
        if mutation=='stop':cw.stop_metric_streams(Names=['metrics'])
        else:
            cw.delete_metric_stream(Name='metrics')
            configure(cw);cw.stop_metric_streams(Names=['metrics'])
        cw.tag_resource(ResourceARN=cw.get_metric_stream(Name='metrics')['Arn'],Tags=[{'Key':'responsive','Value':'true'}])
        release.set()
    until(lambda:len(pending(db))==(1 if mutation=='stop' else 0))
    objects(s3,'independent-metrics');assert len(records(s3,'independent-metrics'))==1
    if mutation=='stop':
        cw.start_metric_streams(Names=['metrics']);until(lambda:len(records(s3,'independent-metrics'))==2)
    else:
        assert cw.get_metric_stream(Name='metrics')['State']=='stopped'
        cw.start_metric_streams(Names=['metrics']);publish(cw,name='Replacement')
        until(lambda:len(records(s3,'independent-metrics'))==2)
        assert {v['metric_name'] for v in records(s3,'independent-metrics')}=={'First','Replacement'}


def test_foreign_target_is_not_sent_and_healthy_stream_progresses(services):
    _,_,_,cw,firehose,s3,db,_=stack(services)
    configure(cw,name='foreign',target=FIREHOSE.replace('000000000000','111122223333'))
    configure(cw,name='foreign-region',target=FIREHOSE.replace('us-east-1','eu-west-1'))
    configure(cw,name='foreign-partition',target=FIREHOSE.replace('arn:aws:','arn:aws-cn:'))
    publish(cw);objects(s3,'independent-metrics')
    until(lambda:len(attempted(db))==3)
    assert len(records(s3,'independent-metrics'))==1
    assert all('account and region' in row[0] for row in attempted(db))


def test_remote_binding_survives_adding_firehose(emulator,services,tmp_path):
    full=os.environ.get('AWS_MOCK_STREAM_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_STREAM_FULL_BINARY')
    _,endpoint,_=services('s3');s3=client(endpoint,'s3');s3.create_bucket(Bucket='independent-metrics')
    _,endpoint,_=services('firehose');firehose=client(endpoint,'firehose');create(firehose,'independent-metrics',name='metrics')
    process,endpoint,db=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ['AWS_MOCK_CLOUDWATCH_BINARY'])
    cw=client(endpoint,'cloudwatch');configure(cw);announce(tmp_path,{})
    publish(cw);until(lambda:attempted(db));process.kill();process.wait(timeout=10)
    emulator(executable=full);configure(cw);announce(tmp_path,services.endpoints);resume(db)
    objects(s3,'independent-metrics');until(lambda:not pending(db))
    publish(cw,name='AfterUpgrade');objects(s3,'independent-metrics',count=2)
    assert pending(db,'SELECT remote_firehose FROM cloudwatch_metric_streams')==[(1,)]
    assert not pending(db,'SELECT data FROM firehose_records')


def test_legacy_local_binding_survives_module_removal(emulator,services,tmp_path):
    full=os.environ.get('AWS_MOCK_STREAM_FULL_BINARY');legacy=os.environ.get('AWS_MOCK_STREAM_LEGACY_BINARY')
    if not full or not legacy:pytest.skip('Set full and legacy executables')
    _,endpoint,_=services('s3');remote=client(endpoint,'s3');remote.create_bucket(Bucket='independent-metrics')
    _,endpoint,_=services('firehose');create(client(endpoint,'firehose'),'independent-metrics',name='metrics')
    process,endpoint,db=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=legacy)
    cw=client(endpoint,'cloudwatch');configure(cw);publish(cw);cw.stop_metric_streams(Names=['metrics'])
    process.kill();process.wait(timeout=10)
    process,_,_=emulator(executable=os.environ['AWS_MOCK_CLOUDWATCH_BINARY'])
    configure(cw);cw.start_metric_streams(Names=['metrics']);resume(db)
    time.sleep(.5)
    assert pending(db,'SELECT remote_firehose FROM cloudwatch_stream_records')==[(0,)]
    assert not remote.list_objects_v2(Bucket='independent-metrics').get('Contents')
    process.kill();process.wait(timeout=10);emulator(executable=full)
    local=client(endpoint,'s3');local.create_bucket(Bucket='local-metrics')
    create(client(endpoint,'firehose'),'local-metrics',name='metrics');resume(db)
    objects(local,'local-metrics');until(lambda:not pending(db))
    assert not remote.list_objects_v2(Bucket='independent-metrics').get('Contents')


@pytest.mark.parametrize('protocol',['json','smithy-rpc-v2-cbor'])
def test_account_partition_region_and_protocol_scope(services,monkeypatch,protocol):
    import botocore.model
    monkeypatch.setattr(botocore.model,'PRIORITY_ORDERED_SUPPORTED_PROTOCOLS',[protocol,*botocore.model.PRIORITY_ORDERED_SUPPORTED_PROTOCOLS])
    account,region='111122223333','cn-north-1'
    _,endpoint,_=services('s3');s3=client(endpoint,'s3',account=account,region=region)
    s3.create_bucket(Bucket='scoped-metrics',CreateBucketConfiguration={'LocationConstraint':region})
    _,endpoint,_=services('firehose');firehose=client(endpoint,'firehose',account=account,region=region)
    firehose.create_delivery_stream(DeliveryStreamName='metrics',ExtendedS3DestinationConfiguration={
        'RoleARN':f'arn:aws-cn:iam::{account}:role/stream','BucketARN':'arn:aws-cn:s3:::scoped-metrics',
        'BufferingHints':{'IntervalInSeconds':1,'SizeInMBs':1}})
    _,endpoint,db=services('cloudwatch');cw=client(endpoint,'cloudwatch',account=account,region=region)
    cw.put_metric_stream(Name='metrics',FirehoseArn=f'arn:aws-cn:firehose:{region}:{account}:deliverystream/metrics',RoleArn=f'arn:aws-cn:iam::{account}:role/stream',OutputFormat='json')
    publish(cw);objects(s3,'scoped-metrics');record,=records(s3,'scoped-metrics')
    assert record['account_id']==account and record['region']==region
    assert client(endpoint,'cloudwatch').list_metric_streams()['Entries']==[]
    until(lambda:not pending(db))


def test_logs_filter_stream_firehose_s3_uses_four_processes(services):
    _,_,_,cw,firehose,s3,db,_=stack(services)
    _,endpoint,_=services('logs');logs=client(endpoint,'logs')
    from test_logs import setup
    from test_logs_metrics import definition,put
    setup(logs,'application');config=definition()
    config['metricTransformations'][0].update(metricNamespace='Application',metricName='Errors',metricValue='1')
    logs.put_metric_filter(**config);put(logs,['INFO skip','ERROR captured'])
    objects(s3,'independent-metrics');record,=records(s3,'independent-metrics')
    assert record['metric_name']=='Errors' and record['value']['sum']==1
    until(lambda:not pending(db))


def test_discovery_and_firehose_outages_recover_saved_records(services,tmp_path):
    source,target,_,cw,firehose,s3,db,_=stack(services)
    target.kill();target.wait(timeout=10);publish(cw);until(lambda:attempted(db))
    original=pending(db)[0][0]
    source.kill();source.wait(timeout=10);source,_,_=services('cloudwatch',discovery=False)
    services('firehose');resume(db);time.sleep(.3)
    assert pending(db)==[(original,)]
    assert not s3.list_objects_v2(Bucket='independent-metrics').get('Contents')
    source.kill();source.wait(timeout=10);services('cloudwatch');resume(db)
    item,=objects(s3,'independent-metrics');until(lambda:not pending(db))
    assert s3.get_object(Bucket='independent-metrics',Key=item['Key'])['Body'].read()==original


def test_retry_preserves_aggregate_order_without_blocking_other_streams(services):
    _,_,_,cw,firehose,s3,db,fdb=stack(services,destination=False)
    import datetime as dt
    at=dt.datetime.now(dt.timezone.utc).replace(second=10,microsecond=0)
    publish(cw,timestamp=at,values={'Value':1});until(lambda:attempted(db))
    with sqlite3.connect(db) as sql:sql.execute('UPDATE cloudwatch_stream_records SET available=?',[time.time()+3600])
    create(firehose,'independent-metrics',name='metrics',Prefix='ordered/',BufferingHints={'IntervalInSeconds':900,'SizeInMBs':1})
    create(firehose,'independent-metrics',name='healthy',Prefix='healthy/')
    configure(cw,name='healthy',target=FIREHOSE.replace('/metrics','/healthy'))
    publish(cw,timestamp=at,values={'Value':2})
    objects(s3,'independent-metrics')
    assert {v['metric_stream_name'] for v in records(s3,'independent-metrics')}=={'healthy'}
    assert not pending(fdb,"SELECT r.data FROM firehose_records r JOIN firehose_streams s ON s.id=r.stream WHERE s.name='metrics'")
    resume(db);until(lambda:not pending(db))
    from test_firehose import update
    update(firehose,name='metrics',BufferingHints={'IntervalInSeconds':1,'SizeInMBs':1})
    until(lambda:len(records(s3,'independent-metrics'))==3)
    ordered=[v for v in records(s3,'independent-metrics') if v['metric_stream_name']=='metrics']
    assert [v['value']['sum'] for v in ordered]==[1,3]


def test_failed_first_record_holds_the_rest_of_the_selected_batch(services):
    _,_,_,cw,firehose,s3,db,fdb=stack(services)
    from test_firehose import update
    update(firehose,name='metrics',BufferingHints={'IntervalInSeconds':900,'SizeInMBs':1})
    with sqlite3.connect(fdb) as sql:
        sql.execute('''CREATE TRIGGER refuse BEFORE INSERT ON firehose_records WHEN instr(CAST(NEW.data AS TEXT),'"metric_name":"First"')>0 BEGIN SELECT RAISE(ABORT,'first record unavailable'); END''')
    cw.put_metric_data(Namespace='Application',MetricData=[{'MetricName':'First','Value':1},{'MetricName':'Second','Value':2}])
    until(lambda:attempted(db));time.sleep(.3)
    assert not pending(fdb,'SELECT data FROM firehose_records')
    assert len(pending(db))==2
    with sqlite3.connect(fdb) as sql:sql.execute('DROP TRIGGER refuse')
    resume(db);until(lambda:not pending(db))
    update(firehose,name='metrics',BufferingHints={'IntervalInSeconds':1,'SizeInMBs':1})
    objects(s3,'independent-metrics')
    assert [v['metric_name'] for v in records(s3,'independent-metrics')]==['First','Second']
