"""Transformers run at ingestion while original Logs reads remain unchanged."""
import json
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from test_logs import client, setup
from test_logs_insights import put, execute
from test_discovered_logs import services


def pipeline(label='first'):
    return [{'parseJSON':{}}, {'trimString':{'withKeys':['level']}},
        {'lowerCaseString':{'withKeys':['level']}},
        {'addKeys':{'entries':[{'key':'stage','value':label}]}},
        {'copyValue':{'entries':[{'source':'@logGroupName','target':'source.group'}]}},
        {'typeConverter':{'entries':[{'key':'count','type':'integer'}]}}]


def test_transformer_ingestion_original_reads_queries_restart_delete_and_atomicity(emulator,name):
    process,endpoint,state=emulator();api=client(endpoint);setup(api,name)
    config=pipeline()
    api.put_transformer(logGroupIdentifier=name,transformerConfig=config)
    before=api.get_transformer(logGroupIdentifier=name)
    assert before['transformerConfig']==config
    original=put(api,name,[{'level':' WARN ','count':'3'},'not json'])
    query=execute(api,name,'fields @message, level, stage, count, source.group | sort @timestamp asc')
    assert json.loads(query[0]['@message'])=={'level':'warn','stage':'first','count':3,'source':{'group':name}}
    assert query[1]['@message']=='not json'
    assert api.get_log_record(logRecordPointer=query[0]['@ptr'])['logRecord']['stage']=='first'
    assert 'stage' in {field['name'] for field in api.get_log_group_fields(logGroupName=name)['logGroupFields']}
    assert [v['message'] for v in api.get_log_events(logGroupName=name,logStreamName='app',startFromHead=True)['events']]==[v['message'] for v in original]
    assert [v['message'] for v in api.filter_log_events(logGroupName=name)['events']]==[v['message'] for v in original]
    api.put_transformer(logGroupIdentifier=name,transformerConfig=pipeline('second'))
    assert api.get_transformer(logGroupIdentifier=name)['creationTime']==before['creationTime']
    # An output write failure must not leave originals or downstream effects committed.
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER transform_unavailable BEFORE INSERT ON logs_transformed_events BEGIN SELECT RAISE(ABORT,'fixture write failure'); END")
    with pytest.raises(ClientError):put(api,name,[{'level':'INFO','count':'4'}])
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT count(*) FROM logs_events').fetchone()[0]==2
        db.execute('DROP TRIGGER transform_unavailable')
    put(api,name,[{'level':'INFO','count':'4'}],start=int(time.time()*1000)-1000)
    api.delete_transformer(logGroupIdentifier=name)
    with pytest.raises(ClientError,match='ResourceNotFoundException'):api.get_transformer(logGroupIdentifier=name)
    put(api,name,[{'level':'RAW','count':'5'}],start=int(time.time()*1000))
    process.kill();process.wait(timeout=10);emulator()
    rows=execute(api,name,'fields @message, stage | sort @timestamp asc')
    assert [row.get('stage') for row in rows]==['first','','second','']
    assert json.loads(rows[-1]['@message'])=={'level':'RAW','count':'5'}
    api.put_transformer(logGroupIdentifier=name,transformerConfig=config)
    api.delete_log_group(logGroupName=name)
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT count(*) FROM logs_transformers').fetchone()[0]==0
        assert db.execute('SELECT count(*) FROM logs_transformed_events').fetchone()[0]==0


def test_processor_pipeline_paths_order_overwrite_and_failure_fallback(emulator):
    _,endpoint,_=emulator();api=client(endpoint)
    config=[{'parseJSON':{}}, {'parseJSON':{'source':'embedded','destination':'parsed'}},
        {'upperCaseString':{'withKeys':['parsed.name']}},
        {'renameKeys':{'entries':[{'key':'parsed.name','renameTo':'name'}]}},
        {'copyValue':{'entries':[{'source':'name','target':'copy'}]}},
        {'moveKeys':{'entries':[{'source':'copy','target':'nested.copy'}]}},
        {'substituteString':{'entries':[{'source':'name','from':'A','to':'O'}]}},
        {'splitString':{'entries':[{'source':'csv','delimiter':','}]}},
        {'typeConverter':{'entries':[{'key':'yes','type':'boolean'},{'key':'amount','type':'double'}]}},
        {'addKeys':{'entries':[{'key':'name','value':'preserved'},{'key':'new','value':'yes'}]}},
        {'deleteKeys':{'withKeys':['embedded','parsed']}}]
    raw=json.dumps({'embedded':'{"name":"cat"}','csv':'a,b','yes':'true','amount':'1.5'})
    result=api.test_transformer(transformerConfig=config,logEventMessages=[raw,'broken'])['transformedLogs']
    assert result[0]['eventMessage']==raw and result[0]['eventNumber']==1
    assert json.loads(result[0]['transformedEventMessage'])=={'name':'COT','nested':{'copy':'CAT'},'csv':['a','b'],'yes':True,'amount':1.5,'new':'yes'}
    assert result[1]['transformedEventMessage']=='broken'
    kv=api.test_transformer(transformerConfig=[{'parseKeyValue':{}},{'typeConverter':{'entries':[{'key':'count','type':'integer'}]}}],logEventMessages=['status=ok&count=2'])
    assert json.loads(kv['transformedLogs'][0]['transformedEventMessage'])=={'status':'ok','count':2}


def test_transformer_validation_preserves_existing_pipeline(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint);setup(api,name);config=pipeline()
    api.put_transformer(logGroupIdentifier=name,transformerConfig=config)
    for invalid in [[],[{'addKeys':{'entries':[{'key':'a','value':'b'}]}}],
        [{'parseJSON':{},'parseKeyValue':{}}], [{'parseJSON':{}},{'substituteString':{'entries':[{'source':'a','from':'[','to':'b'}]}}],
        [{'parseJSON':{}},{'moveKeys':{'entries':[{'source':'a','target':'a.b','overwriteIfExists':True}]}}],
        [{'parseJSON':{}},{'typeConverter':{'entries':[{'key':'a','type':'unknown'}]}}]]:
        with pytest.raises(ClientError):api.put_transformer(logGroupIdentifier=name,transformerConfig=invalid)
        assert api.get_transformer(logGroupIdentifier=name)['transformerConfig']==config
    api.create_log_group(logGroupName=name+'-ia',logGroupClass='INFREQUENT_ACCESS')
    with pytest.raises(ClientError):api.put_transformer(logGroupIdentifier=name+'-ia',transformerConfig=config)


def test_transformed_filters_deliver_to_native_kinesis_and_cloudwatch(emulator,name):
    import gzip
    from test_sns import client as service
    from test_kinesis import create
    from test_logs_subscriptions import records
    from test_logs_metrics import points
    _,endpoint,_=emulator();api=client(endpoint);setup(api,name)
    kinesis,cw=service(endpoint,'kinesis'),service(endpoint,'cloudwatch')
    destination=create(kinesis,'destination',count=1)['StreamARN']
    api.put_transformer(logGroupIdentifier=name,transformerConfig=pipeline())
    for transformed in [False,True]:
        mode='transformed' if transformed else 'original'
        api.put_subscription_filter(logGroupName=name,filterName=mode,filterPattern='',
            destinationArn=destination,roleArn='arn:aws:iam::000000000000:role/logs',applyOnTransformedLogs=transformed)
        api.put_metric_filter(logGroupName=name,filterName=mode,filterPattern='{ $.stage = "first" && $.count = * }',
            applyOnTransformedLogs=transformed,metricTransformations=[{
                'metricNamespace':'Application','metricName':mode,'metricValue':'$.count'}])
    original=put(api,name,[{'level':'WARN','count':'3'}])[0]['message']
    payloads=[json.loads(gzip.decompress(record['Data'])) for record in records(kinesis,count=2)]
    by_filter={payload['subscriptionFilters'][0]:payload['logEvents'][0] for payload in payloads}
    assert by_filter['original']['message']==original
    assert json.loads(by_filter['transformed']['message'])['level']=='warn'
    assert by_filter['transformed']['id']==by_filter['original']['id']
    from test_scheduler import wait
    measured=wait(lambda:points(cw,name='transformed'))
    assert sum(v['Sum'] for v in measured)==3
    assert points(cw,name='original')==[]


def test_transformed_messages_reuse_native_log_encryption(emulator,name):
    from test_sns import client as service
    process,endpoint,state=emulator();api=client(endpoint);kms=service(endpoint,'kms')
    key=kms.create_key()['KeyMetadata']['Arn']
    api.create_log_group(logGroupName=name,kmsKeyId=key)
    api.create_log_stream(logGroupName=name,logStreamName='app')
    api.put_transformer(logGroupIdentifier=name,transformerConfig=pipeline())
    original=put(api,name,[{'level':'WARN','count':'2'}])[0]['message']
    process.kill();process.wait(timeout=10);emulator()
    assert api.get_log_events(logGroupName=name,logStreamName='app',startFromHead=True)['events'][0]['message']==original
    row=execute(api,name,'fields @message, stage')[0]
    assert json.loads(row['@message'])['stage']=='first'
    assert api.get_log_record(logRecordPointer=row['@ptr'])['logRecord']['stage']=='first'
    with sqlite3.connect(state) as db:
        stored=db.execute('SELECT message,kms_key,ciphertext FROM logs_transformed_events').fetchone()
        assert stored[0]=='' and stored[1]==key and stored[2]


def test_transformer_with_independently_running_kms(services,name):
    from test_sns import client as service
    _,kms_endpoint,_=services('kms')
    process,endpoint,state=services('logs')
    api=client(endpoint);kms=service(kms_endpoint,'kms')
    key=kms.create_key()['KeyMetadata']['Arn']
    api.create_log_group(logGroupName=name,kmsKeyId=key)
    api.create_log_stream(logGroupName=name,logStreamName='app')
    api.put_transformer(logGroupIdentifier=name,transformerConfig=pipeline())
    original=put(api,name,[{'level':'WARN','count':'2'}])[0]['message']
    process.kill();process.wait(timeout=10);_,endpoint,_=services('logs');api=client(endpoint)
    assert api.get_log_events(logGroupName=name,logStreamName='app',startFromHead=True)['events'][0]['message']==original
    row=execute(api,name,'fields @message, stage')[0]
    assert json.loads(row['@message'])['stage']=='first'
    assert api.get_log_record(logRecordPointer=row['@ptr'])['logRecord']['stage']=='first'
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT message,kms_remote FROM logs_transformed_events').fetchone()==('',1)
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='kms_keys'").fetchall()
