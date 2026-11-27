import gzip
import json
import time

from test_logs_subscriptions import client, start, subscribe
from test_kinesis import create as create_stream
from test_firehose_kinesis import sourced
from test_msk_logging import create as create_cluster, files
from test_msk_tls import active, settings, kafka_roundtrip


def test_native_kafka_logs_through_kinesis_and_firehose_to_s3(emulator):
    _,endpoint,database=start(emulator)
    logs,kinesis,firehose,s3=[client(endpoint,v) for v in ['logs','kinesis','firehose','s3']]
    logs.create_log_group(logGroupName='application')
    s3.create_bucket(Bucket='native-kafka-log-archive')
    source=create_stream(kinesis,'destination',count=2)['StreamARN']
    sourced(firehose,'native-kafka-log-archive',source,interval=1)
    subscribe(logs,source)
    api,arn=create_cluster(endpoint,'application')
    endpoints,_=active(api,arn)
    config=settings(endpoints['BootstrapBrokerStringTls'],database.with_suffix('.msk')/'ca.crt')
    kafka_roundtrip(config,'logs-pipeline',b'real Kafka traffic with archived broker logs')
    native=next(line for line in files(database,arn)[0].read_text(errors='replace').splitlines() if 'redpanda' in line.lower())
    deadline=time.monotonic()+30;decoder=json.JSONDecoder()
    while time.monotonic()<deadline:
        delivered=[]
        for obj in s3.list_objects_v2(Bucket='native-kafka-log-archive').get('Contents',[]):
            data=gzip.decompress(s3.get_object(Bucket='native-kafka-log-archive',Key=obj['Key'])['Body'].read()).decode()
            while data:
                envelope,end=decoder.raw_decode(data);data=data[end:].lstrip()
                assert envelope['logGroup']=='application' and envelope['messageType']=='DATA_MESSAGE'
                delivered+=envelope['logEvents']
        if any(v['message']==native for v in delivered):break
        time.sleep(.2)
    else:raise AssertionError('Native Kafka broker output did not reach S3')
    stored=[e for page in logs.get_paginator('filter_log_events').paginate(logGroupName='application') for e in page['events']]
    stored_ids={e['eventId'] for e in stored}
    assert {e['id'] for e in delivered}<=stored_ids
    assert len({e['id'] for e in delivered})==len(delivered)
    api.delete_cluster(ClusterArn=arn)
