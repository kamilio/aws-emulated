import sqlite3

from confluent_kafka import Producer, TopicPartition
from confluent_kafka.admin import AdminClient
from test_lambda_msk import setup, mapping, settled, values
from test_lambda_sqs import runtime, receive


def test_oversized_record_does_not_block_other_partitions(emulator, name, runtime):
    _, endpoint, database, kafka, source, brokers, api, sqs, audit = setup(emulator, name)
    producer = Producer({'bootstrap.servers':brokers, 'compression.type':'gzip', 'message.max.bytes':10*1024*1024})
    delivered = []
    producer.produce(name, partition=0, value=b'x'*(5*1024*1024), on_delivery=lambda error, _: delivered.append(error))
    producer.produce(name, partition=1, value=b'healthy partition', on_delivery=lambda error, _: delivered.append(error))
    assert producer.flush(15) == 0 and delivered == [None, None]
    item = mapping(api, name, source)
    assert values(receive(sqs, audit, timeout=10)) == [b'healthy partition']
    settled(database, item['UUID'], {0:0, 1:1})
    with sqlite3.connect(database) as db: assert db.execute('SELECT checkpoint FROM lambda_kafka_partitions WHERE partition=0').fetchone()[0] == 0
    admin = AdminClient({'bootstrap.servers':brokers})
    requests = admin.delete_records([TopicPartition(name, 0, 1)])
    for future in requests.values(): future.result(15)
    producer.produce(name, partition=0, value=b'after retention'); assert producer.flush(10) == 0
    assert values(receive(sqs, audit)) == [b'after retention']; settled(database, item['UUID'], {0:2, 1:1})
    api.delete_event_source_mapping(UUID=item['UUID']); api.delete_function(FunctionName=name); kafka.delete_cluster(ClusterArn=source)


def test_large_compressed_batches_obey_invocation_limit_without_losing_offsets(emulator, name, runtime):
    from test_lambda_runtime import deployment
    _, endpoint, database, kafka, source, brokers, api, sqs, audit = setup(emulator, name, partitions=1)
    code = '''import boto3,json,os
sqs=boto3.client('sqs')
def handler(event,context):
 records=[r for batch in event['records'].values() for r in batch]
 sqs.send_message(QueueUrl=os.environ['AUDIT'],MessageBody=json.dumps({'offsets':[r['offset'] for r in records],'size':len(json.dumps(event,separators=(',',':')).encode()),'lengths':[len(r['value']) for r in records]}))
 return {}
'''
    api.update_function_code(FunctionName=name, ZipFile=deployment(code))
    producer = Producer({'bootstrap.servers':brokers, 'compression.type':'gzip', 'message.max.bytes':10*1024*1024, 'batch.size':10*1024*1024, 'linger.ms':100})
    delivered = []
    for _ in range(12): producer.produce(name, partition=0, value=b'x'*(640*1024), on_delivery=lambda error, _: delivered.append(error))
    assert producer.flush(15) == 0 and delivered == [None]*12
    item = mapping(api, name, source, BatchSize=100)
    batches = []
    while sum(len(batch['offsets']) for batch in batches) < 12:
        batch = receive(sqs, audit)
        assert batch['size'] <= 6*1024*1024 and batch['lengths'] == [873816]*len(batch['offsets'])
        batches.append(batch)
    assert [offset for batch in batches for offset in batch['offsets']] == list(range(12))
    assert len(batches) >= 2
    settled(database, item['UUID'], {0:12})
    assert sqs.receive_message(QueueUrl=audit, WaitTimeSeconds=1).get('Messages', []) == []
    api.delete_event_source_mapping(UUID=item['UUID']); api.delete_function(FunctionName=name); kafka.delete_cluster(ClusterArn=source)


def test_oversized_record_goes_to_destination_before_next_offset(emulator, name, runtime):
    from test_sns import queue
    _, _, database, kafka, source, brokers, api, sqs, audit = setup(emulator, name, partitions=1)
    dead, target = queue(sqs, name + '-oversized')
    producer = Producer({'bootstrap.servers': brokers, 'compression.type': 'gzip',
                         'message.max.bytes': 10 * 1024 * 1024})
    for value in [b'x' * (5 * 1024 * 1024), b'next']:
        producer.produce(name, partition=0, value=value)
    assert producer.flush(15) == 0
    item = mapping(api, name, source, DestinationConfig={'OnFailure': {'Destination': target}})
    try:
        record = receive(sqs, dead)
        assert record['requestContext']['condition'] == 'MaximumPayloadSizeExceeded'
        assert record['requestContext']['approximateInvokeCount'] == 0
        assert record.get('responseContext') is None
        assert record['KafkaBatchInfo']['payloadSize'] > 6 * 1024 * 1024
        assert record['KafkaBatchInfo']['batchSize'] == 1
        assert record['KafkaBatchInfo']['recordsInfo'][name + '-0']['lastRecordOffset'] == '0'
        assert values(receive(sqs, audit)) == [b'next']
        settled(database, item['UUID'], {0: 2})
    finally:
        api.delete_event_source_mapping(UUID=item['UUID'])
        api.delete_function(FunctionName=name)
        kafka.delete_cluster(ClusterArn=source)
        sqs.delete_queue(QueueUrl=dead)
