import json
import time

import pytest
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from test_lambda_msk import settled
from test_lambda_native import native, native_create
from test_msk_lifecycle import create_cluster, wait_active


SOURCE = '''import json, os
attempts = 0
def handler(event, context):
 global attempts
 attempts += 1
 partition, records = next(iter(event['records'].items()))
 offsets = [record['offset'] for record in records]
 with open(os.environ['AUDIT'], 'a') as output:
  output.write(json.dumps(offsets) + '\\n')
 mode = os.environ['MODE']
 if mode == 'exhaust' and 0 in offsets:
  raise ValueError('exhaust the retry budget')
 if mode == 'bisect' and 2 in offsets:
  raise ValueError('poison record')
 if mode == 'partial' and attempts == 1:
  return {'batchItemFailures': [
   {'itemIdentifier': {'partition': partition, 'offset': offset}} for offset in [1, 3]]}
 if mode.startswith('invalid') and attempts == 1:
  identifier = {'partition': partition, 'offset': 99}
  if mode == 'invalid-partition': identifier['partition'] = 'missing-0'
  if mode == 'invalid-type': identifier['offset'] = '1'
  return {'batchItemFailures': [{'itemIdentifier': identifier}]}
 return {}
'''


@pytest.fixture
def retry_source(native, name, tmp_path):
    _, api, database = native
    kafka, source = create_cluster(api.meta.endpoint_url)
    brokers = wait_active(kafka, source)
    admin = AdminClient({'bootstrap.servers': brokers})
    admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1)])[name].result(15)
    audit = tmp_path / 'invocations.jsonl'
    producer = Producer({'bootstrap.servers': brokers})
    yield api, database, source, producer, audit
    for mapping in api.list_event_source_mappings(FunctionName=name)['EventSourceMappings']:
        api.delete_event_source_mapping(UUID=mapping['UUID'])
    api.delete_function(FunctionName=name)
    kafka.delete_cluster(ClusterArn=source)


@pytest.mark.parametrize('mode,options,expected', [
    ('exhaust', {'MaximumRetryAttempts': 2}, [[0, 1, 2, 3]] * 3),
    ('partial', {'FunctionResponseTypes': ['ReportBatchItemFailures'],
                 'MaximumRetryAttempts': 1}, [[0, 1, 2, 3], [1, 3]]),
    ('invalid-offset', {'FunctionResponseTypes': ['ReportBatchItemFailures'],
                        'MaximumRetryAttempts': 1}, [[0, 1, 2, 3]] * 2),
    ('invalid-partition', {'FunctionResponseTypes': ['ReportBatchItemFailures'],
                           'MaximumRetryAttempts': 1}, [[0, 1, 2, 3]] * 2),
    ('invalid-type', {'FunctionResponseTypes': ['ReportBatchItemFailures'],
                      'MaximumRetryAttempts': 1}, [[0, 1, 2, 3]] * 2),
    ('bisect', {'BisectBatchOnFunctionError': True, 'MaximumRetryAttempts': 1},
     [[0, 1, 2, 3], [0, 1], [2, 3], [2], [2], [3]]),
])
def test_native_msk_retries_and_next_records(retry_source, name, mode, options, expected):
    api, database, source, producer, audit = retry_source
    native_create(api, name, SOURCE,
                  Environment={'Variables': {'AUDIT': str(audit), 'MODE': mode}})
    for offset in range(4):
        producer.produce(name, partition=0, value=str(offset).encode())
    assert producer.flush(10) == 0
    mapping = api.create_event_source_mapping(
        FunctionName=name, EventSourceArn=source, Topics=[name], StartingPosition='TRIM_HORIZON',
        BatchSize=4, MaximumBatchingWindowInSeconds=0,
        ProvisionedPollerConfig={'MinimumPollers': 1, 'MaximumPollers': 1}, **options)
    settled(database, mapping['UUID'], {0: 4})
    assert [json.loads(line) for line in audit.read_text().splitlines()] == expected
    producer.produce(name, partition=0, value=b'after failed batch')
    assert producer.flush(10) == 0
    settled(database, mapping['UUID'], {0: 5})
    assert [json.loads(line) for line in audit.read_text().splitlines()] == expected + [[4]]


def test_native_msk_expired_records_do_not_block_fresh_records(retry_source, name):
    api, database, source, producer, audit = retry_source
    native_create(api, name, SOURCE,
                  Environment={'Variables': {'AUDIT': str(audit), 'MODE': 'success'}})
    producer.produce(name, partition=0, value=b'expired', timestamp=int((time.time() - 120) * 1000))
    producer.produce(name, partition=0, value=b'fresh')
    assert producer.flush(10) == 0
    mapping = api.create_event_source_mapping(
        FunctionName=name, EventSourceArn=source, Topics=[name], StartingPosition='TRIM_HORIZON',
        BatchSize=2, MaximumBatchingWindowInSeconds=0,
        ProvisionedPollerConfig={'MinimumPollers': 1, 'MaximumPollers': 1},
        MaximumRecordAgeInSeconds=60, MaximumRetryAttempts=0)
    settled(database, mapping['UUID'], {0: 2})
    assert [json.loads(line) for line in audit.read_text().splitlines()] == [[1]]
    producer.produce(name, partition=0, value=b'next')
    assert producer.flush(10) == 0
    settled(database, mapping['UUID'], {0: 3})
    assert [json.loads(line) for line in audit.read_text().splitlines()] == [[1], [2]]


def test_bisected_retry_budget_and_pending_tail_survive_restart(retry_source, native, emulator, name):
    import sqlite3
    from test_discovered_logs import until
    from test_cloudwatch_metrics import client
    from test_lambda_sqs_metrics import points

    api, database, source, producer, audit = retry_source
    native_create(api, name, SOURCE, Environment={'Variables': {'AUDIT': str(audit), 'MODE': 'bisect'}})
    for offset in range(4):
        producer.produce(name, partition=0, value=str(offset).encode())
    assert producer.flush(10) == 0
    item = api.create_event_source_mapping(
        FunctionName=name, EventSourceArn=source, Topics=[name], StartingPosition='TRIM_HORIZON',
        BatchSize=4, Enabled=False, MaximumBatchingWindowInSeconds=0,
        ProvisionedPollerConfig={'MinimumPollers': 1, 'MaximumPollers': 1},
        MaximumRetryAttempts=1, BisectBatchOnFunctionError=True, MetricsConfig={'Metrics': ['EventCount']})
    uuid = item['UUID']
    # Hold the worker immediately after it saves the last allowed retry.
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TRIGGER pause_retry AFTER UPDATE OF next_poll ON lambda_kafka_partitions
                      WHEN json_extract(NEW.pending,'$.retries')=1 AND NEW.next_poll<unixepoch()+100
                      BEGIN UPDATE lambda_kafka_partitions SET next_poll=unixepoch()+600
                      WHERE mapping=NEW.mapping AND partition=NEW.partition; END""")
    api.update_event_source_mapping(UUID=uuid, Enabled=True)

    def paused():
        with sqlite3.connect(database) as db:
            return db.execute('SELECT checkpoint FROM lambda_kafka_partitions WHERE next_poll>unixepoch()+100').fetchone()

    assert until(paused) == (0,)
    native[0].kill()
    native[0].wait(timeout=15)
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER pause_retry')
        db.execute('UPDATE lambda_kafka_partitions SET next_poll=0')
    emulator('--docker', '/nonexistent/docker')
    settled(database, uuid, {0: 4})
    assert [json.loads(line) for line in audit.read_text().splitlines()] == [
        [0, 1, 2, 3], [0, 1], [2, 3], [2], [2], [3]]
    cw = client(api.meta.endpoint_url)
    for metric, expected in [('PolledEventCount', 4), ('InvokedEventCount', 11),
                             ('DroppedEventCount', 1), ('CommittedEventCount', 4)]:
        until(lambda: sum(p['Sum'] for p in points(cw, uuid, metric)) == expected)


def test_provisioned_poller_partition_parallelism_and_validation(native, name, tmp_path):
    from botocore.exceptions import ClientError
    from test_discovered_logs import until

    _, api, database = native
    kafka, source = create_cluster(api.meta.endpoint_url)
    brokers = wait_active(kafka, source)
    admin = AdminClient({'bootstrap.servers': brokers})
    admin.create_topics([NewTopic(name, num_partitions=2, replication_factor=1)])[name].result(15)
    native_create(api, name, '''import os, time
from pathlib import Path
def handler(event, context):
 root = Path(os.environ['ROOT'])
 partition = next(iter(event['records'].values()))[0]['partition']
 (root / str(partition)).touch()
 while not (root / 'release').exists():
  time.sleep(.02)
 return {}
''', Environment={'Variables': {'ROOT': str(tmp_path)}})
    api.update_function_configuration(FunctionName=name, Timeout=30)
    producer = Producer({'bootstrap.servers': brokers})
    for partition in [0, 1]:
        producer.produce(name, partition=partition, value=b'wait')
    assert producer.flush(10) == 0
    item = api.create_event_source_mapping(
        FunctionName=name, EventSourceArn=source, Topics=[name], StartingPosition='TRIM_HORIZON',
        BatchSize=1, Enabled=False, ProvisionedPollerConfig={'MinimumPollers': 2, 'MaximumPollers': 2},
        MaximumRetryAttempts=0)
    uuid = item['UUID']
    for options in [{'MaximumRetryAttempts': 10001}, {'MaximumRecordAgeInSeconds': 59},
                    {'ProvisionedPollerConfig': {}},
                    {'ProvisionedPollerConfig': {'MinimumPollers': 2, 'MaximumPollers': 1}}]:
        with pytest.raises(ClientError, match='InvalidParameterValueException'):
            api.update_event_source_mapping(UUID=uuid, **options)
    assert api.get_event_source_mapping(UUID=uuid)['ProvisionedPollerConfig'] == item['ProvisionedPollerConfig']
    api.update_event_source_mapping(UUID=uuid, Enabled=True)
    try:
        until(lambda: (tmp_path / '0').exists() and (tmp_path / '1').exists())
    finally:
        (tmp_path / 'release').touch()
    settled(database, uuid, {0: 1, 1: 1})
    changed = api.update_event_source_mapping(UUID=uuid, MaximumRetryAttempts=-1, ProvisionedPollerConfig={})
    assert 'ProvisionedPollerConfig' not in changed
    assert changed['MaximumRetryAttempts'] == -1
    api.delete_event_source_mapping(UUID=uuid)
    api.delete_function(FunctionName=name)
    kafka.delete_cluster(ClusterArn=source)
