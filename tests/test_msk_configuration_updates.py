import json
import os
import signal
import sqlite3
import time
import uuid

import boto3
import pytest
import requests
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, Producer, TopicPartition
from test_msk_lifecycle import assert_closed
from test_msk_tls import cluster, active, settings, kafka_roundtrip


def complete(api, operation, state='UPDATE_COMPLETE'):
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        info = api.describe_cluster_operation(ClusterOperationArn=operation)['ClusterOperationInfo']
        if info['OperationState'] not in ['PENDING', 'UPDATE_IN_PROGRESS']:
            assert info['OperationState'] == state, info
            assert info['EndTime'] >= info['CreationTime']
            return info
        time.sleep(.05)
    raise AssertionError('Configuration operation did not finish')


def update(api, arn, configuration, revision):
    version = api.describe_cluster(ClusterArn=arn)['ClusterInfo']['CurrentVersion']
    return api.update_cluster_configuration(ClusterArn=arn, CurrentVersion=version,
        ConfigurationInfo={'Arn': configuration, 'Revision': revision})['ClusterOperationArn']


def broker_state(state):
    with sqlite3.connect(state) as db:
        brokers = json.loads(db.execute('SELECT brokers FROM msk_clusters').fetchone()[0])
    pids = [int(path.read_text()) for path in state.with_suffix('.msk').glob('*/[0-9]*/data/pid.lock')]
    return brokers, pids


def native_settings(brokers):
    return [{key: value for key, value in requests.get(f'http://127.0.0.1:{broker["admin"]}/v1/cluster_config?include_defaults=true', timeout=3).json().items()
        if key in ['auto_create_topics_enabled', 'default_topic_replications']} for broker in brokers]


def send(config, topic, value=b'message', producer=None, success=True):
    if producer is None:
        producer = Producer(dict(config, **{'message.timeout.ms': 3000, 'acks': 'all'}))
    delivered = []
    producer.produce(topic, value=value, on_delivery=lambda error, message: delivered.append(error))
    assert producer.flush(6) == 0
    assert len(delivered) == 1
    assert (delivered[0] is None) == success, delivered
    return producer


def test_live_configuration_revisions_preserve_connections_data_and_operation_history(emulator):
    process, endpoint, state = emulator()
    api, arn, _, _, _ = cluster(endpoint)
    endpoints, original = active(api, arn)
    config = settings(endpoints['BootstrapBrokerStringTls'], state.with_suffix('.msk') / 'ca.crt')
    brokers, pids = broker_state(state)
    defaults = native_settings(brokers)
    configuration = api.create_configuration(Name='dynamic', KafkaVersions=['3.9.x'],
        ServerProperties=b'auto.create.topics.enable=true\ndefault.replication.factor=1\n')['Arn']
    first = update(api, arn, configuration, 1)
    first_info = complete(api, first)
    assert first_info['SourceClusterInfo'] == {}
    assert first_info['TargetClusterInfo']['ConfigurationInfo'] == {'Arn': configuration, 'Revision': 1}
    assert first_info['OperationType'] == 'UPDATE_CLUSTER_CONFIGURATION'
    current = api.describe_cluster(ClusterArn=arn)['ClusterInfo']
    assert current['CurrentVersion'] != original['CurrentVersion']
    assert 'ActiveOperationArn' not in current
    with pytest.raises(ClientError) as error:
        api.update_cluster_configuration(ClusterArn=arn, CurrentVersion=original['CurrentVersion'], ConfigurationInfo={'Arn': configuration, 'Revision': 1})
    assert error.value.response['Error']['Code'] == 'BadRequestException'
    producer = send(config, 'auto-created')
    kafka_roundtrip(config, 'durable', b'pre-update data')
    api.update_configuration(Arn=configuration, ServerProperties=b'auto.create.topics.enable=false\ndefault.replication.factor=1\n')
    second = update(api, arn, configuration, 2)
    second_info = complete(api, second)
    assert second_info['SourceClusterInfo']['ConfigurationInfo']['Revision'] == 1
    assert native_settings(brokers) == [{'auto_create_topics_enabled': False, 'default_topic_replications': 1}] * 2
    assert broker_state(state)[1] == pids
    assert send(config, 'auto-created', b'after-update', producer=producer) is producer
    send(config, 'disabled-' + uuid.uuid4().hex, success=False)
    v2 = api.describe_cluster_operation_v2(ClusterOperationArn=second)['ClusterOperationInfo']
    assert v2['ClusterType'] == 'PROVISIONED'
    assert v2['Provisioned']['TargetClusterInfo']['ConfigurationInfo']['Revision'] == 2
    assert v2['StartTime'] == second_info['CreationTime']
    page = api.list_cluster_operations(ClusterArn=arn, MaxResults=1)
    assert [op['OperationArn'] for op in page['ClusterOperationInfoList']] == [second]
    following = api.list_cluster_operations(ClusterArn=arn, MaxResults=1, NextToken=page['NextToken'])
    assert [op['OperationArn'] for op in following['ClusterOperationInfoList']] == [first]
    assert 'NextToken' not in following
    with pytest.raises(ClientError):
        api.list_cluster_operations_v2(ClusterArn=arn, NextToken=page['NextToken'])
    summaries = api.list_cluster_operations_v2(ClusterArn=arn)['ClusterOperationInfoList']
    assert [op['OperationArn'] for op in summaries] == [second, first]
    assert all('Provisioned' not in op for op in summaries)
    other = boto3.client('kafka', endpoint_url=endpoint, region_name='us-east-1',
        aws_access_key_id='123456789012', aws_secret_access_key='test')
    with pytest.raises(ClientError) as error:
        other.describe_cluster_operation(ClusterOperationArn=second)
    assert error.value.response['Error']['Code'] == 'NotFoundException'
    version = api.describe_cluster(ClusterArn=arn)['ClusterInfo']['CurrentVersion']
    del producer
    process.kill(); process.wait(timeout=15); emulator()
    assert active(api, arn)[1]['CurrentVersion'] == version
    assert api.describe_cluster_operation(ClusterOperationArn=second)['ClusterOperationInfo'] == second_info
    assert native_settings(brokers) == [{'auto_create_topics_enabled': False, 'default_topic_replications': 1}] * 2
    consumer = Consumer(dict(config, **{'group.id': uuid.uuid4().hex, 'enable.auto.commit': False}))
    try:
        consumer.assign([TopicPartition('durable', 0, 0)])
        message = consumer.poll(10)
        assert message is not None and not message.error(), message
        assert message.value() == b'pre-update data'
    finally:
        consumer.close()
    # Removing a previously overridden property restores native defaults.
    api.update_configuration(Arn=configuration, ServerProperties=b'# reset overrides\n')
    complete(api, update(api, arn, configuration, 3))
    assert native_settings(brokers) == defaults
    api.delete_cluster(ClusterArn=arn)
    api.delete_configuration(Arn=configuration)


def test_interrupted_update_resumes_target_revision_and_protects_pending_configuration(emulator):
    process, endpoint, state = emulator()
    api, arn, _, _, _ = cluster(endpoint)
    endpoints, original = active(api, arn)
    configuration = api.create_configuration(Name='pending', ServerProperties=b'auto.create.topics.enable=true\ndefault.replication.factor=1\n')['Arn']
    brokers, pids = broker_state(state)
    for pid in pids: os.kill(pid, signal.SIGSTOP)
    try:
        operation = update(api, arn, configuration, 1)
        info = api.describe_cluster(ClusterArn=arn)['ClusterInfo']
        assert info['State'] == 'UPDATING'
        assert info['CurrentVersion'] == original['CurrentVersion']
        assert info['ActiveOperationArn'] == operation
        assert api.get_bootstrap_brokers(ClusterArn=arn)['BootstrapBrokerStringTls'] == endpoints['BootstrapBrokerStringTls']
        with pytest.raises(ClientError) as error:
            api.delete_configuration(Arn=configuration)
        assert error.value.response['Error']['Code'] == 'BadRequestException'
        with pytest.raises(ClientError): update(api, arn, configuration, 1)
        process.kill(); process.wait(timeout=15)
    finally:
        for pid in pids:
            try: os.kill(pid, signal.SIGCONT)
            except ProcessLookupError: pass
    emulator()
    info = complete(api, operation)
    assert info['TargetClusterInfo']['ConfigurationInfo']['Revision'] == 1
    current = active(api, arn)[1]
    assert current['CurrentBrokerSoftwareInfo']['ConfigurationRevision'] == 1
    assert current['CurrentVersion'] != original['CurrentVersion']
    assert native_settings(brokers) == [{'auto_create_topics_enabled': True, 'default_topic_replications': 1}] * 2
    send(settings(endpoints['BootstrapBrokerStringTls'], state.with_suffix('.msk') / 'ca.crt'), 'after-recovery')
    api.delete_cluster(ClusterArn=arn)
    api.delete_configuration(Arn=configuration)


def test_invalid_revision_or_properties_do_not_start_an_operation(emulator):
    _, endpoint, _ = emulator()
    api, arn, _, _, _ = cluster(endpoint)
    _, original = active(api, arn)
    configuration = api.create_configuration(Name='invalid', ServerProperties=b'unsupported.property=true\n')['Arn']
    for revision in [1, 99]:
        with pytest.raises(ClientError): update(api, arn, configuration, revision)
        assert api.list_cluster_operations(ClusterArn=arn)['ClusterOperationInfoList'] == []
        current = api.describe_cluster(ClusterArn=arn)['ClusterInfo']
        assert current['State'] == 'ACTIVE'
        assert current['CurrentVersion'] == original['CurrentVersion']
    api.delete_configuration(Arn=configuration)
    api.delete_cluster(ClusterArn=arn)


def test_broker_failure_finishes_pending_operation_and_closes_listeners(emulator):
    _, endpoint, state = emulator()
    api, arn, _, _, _ = cluster(endpoint)
    _, original = active(api, arn)
    configuration = api.create_configuration(Name='failure', ServerProperties=b'auto.create.topics.enable=false\n')['Arn']
    brokers, pids = broker_state(state)
    for pid in pids: os.kill(pid, signal.SIGSTOP)
    try:
        operation = update(api, arn, configuration, 1)
        os.kill(pids[0], signal.SIGKILL)
        failed = complete(api, operation, 'UPDATE_FAILED')
        assert failed['ErrorInfo']['ErrorCode'] == 'ServiceUnavailableException'
        assert failed['ErrorInfo']['ErrorString']
    finally:
        for pid in pids:
            try: os.kill(pid, signal.SIGCONT)
            except ProcessLookupError: pass
    info = api.describe_cluster(ClusterArn=arn)['ClusterInfo']
    assert info['State'] == 'FAILED'
    assert info['CurrentVersion'] == original['CurrentVersion']
    assert 'ActiveOperationArn' not in info
    assert 'ConfigurationArn' not in info['CurrentBrokerSoftwareInfo']
    assert_closed([port for broker in brokers for port in broker.values() if port is not None])
    api.delete_cluster(ClusterArn=arn)
    api.delete_configuration(Arn=configuration)


def test_deleting_cluster_cancels_pending_update_without_recreating_state(emulator):
    from concurrent.futures import ThreadPoolExecutor
    _, endpoint, state = emulator()
    api, arn, _, _, _ = cluster(endpoint)
    active(api, arn)
    configuration = api.create_configuration(Name='cancelled-update', ServerProperties=b'auto.create.topics.enable=false\n')['Arn']
    brokers, pids = broker_state(state)
    for pid in pids: os.kill(pid, signal.SIGSTOP)
    with ThreadPoolExecutor(max_workers=1) as pool:
        try:
            operation = update(api, arn, configuration, 1)
            deleted = pool.submit(api.delete_cluster, ClusterArn=arn)
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                if api.describe_cluster(ClusterArn=arn)['ClusterInfo']['State'] == 'DELETING': break
                time.sleep(.02)
            else: raise AssertionError('Delete did not take ownership of the cluster')
        finally:
            for pid in pids:
                try: os.kill(pid, signal.SIGCONT)
                except ProcessLookupError: pass
        deleted.result(timeout=20)
    assert_closed([port for broker in brokers for port in broker.values() if port is not None])
    assert api.list_clusters()['ClusterInfoList'] == []
    with pytest.raises(ClientError) as error:
        api.describe_cluster_operation(ClusterOperationArn=operation)
    assert error.value.response['Error']['Code'] == 'NotFoundException'
    assert not [path for path in state.with_suffix('.msk').iterdir() if path.is_dir()]
    api.delete_configuration(Arn=configuration)


def test_lost_native_update_ack_rolls_back_settings_and_records_failure(emulator):
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from threading import Thread
    _, endpoint, state = emulator()
    api, arn, _, _, _ = cluster(endpoint)
    endpoints, _ = active(api, arn)
    configuration = api.create_configuration(Name='rollback', ServerProperties=b'auto.create.topics.enable=true\ndefault.replication.factor=1\n')['Arn']
    complete(api, update(api, arn, configuration, 1))
    original = api.describe_cluster(ClusterArn=arn)['ClusterInfo']
    brokers, pids = broker_state(state)
    native = f'http://127.0.0.1:{brokers[0]["admin"]}'
    writes = []
    class Relay(BaseHTTPRequestHandler):
        def do_PUT(self):
            body = self.rfile.read(int(self.headers['Content-Length']))
            response = requests.put(native + self.path, data=body, headers={'Content-Type': 'application/json'}, timeout=5)
            writes.append(json.loads(body))
            # The native write commits, but its acknowledgement is lost.
            if len(writes) == 1:
                self.send_response(503); self.send_header('Content-Length', '0'); self.end_headers()
            else:
                self.send_response(response.status_code)
                self.send_header('Content-Length', str(len(response.content))); self.end_headers(); self.wfile.write(response.content)
        def do_GET(self):
            response = requests.get(native + self.path, timeout=5)
            self.send_response(response.status_code)
            self.send_header('Content-Length', str(len(response.content))); self.end_headers(); self.wfile.write(response.content)
        def log_message(self, *args): pass
    relay = ThreadingHTTPServer(('127.0.0.1', 0), Relay)
    thread = Thread(target=relay.serve_forever, daemon=True); thread.start()
    routed = [dict(broker) for broker in brokers]
    routed[0]['admin'] = relay.server_port
    try:
        with sqlite3.connect(state) as db:
            db.execute('UPDATE msk_clusters SET brokers=? WHERE arn=?', [json.dumps(routed), arn])
        api.update_configuration(Arn=configuration, ServerProperties=b'auto.create.topics.enable=false\ndefault.replication.factor=1\n')
        failed = complete(api, update(api, arn, configuration, 2), 'UPDATE_FAILED')
        assert '503' in failed['ErrorInfo']['ErrorString']
        assert [write['upsert']['auto_create_topics_enabled'] for write in writes] == [False, True]
    finally:
        with sqlite3.connect(state) as db:
            db.execute('UPDATE msk_clusters SET brokers=? WHERE arn=?', [json.dumps(brokers), arn])
        relay.shutdown(); relay.server_close(); thread.join(timeout=5)
    current = api.describe_cluster(ClusterArn=arn)['ClusterInfo']
    assert current['State'] == 'ACTIVE'
    assert current['CurrentVersion'] == original['CurrentVersion']
    assert current['CurrentBrokerSoftwareInfo']['ConfigurationRevision'] == 1
    assert native_settings(brokers) == [{'auto_create_topics_enabled': True, 'default_topic_replications': 1}] * 2
    assert broker_state(state)[1] == pids
    send(settings(endpoints['BootstrapBrokerStringTls'], state.with_suffix('.msk') / 'ca.crt'), 'after-rollback')
    api.delete_cluster(ClusterArn=arn)
    api.delete_configuration(Arn=configuration)
