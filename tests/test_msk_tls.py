import hashlib
import json
import os
import shutil
import sys
import socket
import sqlite3
import ssl
import time
import uuid

import pytest
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from test_msk_lifecycle import client, assert_closed


def cluster(endpoint, mode=None, in_cluster=True, name='transport'):
    ec2 = client('ec2', endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.97.0.0/16')['Vpc']['VpcId']
    subnets = [ec2.create_subnet(VpcId=vpc, CidrBlock=f'10.97.{i}.0/24', AvailabilityZone=f'us-east-1{zone}')['Subnet']['SubnetId'] for i, zone in enumerate(['a', 'b'])]
    kafka = client('kafka', endpoint)
    request = dict(ClusterName=name, KafkaVersion='3.9.x', NumberOfBrokerNodes=2,
        BrokerNodeGroupInfo={'ClientSubnets': subnets, 'InstanceType': 'kafka.t3.small'})
    if mode is not None:
        request.update(ClientAuthentication={'Unauthenticated': {'Enabled': True}},
            EncryptionInfo={'EncryptionInTransit': {'ClientBroker': mode, 'InCluster': in_cluster}})
    arn = kafka.create_cluster(**request)['ClusterArn']
    return kafka, arn, ec2, vpc, subnets


def active(kafka, arn):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        info = kafka.describe_cluster(ClusterArn=arn)['ClusterInfo']
        assert info['State'] != 'FAILED', info
        if info['State'] == 'ACTIVE': return kafka.get_bootstrap_brokers(ClusterArn=arn), info
        time.sleep(.1)
    raise AssertionError('Kafka brokers did not become active')


def settings(brokers, ca=None):
    result = {'bootstrap.servers': brokers, 'socket.timeout.ms': 5000}
    if ca:
        result.update({'security.protocol': 'SSL', 'ssl.ca.location': str(ca), 'ssl.endpoint.identification.algorithm': 'https'})
    return result


def kafka_roundtrip(config, topic, payload):
    admin = AdminClient(config)
    # Initial partition elections can exceed the short socket timeout on local brokers.
    admin.create_topics([NewTopic(topic, num_partitions=2, replication_factor=2)], request_timeout=20, operation_timeout=15)[topic].result(timeout=25)
    metadata = admin.list_topics(topic, timeout=10)
    assert len(metadata.brokers) == 2
    assert all(len(p.replicas) == 2 for p in metadata.topics[topic].partitions.values())
    assert {b.port for b in metadata.brokers.values()} == {int(endpoint.rsplit(':', 1)[1]) for endpoint in config['bootstrap.servers'].split(',')}
    producer = Producer(dict(config, **{'message.timeout.ms': 10000, 'acks': 'all'}))
    errors = []
    producer.produce(topic, partition=0, value=payload, on_delivery=lambda error, _: errors.append(error) if error else None)
    assert producer.flush(15) == 0
    assert not errors
    consumer = Consumer(dict(config, **{'group.id': uuid.uuid4().hex, 'enable.auto.commit': False}))
    try:
        consumer.assign([TopicPartition(topic, 0, 0)])
        message = consumer.poll(15)
        assert message is not None and not message.error(), message
        assert message.value() == payload
    finally:
        consumer.close()


@pytest.mark.parametrize('mode,in_cluster', [(None, True), ('TLS_PLAINTEXT', True), ('PLAINTEXT', False)], ids=['default-tls', 'mixed', 'plaintext'])
def test_real_kafka_transports_and_native_replication(emulator, mode, in_cluster):
    _, endpoint, state = emulator()
    kafka, arn, ec2, vpc, subnets = cluster(endpoint, mode, in_cluster)
    brokers, info = active(kafka, arn)
    assert info['EncryptionInfo']['EncryptionInTransit'] == {'ClientBroker': mode or 'TLS', 'InCluster': in_cluster}
    if mode is None:
        assert 'ClientAuthentication' not in info
    else:
        assert info['ClientAuthentication']['Unauthenticated']['Enabled']
    ca = state.with_suffix('.msk') / 'ca.crt'
    if mode != 'PLAINTEXT':
        tls = brokers['BootstrapBrokerStringTls']
        config = settings(tls, ca)
        kafka_roundtrip(config, 'tls', b'TLS message')
        host, port = tls.split(',')[0].rsplit(':', 1)
        context = ssl.create_default_context(cafile=str(ca))
        with context.wrap_socket(socket.create_connection((host, int(port)), timeout=3), server_hostname=host) as connection:
            assert connection.version() in ['TLSv1.2', 'TLSv1.3']
        with pytest.raises(ssl.SSLCertVerificationError):
            with ssl.create_default_context().wrap_socket(socket.create_connection((host, int(port)), timeout=3), server_hostname=host): pass
        with pytest.raises(ssl.SSLCertVerificationError):
            with context.wrap_socket(socket.create_connection((host, int(port)), timeout=3), server_hostname='wrong.example.invalid'): pass
    else:
        assert 'BootstrapBrokerStringTls' not in brokers
    if mode in ['PLAINTEXT', 'TLS_PLAINTEXT']:
        kafka_roundtrip(settings(brokers['BootstrapBrokerString']), 'plaintext', b'Plaintext message')
    else:
        assert 'BootstrapBrokerString' not in brokers
    with sqlite3.connect(state) as db:
        saved = json.loads(db.execute('SELECT brokers FROM msk_clusters WHERE arn=?', [arn]).fetchone()[0])
    root = state.with_suffix('.msk') / hashlib.sha256(arn.encode()).hexdigest()
    if in_cluster:
        context = ssl.create_default_context(cafile=str(ca))
        context.load_cert_chain(str(root / 'server.crt'), str(root / 'server.key'))
        for broker in saved:
            with context.wrap_socket(socket.create_connection(('127.0.0.1', broker['rpc']), timeout=3), server_hostname='127.0.0.1') as connection:
                assert connection.version() in ['TLSv1.2', 'TLSv1.3']
        assert (state.with_suffix('.msk') / 'ca.identity.pem').stat().st_mode & 0o777 == 0o600
        assert (root / 'server.identity.pem').stat().st_mode & 0o777 == 0o600
    nodes = kafka.list_nodes(ClusterArn=arn)['NodeInfoList']
    assert len(nodes) == 2
    expected = {p for k, v in brokers.items() if k.startswith('Bootstrap') for p in v.split(',')}
    assert {p for node in nodes for p in node['BrokerNodeInfo']['Endpoints']} == expected
    kafka.delete_cluster(ClusterArn=arn)
    assert_closed([p for b in saved for p in b.values() if p is not None])
    assert not root.exists()
    for subnet in subnets: ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_vpc(VpcId=vpc)


def test_tls_cluster_restart_preserves_ports_data_and_trust_and_repairs_exports(emulator):
    process, endpoint, state = emulator()
    kafka, arn, _, _, _ = cluster(endpoint)
    brokers, _ = active(kafka, arn)
    ca = state.with_suffix('.msk') / 'ca.crt'
    config = settings(brokers['BootstrapBrokerStringTls'], ca)
    kafka_roundtrip(config, 'durable', b'persisted TLS data')
    original_ca = ca.read_bytes()
    root = state.with_suffix('.msk') / hashlib.sha256(arn.encode()).hexdigest()
    original_key = (root / 'server.key').read_bytes()
    process.kill(); process.wait(timeout=15)
    # Published copies can be repaired from the atomically committed identities.
    ca.unlink()
    (root / 'server.key').unlink()
    emulator()
    restored, _ = active(kafka, arn)
    assert {k: v for k, v in restored.items() if k.startswith('Bootstrap')} == {k: v for k, v in brokers.items() if k.startswith('Bootstrap')}
    assert ca.read_bytes() == original_ca
    assert (root / 'server.key').read_bytes() == original_key
    consumer = Consumer(dict(config, **{'group.id': 'after-restart', 'enable.auto.commit': False}))
    try:
        consumer.assign([TopicPartition('durable', 0, 0)])
        message = consumer.poll(15)
        assert message is not None and not message.error(), message
        assert message.value() == b'persisted TLS data'
    finally:
        consumer.close()
    kafka.delete_cluster(ClusterArn=arn)


def test_cancelled_ca_creation_does_not_break_next_cluster(emulator, tmp_path, monkeypatch):
    openssl = shutil.which('openssl')
    assert openssl, 'OpenSSL is required for MSK TLS'
    wrapper = tmp_path / 'bin'
    wrapper.mkdir()
    marker = tmp_path / 'ca-interrupted'
    script = wrapper / 'openssl'
    script.write_text(f"""#!{sys.executable}
import subprocess, sys, time
from pathlib import Path
result = subprocess.run([{openssl!r}, *sys.argv[1:]])
if result.returncode == 0 and '-x509' in sys.argv and not Path({str(marker)!r}).exists():
    Path(sys.argv[sys.argv.index('-out') + 1]).unlink()
    Path({str(marker)!r}).write_text('CA key staged; certificate not yet committed')
    time.sleep(60)
sys.exit(result.returncode)
""")
    script.chmod(0o700)
    monkeypatch.setenv('PATH', str(wrapper) + os.pathsep + os.environ['PATH'])
    _, endpoint, state = emulator()
    kafka, arn, _, _, _ = cluster(endpoint, name='cancelled')
    deadline = time.monotonic() + 15
    while not marker.exists():
        assert time.monotonic() < deadline, 'CA creation was not intercepted'
        time.sleep(.02)
    ca_root = state.with_suffix('.msk')
    assert not (ca_root / 'ca.identity.pem').exists()
    assert not (ca_root / 'ca.crt').exists()
    kafka.delete_cluster(ClusterArn=arn)
    kafka, arn, _, _, _ = cluster(endpoint, name='after-cancellation')
    brokers, _ = active(kafka, arn)
    kafka_roundtrip(settings(brokers['BootstrapBrokerStringTls'], ca_root / 'ca.crt'), 'recovered', b'CA recovered')
    assert not list(ca_root.glob('*.pending'))
    kafka.delete_cluster(ClusterArn=arn)


def test_legacy_plaintext_broker_state_restores_without_tls_fields(emulator):
    process, endpoint, state = emulator()
    kafka, arn, _, _, _ = cluster(endpoint, 'PLAINTEXT', False)
    brokers, _ = active(kafka, arn)
    process.terminate(); process.wait(timeout=30)
    with sqlite3.connect(state) as db:
        saved = json.loads(db.execute('SELECT brokers FROM msk_clusters WHERE arn=?', [arn]).fetchone()[0])
        for broker in saved:
            for key in list(broker):
                if key not in ['kafka', 'backend', 'rpc', 'admin']: del broker[key]
        db.execute('UPDATE msk_clusters SET brokers=? WHERE arn=?', [json.dumps(saved), arn])
    emulator()
    restored, _ = active(kafka, arn)
    assert restored['BootstrapBrokerString'] == brokers['BootstrapBrokerString']
    assert 'BootstrapBrokerStringTls' not in restored
    kafka_roundtrip(settings(restored['BootstrapBrokerString']), 'legacy', b'Older cluster works')
    kafka.delete_cluster(ClusterArn=arn)


def test_unsupported_authentication_is_rejected_without_creating_clusters(emulator):
    _, endpoint, _ = emulator()
    ec2 = client('ec2', endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.99.0.0/16')['Vpc']['VpcId']
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock='10.99.0.0/24')['Subnet']['SubnetId']
    kafka = client('kafka', endpoint)
    request = dict(ClusterName='authentication', KafkaVersion='3.9.x', NumberOfBrokerNodes=1,
        BrokerNodeGroupInfo={'ClientSubnets': [subnet], 'InstanceType': 'kafka.t3.small'})
    for authentication, code in [
        ({'Sasl': {'Iam': {'Enabled': True}}}, 'NotImplemented'),
        ({'Tls': {'Enabled': True}}, 'NotImplemented'),
        ({'Tls': {'CertificateAuthorityArnList': ['arn:aws:acm-pca:us-east-1:000000000000:certificate-authority/test']}}, 'NotImplemented'),
        ({'Unauthenticated': {'Enabled': False}}, 'BadRequestException'),
    ]:
        with pytest.raises(ClientError) as error:
            kafka.create_cluster(**request, ClientAuthentication=authentication)
        assert error.value.response['Error']['Code'] == code
        assert kafka.list_clusters()['ClusterInfoList'] == []
    with pytest.raises(ClientError) as error:
        kafka.create_cluster(**request, EncryptionInfo={'EncryptionInTransit': {'ClientBroker': 'INVALID'}})
    assert error.value.response['Error']['Code'] == 'BadRequestException'
    assert kafka.list_clusters()['ClusterInfoList'] == []
    with pytest.raises(ClientError) as error:
        kafka.create_cluster(**request, ClientAuthentication={'Sasl': {'Scram': {'Enabled': True}}},
            EncryptionInfo={'EncryptionInTransit': {'ClientBroker': 'PLAINTEXT'}})
    assert error.value.response['Error']['Code'] == 'BadRequestException'
    import requests
    raw = {'clusterName': 'invalid-auth', 'kafkaVersion': '3.9.x', 'numberOfBrokerNodes': 1,
        'brokerNodeGroupInfo': {'clientSubnets': [subnet], 'instanceType': 'kafka.t3.small'}}
    for auth in ['invalid', {'sasl': True}, {'sasl': {'scram': []}},
        {'sasl': {'iam': {'enabled': 'true'}}}, {'tls': {'enabled': 'true'}},
        {'unauthenticated': {'enabled': 1}}, {'tls': {'certificateAuthorityArnList': 'invalid'}}]:
        response = requests.post(endpoint + '/v1/clusters', json=dict(raw, clientAuthentication=auth), timeout=5)
        assert response.status_code == 400, response.text
    assert kafka.list_clusters()['ClusterInfoList'] == []
    ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_vpc(VpcId=vpc)


def test_changed_advertised_host_reissues_leaf_certificate_without_changing_ca(emulator):
    process, endpoint, state = emulator('--endpoint', 'http://first.example.invalid:4566')
    kafka, arn, _, _, _ = cluster(endpoint)
    brokers, _ = active(kafka, arn)
    ca = state.with_suffix('.msk') / 'ca.crt'
    original_ca = ca.read_bytes()
    context = ssl.create_default_context(cafile=str(ca))
    def connect(brokers, hostname):
        port = int(brokers['BootstrapBrokerStringTls'].split(',')[0].rsplit(':', 1)[1])
        return context.wrap_socket(socket.create_connection(('127.0.0.1', port), timeout=3), server_hostname=hostname)
    with connect(brokers, 'first.example.invalid') as connection:
        assert connection.version() in ['TLSv1.2', 'TLSv1.3']
    process.terminate(); process.wait(timeout=30)
    emulator('--endpoint', 'http://second.example.invalid:4566')
    brokers, _ = active(kafka, arn)
    assert all(value.startswith('second.example.invalid:') for value in brokers['BootstrapBrokerStringTls'].split(','))
    assert ca.read_bytes() == original_ca
    with connect(brokers, 'second.example.invalid') as connection:
        assert connection.version() in ['TLSv1.2', 'TLSv1.3']
    kafka.delete_cluster(ClusterArn=arn)
