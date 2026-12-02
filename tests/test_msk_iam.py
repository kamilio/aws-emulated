import base64
import datetime
import json
import os
import socket
import sqlite3
import ssl
import struct
import time
from unittest.mock import patch
from urllib.parse import parse_qsl, urlsplit

import pytest
from aws_msk_iam_sasl_signer import MSKAuthTokenProvider
from botocore.auth import SigV4QueryAuth
from botocore.awsrequest import AWSRequest
from botocore.credentials import CredentialProvider, Credentials
from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient
from kafka.protocol.metadata import MetadataRequest
from kafka.protocol.sasl_authenticate import SaslAuthenticateRequest
from kafka.protocol.sasl_handshake import SaslHandshakeRequest
from test_msk_lifecycle import client
from test_msk_tls import active, settings, kafka_roundtrip


class LocalCredentials(CredentialProvider):
    def __init__(self, key='test', secret='test', token=None):
        self.credentials = Credentials(key, secret, token)

    def load(self):
        return self.credentials


def oauth_config(endpoints, state, credentials=None):
    provider = credentials or LocalCredentials()
    def token(_):
        token, expires = MSKAuthTokenProvider.generate_auth_token_from_credentials_provider('us-east-1', provider)
        return token, expires / 1000
    return dict(settings(endpoints['BootstrapBrokerStringSaslIam'], state.with_suffix('.msk') / 'ca.crt'),
        **{'security.protocol': 'SASL_SSL', 'sasl.mechanism': 'OAUTHBEARER', 'oauth_cb': token})


def create(endpoint, mixed=False, ec2_endpoint=None):
    ec2 = client('ec2', ec2_endpoint or endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.247.0.0/16')['Vpc']['VpcId']
    subnets = [ec2.create_subnet(VpcId=vpc, CidrBlock=f'10.247.{i}.0/24', AvailabilityZone=f'us-east-1{zone}')['Subnet']['SubnetId'] for i, zone in enumerate(['a', 'b'])]
    api = client('kafka', endpoint)
    auth = {'Sasl': {'Iam': {'Enabled': True}}}
    if mixed:
        auth['Sasl']['Scram'] = {'Enabled': True}
        auth['Unauthenticated'] = {'Enabled': True}
    arn = api.create_cluster(ClusterName='iam', KafkaVersion='3.9.x', NumberOfBrokerNodes=2,
        BrokerNodeGroupInfo={'ClientSubnets': subnets, 'InstanceType': 'kafka.t3.small'},
        ClientAuthentication=auth,
        EncryptionInfo={'EncryptionInTransit': {'ClientBroker': 'TLS_PLAINTEXT' if mixed else 'TLS'}})['ClusterArn']
    return api, arn


@pytest.fixture
def cluster(emulator):
    process, endpoint, state = emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
    api, arn = create(endpoint)
    endpoints, _ = active(api, arn)
    yield process, endpoint, state, api, arn, endpoints


def signed_payload(mechanism='OAUTHBEARER', credentials=None, region='us-east-1', host=None, expires=900, offset=0, action='kafka-cluster:Connect'):
    provider = credentials or LocalCredentials()
    host = host or ('kafka.' + region + '.amazonaws.com' if mechanism == 'OAUTHBEARER' else '127.0.0.1')
    request = AWSRequest(method='GET', url='https://' + host + '/', params={'Action': action})
    now = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None) + datetime.timedelta(seconds=offset)
    with patch('botocore.auth.get_current_datetime', return_value=now):
        SigV4QueryAuth(provider.load(), 'kafka-cluster', region, expires=expires).add_auth(request)
    if mechanism == 'OAUTHBEARER':
        token = base64.urlsafe_b64encode(request.url.encode()).rstrip(b'=')
        return b'n,,\x01auth=Bearer ' + token + b'\x01\x01'
    payload = {k.lower(): v for k, v in parse_qsl(urlsplit(request.url).query)}
    payload.update(host=host, version='2020_10_22', **{'user-agent': 'protocol-test'})
    return json.dumps(payload).encode()


def connection(endpoints, state):
    host, port = endpoints['BootstrapBrokerStringSaslIam'].split(',')[0].rsplit(':', 1)
    context = ssl.create_default_context(cafile=str(state.with_suffix('.msk') / 'ca.crt'))
    return context.wrap_socket(socket.create_connection((host, int(port)), timeout=5), server_hostname=host)


def receive(sock):
    def exact(size):
        data = b''
        while len(data) < size:
            more = sock.recv(size-len(data))
            if not more: raise EOFError('Kafka connection closed')
            data += more
        return data
    return exact(struct.unpack('>i', exact(4))[0])


def send(sock, payload):
    sock.sendall(struct.pack('>i', len(payload)) + payload)


def request(sock, message):
    send(sock, struct.pack('>hhih', message.API_KEY, message.API_VERSION, 123, 4) + b'test' + message.encode())
    response = receive(sock)
    assert response[:4] == struct.pack('>i', 123)
    return message.RESPONSE_TYPE.decode(response[4:])


def authenticate(sock, mechanism='OAUTHBEARER', payload=None, version=1):
    handshake = request(sock, SaslHandshakeRequest[1](mechanism))
    assert handshake.error_code == 0
    assert set(handshake.enabled_mechanisms) == {'OAUTHBEARER', 'AWS_MSK_IAM'}
    return request(sock, SaslAuthenticateRequest[version](payload or signed_payload(mechanism)))


def test_official_python_signer_real_kafka_and_restart(cluster, emulator):
    process, endpoint, state, api, arn, endpoints = cluster
    assert 'BootstrapBrokerString' not in endpoints
    assert 'BootstrapBrokerStringTls' not in endpoints
    assert 'BootstrapBrokerStringSaslScram' not in endpoints
    config = oauth_config(endpoints, state)
    kafka_roundtrip(config, 'iam-before-restart', b'Official AWS signer')
    with pytest.raises(KafkaException):
        AdminClient(settings(endpoints['BootstrapBrokerStringSaslIam'], state.with_suffix('.msk') / 'ca.crt')).list_topics(timeout=2)
    process.kill(); process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
    assert active(api, arn)[0]['BootstrapBrokerStringSaslIam'] == endpoints['BootstrapBrokerStringSaslIam']
    assert 'iam-before-restart' in AdminClient(config).list_topics(timeout=10).topics
    kafka_roundtrip(config, 'iam-after-restart', b'Persistent authenticated Kafka')
    api.delete_cluster(ClusterArn=arn)


@pytest.mark.parametrize('mechanism', ['OAUTHBEARER', 'AWS_MSK_IAM'])
def test_wire_authentication_failures_and_legacy_exchange(cluster, mechanism):
    _, _, state, _, _, endpoints = cluster
    for payload in [
        signed_payload(mechanism, credentials=LocalCredentials(secret='wrong')),
        signed_payload(mechanism, credentials=LocalCredentials(key='unknown')),
        signed_payload(mechanism, credentials=LocalCredentials(key='123456789012')),
        signed_payload(mechanism, credentials=LocalCredentials(token='unissued')),
        signed_payload(mechanism, region='eu-west-1'),
        signed_payload(mechanism, host='wrong.example.com'),
        signed_payload(mechanism, offset=-901),
        signed_payload(mechanism, offset=601),
        signed_payload(mechanism, expires=901),
        signed_payload(mechanism, action='kafka-cluster:ReadData'),
        b'invalid',
    ]:
        with connection(endpoints, state) as sock:
            result = authenticate(sock, mechanism, payload)
            assert result.error_code == 58, result
            assert result.error_message == 'MSK IAM authentication failed'
    for version in [0, 1]:
        with connection(endpoints, state) as sock:
            response = authenticate(sock, mechanism, version=version)
            assert response.error_code == 0, response
            if version == 1: assert 895_000 < response.session_lifetime_ms <= 900_000
            if mechanism == 'AWS_MSK_IAM': assert json.loads(response.auth_bytes)['version'] == '2020_10_22'
            assert len(request(sock, MetadataRequest[0]([])).brokers) == 2
    if mechanism == 'AWS_MSK_IAM':
        # The official Java client signs the reverse-resolved loopback name.
        with connection(endpoints, state) as sock:
            assert authenticate(sock, mechanism, signed_payload(mechanism, host='localhost.localdomain')).error_code == 0
    with connection(endpoints, state) as sock:
        assert request(sock, SaslHandshakeRequest[0](mechanism)).error_code == 0
        send(sock, signed_payload(mechanism))
        response = receive(sock)
        if mechanism == 'AWS_MSK_IAM': assert json.loads(response)['request-id']
        else: assert response == b''
        assert len(request(sock, MetadataRequest[0]([])).brokers) == 2


def test_sasl_state_expiration_reauthentication_and_identity_switch(cluster):
    _, endpoint, state, _, _, endpoints = cluster
    with connection(endpoints, state) as sock:
        assert request(sock, SaslHandshakeRequest[1]('PLAIN')).error_code == 33
    with connection(endpoints, state) as sock:
        assert request(sock, SaslAuthenticateRequest[1](signed_payload())).error_code == 34
    with connection(endpoints, state) as sock:
        message = MetadataRequest[0]([])
        send(sock, struct.pack('>hhih', 3, 0, 123, 0) + message.encode())
        with pytest.raises((EOFError, ConnectionError)): receive(sock)
    with connection(endpoints, state) as sock:
        response = authenticate(sock, payload=signed_payload(expires=2))
        assert 0 < response.session_lifetime_ms <= 2000
        # Idle connections are closed at the advertised deadline.
        with pytest.raises((EOFError, ConnectionError)): receive(sock)
    iam = client('iam', endpoint)
    iam.create_user(UserName='different-principal')
    key = iam.create_access_key(UserName='different-principal')['AccessKey']
    other = LocalCredentials(key['AccessKeyId'], key['SecretAccessKey'])
    with connection(endpoints, state) as sock:
        assert authenticate(sock, payload=signed_payload(expires=2)).error_code == 0
        assert authenticate(sock).error_code == 0
        time.sleep(2)
        assert len(request(sock, MetadataRequest[0]([])).brokers) == 2
        assert authenticate(sock, payload=signed_payload(credentials=other)).error_code == 58


def test_local_iam_sts_credentials_usage_expiration_revocation_and_scope(cluster, emulator):
    process, endpoint, state, api, arn, endpoints = cluster
    iam = client('iam', endpoint)
    iam.create_user(UserName='kafka-user')
    key = iam.create_access_key(UserName='kafka-user')['AccessKey']
    provider = LocalCredentials(key['AccessKeyId'], key['SecretAccessKey'])
    before = iam.get_access_key_last_used(AccessKeyId=key['AccessKeyId'])['AccessKeyLastUsed']
    with connection(endpoints, state) as sock:
        wrong = LocalCredentials(key['AccessKeyId'], 'wrong-secret')
        assert authenticate(sock, payload=signed_payload(credentials=wrong)).error_code == 58
    assert iam.get_access_key_last_used(AccessKeyId=key['AccessKeyId'])['AccessKeyLastUsed'] == before
    for mechanism in ['OAUTHBEARER', 'AWS_MSK_IAM']:
        with connection(endpoints, state) as sock:
            assert authenticate(sock, mechanism, signed_payload(mechanism, provider)).error_code == 0
    used = iam.get_access_key_last_used(AccessKeyId=key['AccessKeyId'])['AccessKeyLastUsed']
    assert used['ServiceName'] == 'kafka-cluster' and used['Region'] == 'us-east-1'
    # The official signer also works with temporary credentials issued locally.
    credentials = client('sts', endpoint).get_session_token()['Credentials']
    temporary = LocalCredentials(credentials['AccessKeyId'], credentials['SecretAccessKey'], credentials['SessionToken'])
    kafka_roundtrip(oauth_config(endpoints, state, temporary), 'iam-sts', b'Temporary credentials')
    for token in [None, 'wrong']:
        with connection(endpoints, state) as sock:
            invalid = LocalCredentials(credentials['AccessKeyId'], credentials['SecretAccessKey'], token)
            assert authenticate(sock, payload=signed_payload(credentials=invalid)).error_code == 58
    with sqlite3.connect(state) as db:
        db.execute("UPDATE local_credentials SET document=json_set(document,'$.Expiration',?) WHERE id=?", (time.time()-1, credentials['AccessKeyId']))
    with connection(endpoints, state) as sock:
        assert authenticate(sock, payload=signed_payload(credentials=temporary)).error_code == 58
    iam.update_access_key(UserName='kafka-user', AccessKeyId=key['AccessKeyId'], Status='Inactive')
    with connection(endpoints, state) as sock:
        assert authenticate(sock, payload=signed_payload(credentials=provider)).error_code == 58
    iam.update_access_key(UserName='kafka-user', AccessKeyId=key['AccessKeyId'], Status='Active')
    with connection(endpoints, state) as sock:
        assert authenticate(sock, payload=signed_payload(credentials=provider)).error_code == 0
    iam.delete_access_key(UserName='kafka-user', AccessKeyId=key['AccessKeyId'])
    process.kill(); process.wait(timeout=15); emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
    active(api, arn)
    with connection(endpoints, state) as sock:
        assert authenticate(sock, payload=signed_payload(credentials=provider)).error_code == 58


def test_iam_scram_and_anonymous_listeners_coexist(emulator):
    from test_msk_scram import create_secret, authenticated
    _, endpoint, state = emulator()
    api, arn = create(endpoint, mixed=True)
    endpoints, _ = active(api, arn)
    secret = create_secret(endpoint)
    assert api.batch_associate_scram_secret(ClusterArn=arn, SecretArnList=[secret])['UnprocessedScramSecrets'] == []
    configs = [oauth_config(endpoints, state), authenticated(endpoints, state),
        settings(endpoints['BootstrapBrokerStringTls'], state.with_suffix('.msk') / 'ca.crt'),
        settings(endpoints['BootstrapBrokerString'])]
    for index, config in enumerate(configs):
        kafka_roundtrip(config, f'mixed-listener-{index}', b'Mixed authentication')
    api.delete_cluster(ClusterArn=arn)


def test_stored_credentials_are_checked_without_iam_or_sts_modules(emulator):
    binary = os.environ.get('AWS_MOCK_MSK_ONLY_BINARY')
    if not binary:
        pytest.skip('AWS_MOCK_MSK_ONLY_BINARY is required')
    process, endpoint, state = emulator()
    api, arn = create(endpoint)
    endpoints, _ = active(api, arn)
    iam = client('iam', endpoint)
    iam.create_user(UserName='modular-user')
    keys = [iam.create_access_key(UserName='modular-user')['AccessKey'] for _ in range(2)]
    iam.update_access_key(UserName='modular-user', AccessKeyId=keys[1]['AccessKeyId'], Status='Inactive')
    process.kill(); process.wait(timeout=15)
    emulator(executable=binary)
    active(api, arn)
    valid = LocalCredentials(keys[0]['AccessKeyId'], keys[0]['SecretAccessKey'])
    kafka_roundtrip(oauth_config(endpoints, state, valid), 'without-iam-module', b'Persistent credential checks')
    invalid = LocalCredentials(keys[1]['AccessKeyId'], keys[1]['SecretAccessKey'])
    with connection(endpoints, state) as sock:
        assert authenticate(sock, payload=signed_payload(credentials=invalid)).error_code == 58


def test_real_kafka_client_refreshes_short_lived_iam_tokens(cluster, monkeypatch):
    from confluent_kafka import Producer, Consumer, TopicPartition
    from confluent_kafka.admin import NewTopic
    _, _, state, _, _, endpoints = cluster
    config = oauth_config(endpoints, state)
    topic = 'renewing-iam-credentials'
    admin = AdminClient(config)
    admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=2)], request_timeout=20)[topic].result(timeout=25)
    del admin
    # Initial leader elections can outlast six-second credentials. Shorten tokens
    # after topology setup so this test measures producer/consumer renewal.
    monkeypatch.setattr(MSKAuthTokenProvider, 'DEFAULT_TOKEN_EXPIRY_SECONDS', 6)
    renewals = []
    signer = config['oauth_cb']
    def token(context):
        result = signer(context)
        renewals.append(result[1])
        return result
    config['oauth_cb'] = token
    errors = []
    producer = Producer(dict(config, **{'message.timeout.ms': 15000}))
    for index in range(14):
        producer.produce(topic, partition=0, value=str(index).encode(), on_delivery=lambda error, _: errors.append(error) if error else None)
        producer.poll(1)
        time.sleep(1)
    assert producer.flush(20) == 0
    assert errors == []
    assert len(set(renewals)) >= 3
    consumer = Consumer(dict(config, **{'group.id': 'renewal-test', 'enable.auto.commit': False}))
    try:
        consumer.assign([TopicPartition(topic, 0, 0)])
        records = []
        deadline = time.monotonic() + 20
        while len(records) < 14 and time.monotonic() < deadline:
            message = consumer.poll(1)
            if message is not None:
                assert not message.error(), message.error()
                records.append(message.value())
        assert records == [str(index).encode() for index in range(14)]
    finally:
        consumer.close()
