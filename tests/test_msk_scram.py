import json
import os
import time
import uuid

import pytest
from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient
from test_msk_lifecycle import client
from test_msk_tls import active, settings, kafka_roundtrip


def create(endpoint, anonymous=False, ec2_endpoint=None):
    ec2 = client('ec2', ec2_endpoint or endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.101.0.0/16')['Vpc']['VpcId']
    subnets = [ec2.create_subnet(VpcId=vpc, CidrBlock=f'10.101.{index}.0/24', AvailabilityZone=f'us-east-1{zone}')['Subnet']['SubnetId'] for index, zone in enumerate(['a', 'b'])]
    api = client('kafka', endpoint)
    arn = api.create_cluster(ClusterName='scram', KafkaVersion='3.9.x', NumberOfBrokerNodes=2,
        BrokerNodeGroupInfo={'ClientSubnets': subnets, 'InstanceType': 'kafka.t3.small'},
        ClientAuthentication={'Sasl': {'Scram': {'Enabled': True}}, 'Unauthenticated': {'Enabled': anonymous}},
        EncryptionInfo={'EncryptionInTransit': {'ClientBroker': 'TLS_PLAINTEXT' if anonymous else 'TLS', 'InCluster': True}})['ClusterArn']
    return api, arn


def authenticated(endpoints, state, username='developer', password='local-scram-password'):
    config = settings(endpoints['BootstrapBrokerStringSaslScram'], state.with_suffix('.msk') / 'ca.crt')
    config.update({'security.protocol': 'SASL_SSL', 'sasl.mechanism': 'SCRAM-SHA-512', 'sasl.username': username, 'sasl.password': password})
    return config


def create_secret(endpoint, username='developer', password='local-scram-password', name=None, encrypted=True, kms_endpoint=None):
    secrets = client('secretsmanager', endpoint)
    kwargs = {}
    if encrypted:
        kwargs['KmsKeyId'] = client('kms', kms_endpoint or endpoint).create_key()['KeyMetadata']['Arn']
    return secrets.create_secret(Name=name or 'AmazonMSK_' + uuid.uuid4().hex,
        SecretString=json.dumps({'username': username, 'password': password}), **kwargs)['ARN']


@pytest.mark.parametrize('anonymous', [False, True])
def test_native_scram_transport_and_separate_anonymous_listeners(emulator, anonymous):
    _, endpoint, state = emulator(executable=os.environ.get("AWS_MOCK_MSK_BINARY"))
    api, arn = create(endpoint, anonymous)
    endpoints, _ = active(api, arn)
    secret = create_secret(endpoint)
    associated = api.batch_associate_scram_secret(ClusterArn=arn, SecretArnList=[secret])
    assert associated['UnprocessedScramSecrets'] == []
    assert api.list_scram_secrets(ClusterArn=arn)['SecretArnList'] == [secret]
    config = authenticated(endpoints, state)
    kafka_roundtrip(config, 'authenticated', b'SCRAM message')
    with pytest.raises(KafkaException):
        AdminClient(authenticated(endpoints, state, password='wrong-password')).list_topics(timeout=3)
    with pytest.raises(KafkaException):
        AdminClient(settings(endpoints['BootstrapBrokerStringSaslScram'], state.with_suffix('.msk') / 'ca.crt')).list_topics(timeout=3)
    if anonymous:
        kafka_roundtrip(settings(endpoints['BootstrapBrokerString']), 'anonymous', b'Plain message')
        kafka_roundtrip(settings(endpoints['BootstrapBrokerStringTls'], state.with_suffix('.msk') / 'ca.crt'), 'anonymous-tls', b'TLS message')
    else:
        assert 'BootstrapBrokerString' not in endpoints
        assert 'BootstrapBrokerStringTls' not in endpoints
    api.delete_cluster(ClusterArn=arn)


def wait_access(config, allowed=True):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        try:
            AdminClient(config).list_topics(timeout=2)
            actual = True
        except KafkaException:
            actual = False
        if actual == allowed: return
        time.sleep(.1)
    raise AssertionError(f'Expected authentication allowed={allowed}')


def test_secret_rotation_stages_rename_revocation_restore_and_restart(emulator):
    process, endpoint, state = emulator(executable=os.environ.get("AWS_MOCK_MSK_BINARY"))
    api, arn = create(endpoint)
    endpoints, _ = active(api, arn)
    secret = create_secret(endpoint)
    secrets = client('secretsmanager', endpoint)
    assert api.batch_associate_scram_secret(ClusterArn=arn, SecretArnList=[secret])['UnprocessedScramSecrets'] == []
    config = authenticated(endpoints, state)
    kafka_roundtrip(config, 'before-rotation', b'Authenticated traffic')
    second = secrets.put_secret_value(SecretId=secret, SecretString=json.dumps({'username': 'developer', 'password': 'rotated-password'}))['VersionId']
    rotated = authenticated(endpoints, state, password='rotated-password')
    wait_access(rotated)
    wait_access(config, False)
    staged = secrets.put_secret_value(SecretId=secret, SecretString=json.dumps({'username': 'developer', 'password': 'pending-password'}), VersionStages=['AWSPENDING'])['VersionId']
    pending = authenticated(endpoints, state, password='pending-password')
    wait_access(rotated)
    wait_access(pending, False)
    secrets.update_secret_version_stage(SecretId=secret, VersionStage='AWSCURRENT', MoveToVersionId=staged, RemoveFromVersionId=second)
    wait_access(pending)
    wait_access(rotated, False)
    secrets.put_secret_value(SecretId=secret, SecretString=json.dumps({'username': 'renamed / user', 'password': 'renamed-password'}))
    renamed = authenticated(endpoints, state, username='renamed / user', password='renamed-password')
    wait_access(renamed)
    wait_access(pending, False)
    # An invalid rotation keeps the last usable native credentials, including after a crash.
    secrets.put_secret_value(SecretId=secret, SecretString=json.dumps({'username': 'renamed / user'}))
    process.kill(); process.wait(timeout=15); process, _, _ = emulator(executable=os.environ.get("AWS_MOCK_MSK_BINARY"))
    active(api, arn)
    wait_access(renamed)
    assert api.list_scram_secrets(ClusterArn=arn)['SecretArnList'] == [secret]
    secrets.put_secret_value(SecretId=secret, SecretString=json.dumps({'username': 'renamed / user', 'password': 'restored-password'}))
    restored = authenticated(endpoints, state, username='renamed / user', password='restored-password')
    wait_access(restored)
    secrets.delete_secret(SecretId=secret, RecoveryWindowInDays=7)
    wait_access(restored, False)
    assert api.list_scram_secrets(ClusterArn=arn)['SecretArnList'] == [secret]
    secrets.restore_secret(SecretId=secret)
    wait_access(restored)
    assert api.batch_disassociate_scram_secret(ClusterArn=arn, SecretArnList=[secret])['UnprocessedScramSecrets'] == []
    wait_access(restored, False)
    assert api.list_scram_secrets(ClusterArn=arn)['SecretArnList'] == []
    for path in [state, state.with_name(state.name + '-wal'), state.parent / 'server.log']:
        if path.exists():
            data = path.read_bytes()
            for password in [b'local-scram-password', b'rotated-password', b'pending-password', b'renamed-password', b'restored-password']:
                assert password not in data, path
    api.delete_cluster(ClusterArn=arn)
    secrets.delete_secret(SecretId=secret, ForceDeleteWithoutRecovery=True)


def test_batch_validation_partial_success_duplicates_and_scoped_pagination(emulator):
    import boto3
    from botocore.exceptions import ClientError
    _, endpoint, state = emulator(executable=os.environ.get("AWS_MOCK_MSK_BINARY"))
    api, arn = create(endpoint)
    endpoints, _ = active(api, arn)
    valid = create_secret(endpoint)
    bad_name = create_secret(endpoint, name='ordinary-' + uuid.uuid4().hex)
    plaintext = create_secret(endpoint, encrypted=False)
    missing = valid + 'missing'
    result = api.batch_associate_scram_secret(ClusterArn=arn, SecretArnList=[valid, bad_name, plaintext, missing])
    assert {item['SecretArn'] for item in result['UnprocessedScramSecrets']} == {bad_name, plaintext, missing}
    assert api.list_scram_secrets(ClusterArn=arn)['SecretArnList'] == [valid]
    wait_access(authenticated(endpoints, state))
    assert all(item['ErrorCode'] == 'InvalidSecretArn' for item in result['UnprocessedScramSecrets'])
    assert api.batch_associate_scram_secret(ClusterArn=arn, SecretArnList=[valid, valid])['UnprocessedScramSecrets'] == []
    assert api.batch_associate_scram_secret(ClusterArn=arn, SecretArnList=[valid])['UnprocessedScramSecrets'] == []
    assert api.list_scram_secrets(ClusterArn=arn)['SecretArnList'] == [valid]
    second = create_secret(endpoint, username='second-user')
    assert api.batch_associate_scram_secret(ClusterArn=arn, SecretArnList=[second])['UnprocessedScramSecrets'] == []
    page = api.list_scram_secrets(ClusterArn=arn, MaxResults=1)
    remaining = api.list_scram_secrets(ClusterArn=arn, MaxResults=1, NextToken=page['NextToken'])
    assert page['SecretArnList'] + remaining['SecretArnList'] == sorted([valid, second])
    assert 'NextToken' not in remaining
    other = boto3.client('kafka', endpoint_url=endpoint, region_name='eu-west-1', aws_access_key_id='test', aws_secret_access_key='test')
    with pytest.raises(ClientError) as error:
        other.list_scram_secrets(ClusterArn=arn, NextToken=page['NextToken'])
    assert error.value.response['Error']['Code'] == 'NotFoundException'
    result = api.batch_disassociate_scram_secret(ClusterArn=arn, SecretArnList=[valid, missing])
    assert [item['SecretArn'] for item in result['UnprocessedScramSecrets']] == [missing]
    assert result['UnprocessedScramSecrets'][0]['ErrorCode'] == 'InvalidSecretArn'
    wait_access(authenticated(endpoints, state), False)
    wait_access(authenticated(endpoints, state, username='second-user'))
    api.delete_cluster(ClusterArn=arn)


def test_interrupted_association_rename_and_disassociation_recover(emulator):
    import sqlite3
    process, endpoint, state = emulator(executable=os.environ.get("AWS_MOCK_MSK_BINARY"))
    api, arn = create(endpoint)
    endpoints, _ = active(api, arn)
    secret = create_secret(endpoint)
    # Persist association intent without applying the native mutation, as at a crash boundary.
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(state) as db:
        db.execute('INSERT INTO msk_scram VALUES (?,?,?)', (arn, secret,
            json.dumps({'state': 'ASSOCIATING', 'username': 'developer', 'versionId': None})))
    process, _, _ = emulator(executable=os.environ.get("AWS_MOCK_MSK_BINARY"))
    active(api, arn)
    config = authenticated(endpoints, state)
    wait_access(config)
    assert api.list_scram_secrets(ClusterArn=arn)['SecretArnList'] == [secret]
    # Pause the emulator so its monitor cannot race this persisted rename intent.
    import signal
    os.kill(process.pid, signal.SIGSTOP)
    try:
        with sqlite3.connect(state) as db:
            info = json.loads(db.execute('SELECT info FROM msk_scram').fetchone()[0])
            info.update(previousUsername='developer', username='renamed', versionId=None)
            db.execute('UPDATE msk_scram SET info=?', (json.dumps(info),))
    finally:
        process.kill(); process.wait(timeout=15)
    process, _, _ = emulator(executable=os.environ.get("AWS_MOCK_MSK_BINARY"))
    active(api, arn)
    # The source secret is authoritative; recovery deletes the old native user then reapplies it.
    wait_access(config)
    with sqlite3.connect(state) as db:
        info = json.loads(db.execute('SELECT info FROM msk_scram').fetchone()[0])
    assert info['username'] == 'developer'
    assert 'previousUsername' not in info
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(state) as db:
        info['state'] = 'DELETING'
        db.execute('UPDATE msk_scram SET info=?', (json.dumps(info),))
    emulator(executable=os.environ.get("AWS_MOCK_MSK_BINARY"))
    active(api, arn)
    assert api.list_scram_secrets(ClusterArn=arn)['SecretArnList'] == []
    wait_access(config, False)
    api.delete_cluster(ClusterArn=arn)


def test_shared_username_survives_restart_and_remaining_secret_recovers(emulator):
    process, endpoint, state = emulator(executable=os.environ.get("AWS_MOCK_MSK_BINARY"))
    api, arn = create(endpoint)
    endpoints, _ = active(api, arn)
    first = create_secret(endpoint, name='AmazonMSK_z_first')
    second = create_secret(endpoint, password='second-password', name='AmazonMSK_a_second')
    for secret in [first, second]:
        assert api.batch_associate_scram_secret(ClusterArn=arn, SecretArnList=[secret])['UnprocessedScramSecrets'] == []
    original = authenticated(endpoints, state)
    latest = authenticated(endpoints, state, password='second-password')
    wait_access(latest)
    wait_access(original, False)
    process.kill(); process.wait(timeout=15); emulator(executable=os.environ.get("AWS_MOCK_MSK_BINARY"))
    active(api, arn)
    wait_access(latest)
    wait_access(original, False)
    # Credential mutations must reach the elected controller's distinct local admin port.
    import sqlite3
    import requests
    with sqlite3.connect(state) as db:
        brokers = json.loads(db.execute('SELECT brokers FROM msk_clusters').fetchone()[0])
    info = requests.get(f'http://127.0.0.1:{brokers[0]["admin"]}/v1/partitions/redpanda/controller/0', timeout=3).json()
    if info['leader_id'] != 1:
        response = requests.post(f'http://127.0.0.1:{brokers[info["leader_id"]]["admin"]}/v1/partitions/redpanda/controller/0/transfer_leadership', params={'target': 1}, timeout=5)
        assert response.ok, response.text
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if all(requests.get(f'http://127.0.0.1:{b["admin"]}/v1/partitions/redpanda/controller/0', timeout=3).json()['leader_id'] == 1 for b in brokers): break
        time.sleep(.1)
    else: raise AssertionError('Controller leadership did not transfer')
    assert api.batch_disassociate_scram_secret(ClusterArn=arn, SecretArnList=[second])['UnprocessedScramSecrets'] == []
    wait_access(original)
    wait_access(latest, False)
    assert api.list_scram_secrets(ClusterArn=arn)['SecretArnList'] == [first]
    api.delete_cluster(ClusterArn=arn)


def test_cached_scram_credentials_and_disassociation_without_secret_modules(emulator):
    binary = os.environ.get('AWS_MOCK_MSK_ONLY_BINARY')
    if not binary:
        pytest.skip('Set AWS_MOCK_MSK_ONLY_BINARY to a cli,msk,ec2 build')
    process, endpoint, state = emulator(executable=os.environ.get("AWS_MOCK_MSK_BINARY"))
    api, arn = create(endpoint)
    endpoints, _ = active(api, arn)
    secret = create_secret(endpoint)
    assert api.batch_associate_scram_secret(ClusterArn=arn, SecretArnList=[secret])['UnprocessedScramSecrets'] == []
    config = authenticated(endpoints, state)
    wait_access(config)
    process.terminate(); process.wait(timeout=30)
    process, _, _ = emulator(executable=binary)
    active(api, arn)
    wait_access(config)
    assert api.list_scram_secrets(ClusterArn=arn)['SecretArnList'] == [secret]
    from botocore.exceptions import ClientError
    with pytest.raises(ClientError) as error:
        api.batch_associate_scram_secret(ClusterArn=arn, SecretArnList=[secret])
    assert error.value.response['Error']['Code'] == 'NotImplemented'
    assert api.batch_disassociate_scram_secret(ClusterArn=arn, SecretArnList=[secret])['UnprocessedScramSecrets'] == []
    wait_access(config, False)
    process.terminate(); process.wait(timeout=30)
    emulator(executable=os.environ.get("AWS_MOCK_MSK_BINARY"))
    active(api, arn)
    assert api.list_scram_secrets(ClusterArn=arn)['SecretArnList'] == []
    wait_access(config, False)
    assert api.batch_associate_scram_secret(ClusterArn=arn, SecretArnList=[secret])['UnprocessedScramSecrets'] == []
    wait_access(config)
    api.delete_cluster(ClusterArn=arn)


def test_unreadable_encrypted_rotation_preserves_credentials_until_key_recovers(emulator):
    _, endpoint, state = emulator(executable=os.environ.get("AWS_MOCK_MSK_BINARY"))
    api, arn = create(endpoint)
    endpoints, _ = active(api, arn)
    secret = create_secret(endpoint)
    secrets = client('secretsmanager', endpoint)
    kms = client('kms', endpoint)
    key = secrets.describe_secret(SecretId=secret)['KmsKeyId']
    assert api.batch_associate_scram_secret(ClusterArn=arn, SecretArnList=[secret])['UnprocessedScramSecrets'] == []
    original = authenticated(endpoints, state)
    wait_access(original)
    version = secrets.put_secret_value(SecretId=secret,
        SecretString=json.dumps({'username': 'developer', 'password': 'temporarily-unreadable'}),
        VersionStages=['AWSPENDING'])['VersionId']
    kms.disable_key(KeyId=key)
    current = next(version for version, stages in secrets.describe_secret(SecretId=secret)['VersionIdsToStages'].items() if 'AWSCURRENT' in stages)
    secrets.update_secret_version_stage(SecretId=secret, VersionStage='AWSCURRENT', MoveToVersionId=version, RemoveFromVersionId=current)
    rotated = authenticated(endpoints, state, password='temporarily-unreadable')
    wait_access(rotated, False)
    wait_access(original)
    kms.enable_key(KeyId=key)
    wait_access(rotated)
    wait_access(original, False)
    api.delete_cluster(ClusterArn=arn)


def test_secret_association_requires_authenticated_listener(emulator):
    from test_msk_tls import cluster
    from botocore.exceptions import ClientError
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_MSK_BINARY"))
    api, arn, _, _, _ = cluster(endpoint)
    active(api, arn)
    secret = create_secret(endpoint)
    for operation in [api.batch_associate_scram_secret, api.batch_disassociate_scram_secret]:
        with pytest.raises(ClientError) as error:
            operation(ClusterArn=arn, SecretArnList=[secret])
        assert error.value.response['Error']['Code'] == 'BadRequestException'
    assert api.list_scram_secrets(ClusterArn=arn)['SecretArnList'] == []
    api.delete_cluster(ClusterArn=arn)


def test_native_username_rejection_preserves_working_rotation_credentials(emulator):
    import sqlite3
    _, endpoint, database = emulator(executable=os.environ.get("AWS_MOCK_MSK_BINARY"))
    api, arn = create(endpoint)
    endpoints, _ = active(api, arn)
    secret = create_secret(endpoint)
    assert api.batch_associate_scram_secret(ClusterArn=arn, SecretArnList=[secret])['UnprocessedScramSecrets'] == []
    secrets = client('secretsmanager', endpoint)
    with sqlite3.connect(database) as db:
        original = db.execute('SELECT info FROM msk_scram WHERE secret_arn=?', [secret]).fetchone()[0]
    for username in ['name,comma', 'name=equals', 'name λ']:
        secrets.put_secret_value(SecretId=secret, SecretString=json.dumps({'username':username, 'password':'replacement-password'}))
        result = api.batch_associate_scram_secret(ClusterArn=arn, SecretArnList=[secret])
        assert result['UnprocessedScramSecrets'][0]['SecretArn'] == secret
        assert 'usernames' in result['UnprocessedScramSecrets'][0]['ErrorMessage']
        wait_access(authenticated(endpoints, database))
        with sqlite3.connect(database) as db:
            assert db.execute('SELECT info FROM msk_scram WHERE secret_arn=?', [secret]).fetchone()[0] == original
    secrets.put_secret_value(SecretId=secret, SecretString=json.dumps({'username':'restored / name', 'password':'restored-password'}))
    wait_access(authenticated(endpoints, database, username='restored / name', password='restored-password'))
    api.delete_cluster(ClusterArn=arn)
