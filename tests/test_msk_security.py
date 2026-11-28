import os
import uuid

import pytest
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from test_msk_compaction import records
from test_msk_configuration_updates import broker_state, complete
from test_msk_iam import oauth_config
from test_msk_lifecycle import assert_closed
from test_msk_tls import active, cluster, settings


def update(api, arn, **changes):
    version = api.describe_cluster(ClusterArn=arn)['ClusterInfo']['CurrentVersion']
    return api.update_security(ClusterArn=arn, CurrentVersion=version, **changes)['ClusterOperationArn']


def publish(config, value):
    producer = Producer(dict(config, **{'acks': 'all', 'message.timeout.ms': 15000}))
    errors = []
    producer.produce('security', partition=0, key=b'key', value=value,
                     on_delivery=lambda error, _: errors.append(error) if error else None)
    assert producer.flush(20) == 0 and not errors


def read(config):
    consumer = Consumer(dict(config, **{'group.id': uuid.uuid4().hex, 'enable.auto.commit': False, 'enable.partition.eof': True}))
    try:
        return [value for _, value in records(consumer, 'security')]
    finally:
        consumer.close()


def test_security_updates_change_real_listeners_and_preserve_data_through_restart(emulator):
    binary = os.environ.get('AWS_MOCK_MSK_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api, arn, *_ = cluster(endpoint)
    endpoints, original = active(api, arn)
    brokers, pids = broker_state(database)
    tls = settings(endpoints['BootstrapBrokerStringTls'], database.with_suffix('.msk') / 'ca.crt')
    admin = AdminClient(tls)
    admin.create_topics([NewTopic('security', num_partitions=1, replication_factor=2)])['security'].result(20)
    del admin
    publish(tls, b'before security update')
    operation = update(api, arn, ClientAuthentication={'Sasl': {'Iam': {'Enabled': True}}, 'Unauthenticated': {'Enabled': False}})
    info = complete(api, operation)
    assert info['OperationType'] == 'UPDATE_SECURITY'
    assert info['TargetClusterInfo']['ClientAuthentication']['Sasl']['Iam']['Enabled']
    endpoints, current = active(api, arn)
    assert current['CurrentVersion'] != original['CurrentVersion']
    assert 'BootstrapBrokerStringTls' not in endpoints
    assert_closed([broker['kafka_tls'] for broker in brokers])
    assert not set(pids) & set(broker_state(database)[1])
    iam = oauth_config(endpoints, database)
    assert read(iam) == [b'before security update']
    publish(iam, b'after enabling IAM')
    iam_endpoints = endpoints['BootstrapBrokerStringSaslIam']
    # Retain IAM while adding an anonymous TLS listener; its existing address stays stable.
    complete(api, update(api, arn, ClientAuthentication={'Unauthenticated': {'Enabled': True}}))
    endpoints, current = active(api, arn)
    assert endpoints['BootstrapBrokerStringSaslIam'] == iam_endpoints
    tls = settings(endpoints['BootstrapBrokerStringTls'], database.with_suffix('.msk') / 'ca.crt')
    publish(tls, b'after adding TLS')
    assert read(iam) == [b'before security update', b'after enabling IAM', b'after adding TLS']
    # Disabling IAM and changing encryption retains anonymous authentication.
    complete(api, update(api, arn, ClientAuthentication={'Sasl': {'Iam': {'Enabled': False}}},
                         EncryptionInfo={'EncryptionInTransit': {'ClientBroker': 'TLS_PLAINTEXT'}}))
    final_endpoints, current = active(api, arn)
    assert final_endpoints['BootstrapBrokerStringTls'] == endpoints['BootstrapBrokerStringTls']
    assert 'BootstrapBrokerStringSaslIam' not in final_endpoints
    assert_closed([int(address.rsplit(':', 1)[1]) for address in iam_endpoints.split(',')])
    publish(settings(final_endpoints['BootstrapBrokerString']), b'after enabling plaintext')
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    restored, _ = active(api, arn)
    assert {key: value for key, value in restored.items() if key.startswith('Bootstrap')} == {
        key: value for key, value in final_endpoints.items() if key.startswith('Bootstrap')}
    assert read(tls) == [b'before security update', b'after enabling IAM', b'after adding TLS', b'after enabling plaintext']
    operations = api.list_cluster_operations(ClusterArn=arn)['ClusterOperationInfoList']
    assert len(operations) == 3 and all(item['OperationState'] == 'UPDATE_COMPLETE' for item in operations)
    api.delete_cluster(ClusterArn=arn)


def test_invalid_security_changes_leave_versions_operations_and_listeners_unchanged(emulator):
    binary = os.environ.get('AWS_MOCK_MSK_BINARY')
    _, endpoint, database = emulator(executable=binary)
    api, arn, *_ = cluster(endpoint)
    _, original = active(api, arn)
    before = broker_state(database)
    invalid = [
        {},
        {'ClientAuthentication': {'Unauthenticated': {'Enabled': False}}},
        {'EncryptionInfo': {'EncryptionInTransit': {'InCluster': False}}},
        {'EncryptionInfo': {'EncryptionAtRest': {'DataVolumeKMSKeyId': 'different-key'}}},
        {'EncryptionInfo': {'EncryptionInTransit': {'ClientBroker': 'invalid'}}},
        {'ClientAuthentication': {'Sasl': {'Iam': {'Enabled': True}}}, 'EncryptionInfo': {'EncryptionInTransit': {'ClientBroker': 'PLAINTEXT'}}},
        {'ClientAuthentication': {'Sasl': {'Scram': {'Enabled': True}}}, 'EncryptionInfo': {'EncryptionInTransit': {'ClientBroker': 'TLS_PLAINTEXT'}}},
    ]
    for changes in invalid:
        with pytest.raises(ClientError) as caught:
            update(api, arn, **changes)
        assert caught.value.response['Error']['Code'] == 'BadRequestException'
        assert api.describe_cluster(ClusterArn=arn)['ClusterInfo'] == original
        assert api.list_cluster_operations(ClusterArn=arn)['ClusterOperationInfoList'] == []
        assert broker_state(database) == before
    with pytest.raises(ClientError) as caught:
        update(api, arn, ClientAuthentication={'Tls': {'Enabled': True}})
    assert caught.value.response['Error']['Code'] == 'NotImplemented'
    with pytest.raises(ClientError) as caught:
        api.update_security(ClusterArn=arn, CurrentVersion='stale', ClientAuthentication={'Unauthenticated': {'Enabled': True}})
    assert caught.value.response['Error']['Code'] == 'BadRequestException'
    assert broker_state(database) == before
    api.delete_cluster(ClusterArn=arn)


def test_interrupted_security_update_restores_target_authentication_and_operation(emulator, monkeypatch):
    import signal
    binary = os.environ.get('AWS_MOCK_MSK_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api, arn, *_ = cluster(endpoint)
    endpoints, _ = active(api, arn)
    old_brokers, pids = broker_state(database)
    admin = AdminClient(settings(endpoints['BootstrapBrokerStringTls'], database.with_suffix('.msk') / 'ca.crt'))
    admin.create_topics([NewTopic('security', num_partitions=1, replication_factor=2)])['security'].result(20)
    del admin
    publish(settings(endpoints['BootstrapBrokerStringTls'], database.with_suffix('.msk') / 'ca.crt'), b'before interruption')
    for pid in pids:
        os.kill(pid, signal.SIGSTOP)
    try:
        operation = update(api, arn, ClientAuthentication={'Sasl': {'Iam': {'Enabled': True}}, 'Unauthenticated': {'Enabled': False}})
        assert api.describe_cluster(ClusterArn=arn)['ClusterInfo']['State'] == 'UPDATING'
        target_brokers, _ = broker_state(database)
        assert all(broker['kafka_iam'] is not None and broker['kafka_tls'] is None for broker in target_brokers)
        process.kill(); process.wait(timeout=15)
    finally:
        for pid in pids:
            try:
                os.kill(pid, signal.SIGCONT)
            except ProcessLookupError:
                pass
    # A failed recovery must retain the pending intent, never combine old
    # authentication metadata with the newly persisted listener identities.
    import json
    import sqlite3
    with monkeypatch.context() as patch:
        patch.setenv('AWS_MOCK_REDPANDA', str(database.parent / 'missing-redpanda'))
        with pytest.raises(AssertionError) as failed_start:
            emulator(executable=binary)
        assert 'No such file' in str(failed_start.value)
    with sqlite3.connect(database) as db:
        saved = json.loads(db.execute('SELECT info FROM msk_clusters WHERE arn=?', [arn]).fetchone()[0])
        operation_info = json.loads(db.execute('SELECT info FROM msk_operations WHERE arn=?', [operation]).fetchone()[0])
    assert saved['state'] == 'UPDATING' and saved['activeOperationArn'] == operation
    assert operation_info['operationState'] == 'UPDATE_IN_PROGRESS'
    emulator(executable=binary)
    endpoints, info = active(api, arn)
    complete(api, operation)
    assert broker_state(database)[0] == target_brokers
    assert 'BootstrapBrokerStringTls' not in endpoints
    assert info['ClientAuthentication']['Sasl']['Iam']['Enabled']
    assert_closed([broker['kafka_tls'] for broker in old_brokers])
    assert read(oauth_config(endpoints, database)) == [b'before interruption']
    api.delete_cluster(ClusterArn=arn)


@pytest.mark.parametrize('rollback_fails', [False, True])
def test_failed_native_security_update_rolls_back_ports_configuration_and_records(emulator, monkeypatch, tmp_path, rollback_fails):
    from pathlib import Path
    import sys
    binary = os.environ.get('AWS_MOCK_MSK_BINARY')
    real = os.environ.get('AWS_MOCK_REDPANDA', str(Path('.tools/redpanda/run').resolve()))
    wrapper = tmp_path / 'redpanda-wrapper'
    block_old = tmp_path / 'block-old-brokers'
    wrapper.write_text(f'''#!{sys.executable}
import json, os, sys
from pathlib import Path
args = sys.argv[1:]
config = json.loads(Path(args[args.index('--redpanda-cfg') + 1]).read_text())
if Path({str(block_old)!r}).exists() or any(listener['name'] == 'iam' for listener in config['redpanda']['kafka_api']):
    sys.exit(42)
os.execv({real!r}, [{real!r}] + args)
''')
    wrapper.chmod(0o755)
    monkeypatch.setenv('AWS_MOCK_REDPANDA', str(wrapper))
    process, endpoint, database = emulator(executable=binary)
    api, arn, *_ = cluster(endpoint)
    endpoints, original = active(api, arn)
    old_brokers, _ = broker_state(database)
    config = settings(endpoints['BootstrapBrokerStringTls'], database.with_suffix('.msk') / 'ca.crt')
    admin = AdminClient(config)
    admin.create_topics([NewTopic('security', num_partitions=1, replication_factor=2)])['security'].result(20)
    del admin
    publish(config, b'before rollback')
    if rollback_fails:
        block_old.touch()
    operation = update(api, arn, ClientAuthentication={'Sasl': {'Iam': {'Enabled': True}}, 'Unauthenticated': {'Enabled': False}})
    failed = complete(api, operation, 'UPDATE_FAILED')
    assert failed['ErrorInfo']
    if rollback_fails:
        current = api.describe_cluster(ClusterArn=arn)['ClusterInfo']
        assert current['State'] == 'FAILED'
        assert current['CurrentVersion'] == original['CurrentVersion']
        assert current['StateInfo']['Code'] == 'SECURITY_UPDATE_FAILED'
        assert broker_state(database)[0] == old_brokers
        assert_closed([port for broker in old_brokers for port in broker.values() if port is not None])
        block_old.unlink()
        process.kill(); process.wait(timeout=15); emulator(executable=binary)
        assert api.describe_cluster(ClusterArn=arn)['ClusterInfo']['State'] == 'FAILED'
        assert api.describe_cluster_operation(ClusterOperationArn=operation)['ClusterOperationInfo']['OperationState'] == 'UPDATE_FAILED'
        assert_closed([port for broker in old_brokers for port in broker.values() if port is not None])
        assert any(b'before rollback' in path.read_bytes() for path in database.with_suffix('.msk').glob('*/[0-9]*/data/kafka/security/*/*.log'))
        api.delete_cluster(ClusterArn=arn)
        return
    assert api.describe_cluster(ClusterArn=arn)['ClusterInfo'] == original
    assert broker_state(database)[0] == old_brokers
    assert read(config) == [b'before rollback']
    publish(config, b'after rollback')
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    active(api, arn)
    assert read(config) == [b'before rollback', b'after rollback']
    assert broker_state(database)[0] == old_brokers
    api.delete_cluster(ClusterArn=arn)


def test_scram_security_updates_preserve_associations_credentials_and_consumer_offsets(emulator):
    from confluent_kafka import KafkaException, TopicPartition
    from test_msk_scram import authenticated, create_secret
    binary = os.environ.get('AWS_MOCK_MSK_BINARY')
    _, endpoint, database = emulator(executable=binary)
    api, arn, *_ = cluster(endpoint)
    endpoints, _ = active(api, arn)
    tls = settings(endpoints['BootstrapBrokerStringTls'], database.with_suffix('.msk') / 'ca.crt')
    admin = AdminClient(tls)
    admin.create_topics([NewTopic('security', num_partitions=1, replication_factor=2)])['security'].result(20)
    del admin
    publish(tls, b'committed before SCRAM')
    consumer = Consumer(dict(tls, **{'group.id': 'security-offsets', 'enable.auto.commit': False}))
    try:
        consumer.assign([TopicPartition('security', 0, 0)])
        message = consumer.poll(15)
        assert message is not None and not message.error()
        consumer.commit(message=message, asynchronous=False)
    finally:
        consumer.close()
    complete(api, update(api, arn, ClientAuthentication={'Sasl': {'Scram': {'Enabled': True}}, 'Unauthenticated': {'Enabled': False}}))
    endpoints, _ = active(api, arn)
    secret = create_secret(endpoint)
    assert api.batch_associate_scram_secret(ClusterArn=arn, SecretArnList=[secret])['UnprocessedScramSecrets'] == []
    scram = authenticated(endpoints, database)
    with pytest.raises(KafkaException):
        AdminClient(authenticated(endpoints, database, password='wrong')).list_topics(timeout=3)
    publish(scram, b'after SCRAM')
    consumer = Consumer(dict(scram, **{'group.id': 'security-offsets', 'enable.auto.commit': False}))
    try:
        offsets = consumer.committed([TopicPartition('security', 0)], timeout=15)
        assert offsets[0].offset == 1
        consumer.assign(offsets)
        message = consumer.poll(15)
        assert message is not None and not message.error() and message.value() == b'after SCRAM'
    finally:
        consumer.close()
    complete(api, update(api, arn, ClientAuthentication={'Sasl': {'Scram': {'Enabled': False}}, 'Unauthenticated': {'Enabled': True}}))
    assert 'BootstrapBrokerStringSaslScram' not in active(api, arn)[0]
    assert api.list_scram_secrets(ClusterArn=arn)['SecretArnList'] == [secret]
    complete(api, update(api, arn, ClientAuthentication={'Sasl': {'Scram': {'Enabled': True}}, 'Unauthenticated': {'Enabled': False}}))
    endpoints, _ = active(api, arn)
    assert read(authenticated(endpoints, database)) == [b'committed before SCRAM', b'after SCRAM']
    assert api.list_scram_secrets(ClusterArn=arn)['SecretArnList'] == [secret]
    api.delete_cluster(ClusterArn=arn)


@pytest.mark.parametrize('delete', [False, True])
def test_security_completion_checkpoint_failure_retries_and_allows_deletion(emulator, delete):
    import sqlite3
    import time
    binary = os.environ.get('AWS_MOCK_MSK_BINARY')
    _, endpoint, database = emulator(executable=binary)
    api, arn, *_ = cluster(endpoint)
    _, original = active(api, arn)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_security_completion BEFORE UPDATE ON msk_operations WHEN json_extract(NEW.info,'$.operationState')='UPDATE_COMPLETE' BEGIN SELECT RAISE(FAIL,'security checkpoint failure'); END")
    operation = update(api, arn, ClientAuthentication={'Sasl': {'Iam': {'Enabled': True}}, 'Unauthenticated': {'Enabled': False}})
    deadline = time.monotonic() + 60
    while 'Cannot record MSK security update' not in database.parent.joinpath('server.log').read_text():
        assert time.monotonic() < deadline
        time.sleep(.1)
    info = api.describe_cluster(ClusterArn=arn)['ClusterInfo']
    assert info['State'] == 'UPDATING' and info['CurrentVersion'] == original['CurrentVersion']
    assert api.describe_cluster_operation(ClusterOperationArn=operation)['ClusterOperationInfo']['OperationState'] == 'UPDATE_IN_PROGRESS'
    with pytest.raises(ClientError) as caught:
        update(api, arn, ClientAuthentication={'Unauthenticated': {'Enabled': True}})
    assert caught.value.response['Error']['Code'] == 'BadRequestException'
    brokers, _ = broker_state(database)
    if delete:
        api.delete_cluster(ClusterArn=arn)
        assert not api.list_clusters()['ClusterInfoList']
        assert_closed([port for broker in brokers for port in broker.values() if port is not None])
        with pytest.raises(ClientError) as caught:
            api.describe_cluster_operation(ClusterOperationArn=operation)
        assert caught.value.response['Error']['Code'] == 'NotFoundException'
    else:
        with sqlite3.connect(database) as db:
            db.execute('DROP TRIGGER reject_security_completion')
        complete(api, operation)
        endpoints, _ = active(api, arn)
        admin = AdminClient(oauth_config(endpoints, database))
        assert len(admin.list_topics(timeout=15).brokers) == 2
        del admin
        api.delete_cluster(ClusterArn=arn)
