import json
import os
import sqlite3

import pytest
from botocore.exceptions import ClientError
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from test_lambda_runtime import client, create
from test_lambda_async import sqs_client
from test_lambda_sqs import runtime, receive
from test_lambda_msk import SOURCE, mapping, settled, values, wait_result
from test_msk_lifecycle import client as service
from test_msk_scram import create as cluster, create_secret, authenticated, wait_access
from test_msk_tls import active


@pytest.mark.parametrize('anonymous', [False, True])
def test_scram_source_rotation_bad_credentials_recovery_and_restart(emulator, name, runtime, anonymous):
    process, endpoint, database = emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_MSK_BINARY"))
    kafka, source = cluster(endpoint, anonymous)
    endpoints, _ = active(kafka, source)
    secret = create_secret(endpoint)
    assert kafka.batch_associate_scram_secret(ClusterArn=source, SecretArnList=[secret])['UnprocessedScramSecrets'] == []
    config = authenticated(endpoints, database)
    admin = AdminClient(config)
    admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1)])[name].result(15)
    api, sqs, secrets = client(endpoint), sqs_client(endpoint), service('secretsmanager', endpoint)
    audit = sqs.create_queue(QueueName=name+'-audit')['QueueUrl']
    create(api, name, SOURCE, Environment={'Variables':{'AUDIT':audit}})
    access = [{'Type':'SASL_SCRAM_512_AUTH', 'URI':secret}]
    item = mapping(api, name, source, SourceAccessConfigurations=access)
    assert item['SourceAccessConfigurations'] == access
    producer = Producer(config); producer.produce(name, partition=0, value=b'authenticated'); assert producer.flush(10) == 0
    event = receive(sqs, audit)
    assert values(event) == [b'authenticated']
    assert event['bootstrapServers'] == endpoints['BootstrapBrokerStringSaslScram']
    settled(database, item['UUID'], {0:1})
    username, password = 'developer / next', 'rotated=, λ password'
    secrets.put_secret_value(SecretId=secret, SecretString=json.dumps({'username':username, 'password':password}))
    rotated = authenticated(endpoints, database, username=username, password=password)
    wait_access(rotated)
    producer = Producer(rotated); producer.produce(name, partition=0, value=b'rotated credentials'); assert producer.flush(10) == 0
    assert values(receive(sqs, audit)) == [b'rotated credentials']; settled(database, item['UUID'], {0:2})
    wrong = create_secret(endpoint, username=username, password='incorrect-password')
    api.update_event_source_mapping(UUID=item['UUID'], SourceAccessConfigurations=[{'Type':'SASL_SCRAM_512_AUTH','URI':wrong}])
    producer.produce(name, partition=0, value=b'wait for credentials'); assert producer.flush(10) == 0
    wait_result(api, item['UUID'], 'SCRAM authentication failed')
    assert sqs.receive_message(QueueUrl=audit, WaitTimeSeconds=1).get('Messages', []) == []
    with sqlite3.connect(database) as db: assert db.execute('SELECT checkpoint FROM lambda_kafka_partitions').fetchone()[0] == 2
    api.update_event_source_mapping(UUID=item['UUID'], SourceAccessConfigurations=access)
    assert values(receive(sqs, audit)) == [b'wait for credentials']; settled(database, item['UUID'], {0:3})
    api.update_event_source_mapping(UUID=item['UUID'], Enabled=False)
    producer.produce(name, partition=0, value=b'after restart'); assert producer.flush(10) == 0
    process.kill(); process.wait(timeout=15); emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_MSK_BINARY")); active(kafka, source)
    api.update_event_source_mapping(UUID=item['UUID'], Enabled=True)
    assert values(receive(sqs, audit)) == [b'after restart']; settled(database, item['UUID'], {0:4})
    for path in [database, database.with_name(database.name+'-wal'), database.with_name('server.log')]:
        if path.exists():
            content = path.read_bytes()
            for candidate in [b'local-scram-password', b'incorrect-password', password.encode()]: assert candidate not in content, path
    for access in [[{'Type':'BASIC_AUTH','URI':secret}], [{'Type':'SASL_SCRAM_512_AUTH','URI':secret.replace('us-east-1','us-west-2')}],
                   [{'Type':'SASL_SCRAM_512_AUTH','URI':secret}]*2]:
        with pytest.raises(ClientError): api.update_event_source_mapping(UUID=item['UUID'], SourceAccessConfigurations=access)
    assert api.get_event_source_mapping(UUID=item['UUID'])['SourceAccessConfigurations'][0]['URI'] == secret
    api.delete_event_source_mapping(UUID=item['UUID']); api.delete_function(FunctionName=name); kafka.delete_cluster(ClusterArn=source)


@pytest.mark.parametrize('transport', ['tls', 'iam', 'serverless'])
def test_tls_and_iam_sources_use_native_records_and_restore_offsets(emulator, name, runtime, transport):
    from test_msk_tls import cluster as tls_cluster, settings
    from test_msk_iam import create as iam_cluster, oauth_config
    from test_msk_serverless import network, create as serverless_cluster, active as serverless_active
    process, endpoint, database = emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_MSK_BINARY"))
    if transport == 'tls':
        kafka, source, *_ = tls_cluster(endpoint)
        endpoints, _ = active(kafka, source)
        bootstrap = endpoints['BootstrapBrokerStringTls']
        config = settings(bootstrap, database.with_suffix('.msk')/'ca.crt')
    else:
        if transport == 'iam':
            kafka, source = iam_cluster(endpoint); endpoints, _ = active(kafka, source)
        else:
            _, _, subnets, group = network(endpoint)
            kafka = service('kafka', endpoint)
            source = serverless_cluster(kafka, [{'SubnetIds':subnets, 'SecurityGroupIds':[group]}])
            _, endpoints = serverless_active(kafka, source)
        bootstrap = endpoints['BootstrapBrokerStringSaslIam']
        config = oauth_config(endpoints, database)
    # Initial serverless partition elections can exceed the ordinary five-second socket timeout.
    admin = AdminClient(dict(config, **{"socket.timeout.ms": 20000}))
    admin.create_topics([NewTopic(name, num_partitions=2, replication_factor=2)], request_timeout=20, operation_timeout=15)[name].result(25)
    api, sqs = client(endpoint), sqs_client(endpoint)
    audit = sqs.create_queue(QueueName=name+'-audit')['QueueUrl']
    create(api, name, SOURCE, Environment={'Variables':{'AUDIT':audit}})
    item = mapping(api, name, source)
    producer = Producer(config)
    for partition in range(2): producer.produce(name, partition=partition, value=f'partition {partition}'.encode())
    assert producer.flush(10) == 0
    delivered = []
    for _ in range(2):
        event = receive(sqs, audit)
        assert event['bootstrapServers'] == bootstrap
        delivered += values(event)
    assert sorted(delivered) == [b'partition 0', b'partition 1']
    settled(database, item['UUID'], {0:1, 1:1})
    process.kill(); process.wait(timeout=15); emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_MSK_BINARY"))
    if transport == 'serverless': serverless_active(kafka, source)
    else: active(kafka, source)
    assert sqs.receive_message(QueueUrl=audit, WaitTimeSeconds=1).get('Messages', []) == []
    producer = Producer(config); producer.produce(name, partition=1, value=b'after restart'); assert producer.flush(10) == 0
    assert values(receive(sqs, audit)) == [b'after restart']; settled(database, item['UUID'], {0:1, 1:2})
    api.delete_event_source_mapping(UUID=item['UUID']); api.delete_function(FunctionName=name); kafka.delete_cluster(ClusterArn=source)


def test_unreadable_credentials_and_removing_secrets_module_preserve_offsets(emulator, name, runtime):
    binary = os.environ.get('AWS_MOCK_LAMBDA_MSK_ONLY_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_LAMBDA_MSK_ONLY_BINARY')
    process, endpoint, database = emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_MSK_BINARY"))
    kafka, source = cluster(endpoint); endpoints, _ = active(kafka, source)
    secret = create_secret(endpoint)
    assert kafka.batch_associate_scram_secret(ClusterArn=source, SecretArnList=[secret])['UnprocessedScramSecrets'] == []
    config = authenticated(endpoints, database); admin = AdminClient(config)
    admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1)])[name].result(15)
    api, sqs = client(endpoint), sqs_client(endpoint)
    audit = sqs.create_queue(QueueName=name+'-audit')['QueueUrl']
    create(api, name, SOURCE, Environment={'Variables':{'AUDIT':audit}})
    access = [{'Type':'SASL_SCRAM_512_AUTH','URI':secret}]
    item = mapping(api, name, source, Enabled=False, SourceAccessConfigurations=access)
    producer = Producer(config); producer.produce(name, partition=0, value=b'wait for key'); assert producer.flush(10) == 0
    secrets, kms = service('secretsmanager', endpoint), service('kms', endpoint)
    key = secrets.describe_secret(SecretId=secret)['KmsKeyId']; kms.disable_key(KeyId=key)
    api.update_event_source_mapping(UUID=item['UUID'], Enabled=True)
    wait_result(api, item['UUID'], 'PROBLEM')
    assert sqs.receive_message(QueueUrl=audit, WaitTimeSeconds=1).get('Messages', []) == []
    with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM lambda_kafka_partitions').fetchone()[0] == 0
    process.terminate(); process.wait(timeout=20)
    process, _, _ = emulator(executable=binary); active(kafka, source)
    wait_result(api, item['UUID'], 'requires Secrets Manager')
    with pytest.raises(ClientError, match='Secrets Manager'):
        api.update_event_source_mapping(UUID=item['UUID'], SourceAccessConfigurations=access)
    with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM lambda_kafka_partitions').fetchone()[0] == 0
    process.terminate(); process.wait(timeout=20); emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_MSK_BINARY")); active(kafka, source)
    kms.enable_key(KeyId=key)
    assert values(receive(sqs, audit)) == [b'wait for key']; settled(database, item['UUID'], {0:1})
    api.update_event_source_mapping(UUID=item['UUID'], Enabled=False)
    producer = Producer(config); producer.produce(name, partition=0, value=b'wait for restored secret'); assert producer.flush(10) == 0
    secrets.delete_secret(SecretId=secret, RecoveryWindowInDays=7)
    api.update_event_source_mapping(UUID=item['UUID'], Enabled=True)
    wait_result(api, item['UUID'], 'PROBLEM')
    assert sqs.receive_message(QueueUrl=audit, WaitTimeSeconds=1).get('Messages', []) == []
    with sqlite3.connect(database) as db: assert db.execute('SELECT checkpoint FROM lambda_kafka_partitions').fetchone()[0] == 1
    secrets.restore_secret(SecretId=secret)
    assert values(receive(sqs, audit)) == [b'wait for restored secret']; settled(database, item['UUID'], {0:2})
    api.delete_event_source_mapping(UUID=item['UUID']); api.delete_function(FunctionName=name); kafka.delete_cluster(ClusterArn=source)
