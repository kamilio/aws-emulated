import hashlib
import os
import signal
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path

import pytest
from test_rds import client, error
from test_msk_tls import active, kafka_roundtrip, settings
from test_msk_configuration_updates import broker_state, complete


def logging(group=None, enabled=True):
    return {'BrokerLogs': {'CloudWatchLogs': {'Enabled': enabled, **({'LogGroup': group} if group is not None else {})}}}


def create(endpoint, group=None, ec2_endpoint=None, **options):
    ec2 = client(ec2_endpoint or endpoint, 'ec2')
    vpc = ec2.create_vpc(CidrBlock='10.94.0.0/16')['Vpc']['VpcId']
    subnets = [ec2.create_subnet(VpcId=vpc, CidrBlock=f'10.94.{index}.0/24', AvailabilityZone=f'us-east-1{zone}')['Subnet']['SubnetId'] for index, zone in enumerate(['a', 'b'])]
    api = client(endpoint, 'kafka')
    args = dict(ClusterName='logged', KafkaVersion='3.9.x', NumberOfBrokerNodes=2,
        BrokerNodeGroupInfo={'ClientSubnets': subnets, 'InstanceType': 'kafka.t3.small'})
    if group is not None:
        args['LoggingInfo'] = logging(group)
    args.update(options)
    arn = api.create_cluster(**args)['ClusterArn']
    return api, arn


def files(database, arn, count=2):
    directory = database.with_suffix('.msk') / hashlib.sha256(arn.encode()).hexdigest()
    return [directory / str(index) / 'broker.log' for index in range(count)]


def events(logs, group):
    result = []
    for page in logs.get_paginator('filter_log_events').paginate(logGroupName=group):
        result.extend(page['events'])
    return result


def wait_message(logs, group, message, count=1):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        found = [e for e in events(logs, group) if e['message'] == message]
        if found and (count is None or len(found) >= count):
            assert count is None or len(found) == count
            return found
        time.sleep(.1)
    raise AssertionError(f'Expected {count} occurrences of {message[:100]!r} ({len(message)} characters)')


def update(api, arn, **options):
    version = api.describe_cluster(ClusterArn=arn)['ClusterInfo']['CurrentVersion']
    return api.update_monitoring(ClusterArn=arn, CurrentVersion=version, **options)['ClusterOperationArn']


@contextmanager
def paused(database):
    _, pids = broker_state(database)
    assert len(pids) == 2
    try:
        for pid in pids: os.kill(pid, signal.SIGSTOP)
        yield
    finally:
        for pid in pids:
            try: os.kill(pid, signal.SIGCONT)
            except ProcessLookupError: pass


def test_native_broker_logs_updates_restart_and_deletion(emulator):
    process, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
    logs = client(endpoint, 'logs')
    for group in ['brokers', 'changed']:
        logs.create_log_group(logGroupName=group)
    api, arn = create(endpoint, 'brokers')
    endpoints, first = active(api, arn)
    assert first['LoggingInfo'] == logging('brokers')
    pids = broker_state(database)[1]
    for path in files(database, arn):
        native = next(line for line in path.read_text(errors='replace').splitlines() if line and 'redpanda' in line.lower())
        wait_message(logs, 'brokers', native, count=None)
    config = settings(endpoints['BootstrapBrokerStringTls'], database.with_suffix('.msk') / 'ca.crt')
    kafka_roundtrip(config, 'logged-traffic', b'actual Kafka traffic while logging')
    assert len(logs.describe_log_streams(logGroupName='brokers')['logStreams']) == 2
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER block_old_destination BEFORE INSERT ON logs_events WHEN NEW.message='pending during destination change' AND NEW.stream_id IN (SELECT s.id FROM logs_streams s JOIN logs_groups g ON g.id=s.group_id WHERE g.name='brokers') BEGIN SELECT RAISE(ABORT,'old destination unavailable'); END")
    with files(database, arn)[0].open('ab') as output: output.write(b'pending during destination change\n')
    time.sleep(1.2)
    operation = complete(api, update(api, arn, LoggingInfo=logging('changed')))
    wait_message(logs, 'changed', 'pending during destination change')
    assert not any(e['message'] == 'pending during destination change' for e in events(logs, 'brokers'))
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER block_old_destination')
    assert operation['OperationType'] == 'UPDATE_MONITORING'
    assert operation['SourceClusterInfo']['LoggingInfo'] == logging('brokers')
    assert operation['TargetClusterInfo']['LoggingInfo'] == logging('changed')
    assert broker_state(database)[1] == pids
    assert api.get_bootstrap_brokers(ClusterArn=arn)['BootstrapBrokerStringTls'] == endpoints['BootstrapBrokerStringTls']
    error('BadRequestException', api.update_monitoring, ClusterArn=arn, CurrentVersion=first['CurrentVersion'], LoggingInfo=logging('brokers'))
    path = files(database, arn)[0]
    with path.open('ab') as output: output.write(b'after group change\n')
    wait_message(logs, 'changed', 'after group change')
    assert not any(e['message'] == 'after group change' for e in events(logs, 'brokers'))
    complete(api, update(api, arn, LoggingInfo=logging(enabled=False)))
    with path.open('ab') as output: output.write(b'disabled logging\n')
    complete(api, update(api, arn, LoggingInfo=logging('changed')))
    with path.open('ab') as output: output.write(b'reenabled logging\n')
    wait_message(logs, 'changed', 'reenabled logging')
    assert not any(e['message'] == 'disabled logging' for e in events(logs, 'changed'))
    process.kill(); process.wait(timeout=15); emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
    active(api, arn)
    assert api.describe_cluster(ClusterArn=arn)['ClusterInfo']['LoggingInfo'] == logging('changed')
    assert len([e for e in events(logs, 'changed') if e['message'] == 'reenabled logging']) == 1
    with path.open('ab') as output: output.write((b'x' * 4095 + b'\n') * 80 + b'final backlog marker\n')
    api.delete_cluster(ClusterArn=arn)
    wait_message(logs, 'changed', 'final backlog marker')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM msk_log_sources').fetchone()[0] == 0
    assert not path.exists()
    assert logs.describe_log_groups()['logGroups']


def test_log_events_and_offsets_roll_back_together_and_partial_utf8_is_preserved(emulator):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
    logs = client(endpoint, 'logs'); logs.create_log_group(logGroupName='atomic')
    api, arn = create(endpoint, 'atomic'); active(api, arn)
    path = files(database, arn)[0]
    with path.open('ab') as output: output.write(b'baseline\n')
    wait_message(logs, 'atomic', 'baseline')
    with paused(database):
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER fail_log_checkpoint BEFORE UPDATE ON msk_log_sources BEGIN SELECT RAISE(ABORT,'injected checkpoint failure'); END")
            before = db.execute('SELECT broker,offset FROM msk_log_sources ORDER BY broker').fetchall()
        with path.open('ab') as output: output.write(b'atomic record\npartial UTF8: \xce')
        time.sleep(1.5)
        assert not any(e['message'] == 'atomic record' for e in events(logs, 'atomic'))
        with sqlite3.connect(database) as db:
            assert db.execute('SELECT broker,offset FROM msk_log_sources ORDER BY broker').fetchall() == before
            db.execute('DROP TRIGGER fail_log_checkpoint')
        wait_message(logs, 'atomic', 'atomic record')
        assert not any(e['message'].startswith('partial UTF8:') for e in events(logs, 'atomic'))
        with path.open('ab') as output: output.write(b'\xbb\n')
        wait_message(logs, 'atomic', 'partial UTF8: λ')
        with path.open('ab') as output: output.write(('a' * (256 * 1024 - 1) + 'λ end\n').encode())
        wait_message(logs, 'atomic', 'λ end')
        wait_message(logs, 'atomic', 'a' * (256 * 1024 - 1))
        path.write_bytes(b'after truncation\n')
        wait_message(logs, 'atomic', 'after truncation')
        logs.delete_log_group(logGroupName='atomic')
        with path.open('ab') as output: output.write(b'destination recovered\n')
        time.sleep(1.5)
        logs.create_log_group(logGroupName='atomic')
        wait_message(logs, 'atomic', 'destination recovered')
        assert not any(e['message'] == 'baseline' for e in events(logs, 'atomic'))
    api.delete_cluster(ClusterArn=arn)


def test_invalid_logging_and_failed_monitoring_updates_leave_state_unchanged(emulator):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
    logs = client(endpoint, 'logs'); logs.create_log_group(logGroupName='valid')
    # Validation occurs before native broker creation or cluster persistence.
    error('BadRequestException', create, endpoint=endpoint, group='missing')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM msk_clusters').fetchone()[0] == 0
    api, arn = create(endpoint); _, first = active(api, arn)
    for request, code in [({'LoggingInfo': logging('missing')}, 'BadRequestException'),
            ({'LoggingInfo': {'BrokerLogs': {'S3': {'Enabled': True, 'Bucket': 'missing'}}}}, 'BadRequestException'),
            ({'EnhancedMonitoring': 'UNKNOWN'}, 'BadRequestException'),
            ({'OpenMonitoring': {'Prometheus': {'NodeExporter': {'EnabledInBroker': True}}}}, 'NotImplemented')]:
        error(code, update, api=api, arn=arn, **request)
    assert api.describe_cluster(ClusterArn=arn)['ClusterInfo']['CurrentVersion'] == first['CurrentVersion']
    assert api.list_cluster_operations(ClusterArn=arn)['ClusterOperationInfoList'] == []
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_monitoring BEFORE INSERT ON msk_operations BEGIN SELECT RAISE(ABORT,'injected operation failure'); END")
    error('InternalError', update, api=api, arn=arn, LoggingInfo=logging('valid'))
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT count(*) FROM msk_log_sources WHERE kind!='cloudWatchLogs' OR destination!='/aws/msk/logged'").fetchone()[0] == 0
        db.execute('DROP TRIGGER fail_monitoring')
    current = api.describe_cluster(ClusterArn=arn)['ClusterInfo']
    assert current['CurrentVersion'] == first['CurrentVersion'] and 'LoggingInfo' not in current
    complete(api, update(api, arn, LoggingInfo=logging('valid')))
    api.delete_cluster(ClusterArn=arn)


@pytest.mark.parametrize("configured", [True, False], ids=["explicit", "default"])
def test_disabling_logs_module_preserves_offsets_and_pending_broker_output(emulator, configured):
    binary = os.environ.get('AWS_MOCK_MSK_NO_LOGS_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_MSK_NO_LOGS_BINARY to a cli,msk,ec2 build')
    full = os.environ.get('AWS_MOCK_MSK_BINARY')
    group = 'module' if configured else '/aws/msk/logged'
    process, endpoint, database = emulator(executable=full)
    logs = client(endpoint, 'logs'); logs.create_log_group(logGroupName=group)
    api, arn = create(endpoint, group if configured else None); active(api, arn)
    path = files(database, arn)[0]
    with path.open('ab') as output: output.write(b'before module removal\n')
    wait_message(logs, group, 'before module removal')
    process.kill(); process.wait(timeout=15)
    path.rename(path.with_name('previous-broker.log'))
    process, _, _ = emulator(executable=binary); active(api, arn)
    with path.open('ab') as output: output.write(b'while Logs is absent\n')
    time.sleep(1.5)
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT count(*) FROM logs_events WHERE message='while Logs is absent'").fetchone()[0] == 0
    error('NotImplemented', update, api=api, arn=arn, LoggingInfo=logging('module'))
    process.kill(); process.wait(timeout=15); emulator(executable=full); active(api, arn)
    wait_message(logs, group, 'while Logs is absent')
    assert len([e for e in events(logs, group) if e['message'] == 'before module removal']) == 1
    api.delete_cluster(ClusterArn=arn)


def test_interrupted_deletion_flushes_remaining_logs_before_removing_brokers(emulator):
    process, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
    logs = client(endpoint, 'logs'); logs.create_log_group(logGroupName='deletion')
    api, arn = create(endpoint, 'deletion'); active(api, arn)
    path = files(database, arn)[0]
    # Stop collection after the same durable intent written by DeleteCluster.
    with sqlite3.connect(database) as db:
        db.execute("UPDATE msk_clusters SET info=json_set(info,'$.state','DELETING') WHERE arn=?", (arn,))
    pids = broker_state(database)[1]
    process.kill(); process.wait(timeout=15)
    deadline = time.monotonic() + 30
    while any(Path(f'/proc/{pid}').exists() for pid in pids) and time.monotonic() < deadline:
        time.sleep(.05)
    assert not any(Path(f'/proc/{pid}').exists() for pid in pids)
    # Leave more than one collection page, including an unfinished final line.
    with path.open('ab') as output:
        output.write((b'r' * 4095 + b'\n') * 80 + 'recovered deletion: λ'.encode())
    emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
    wait_message(logs, 'deletion', 'recovered deletion: λ')
    assert api.list_clusters()['ClusterInfoList'] == []
    assert not path.exists()
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM msk_log_sources').fetchone()[0] == 0
