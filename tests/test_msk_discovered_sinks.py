"""Native Kafka broker output survives independent S3/Firehose outages."""
import os
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from test_discovered_logs import services, until, events
from test_firehose import create as create_firehose, update as update_firehose
from test_firehose_discovered_s3 import rows, delayed_s3
from test_msk_discovered_logs import start, arguments
from test_msk_logging import create, files, paused, update
from test_msk_log_destinations import configuration, contents, append, wait_s3
from test_msk_tls import active, kafka_roundtrip, settings
from test_msk_configuration_updates import complete
from test_rds import client, error
from test_secretsmanager_discovered_writes import delayed_kms


def setup(services, kinds=('s3', 'firehose'), launch=None):
    target, endpoint, _ = services('s3'); s3 = client(endpoint, 's3')
    for bucket in ['broker-direct', 'broker-firehose']: s3.create_bucket(Bucket=bucket)
    receiver, endpoint, fdb = services('firehose'); firehose = client(endpoint, 'firehose')
    create_firehose(firehose, 'broker-firehose', Prefix='forwarded/')
    firehose.tag_delivery_stream(DeliveryStreamName='events', Tags=[{'Key': 'LogDeliveryEnabled', 'Value': 'true'}])
    _, endpoint, _ = services('logs'); logs = client(endpoint, 'logs')
    if 'ec2' not in services.endpoints: services('ec2')
    source, endpoint, database = launch() if launch else start(services)
    config = configuration(logs=False)
    for kind in ['S3', 'Firehose']:
        if kind.lower() not in kinds: config['BrokerLogs'][kind]['Enabled'] = False
    api, arn = create(endpoint, ec2_endpoint=services.endpoints['ec2'], LoggingInfo=config)
    endpoints, _ = active(api, arn)
    return source, target, receiver, api, arn, database, fdb, s3, firehose, logs, endpoints


def pending(database, kind=None):
    return rows(database, 'SELECT count(*) FROM msk_log_deliveries WHERE (?1 IS NULL OR kind=?1)', [kind])[0][0]


def caught_up(database, arn):
    size = files(database, arn)[0].stat().st_size
    return rows(database, 'SELECT count(*) FROM msk_log_sources WHERE broker=0 AND offset=?', [size])[0][0] == 3


def test_native_three_destinations_bytes_scope_and_independent_restarts(services):
    source, target, receiver, api, arn, database, fdb, s3, firehose, logs, endpoints = setup(services)
    assert not rows(database, "SELECT 1 FROM sqlite_master WHERE name IN ('s3_buckets','firehose_streams','logs_groups','ec2_resources')")
    assert rows(database, 'SELECT kind FROM msk_log_bindings ORDER BY kind') == [('firehose',), ('s3',)]
    native = next(line for line in files(database, arn)[0].read_text().splitlines() if 'redpanda' in line.lower())
    until(lambda: any(native in e['message'] for e in events(logs, '/aws/msk/logged')))
    for bucket in ['broker-direct', 'broker-firehose']: until(lambda: any(native.encode() in data for data in contents(s3, bucket).values()))
    config = settings(endpoints['BootstrapBrokerStringTls'], database.with_suffix('.msk') / 'ca.crt')
    kafka_roundtrip(config, 'independent-log-sinks', b'Kafka remains usable')
    with paused(database):
        until(lambda: caught_up(database, arn) and pending(database) == 0)
        marker = 'native broker bytes λ\n'.encode() + b'\n' * 8192
        append(database, arn, marker)
        for bucket in ['broker-direct', 'broker-firehose']: wait_s3(s3, bucket, marker)
        direct = contents(s3, 'broker-direct')
        assert all(key.startswith('direct/AWSLogs/000000000000/KafkaBrokerLogs/us-east-1/logged-') and key.endswith('.log.gz') for key in direct)
        assert all(s3.get_object(Bucket='broker-direct', Key=key)['ContentEncoding'] == 'gzip' for key in direct)
    source.kill(); source.wait(timeout=15); start(services); active(api, arn)
    receiver.kill(); receiver.wait(timeout=15); services('firehose')
    target.kill(); target.wait(timeout=15); services('s3')
    append(database, arn, b'after all restarts\n')
    for bucket in ['broker-direct', 'broker-firehose']: wait_s3(s3, bucket, b'after all restarts\n')
    api.delete_cluster(ClusterArn=arn)
    assert not files(database, arn)[0].exists()
    until(lambda: pending(database) == 0)
    for bucket in ['broker-direct', 'broker-firehose']: wait_s3(s3, bucket, marker)


@pytest.mark.parametrize('kind', ['s3', 'firehose'])
def test_failed_capture_checkpoint_rolls_back_queue_and_leaves_other_destinations_live(services, kind):
    _, _, _, api, arn, database, _, s3, _, logs, _ = setup(services)
    with paused(database):
        until(lambda: caught_up(database, arn) and pending(database) == 0)
        before = rows(database, 'SELECT broker,offset FROM msk_log_sources WHERE kind=? ORDER BY broker', [kind])
        with sqlite3.connect(database) as db:
            db.execute(f"CREATE TRIGGER reject_log_offset BEFORE UPDATE ON msk_log_sources WHEN NEW.kind='{kind}' BEGIN SELECT RAISE(ABORT,'checkpoint failure'); END")
        marker = b'capture must be atomic\n'; append(database, arn, marker)
        other = 'broker-firehose' if kind == 's3' else 'broker-direct'
        failed = 'broker-direct' if kind == 's3' else 'broker-firehose'
        wait_s3(s3, other, marker)
        until(lambda: any(e['message'] == marker.decode().rstrip() for e in events(logs, '/aws/msk/logged')))
        assert rows(database, 'SELECT broker,offset FROM msk_log_sources WHERE kind=? ORDER BY broker', [kind]) == before
        assert pending(database, kind) == 0
        assert not any(marker in value for value in contents(s3, failed).values())
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_log_offset')
        wait_s3(s3, failed, marker)
    api.delete_cluster(ClusterArn=arn)


def test_outages_and_cluster_deletion_preserve_large_final_bytes_without_discovery(services):
    source, target, receiver, api, arn, database, _, s3, _, _, _ = setup(services)
    until(lambda: pending(database) == 0)
    target.kill(); target.wait(timeout=15); receiver.kill(); receiver.wait(timeout=15)
    data = b'\x00' * (2 * 1024 * 1024 + 123) + '界'.encode() * 100000 + b'final unterminated marker'
    append(database, arn, data)
    api.delete_cluster(ClusterArn=arn)
    assert api.list_clusters()['ClusterInfoList'] == [] and not files(database, arn)[0].exists()
    assert pending(database, 's3') > 0 and pending(database, 'firehose') > 0
    assert rows(database, 'SELECT * FROM msk_log_bindings') == []
    source.kill(); source.wait(timeout=15)
    source, _, _ = start(services, discovery=False)
    services('s3'); services('firehose')
    count = pending(database); time.sleep(1.2)
    assert pending(database) == count
    source.terminate(); assert source.wait(timeout=20) == 0
    start(services)
    until(lambda: pending(database) == 0, timeout=90)
    for bucket in ['broker-direct', 'broker-firehose']:
        until(lambda: any(b'final unterminated marker' in v for v in contents(s3, bucket).values()), timeout=45)
        received = b''.join(contents(s3, bucket).values())
        assert received.count(b'\x00') == data.count(b'\x00')
        assert received.count('界'.encode()) == 100000 and received.count(b'final unterminated marker') == 1


def test_destination_validation_and_atomic_monitoring_update(services):
    _, _, _, api, arn, database, _, s3, firehose, _, _ = setup(services)
    before = api.describe_cluster(ClusterArn=arn)['ClusterInfo']['CurrentVersion']
    client(s3.meta.endpoint_url, 's3', account='111122223333').create_bucket(Bucket='foreign-owner')
    client(s3.meta.endpoint_url, 's3', region='eu-west-1').create_bucket(Bucket='foreign-region', CreateBucketConfiguration={'LocationConstraint': 'eu-west-1'})
    for bucket in ['missing', 'foreign-owner', 'foreign-region']:
        error('BadRequestException', update, api=api, arn=arn, LoggingInfo={'BrokerLogs': {'S3': {'Enabled': True, 'Bucket': bucket}}})
    for account, region in [('111122223333', 'us-east-1'), ('000000000000', 'eu-west-1')]:
        scoped = client(firehose.meta.endpoint_url, 'firehose', account=account, region=region)
        error('ResourceNotFoundException', scoped.describe_delivery_stream, DeliveryStreamName='events')
    firehose.untag_delivery_stream(DeliveryStreamName='events', TagKeys=['LogDeliveryEnabled'])
    error('BadRequestException', update, api=api, arn=arn, LoggingInfo=configuration(logs=False))
    firehose.tag_delivery_stream(DeliveryStreamName='events', Tags=[{'Key': 'LogDeliveryEnabled', 'Value': 'true'}])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_monitoring BEFORE INSERT ON msk_operations BEGIN SELECT RAISE(ABORT,'monitoring failure'); END")
    error('InternalError', update, api=api, arn=arn, LoggingInfo=configuration(prefix='rejected', logs=False))
    assert api.describe_cluster(ClusterArn=arn)['ClusterInfo']['CurrentVersion'] == before
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_monitoring')
    complete(api, update(api, arn, LoggingInfo=configuration(prefix='accepted', logs=False)))
    append(database, arn, b'validated remote destination\n')
    wait_s3(s3, 'broker-direct', b'validated remote destination\n', prefix='accepted/')
    api.delete_cluster(ClusterArn=arn)


def test_firehose_opt_in_rechecked_on_delivery_and_lost_acknowledgement_replays(services):
    _, _, _, api, arn, database, fdb, s3, firehose, _, _ = setup(services)
    with paused(database):
        until(lambda: caught_up(database, arn) and pending(database) == 0)
        update_firehose(firehose, BufferingHints={'IntervalInSeconds': 900})
        firehose.untag_delivery_stream(DeliveryStreamName='events', TagKeys=['LogDeliveryEnabled'])
        marker = b'pending firehose admission\n'; append(database, arn, marker)
        wait_s3(s3, 'broker-direct', marker)
        until(lambda: any('LogDeliveryEnabled' in (e[0] or '') for e in rows(database, "SELECT last_error FROM msk_log_deliveries WHERE kind='firehose'")))
        assert not any(marker in row[0] for row in rows(fdb, 'SELECT data FROM firehose_records'))
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER reject_ack BEFORE DELETE ON msk_log_deliveries WHEN OLD.kind='firehose' BEGIN SELECT RAISE(ABORT,'lost acknowledgement'); END")
        firehose.tag_delivery_stream(DeliveryStreamName='events', Tags=[{'Key': 'LogDeliveryEnabled', 'Value': 'true'}])
        until(lambda: sum(row[0].count(marker) for row in rows(fdb, 'SELECT data FROM firehose_records')) >= 2)
        append(database, arn, b'other sink still advances\n')
        wait_s3(s3, 'broker-direct', b'other sink still advances\n')
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_ack')
        until(lambda: pending(database) == 0)
    api.delete_cluster(ClusterArn=arn)


def test_s3_retries_keep_key_and_bytes_after_response_loss_and_prefix_update(services, tmp_path):
    source, _, _, api, arn, database, _, s3, _, _, _ = setup(services, kinds=('s3',))
    s3.put_bucket_versioning(Bucket='broker-direct', VersioningConfiguration={'Status': 'Enabled'})
    with paused(database):
        until(lambda: rows(database, 'SELECT count(*) FROM msk_log_sources WHERE broker=0 AND offset=?', [files(database, arn)[0].stat().st_size])[0][0] == 2 and pending(database) == 0)
        with delayed_s3(services, tmp_path, s3.meta.endpoint_url, 'PUT') as (accepted, release):
            append(database, arn, b'accepted before acknowledgement\n')
            assert accepted.wait(10)
            saved = rows(database, "SELECT object_key,data FROM msk_log_deliveries WHERE kind='s3'")
            assert len(saved) == 1
            changed = configuration(prefix='later', logs=False); changed['BrokerLogs']['Firehose']['Enabled'] = False
            complete(api, update(api, arn, LoggingInfo=changed))
            source.kill(); source.wait(timeout=15); release.set()
    start(services); active(api, arn)
    until(lambda: pending(database) == 0)
    versions = [v for v in s3.list_object_versions(Bucket='broker-direct')['Versions'] if v['Key'] == saved[0][0]]
    assert len(versions) >= 2 and saved[0][0].startswith('direct/')
    assert all(s3.get_object(Bucket='broker-direct', Key=v['Key'], VersionId=v['VersionId'])['Body'].read() == saved[0][1] for v in versions)
    assert not any(b'accepted before acknowledgement' in value for value in contents(s3, 'broker-direct', 'later/').values())
    api.delete_cluster(ClusterArn=arn)


def test_disable_and_reenable_preserve_captured_batches_and_skip_disabled_bytes(services):
    _, _, _, api, arn, database, _, s3, firehose, _, _ = setup(services)
    with paused(database):
        until(lambda: caught_up(database, arn) and pending(database) == 0)
        firehose.untag_delivery_stream(DeliveryStreamName='events', TagKeys=['LogDeliveryEnabled'])
        append(database, arn, b'captured before disable\n')
        until(lambda: pending(database, 'firehose') > 0)
        wait_s3(s3, 'broker-direct', b'captured before disable\n')
        complete(api, update(api, arn, LoggingInfo=configuration(enabled=False, logs=False)))
        append(database, arn, b'not captured while disabled\n')
        changed = configuration(prefix='reenabled', logs=False)
        changed['BrokerLogs']['Firehose']['Enabled'] = False
        complete(api, update(api, arn, LoggingInfo=changed))
        append(database, arn, b'new enabled destination\n')
        wait_s3(s3, 'broker-direct', b'new enabled destination\n', prefix='reenabled/')
        firehose.tag_delivery_stream(DeliveryStreamName='events', Tags=[{'Key': 'LogDeliveryEnabled', 'Value': 'true'}])
        wait_s3(s3, 'broker-firehose', b'captured before disable\n')
        until(lambda: pending(database) == 0)
        for bucket in ['broker-direct', 'broker-firehose']:
            assert not any(b'not captured while disabled' in data for data in contents(s3, bucket).values())
        assert not any(b'new enabled destination' in data for data in contents(s3, 'broker-firehose').values())
    api.delete_cluster(ClusterArn=arn)


def test_monitoring_validation_releases_lock_and_rechecks_version(services, tmp_path):
    _, _, _, api, arn, database, _, _, firehose, _, _ = setup(services)
    with delayed_kms(services, tmp_path, firehose.meta.endpoint_url, action='ValidateMskLogs', service='firehose') as (accepted, release):
        with ThreadPoolExecutor() as pool:
            future = pool.submit(update, api, arn, LoggingInfo=configuration(prefix='stale', logs=False))
            try:
                assert accepted.wait(5)
                complete(api, update(api, arn, LoggingInfo=configuration(prefix='winner', logs=False)))
            finally: release.set()
            error('BadRequestException', future.result, timeout=10)
    assert api.describe_cluster(ClusterArn=arn)['ClusterInfo']['LoggingInfo']['BrokerLogs']['S3']['Prefix'] == 'winner'
    assert not any('stale' in row[0] for row in rows(database, 'SELECT destination FROM msk_log_sources'))
    api.delete_cluster(ClusterArn=arn)


def test_remote_bindings_survive_adding_local_modules(services, emulator, tmp_path):
    full = os.environ.get('AWS_MOCK_MSK_FULL_BINARY')
    if not full: pytest.skip('Set AWS_MOCK_MSK_FULL_BINARY')
    def launch():
        return emulator('--service-endpoints', str(tmp_path / 'endpoints.json'), executable=os.environ['AWS_MOCK_KAFKA_BINARY'])
    source, _, _, api, arn, database, _, s3, _, _, _ = setup(services, launch=launch)
    append(database, arn, b'before adding local modules\n')
    for bucket in ['broker-direct', 'broker-firehose']: wait_s3(s3, bucket, b'before adding local modules\n')
    source.kill(); source.wait(timeout=15)
    emulator(executable=full); active(api, arn)
    assert rows(database, 'SELECT count(*) FROM s3_buckets') == [(0,)]
    assert rows(database, 'SELECT count(*) FROM firehose_streams') == [(0,)]
    complete(api, update(api, arn, LoggingInfo=configuration(prefix='still-remote', logs=False)))
    append(database, arn, b'remote after adding modules\n')
    wait_s3(s3, 'broker-direct', b'remote after adding modules\n', prefix='still-remote/')
    wait_s3(s3, 'broker-firehose', b'remote after adding modules\n')
    api.delete_cluster(ClusterArn=arn)


def test_existing_local_destinations_do_not_move_to_discovery_on_upgrade(services, emulator, tmp_path):
    from test_msk_log_destinations import setup as local_setup
    old = os.environ.get('AWS_MOCK_MSK_LEGACY_BINARY')
    full = os.environ.get('AWS_MOCK_MSK_FULL_BINARY')
    if not old or not full: pytest.skip('Set legacy and current full MSK binaries')
    # Remote buckets with matching names must not take over existing local bindings.
    _, endpoint, _ = services('s3'); remote_s3 = client(endpoint, 's3')
    for bucket in ['broker-direct', 'broker-firehose']: remote_s3.create_bucket(Bucket=bucket)
    _, endpoint, _ = services('firehose')
    remote_firehose = client(endpoint, 'firehose'); create_firehose(remote_firehose, 'broker-firehose')
    remote_firehose.tag_delivery_stream(DeliveryStreamName='events', Tags=[{'Key': 'LogDeliveryEnabled', 'Value': 'true'}])
    services('logs')
    source, endpoint, database = emulator(executable=old)
    local_s3, _ = local_setup(endpoint, logs=False)
    api, arn = create(endpoint, LoggingInfo=configuration(logs=False)); active(api, arn)
    append(database, arn, b'before local upgrade\n')
    for bucket in ['broker-direct', 'broker-firehose']: wait_s3(local_s3, bucket, b'before local upgrade\n')
    assert not rows(database, "SELECT 1 FROM sqlite_master WHERE name='msk_log_bindings'")
    source.kill(); source.wait(timeout=15)
    source, _, _ = emulator('--service-endpoints', str(tmp_path / 'endpoints.json'), executable=full); active(api, arn)
    append(database, arn, b'local after upgrade\n')
    for bucket in ['broker-direct', 'broker-firehose']:
        wait_s3(local_s3, bucket, b'local after upgrade\n')
        assert contents(remote_s3, bucket) == {}
    assert rows(database, 'SELECT * FROM msk_log_bindings') == []
    source.kill(); source.wait(timeout=15)
    source, _, _ = emulator(executable=os.environ['AWS_MOCK_KAFKA_BINARY']); active(api, arn)
    append(database, arn, b'awaiting local modules\n')
    error('NotImplemented', update, api=api, arn=arn, LoggingInfo=configuration(logs=False))
    error('NotImplemented', api.delete_cluster, ClusterArn=arn)
    assert api.describe_cluster(ClusterArn=arn)['ClusterInfo']['State'] == 'DELETING'
    assert files(database, arn)[0].exists() and pending(database) == 0
    source.kill(); source.wait(timeout=15)
    emulator(executable=full)
    until(lambda: api.list_clusters()['ClusterInfoList'] == [])
    for bucket in ['broker-direct', 'broker-firehose']:
        wait_s3(local_s3, bucket, b'awaiting local modules\n')
        assert contents(remote_s3, bucket) == {}


def test_local_s3_and_independent_firehose_keep_separate_destinations(services, emulator, tmp_path):
    binary = os.environ.get('AWS_MOCK_MSK_S3_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_MSK_S3_BINARY')
    def launch():
        result = emulator('--service-endpoints', str(tmp_path / 'endpoints.json'), executable=binary)
        client(result[1], 's3').create_bucket(Bucket='broker-direct')
        return result
    _, _, _, api, arn, database, _, remote_s3, _, _, _ = setup(services, launch=launch)
    local_s3 = client(api.meta.endpoint_url, 's3')
    append(database, arn, b'mixed native log destinations\n')
    wait_s3(local_s3, 'broker-direct', b'mixed native log destinations\n')
    wait_s3(remote_s3, 'broker-firehose', b'mixed native log destinations\n')
    assert contents(remote_s3, 'broker-direct') == {}
    assert rows(database, 'SELECT kind FROM msk_log_bindings') == [('firehose',)]
    assert not rows(database, "SELECT 1 FROM sqlite_master WHERE name='firehose_streams'")
    api.delete_cluster(ClusterArn=arn)
