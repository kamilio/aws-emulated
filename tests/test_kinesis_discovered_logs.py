"""Kinesis and S3 share the checkpoint database, Logs runs independently."""
import os
import sqlite3

import pytest

from test_discovered_logs import services, until
from test_kinesis_channel_logs import events
from test_kinesis_channel_metrics import dimensions, statistics
from test_kinesis_queues_channels import channel, stream
from test_sns import client


def test_separate_logs_recovers_delivery_history_after_source_restart(emulator, services, tmp_path):
    binary = os.environ.get('AWS_MOCK_KINESIS_S3_BINARY')
    if not binary:
        pytest.skip('Set AWS_MOCK_KINESIS_S3_BINARY to the Kinesis and S3 build')
    remote, _, _ = services('logs')
    remote.terminate()
    remote.wait(timeout=10)
    process, endpoint, database = emulator('--service-endpoints', str(tmp_path / 'endpoints.json'), executable=binary)
    s3, api = client(endpoint, 's3'), client(endpoint, 'kinesis')
    source = stream(api)
    group = '/jobs/delivery'
    arn = channel(api, source, LoggingConfiguration={'CloudWatchLogs': {'Enabled': True, 'LogGroupName': group}})
    api.put_record(StreamARN=source, PartitionKey='cleanup', Data=b'{"batch":1}')
    until(lambda: api.describe_channel(ChannelARN=arn)['ChannelDescription']['ChannelStatus'] == 'FAILED')
    s3.create_bucket(Bucket='archive-records')
    until(lambda: s3.list_objects_v2(Bucket='archive-records')['KeyCount'] == 1)

    def pending():
        with sqlite3.connect(database) as db:
            assert not db.execute("SELECT name FROM sqlite_master WHERE name='logs_events'").fetchall()
            return db.execute('SELECT count(*) FROM native_log_deliveries').fetchone()[0]

    assert pending() >= 2
    process.kill()
    process.wait(timeout=10)
    _, remote_endpoint, _ = services('logs')
    _, metrics_endpoint, _ = services('cloudwatch')
    emulator(executable=binary)
    logs = client(remote_endpoint, 'logs')
    until(lambda: pending() == 0)
    outcomes = events(logs, group)
    assert all(e['channelArn'] == arn for e in outcomes)
    assert outcomes[0]['status'] == 'FAILED'
    assert outcomes[-1]['status'] == 'SUCCEEDED'
    assert sum(e['status'] == 'SUCCEEDED' for e in outcomes) == 1
    assert s3.list_objects_v2(Bucket='archive-records')['KeyCount'] == 1
    cloud = client(metrics_endpoint, 'cloudwatch')
    dims = dimensions(api, arn)
    until(lambda: statistics(cloud, dims, 'DeliverySuccess')['Sum'] == 1)
    until(lambda: statistics(cloud, dims, 'FailedRecordCount')['Sum'] >= 1)
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='cloudwatch_metrics'").fetchall()
