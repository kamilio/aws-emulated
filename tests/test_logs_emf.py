import json
import time
from datetime import datetime, timedelta, timezone

from test_sns import client
from test_discovered_logs import services


def test_embedded_metrics_dimensions_arrays_and_invalid_logs(emulator):
    process, endpoint, _ = emulator()
    logs, cw = client(endpoint, 'logs'), client(endpoint, 'cloudwatch')
    logs.create_log_group(logGroupName='cleanup')
    logs.create_log_stream(logGroupName='cleanup', logStreamName='runtime')
    now = datetime.now(timezone.utc)
    event = {'_aws': {'Timestamp': int(now.timestamp() * 1000), 'CloudWatchMetrics': [{
        'Namespace': 'AgentService/Cleanup', 'Dimensions': [['Job'], []],
        'Metrics': [{'Name': 'Deleted', 'Unit': 'Count'}, {'Name': 'OldestDueSeconds', 'Unit': 'Seconds'}]}]},
        'Job': 'temporary-workspaces', 'Deleted': [1, 2], 'OldestDueSeconds': 4000}
    invalid = dict(event, Deleted='invalid')
    logs.put_log_events(logGroupName='cleanup', logStreamName='runtime', logEvents=[
        {'timestamp': int(now.timestamp() * 1000), 'message': json.dumps(value)} for value in [event, invalid]])
    assert len(logs.get_log_events(logGroupName='cleanup', logStreamName='runtime')['events']) == 2
    for dimensions in [[], [{'Name': 'Job', 'Value': 'temporary-workspaces'}]]:
        deadline = time.monotonic() + 10
        while True:
            points = cw.get_metric_statistics(Namespace='AgentService/Cleanup', MetricName='Deleted',
                Dimensions=dimensions, StartTime=now-timedelta(minutes=1), EndTime=now+timedelta(minutes=1),
                Period=60, Statistics=['Sum', 'SampleCount'])['Datapoints']
            if points:
                assert points[0]['Sum'] == 3
                assert points[0]['SampleCount'] == 2
                break
            assert time.monotonic() < deadline
            time.sleep(.05)
    process.terminate(); process.wait(timeout=10)
    emulator()
    assert len(logs.get_log_events(logGroupName='cleanup', logStreamName='runtime')['events']) == 2


def test_embedded_metrics_survive_remote_outage_and_lost_ack(services):
    import sqlite3
    from test_discovered_logs import until

    source, endpoint, database = services('logs')
    logs = client(endpoint, 'logs')
    logs.create_log_group(logGroupName='cleanup')
    logs.create_log_stream(logGroupName='cleanup', logStreamName='runtime')
    now = datetime.now(timezone.utc)
    event = {'_aws': {'Timestamp': int(now.timestamp()*1000), 'CloudWatchMetrics': [{
        'Namespace': 'Cleanup', 'Dimensions': [[]], 'Metrics': [{'Name': 'Deleted'}]}]}, 'Deleted': 3}
    logs.put_log_events(logGroupName='cleanup', logStreamName='runtime', logEvents=[
        {'timestamp': int(now.timestamp()*1000), 'message': json.dumps(event)}])
    source.kill(); source.wait(timeout=10)
    with sqlite3.connect(database) as sql:
        assert sql.execute('SELECT count(*) FROM service_metric_pending').fetchone()[0] == 1
        sql.execute("CREATE TRIGGER lose_ack BEFORE DELETE ON service_metric_pending BEGIN SELECT RAISE(ABORT,'lost ack'); END")
    _, destination, _ = services('cloudwatch')
    cw = client(destination, 'cloudwatch')
    source, _, _ = services('logs')
    def points():
        return cw.get_metric_statistics(Namespace='Cleanup', MetricName='Deleted',
            StartTime=now-timedelta(minutes=1), EndTime=now+timedelta(minutes=1),
            Period=60, Statistics=['Sum', 'SampleCount'])['Datapoints']
    assert until(points)[0]['Sum'] == 3
    source.kill(); source.wait(timeout=10)
    with sqlite3.connect(database) as sql:
        sql.execute('DROP TRIGGER lose_ack')
        sql.execute('UPDATE service_metric_pending SET available=0')
    services('logs')
    def drained():
        with sqlite3.connect(database) as sql:
            return sql.execute('SELECT count(*) FROM service_metric_pending').fetchone()[0] == 0
    until(drained)
    assert points()[0]['Sum'] == 3
    assert points()[0]['SampleCount'] == 1
