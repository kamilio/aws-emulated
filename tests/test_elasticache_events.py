"""ElastiCache lifecycle history is durable, scoped, and independently paginated."""
from datetime import datetime, timedelta, timezone

import pytest
from botocore.exceptions import ClientError

from test_elasticache_streams import streams
from test_sns import client


def create(api, name):
    api.create_cache_parameter_group(CacheParameterGroupName=name,
                                    CacheParameterGroupFamily='redis7', Description='Event source')


def test_events_changes_deletion_time_filters_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint, 'elasticache')
    start = datetime.now(timezone.utc) - timedelta(seconds=1)
    create(api, 'events')
    api.modify_cache_parameter_group(CacheParameterGroupName='events',
                                    ParameterNameValues=[{'ParameterName': 'timeout', 'ParameterValue': '31'}])
    api.delete_cache_parameter_group(CacheParameterGroupName='events')
    end = datetime.now(timezone.utc) + timedelta(seconds=1)
    query = dict(SourceType='cache-parameter-group', SourceIdentifier='events', StartTime=start, EndTime=end)
    events = api.describe_events(**query)['Events']
    assert len(events) == 3
    assert all(e['SourceIdentifier'] == 'events' and e['SourceType'] == 'cache-parameter-group' for e in events)
    assert all(start <= e['Date'] <= end and e['Message'] for e in events)
    assert [e['Message'].rsplit(' ', 1)[-1] for e in events] == ['created', 'modified', 'deleted']
    assert api.describe_events(SourceIdentifier='missing')['Events'] == []
    assert api.describe_events(SourceType='replication-group')['Events'] == []
    assert api.describe_events(StartTime=end, EndTime=end + timedelta(seconds=1))['Events'] == []
    for scoped in [client(endpoint, 'elasticache', account='111222333444'),
                   client(endpoint, 'elasticache', region='eu-west-1')]:
        assert scoped.describe_events()['Events'] == []
    process.terminate()
    process.wait(timeout=20)
    emulator()
    assert api.describe_events(**query)['Events'] == events


def test_events_pagination_excludes_new_arrivals_and_binds_filters(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'elasticache')
    for i in range(25):
        create(api, f'events-{i:02}')
    first = api.describe_events(MaxRecords=20)
    assert len(first['Events']) == 20
    create(api, 'arrived-after-first-page')
    rest = api.describe_events(MaxRecords=20, Marker=first['Marker'])
    events = first['Events'] + rest['Events']
    assert len(events) == 25
    assert len({e['SourceIdentifier'] for e in events}) == 25
    assert 'Marker' not in rest
    with pytest.raises(ClientError, match='another request'):
        api.describe_events(SourceType='cache-parameter-group', Marker=first['Marker'])
    for scoped in [client(endpoint, 'elasticache', account='111222333444'),
                   client(endpoint, 'elasticache', region='eu-west-1')]:
        with pytest.raises(ClientError, match='another request'):
            scoped.describe_events(Marker=first['Marker'])


def test_events_validation_and_failed_mutation(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'elasticache')
    create(api, 'events')
    before = api.describe_events()['Events']
    with pytest.raises(ClientError):
        api.modify_cache_parameter_group(CacheParameterGroupName='events', ParameterNameValues=[
            {'ParameterName': 'timeout', 'ParameterValue': '31'},
            {'ParameterName': 'maxmemory-policy', 'ParameterValue': 'invalid'}])
    assert api.describe_events()['Events'] == before
    now = datetime.now(timezone.utc)
    for request in [{'SourceType': 'wrong'}, {'Duration': 0}, {'Duration': -1}, {'Duration': 20161},
                    {'StartTime': now, 'EndTime': now-timedelta(seconds=1)},
                    {'MaxRecords': 19}, {'MaxRecords': 101}, {'Marker': 'invalid'}]:
        with pytest.raises(ClientError):
            api.describe_events(**request)


def test_events_default_hour_and_fourteen_day_retention(emulator):
    import sqlite3
    _, endpoint, database = emulator()
    api = client(endpoint, 'elasticache')
    for name in ['recent', 'yesterday', 'expired']:
        create(api, name)
    now = int(datetime.now(timezone.utc).timestamp() * 1000)
    with sqlite3.connect(database) as db:
        db.execute("UPDATE elasticache_events SET time=? WHERE name='yesterday'", [now - 24*60*60*1000])
        db.execute("UPDATE elasticache_events SET time=? WHERE name='expired'", [now - 15*24*60*60*1000])
    assert [e['SourceIdentifier'] for e in api.describe_events()['Events']] == ['recent']
    assert {e['SourceIdentifier'] for e in api.describe_events(Duration=20160)['Events']} == {'recent', 'yesterday'}
    create(api, 'prune')
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT COUNT(*) FROM elasticache_events WHERE name='expired'").fetchone()[0] == 0


def test_native_events_report_failure_recovery_and_deletion(emulator):
    import os
    import signal
    import time
    from test_elasticache import create as create_cache, runtime
    process, endpoint, database = emulator('--redis-server', str(runtime()))
    api = client(endpoint, 'elasticache')
    create_cache(api, name='events')
    query = dict(SourceType='cache-cluster', SourceIdentifier='events')
    events = api.describe_events(**query)['Events']
    assert events[0]['Message'].endswith('created')
    directory = next(p for p in database.with_suffix('.elasticache').iterdir() if (p/'redis.pid').exists())
    os.kill(int((directory/'redis.pid').read_text()), signal.SIGKILL)
    deadline = time.monotonic() + 10
    while True:
        api.describe_cache_clusters(CacheClusterId='events')
        if any(e['Message'].endswith('failed') for e in api.describe_events(**query)['Events']):
            break
        assert time.monotonic() < deadline
        time.sleep(.1)
    process.terminate()
    process.wait(timeout=20)
    emulator()
    events = api.describe_events(**query)['Events']
    assert events[-1]['Message'].endswith('available')
    # Reading an unchanged resource should not manufacture extra events.
    for _ in range(3):
        api.describe_cache_clusters(CacheClusterId='events')
    assert api.describe_events(**query)['Events'] == events
    api.delete_cache_cluster(CacheClusterId='events')
    assert api.describe_events(**query)['Events'][-1]['Message'].endswith('deleted')


def test_replication_and_serverless_events_use_public_resource_names(streams):
    api = streams['api']
    events = api.describe_events()['Events']
    source = 'serverless-cache' if streams['kind'] == 'serverless' else 'replication-group'
    own = [e for e in events if e['SourceType'] == source and e['SourceIdentifier'] == 'streams']
    assert own[0]['Message'].endswith('created')
    assert own[-1]['Message'].endswith('available')
    if streams['kind'] == 'serverless':
        assert not any(e['SourceType'] in ['cache-cluster', 'replication-group', 'cache-subnet-group'] for e in events)


@pytest.mark.parametrize('streams', ['serverless'], indirect=True)
def test_serverless_snapshot_events_use_snapshot_name(streams):
    from test_elasticache_serverless_snapshots import snapshot
    api = streams['api']
    api.create_serverless_cache_snapshot(ServerlessCacheName='streams', ServerlessCacheSnapshotName='events-backup')
    snapshot(api, 'events-backup')
    query = dict(SourceType='serverless-cache-snapshot', SourceIdentifier='events-backup')
    events = api.describe_events(**query)['Events']
    assert events[0]['Message'].endswith('created')
    assert events[-1]['Message'].endswith('available')
    api.delete_serverless_cache_snapshot(ServerlessCacheSnapshotName='events-backup')
    assert api.describe_events(**query)['Events'][-1]['Message'].endswith('deleted')
