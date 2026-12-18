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


@pytest.mark.parametrize('engine,shard_index', [('redis', 0), ('valkey', 1)])
def test_native_test_failover_events_are_ordered_and_preserve_streams(emulator, engine, shard_index):
    import os
    import redis
    from redis.crc import key_slot
    from test_elasticache import runtime
    from test_elasticache_replication import ready

    args = ['--redis-server', str(runtime())]
    if engine == 'valkey':
        executable = os.environ.get('AWS_MOCK_VALKEY_SERVER')
        if not executable:
            pytest.skip('Set AWS_MOCK_VALKEY_SERVER to a native Valkey executable')
        args += ['--cache-runtime', executable]
    _, endpoint, _ = emulator(*args)
    api = client(endpoint, 'elasticache')
    topology = dict(NumNodeGroups=2, ReplicasPerNodeGroup=1) if shard_index else dict(NumCacheClusters=2)
    api.create_replication_group(ReplicationGroupId='events', ReplicationGroupDescription='Failover events',
                                 Engine=engine, CacheNodeType='cache.t3.micro',
                                 AutomaticFailoverEnabled=True, SnapshotRetentionLimit=0, **topology)
    group = ready(api, 'events')
    shard = group['NodeGroups'][shard_index]
    old = next(m['CacheClusterId'] for m in shard['NodeGroupMembers'] if m['CurrentRole'] == 'primary')
    key = 'jobs'
    if shard_index:
        first, last = map(int, shard['Slots'].split('-'))
        key = next(f'jobs:{i}' for i in range(100) if first <= key_slot(f'jobs:{i}'.encode()) <= last)
    address = shard['PrimaryEndpoint']
    with redis.Redis(host=address['Address'], port=address['Port'], socket_timeout=10) as connection:
        message = connection.xadd(key, {'event': 'preserved'})
        assert connection.wait(1, 5000) == 1
    before = api.describe_events()['Events']
    api.test_failover(ReplicationGroupId='events', NodeGroupId=shard['NodeGroupId'])
    group = ready(api, 'events')
    recovered = group['NodeGroups'][shard_index]
    new = next(m['CacheClusterId'] for m in recovered['NodeGroupMembers'] if m['CurrentRole'] == 'primary')
    assert new != old
    completed = f'Failover from primary node {old} to replica node {new} completed'
    events = api.describe_events()['Events']
    assert events[:len(before)] == before
    assert [(e['SourceType'], e['SourceIdentifier'], e['Message']) for e in events[len(before):]] == [
        ('replication-group', 'events', f"Test Failover API called for node group {shard['NodeGroupId']}"),
        ('cache-cluster', old, completed),
        ('replication-group', 'events', completed),
        ('cache-cluster', old, 'Recovering cache nodes 0001'),
        ('cache-cluster', old, 'Finished recovery for cache nodes 0001'),
    ]
    for _ in range(3):
        api.describe_replication_groups(ReplicationGroupId='events')
        api.describe_cache_clusters()
        assert api.describe_events()['Events'] == events
    address = recovered['PrimaryEndpoint']
    with redis.Redis(host=address['Address'], port=address['Port'], socket_timeout=10) as connection:
        assert connection.xrange(key) == [(message, {b'event': b'preserved'})]
    api.delete_replication_group(ReplicationGroupId='events')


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


def test_failover_rolling_limit_survives_restart_and_excludes_rejected_calls(emulator):
    import sqlite3
    from test_elasticache import runtime
    from test_elasticache_replication import create as create_group, primary, ready

    args = ['--redis-server', str(runtime())]
    process, endpoint, database = emulator(*args)
    api = client(endpoint, 'elasticache')
    create_group(api, NumCacheClusters=2)
    group = ready(api)
    request = dict(ReplicationGroupId='replicated', NodeGroupId='0001')
    now = int(datetime.now(timezone.utc).timestamp() * 1000)
    with sqlite3.connect(database) as db:
        db.executemany("""INSERT INTO elasticache_events(account,region,source,name,time,message)
            VALUES(?, 'us-east-1', 'replication-group', 'retired', ?,
                   'Test Failover API called for node group 0001')""",
            [('000000000000', now - 3600000)] * 14 + [('111122223333', now)])
    with pytest.raises(ClientError, match='NodeGroupNotFoundFault'):
        api.test_failover(**dict(request, NodeGroupId='0002'))
    api.test_failover(**request)
    promoted = primary(ready(api, previous=primary(group)))
    process.kill(); process.wait(timeout=10)
    emulator(*args)
    ready(api)
    before = api.describe_events(Duration=1440)['Events']
    with pytest.raises(ClientError, match='TestFailoverNotAvailableFault'):
        api.test_failover(**request)
    assert primary(ready(api)) == promoted
    assert api.describe_events(Duration=1440)['Events'] == before
    with sqlite3.connect(database) as db:
        db.execute("""UPDATE elasticache_events SET time=? WHERE id=(
            SELECT min(id) FROM elasticache_events WHERE name='retired')""", [now - 86400000])
    api.test_failover(**request)
    ready(api, previous=promoted)
    api.delete_replication_group(ReplicationGroupId='replicated')


def test_failover_recovery_event_commits_once_after_interruption(emulator):
    import sqlite3
    from test_elasticache import runtime
    from test_elasticache_replication import create as create_group, primary, ready

    args = ['--redis-server', str(runtime())]
    process, endpoint, database = emulator(*args)
    api = client(endpoint, 'elasticache')
    create_group(api, NumCacheClusters=2)
    old = primary(ready(api))
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TRIGGER reject_recovery BEFORE INSERT ON elasticache_events
            WHEN NEW.message LIKE 'Finished recovery for cache nodes %'
            BEGIN SELECT RAISE(ABORT,'interrupted recovery'); END""")
    try:
        api.test_failover(ReplicationGroupId='replicated', NodeGroupId='0001')
    except ClientError as error:
        assert error.response['Error']['Code'] == 'InternalError'
    before = api.describe_events()['Events']
    assert before[-1]['Message'] == 'Recovering cache nodes 0001'
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_recovery')
    emulator(*args)
    ready(api, previous=old)
    events = api.describe_events()['Events']
    assert events[:-1] == before
    assert events[-1]['Message'] == 'Finished recovery for cache nodes 0001'
    api.delete_replication_group(ReplicationGroupId='replicated')
