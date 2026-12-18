"""Native stream cursors, atomic append scripts and explicit consumer recovery."""
import pytest
import redis

from test_elasticache_streams import serverless_ready, streams


@pytest.mark.parametrize('protocol', [2, 3])
def test_empty_stream_preserves_last_generated_id(streams, protocol):
    connection = streams['connect'](protocol)
    key = '{jobs}:empty-stream'
    assert connection.xadd(key, {'value': 'original'}, id='42-7') == b'42-7'
    assert connection.xdel(key, '42-7') == 1
    assert connection.xlen(key) == 0
    assert connection.exists(key) == 1
    assert connection.xinfo_stream(key)['last-generated-id'] == b'42-7'
    for entry_id in ['42-6', '42-7']:
        with pytest.raises(redis.ResponseError, match='equal or smaller'):
            connection.xadd(key, {'value': 'rejected'}, id=entry_id)
    assert connection.xlen(key) == 0
    assert connection.xadd(key, {'value': 'next'}, id='42-*') == b'42-8'
    assert connection.xrange(key) == [(b'42-8', {b'value': b'next'})]
    assert connection.delete(key) == 1
    assert connection.xadd(key, {'value': 'reset'}, id='1-0') == b'1-0'


@pytest.mark.parametrize('streams', ['serverless'], indirect=True)
@pytest.mark.parametrize('protocol', [2, 3])
def test_atomic_append_explicit_ids_and_exclusive_reverse_cursors(streams, protocol):
    connection = streams['connect'](protocol)
    state, events = '{jobs}:state', '{jobs}:events'
    with connection.pipeline(transaction=True) as transaction:
        transaction.delete(state, events)
        transaction.hset(state, mapping={'count': '0', 'closed': '0'})
        transaction.xadd(events, {'type': 'start'}, id='0-1')
        transaction.expire(state, 3600)
        transaction.expire(events, 3600)
        assert transaction.execute() == [0, 2, b'0-1', True, True]
    script = """
if redis.call('HGET', KEYS[1], 'closed') ~= '0' then return 'closed' end
local previous = redis.call('HGET', KEYS[1], ARGV[1])
if previous then return previous end
local payload = cjson.decode(ARGV[2])
local count = redis.call('HINCRBY', KEYS[1], 'count', 1)
local id = tostring(count) .. '-0'
local clock = redis.call('TIME')
redis.call('XADD', KEYS[2], id, 'text', payload.text, 'seconds', clock[1])
redis.call('HSET', KEYS[1], ARGV[1], id)
return id
"""
    first = connection.eval(script, 2, state, events, 'batch:1', '{"text":"one"}')
    assert first == b'1-0'
    assert connection.eval(script, 2, state, events, 'batch:1', '{"text":"retry"}') == first
    second = connection.eval(script, 2, state, events, 'batch:2', '{"text":"two"}')
    assert second == b'2-0'
    assert connection.hget(state, 'count') == b'2'
    assert [entry[0] for entry in connection.xrange(events, min='(0-1', count=1)] == [first]
    assert [entry[0] for entry in connection.xrange(events, min='(1-0')] == [second]
    assert connection.xrange(events, min='(2-0') == []
    assert connection.xrevrange(events, count=1)[0][0] == second
    assert connection.xrevrange(events, max='(2-0', min='(0-1')[0][1][b'text'] == b'one'
    assert 0 < connection.ttl(events) <= 3600
    connection.hset(state, 'closed', '1')
    assert connection.eval(script, 2, state, events, 'batch:3', '{"text":"late"}') == b'closed'
    assert connection.xlen(events) == 3


@pytest.mark.parametrize('streams', ['serverless'], indirect=True)
def test_explicit_claim_noack_and_consumer_lifecycle(streams):
    connection = streams['connect']()
    key = '{jobs}:claims'
    ids = [connection.xadd(key, {'value': str(i)}, id=f'{i + 1}-0') for i in range(3)]
    connection.xgroup_create(key, 'workers', id='0')
    assert connection.xgroup_createconsumer(key, 'workers', 'idle') == 1
    assert connection.xreadgroup('workers', 'old', {key: '>'}, count=1)[0][1][0][0] == ids[0]
    assert connection.xclaim(key, 'workers', 'new', 0, [ids[0]]) == [(ids[0], {b'value': b'0'})]
    pending = connection.xpending_range(key, 'workers', '-', '+', 10)
    assert pending[0]['consumer'] == b'new'
    assert pending[0]['times_delivered'] == 2
    assert connection.xack(key, 'workers', ids[0]) == 1
    assert connection.xreadgroup('workers', 'untracked', {key: '>'}, noack=True)[0][1] == [
        (ids[1], {b'value': b'1'}), (ids[2], {b'value': b'2'})]
    assert connection.xpending(key, 'workers')['pending'] == 0
    assert connection.xgroup_delconsumer(key, 'workers', 'idle') == 0
    assert b'idle' not in [consumer['name'] for consumer in connection.xinfo_consumers(key, 'workers')]
    assert connection.xgroup_setid(key, 'workers', ids[1], entries_read=2)
    assert connection.xinfo_groups(key)[0]['lag'] == 1
    assert connection.xreadgroup('workers', 'new', {key: '>'})[0][1] == [(ids[2], {b'value': b'2'})]
    assert connection.xgroup_delconsumer(key, 'workers', 'new') == 1
    assert connection.xpending(key, 'workers')['pending'] == 0

    streams['process'].terminate()
    streams['process'].wait(timeout=30)
    streams['restart']()
    serverless_ready(streams['api'], 'streams')
    restored = streams['connect']()
    assert restored.xpending(key, 'workers')['pending'] == 0
    assert restored.xautoclaim(key, 'workers', 'replacement', min_idle_time=0)[1] == []
    assert restored.xrange(key, min=ids[2]) == [(ids[2], {b'value': b'2'})]


@pytest.mark.parametrize('protocol', [2, 3])
def test_autoclaim_resumes_after_each_bounded_batch(streams, protocol):
    connection = streams['connect'](protocol)
    key = '{jobs}:recovery'
    connection.xgroup_create(key, 'workers', id='0', mkstream=True)
    ids = [connection.xadd(key, {'job': i}, id=f'{i}-0') for i in range(1, 6)]
    connection.xreadgroup('workers', 'lost', {key: '>'}, count=5)
    cursor = b'0-0'
    for offset in range(0, len(ids), 2):
        cursor, entries, deleted = connection.xautoclaim(
            key, 'workers', 'replacement', min_idle_time=0, start_id=cursor, count=2)
        assert not deleted
        assert [entry[0] for entry in entries] == ids[offset:offset + 2]
        assert (cursor == b'0-0') == (offset + 2 >= len(ids))
    pending = connection.xpending_range(key, 'workers', '-', '+', 5)
    assert [row['message_id'] for row in pending] == ids
    assert all(row['consumer'] == b'replacement' and row['times_delivered'] == 2 for row in pending)


@pytest.mark.parametrize('protocol', [2, 3])
def test_autoclaim_resumes_after_empty_scan_batch(streams, protocol):
    connection = streams['connect'](protocol)
    key = '{jobs}:sparse-recovery'
    connection.xgroup_create(key, 'workers', id='0', mkstream=True)
    ids = [connection.xadd(key, {'job': i}, id=f'{i}-0') for i in range(1, 12)]
    connection.xreadgroup('workers', 'lost', {key: '>'}, count=11)
    # Only the last entry is old enough to claim; JUSTID preserves its counter.
    assert connection.xclaim(key, 'workers', 'lost', 0, [ids[-1]],
                             idle=600000, justid=True) == [ids[-1]]
    # COUNT 1 scans at most ten pending entries, even when none is eligible.
    cursor, entries, deleted = connection.xautoclaim(
        key, 'workers', 'replacement', min_idle_time=300000, count=1)
    assert cursor == ids[-1]
    assert entries == [] and deleted == []
    pending = connection.xpending_range(key, 'workers', '-', '+', 11)
    assert [row['message_id'] for row in pending] == ids
    assert all(row['consumer'] == b'lost' and row['times_delivered'] == 1 for row in pending)

    cursor, entries, deleted = connection.xautoclaim(
        key, 'workers', 'replacement', min_idle_time=300000, start_id=cursor, count=1)
    assert cursor == b'0-0'
    assert entries == [(ids[-1], {b'job': b'11'})] and deleted == []
    pending = connection.xpending_range(key, 'workers', '-', '+', 11)
    assert [row['message_id'] for row in pending] == ids
    assert all(row['consumer'] == b'lost' and row['times_delivered'] == 1 for row in pending[:-1])
    assert pending[-1]['consumer'] == b'replacement'
    assert pending[-1]['times_delivered'] == 2
