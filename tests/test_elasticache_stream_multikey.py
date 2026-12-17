"""Native multi-stream reads and pending-entry metadata through cache endpoints."""
import pytest
from redis.exceptions import ResponseError

from test_elasticache_streams import streams


def test_same_slot_multistream_reads_and_group_cursors(streams):
    connection = streams['connect']()
    keys = ['{jobs}:first', '{jobs}:second']
    for key in keys:
        connection.xadd(key, {'value': 'first'}, id='1-0')
        connection.xadd(key, {'value': 'second'}, id='2-0')
        connection.xgroup_create(key, 'workers', id='0')
    first = [[key.encode(), [(b'1-0', {b'value': b'first'})]] for key in keys]
    second = [[key.encode(), [(b'2-0', {b'value': b'second'})]] for key in keys]
    # COUNT limits each stream independently; explicit cursors are exclusive.
    assert connection.xread(dict.fromkeys(keys, '0'), count=1) == first
    assert connection.xread(dict.fromkeys(keys, '1-0')) == second
    assert connection.xreadgroup('workers', 'owner', dict.fromkeys(keys, '>'), count=1) == first
    # Reading this consumer's pending history does not advance the group cursor.
    assert connection.xreadgroup('workers', 'owner', dict.fromkeys(keys, '0')) == first
    assert connection.xreadgroup('workers', 'owner', dict.fromkeys(keys, '>')) == second
    assert connection.xreadgroup('workers', 'owner', dict.fromkeys(keys, '>')) == []
    for key in keys:
        assert connection.xpending(key, 'workers')['pending'] == 2
        assert connection.xack(key, 'workers', '1-0', '2-0') == 2
        assert connection.xpending(key, 'workers')['pending'] == 0


def test_nomkstream_claim_options_and_full_pending_metadata(streams):
    connection = streams['connect']()
    key = '{jobs}:claim-options'
    assert connection.xadd(key, {'value': 'absent'}, nomkstream=True) is None
    assert connection.exists(key) == 0
    first = connection.xadd(key, {'value': 'first'}, id='1-0')
    second = connection.xadd(key, {'value': 'second'}, id='2-0', nomkstream=True)
    connection.xgroup_create(key, 'workers', id='0')
    assert len(connection.xreadgroup('workers', 'original', {key: '>'})[0][1]) == 2
    assert connection.xclaim(key, 'workers', 'replacement', 0, [first],
                             idle=60000, retrycount=7, justid=True) == [first]
    pending = connection.xpending_range(key, 'workers', '-', '+', 10)
    assert pending[0]['consumer'] == b'replacement'
    assert pending[0]['time_since_delivered'] >= 60000
    assert pending[0]['times_delivered'] == 7
    # JUSTID transfers ownership without incrementing either delivery counter.
    assert connection.xautoclaim(key, 'workers', 'final', 0, justid=True) == [first, second]
    pending = connection.xpending_range(key, 'workers', '-', '+', 10)
    assert [entry['consumer'] for entry in pending] == [b'final', b'final']
    assert [entry['times_delivered'] for entry in pending] == [7, 1]
    info = connection.xinfo_stream(key, full=True)
    assert info['length'] == 2
    assert info['entries'] == {first: {b'value': b'first'}, second: {b'value': b'second'}}
    group = info['groups'][0]
    assert group['name'] == b'workers' and group['pel-count'] == 2
    assert [entry[0] for entry in group['pending']] == [first, second]
    assert all(entry[1] == b'final' for entry in group['pending'])
    assert connection.xack(key, 'workers', first, second) == 2
    assert connection.xinfo_stream(key, full=True)['groups'][0]['pel-count'] == 0


@pytest.mark.parametrize('streams', ['cluster'], indirect=True)
def test_cluster_rejects_multistream_crossslot_without_creating_pending_entries(streams):
    connection = streams['connect']()
    keys = ['{jobs}:crossslot', 'other:{different}:crossslot']
    assert connection.keyslot(keys[0]) != connection.keyslot(keys[1])
    for key in keys:
        connection.xadd(key, {'value': 'untouched'})
        connection.xgroup_create(key, 'workers', id='0')
    # Address the native node directly so CROSSSLOT comes from Valkey, not the
    # cluster client's own multi-key validation before sending the command.
    node = connection.get_redis_connection(connection.get_node_from_key(keys[0]))
    with pytest.raises(ResponseError, match='CROSSSLOT|same slot'):
        node.xread(dict.fromkeys(keys, '0'))
    with pytest.raises(ResponseError, match='CROSSSLOT|same slot'):
        node.xreadgroup('workers', 'owner', dict.fromkeys(keys, '>'))
    for key in keys:
        assert connection.xpending(key, 'workers')['pending'] == 0
        assert connection.xinfo_groups(key)[0]['last-delivered-id'] == b'0-0'
