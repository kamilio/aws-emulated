"""Recover a bounded Aurora MySQL cleanup after commit but before stream ACK."""
import os

import pytest

from test_elasticache_replication import ready
from test_elasticache_streams import streams
from test_rds_mysql import client, mysql, sql
from test_rds_proxy_target_types import cluster, proxy


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_MYSQL') != '1', reason='Requires native MySQL')
@pytest.mark.parametrize('streams', ['replicated'], indirect=True)
def test_resume_committed_cleanup_through_proxy_after_restart(streams, mysql):
    endpoint = streams['api'].meta.endpoint_url
    api = client(endpoint)
    address = {'Address':proxy(api,endpoint)['Endpoint'], 'Port':3306}
    cluster(api, 'jobs', 'v2')
    targets = api.register_db_proxy_targets(DBProxyName='target-proxy',DBClusterIdentifiers=['jobs'])
    assert targets['DBProxyTargets'][0]['TargetHealth']['State'] == 'AVAILABLE'

    def run(statement):
        return sql(mysql, streams['state'], address, statement)

    run('''CREATE TABLE jobs(id INT PRIMARY KEY, expires INT);
           INSERT INTO jobs VALUES(1,10),(2,20),(3,30),(4,40);
           CREATE TABLE receipts(batch INT PRIMARY KEY);''')
    key = '{jobs}:cleanup'
    cache = streams['connect']()
    cache.xgroup_create(key, 'workers', id='0', mkstream=True)
    ids = [cache.xadd(key, {'batch':n}) for n in (1,2)]
    delivered = cache.xreadgroup('workers','first',{key:'>'},count=1)[0][1]
    assert delivered == [(ids[0],{b'batch':b'1'})]

    def commit(batch):
        return run(f'''START TRANSACTION;
                       INSERT IGNORE INTO receipts VALUES({int(batch)});
                       SET @fresh=ROW_COUNT();
                       DELETE FROM jobs WHERE @fresh=1 AND expires<=30 ORDER BY id LIMIT 2;
                       SELECT ROW_COUNT();
                       COMMIT;''')

    assert commit(delivered[0][1][b'batch']) == '2'
    cache.close()
    streams['process'].terminate()
    streams['process'].wait(timeout=30)
    streams['restart']()
    ready(streams['api'], 'streams')
    cache = streams['connect']()
    claimed = cache.xautoclaim(key,'workers','replacement',min_idle_time=0,count=1)[1]
    assert claimed == delivered
    assert commit(claimed[0][1][b'batch']) == '0'
    assert run('SELECT GROUP_CONCAT(id ORDER BY id) FROM jobs') == '3,4'
    assert cache.xack(key,'workers',ids[0]) == 1
    remaining = cache.xreadgroup('workers','replacement',{key:'>'},count=1)[0][1]
    assert remaining == [(ids[1],{b'batch':b'2'})]
    assert commit(remaining[0][1][b'batch']) == '1'
    assert cache.xack(key,'workers',ids[1]) == 1
    assert cache.xpending(key,'workers')['pending'] == 0
    assert run('SELECT id FROM jobs') == '4'
    assert run('SELECT COUNT(*) FROM receipts') == '2'
