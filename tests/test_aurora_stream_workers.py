"""A durable agent job crosses independent Aurora, Data API, Secrets Manager and Valkey services."""
import json
import os
import signal
from datetime import datetime, timezone

import pytest

from test_discovered_logs import services, until
from test_elasticache_replication import ready
from test_elasticache_serverless import ready as serverless_ready
from test_elasticache_streams import streams
from test_rds import client
from test_rds_clusters import create as cluster
from test_rds_cluster_snapshots import snapshot, restore
from test_rds_instances import postgres, sql
from test_rds_members import create as member
from test_rds_failover import writer

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL and Valkey')


@pytest.mark.parametrize('recovery',['snapshot','history'])
def test_transactional_outbox_worker_crash_and_database_restore(streams, services, postgres, recovery):
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    rds = client(endpoint)
    database = cluster(rds, EnableHttpEndpoint=True,
                       ServerlessV2ScalingConfiguration=dict(MinCapacity=.5, MaxCapacity=4))
    if recovery=='history': rds.modify_db_cluster(DBClusterIdentifier='application',BackupRetentionPeriod=1,ApplyImmediately=True)
    member(rds, DBInstanceClass='db.serverless')
    services('kms')
    _, endpoint, _ = services('secretsmanager')
    secrets = client(endpoint, 'secretsmanager')
    secret = secrets.create_secret(Name='agent-worker', SecretString=json.dumps({
        'username': 'developer', 'password': "local'pass\\word1"}))['ARN']
    _, endpoint, _ = services('rds-data')
    data = client(endpoint, 'rds-data')
    request = dict(resourceArn=database['DBClusterArn'], secretArn=secret, database='app')
    for statement in [
        'CREATE TABLE jobs(id text PRIMARY KEY, completions int NOT NULL DEFAULT 0)',
        'CREATE TABLE outbox(job_id text PRIMARY KEY REFERENCES jobs(id), published boolean NOT NULL DEFAULT false)',
        'CREATE TABLE effects(job_id text PRIMARY KEY REFERENCES jobs(id))',
    ]:
        data.execute_statement(**request, sql=statement)
    reader = member(rds, 'reader', DBInstanceClass='db.serverless')
    transaction = data.begin_transaction(**request)['transactionId']
    data.execute_statement(**request, transactionId=transaction, sql="INSERT INTO jobs(id) VALUES('agent-turn-1')")
    data.execute_statement(**request, transactionId=transaction, sql="INSERT INTO outbox(job_id) VALUES('agent-turn-1')")
    assert sql(postgres, reader, state, 'SELECT count(*) FROM jobs') == '0'
    data.commit_transaction(resourceArn=request['resourceArn'], secretArn=secret, transactionId=transaction)
    until(lambda: sql(postgres, reader, state, 'SELECT count(*) FROM jobs') == '1')
    restore_time=datetime.now(timezone.utc)
    if recovery=='snapshot': snapshot(rds)

    key = '{jobs}:agent-turns'
    enqueue = """
        local id = redis.call('GET', KEYS[2])
        if id then return id end
        id = redis.call('XADD', KEYS[1], '*', 'job_id', ARGV[1])
        redis.call('SET', KEYS[2], id)
        return id
    """
    connection = streams['connect']()
    connection.xgroup_create(key, 'agents', id='0', mkstream=True)
    pending = data.execute_statement(**request, sql='SELECT job_id FROM outbox WHERE NOT published')['records']
    job_id = pending[0][0]['stringValue']
    message = connection.eval(enqueue, 2, key, '{jobs}:dedup:'+job_id, job_id)
    received = connection.xreadgroup('agents', 'lost-worker', {key: '>'})
    assert received[0][1] == [(message, {b'job_id': job_id.encode()})]

    def apply_effect_once():
        transaction = data.begin_transaction(**request)['transactionId']
        params = [dict(name='job', value=dict(stringValue=job_id))]
        inserted = data.execute_statement(**request, transactionId=transaction, parameters=params,
            sql='INSERT INTO effects(job_id) VALUES(:job) ON CONFLICT DO NOTHING RETURNING job_id')['records']
        if inserted:
            data.execute_statement(**request, transactionId=transaction, parameters=params,
                sql='UPDATE jobs SET completions=completions+1 WHERE id=:job')
        data.commit_transaction(resourceArn=request['resourceArn'], secretArn=secret, transactionId=transaction)

    apply_effect_once()
    rds.failover_db_cluster(DBClusterIdentifier='application',TargetDBInstanceIdentifier='reader')
    assert writer(rds)=='reader'
    primary=next(state.with_suffix('.rds').glob('*/pgdata/postmaster.pid'))
    os.kill(int(primary.read_text().splitlines()[0]),signal.SIGKILL)
    until(lambda:writer(rds)=='writer')
    assert data.execute_statement(**request,sql='SELECT completions FROM jobs')['records']==[[{'longValue':1}]]
    # The worker lost its acknowledgement, and the publisher lost its outbox
    # checkpoint. Both retries must remain safe after the queue owner restarts.
    streams['process'].terminate(); streams['process'].wait(timeout=30)
    streams['restart']()
    (serverless_ready if streams['kind'] == 'serverless' else ready)(streams['api'], 'streams')
    connection = streams['connect']()
    assert connection.eval(enqueue, 2, key, '{jobs}:dedup:'+job_id, job_id) == message
    assert connection.xlen(key) == 1
    claimed = connection.xautoclaim(key, 'agents', 'replacement', min_idle_time=0)
    assert claimed[1] == [(message, {b'job_id': job_id.encode()})]
    apply_effect_once()
    assert connection.xack(key, 'agents', message) == 1
    data.execute_statement(**request, sql="UPDATE outbox SET published=true WHERE job_id='agent-turn-1'")
    assert data.execute_statement(**request, sql='SELECT completions FROM jobs')['records'] == [[{'longValue': 1}]]
    assert data.execute_statement(**request, sql='SELECT count(*) FROM effects')['records'] == [[{'longValue': 1}]]
    assert connection.xpending(key, 'agents')['pending'] == 0
    assert connection.xreadgroup('agents', 'replacement', {key: '>'}, block=20) == []
    until(lambda: sql(postgres, reader, state, 'SELECT completions FROM jobs') == '1')
    # The database backup predates completion, but the queue has already
    # acknowledged and trimmed that work. Restoring SQL does not rewind Valkey.
    assert connection.xdel(key, message) == 1
    if recovery=='history':
        from test_rds_history import restore as historical
        rds.stop_db_cluster(DBClusterIdentifier='application')
        restored=historical(rds,'restored','cluster',restore_time,SourceDBClusterIdentifier='application',
                            ServerlessV2ScalingConfiguration=dict(MinCapacity=.5,MaxCapacity=4))
        assert rds.describe_db_clusters(DBClusterIdentifier='application')['DBClusters'][0]['Status']=='stopped'
    else:
        restored = restore(rds, ServerlessV2ScalingConfiguration=dict(MinCapacity=.5, MaxCapacity=4))
    rds.enable_http_endpoint(ResourceArn=restored['DBClusterArn'])
    member(rds, 'restored-writer', cluster='restored', DBInstanceClass='db.serverless')
    restored_reader = member(rds, 'restored-reader', cluster='restored', DBInstanceClass='db.serverless')
    request = dict(request, resourceArn=restored['DBClusterArn'])
    assert data.execute_statement(**request, sql='SELECT completions FROM jobs')['records'] == [[{'longValue': 0}]]
    assert sql(postgres, restored_reader, state, 'SELECT count(*) FROM effects') == '0'
    assert connection.eval(enqueue, 2, key, '{jobs}:dedup:'+job_id, job_id) == message
    assert connection.xlen(key) == 0
    # A new database resource needs its own deduplication namespace. Replaying
    # its durable outbox must not be suppressed by the old resource's markers.
    recovered_key = '{jobs}:recovered:'+restored['DbClusterResourceId']
    connection.xgroup_create(recovered_key, 'agents', id='0', mkstream=True)
    pending = data.execute_statement(**request, sql='SELECT job_id FROM outbox WHERE NOT published')['records']
    assert pending == [[{'stringValue': job_id}]]
    recovered = connection.eval(enqueue, 2, recovered_key, recovered_key+':dedup:'+job_id, job_id)
    assert connection.xreadgroup('agents', 'recovery', {recovered_key: '>'})[0][1] == [(recovered, {b'job_id': job_id.encode()})]
    apply_effect_once()
    apply_effect_once()
    assert connection.xack(recovered_key, 'agents', recovered) == 1
    until(lambda: sql(postgres, restored_reader, state, 'SELECT completions FROM jobs') == '1')
    if recovery=='history': rds.start_db_cluster(DBClusterIdentifier='application')
    assert sql(postgres, reader, state, 'SELECT completions FROM jobs') == '1'
    for name in ['reader', 'writer', 'restored-reader', 'restored-writer']:
        rds.delete_db_instance(DBInstanceIdentifier=name)
    for name in ['application', 'restored']:
        rds.delete_db_cluster(DBClusterIdentifier=name, SkipFinalSnapshot=True)
    if recovery=='snapshot': rds.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier='backup')
    secrets.delete_secret(SecretId=secret, ForceDeleteWithoutRecovery=True)


def test_blocked_stream_worker_reconnects_after_proxy_idle_timeout(streams, services, postgres):
    import psycopg
    from test_rds_custom_endpoints import cluster as create_database
    from test_rds_proxy_endpoints import proxy
    from test_rds_proxy_idle import connect
    from test_rds_proxy_initialization import remove
    _, url, state = services('rds', '--postgres-bin', str(postgres)); api = client(url)
    create_database(api); native = member(api); doc = proxy(api, IdleClientTimeout=1)
    api.register_db_proxy_targets(DBProxyName='application-proxy', DBClusterIdentifiers=['application'])
    sql(postgres, native, state, 'CREATE TABLE effects(job_id int PRIMARY KEY)')
    queue = streams['connect'](); key = '{jobs}:idle-workers'
    queue.xgroup_create(key, 'agents', id='0', mkstream=True)
    first = queue.xadd(key, {'job_id': 1})
    with connect(doc, state) as worker:
        pid = worker.info.backend_pid
        assert queue.xreadgroup('agents', 'lost-worker', {key: '>'})[0][1][0][0] == first
        worker.execute('INSERT INTO effects VALUES(1)')
        # The committed job lost its ACK. Waiting for more queue work lets the
        # proxy reclaim the idle SQL connection while the stream remains usable.
        assert queue.xreadgroup('agents', 'lost-worker', {key: '>'}, block=1200) == []
        until(lambda: sql(postgres, native, state, f'SELECT count(*) FROM pg_stat_activity WHERE pid={pid}') == '0')
        second = queue.xadd(key, {'job_id': 2})
        assert queue.xreadgroup('agents', 'lost-worker', {key: '>'})[0][1][0][0] == second
        with pytest.raises(psycopg.OperationalError): worker.execute('INSERT INTO effects VALUES(2)')
    claimed = queue.xautoclaim(key, 'agents', 'replacement', min_idle_time=0)[1]
    assert [message for message, _ in claimed] == [first, second]
    with connect(doc, state) as worker:
        for message, fields in claimed:
            worker.execute('INSERT INTO effects VALUES(%s) ON CONFLICT DO NOTHING', (int(fields[b'job_id']),))
            assert queue.xack(key, 'agents', message) == 1
        assert worker.execute('SELECT job_id FROM effects ORDER BY job_id').fetchall() == [(1,), (2,)]
    assert queue.xpending(key, 'agents')['pending'] == 0
    remove(api)


@pytest.mark.parametrize('major',['16','17'])
def test_proxy_workers_recover_committed_and_uncommitted_jobs_after_failover(streams,services,postgres,major):
    from concurrent.futures import ThreadPoolExecutor
    from pathlib import Path
    from test_rds_custom_endpoints import cluster as create_database, session
    from test_rds_proxy_endpoints import proxy, endpoint as proxy_endpoint, address
    from test_rds_proxy_initialization import configure, remove
    if major=='17':
        if not os.environ.get('AWS_MOCK_POSTGRES17_BIN'):pytest.skip('Set AWS_MOCK_POSTGRES17_BIN')
        postgres=Path(os.environ['AWS_MOCK_POSTGRES17_BIN']).resolve()
    process,url,state=services('rds','--postgres-bin',str(postgres));api=client(url)
    create_database(api,major=major);member(api);member(api,'reader-a');member(api,'reader-b')
    doc=proxy(api)
    configure(api,"SET search_path=worker,public; SET application_name='stream-worker'; SET statement_timeout=5000")
    api.register_db_proxy_targets(DBProxyName='application-proxy',DBClusterIdentifiers=['application'])
    reader=proxy_endpoint(api,'reads','READ_ONLY')
    database=address(doc);read_database=address(reader);count=40
    sql(postgres,database,state,f'''
        CREATE SCHEMA worker;
        CREATE TABLE jobs(id int PRIMARY KEY,completions int NOT NULL DEFAULT 0,payload bytea);
        CREATE TABLE outbox(job_id int PRIMARY KEY REFERENCES jobs,published boolean NOT NULL DEFAULT false);
        CREATE TABLE effects(job_id int PRIMARY KEY REFERENCES jobs);
        INSERT INTO jobs(id) SELECT generate_series(0,{count-1});
        INSERT INTO outbox(job_id) SELECT id FROM jobs;
    ''')
    key='{jobs}:proxy-workers';queue=streams['connect']()
    queue.xgroup_create(key,'agents',id='0',mkstream=True)
    enqueue="""
        local previous = redis.call('GET', KEYS[2])
        if previous then return previous end
        local id = redis.call('XADD', KEYS[1], '*', 'job_id', ARGV[1], 'payload', ARGV[2])
        redis.call('SET', KEYS[2], id)
        return id
    """
    payloads={index:f'job-{index}'.encode()+b'\x00\xff'*256 for index in range(count)}
    pending=sql(postgres,database,state,'SELECT job_id FROM outbox WHERE NOT published ORDER BY job_id')
    messages={int(index):queue.eval(enqueue,2,key,key+':dedup:'+index,index,payloads[int(index)]) for index in pending.splitlines()}
    def effect(payload):
        job=int(payload[b'job_id']);encoded=payload[b'payload'].hex()
        return f"WITH applied AS (INSERT INTO effects(job_id) VALUES({job}) ON CONFLICT DO NOTHING RETURNING job_id) UPDATE jobs SET completions=completions+1,payload=decode('{encoded}','hex') FROM applied WHERE jobs.id=applied.job_id;"
    lost=queue.xreadgroup('agents','lost-worker',{key:'>'},count=2)[0][1]
    # One worker committed but lost its ACK; another loses an open transaction.
    sql(postgres,database,state,effect(lost[0][1]))
    active=session(postgres,doc,{'Port':5432},state)
    try:
        active.stdin.write('BEGIN; '+effect(lost[1][1])+" SELECT current_setting('application_name');\n");active.stdin.flush()
        assert active.stdout.readline().strip()=='stream-worker'
        with ThreadPoolExecutor(max_workers=2) as pool:
            promotion=pool.submit(api.failover_db_cluster,DBClusterIdentifier='application',TargetDBInstanceIdentifier='reader-a')
            streams['process'].kill();streams['process'].wait(timeout=15);streams['restart']()
            promotion.result(timeout=30)
        _,failure=active.communicate('COMMIT;\n',timeout=10)
        assert active.returncode!=0,failure
    finally:
        if active.poll() is None:active.kill();active.wait(timeout=10)
    assert writer(api)=='reader-a'
    assert api.describe_db_proxies()['DBProxies'][0]['Endpoint']==doc['Endpoint']
    assert sql(postgres,database,state,'SELECT job_id FROM effects')=='0'
    assert sql(postgres,database,state,'SELECT sum(completions) FROM jobs')=='1'
    (serverless_ready if streams['kind']=='serverless' else ready)(streams['api'],'streams')
    queue=streams['connect']()
    assert queue.xpending(key,'agents')['pending']==2
    recovered=queue.xautoclaim(key,'agents','replacement',min_idle_time=0,count=count)[1]
    assert recovered==lost
    fresh=queue.xreadgroup('agents','replacement',{key:'>'},count=count)[0][1]
    deliveries=recovered+fresh
    consumers=[streams['connect']() for _ in range(4)]
    def work(index):
        for message,payload in deliveries[index::len(consumers)]:
            sql(postgres,database,state,effect(payload))
            assert consumers[index].xack(key,'agents',message)==1
    with ThreadPoolExecutor(max_workers=len(consumers)) as pool:list(pool.map(work,range(len(consumers))))
    assert sql(postgres,database,state,'SELECT count(*),sum(completions),min(completions),max(completions) FROM jobs')==f'{count}|{count}|1|1'
    assert sql(postgres,database,state,'SELECT count(*) FROM effects')==str(count)
    expected='\n'.join(f'{index}|{payload.hex()}' for index,payload in payloads.items())
    until(lambda:sql(postgres,read_database,state,"SELECT id,encode(payload,'hex') FROM jobs ORDER BY id")==expected)
    assert sql(postgres,read_database,state,'SELECT pg_is_in_recovery()')=='t'
    assert queue.xpending(key,'agents')['pending']==0
    assert queue.xreadgroup('agents','replacement',{key:'>'},block=20)==[]
    # Retrying the publisher's lost checkpoint must not enqueue completed jobs again.
    for index,payload in payloads.items():
        assert queue.eval(enqueue,2,key,key+f':dedup:{index}',str(index),payload)==messages[index]
    assert queue.xlen(key)==count
    sql(postgres,database,state,'UPDATE outbox SET published=true')
    process.kill();process.wait(timeout=15);services('rds','--postgres-bin',str(postgres))
    assert sql(postgres,database,state,'SELECT sum(completions) FROM jobs')==str(count)
    assert sql(postgres,read_database,state,'SELECT count(*) FROM outbox WHERE published')==str(count)
    assert queue.xpending(key,'agents')['pending']==0
    remove(api)
