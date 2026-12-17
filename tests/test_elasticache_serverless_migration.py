"""A self-managed native cluster migrates through the serverless TLS endpoint."""
import os
import json
import sqlite3
import socket
import subprocess
import time
from pathlib import Path

import pytest
from botocore.exceptions import ClientError
from test_elasticache import runtime
from test_elasticache_tls import connect, command
from test_elasticache_optional_auth import frame, reply
from test_elasticache_serverless import ready
from test_sns import client


@pytest.fixture(params=["valkey","redis"])
def source(tmp_path,request):
    executable=os.environ.get('AWS_MOCK_VALKEY_SERVER') if request.param=="valkey" else str(runtime())
    if not executable:pytest.skip('Set AWS_MOCK_VALKEY_SERVER to native Valkey 8.1')
    directory=tmp_path/'source';directory.mkdir()
    sockets=[socket.socket() for _ in range(2)]
    for sock in sockets:sock.bind(('127.0.0.1',0))
    port,bus=[sock.getsockname()[1] for sock in sockets]
    for sock in sockets:sock.close()
    log=(directory/'log').open('wb')
    process=subprocess.Popen([executable,'--bind','127.0.0.1','--port',str(port),'--cluster-enabled','yes','--cluster-port',str(bus),'--cluster-announce-ip','127.0.0.1','--cluster-config-file',str(directory/'nodes.conf'),'--dir',str(directory),'--save','','--appendonly','yes','--appendfsync','always','--protected-mode','no','--repl-diskless-sync-delay','0'],stdout=log,stderr=log)
    endpoint={'Address':'127.0.0.1','Port':port}
    def call(*args):
        with socket.create_connection(('127.0.0.1',port),timeout=5) as sock, sock.makefile('rb') as reader:
            sock.sendall(frame(*args));return reply(reader)
    try:
        deadline=time.monotonic()+10
        while True:
            try:
                if call('PING')==b'+PONG':break
            except OSError:pass
            assert time.monotonic()<deadline
            time.sleep(.05)
        assert call('CLUSTER','ADDSLOTSRANGE','0','16383')==b'+OK'
        while b'cluster_state:ok' not in call('CLUSTER','INFO'):
            assert time.monotonic()<deadline;time.sleep(.05)
        call.process=process
        yield endpoint,call
    finally:
        process.terminate();process.wait(timeout=10);log.close()


def setup(emulator):
    cryptfs=os.environ.get('AWS_MOCK_CACHE_CRYPTFS');valkey=os.environ.get('AWS_MOCK_VALKEY_SERVER')
    if not cryptfs or not valkey:pytest.skip('Install native Valkey and gocryptfs')
    process,endpoint,database=emulator('--redis-server',str(runtime()),'--cache-runtime',valkey,'--cache-cryptfs',cryptfs)
    api=client(endpoint,'elasticache');api.create_serverless_cache(ServerlessCacheName='target',Engine='valkey')
    doc=ready(api,'target');ca=database.with_suffix('.elasticache')/'tls'/'ca.crt'
    def call(*args):
        with connect(doc['Endpoint'],ca) as conn,conn.makefile('rb') as reader:
            conn.sendall(frame(*args));return reply(reader)
    return process,api,database,doc,call


def test_native_serverless_prepare_pause_restart_streams_cutover(emulator,source):
    endpoint,original=source
    process,api,database,doc,call=setup(emulator)
    original('SET','value','before');original('SET','expires','ttl','PX','120000')
    entry=original('XADD','events','*','value','before')
    original('XGROUP','CREATE','events','workers','0');original('XREADGROUP','GROUP','workers','consumer','STREAMS','events','>')
    result=api.prepare_migration(ServerlessCacheName='target',CustomerNodeEndpointList=[endpoint])['ServerlessCache']
    assert result['Migration']['Status']=='ready-to-sync' and result['Migration']['MigrationEndpoint']==doc['Endpoint']
    assert call('GET','value')==b'before'
    ca=database.with_suffix('.elasticache')/'tls'/'ca.crt'
    with connect(doc['Endpoint'],ca) as sub,sub.makefile('rb') as reader:
        sub.sendall(frame('SSUBSCRIBE','channel'))
        assert reply(reader)==[b'ssubscribe',b'channel',b':1']
        assert original('SPUBLISH','channel','prepared')==b':1'
        assert reply(reader)==[b'smessage',b'channel',b'prepared']
    assert call('SET','value','prepared')==b'+OK' and original('GET','value')==b'prepared'
    with pytest.raises(ClientError,match='InvalidServerlessCacheStateFault'):api.stop_migration(ServerlessCacheName='target')
    with pytest.raises(ClientError,match='InvalidParameterValue'):api.complete_migration(ServerlessCacheName='target')
    api.start_migration(ServerlessCacheName='target')
    # Wait for the actual native replica, not only the migration API status.
    deadline=time.monotonic()+20
    while b'state=online' not in original('INFO','replication'):
        assert time.monotonic()<deadline;time.sleep(.05)
    api.stop_migration(ServerlessCacheName='target')
    assert call('SET','paused','source')==b'+OK' and original('GET','paused')==b'source'
    with sqlite3.connect(database) as db:
        group=json.loads(db.execute("SELECT document FROM elasticache_resources WHERE kind='replicationgroup'").fetchone()[0])
    stage=group['Local']['ServerlessMigration']['Staging']['CacheNodes'][0]['Endpoint']
    with socket.create_connection((stage['Address'],stage['Port']),timeout=5) as conn,conn.makefile('rb') as reader:
        conn.sendall(frame('GET','paused'));assert reply(reader) is None
    with pytest.raises(ClientError,match='InvalidParameterValue'):api.start_migration(ServerlessCacheName='target')
    process.kill();process.wait(timeout=15);restarted,_,_=emulator()
    assert call('GET','paused')==b'source'
    api.start_migration(ServerlessCacheName='target',ClearTargetCacheData=True)
    assert call('XADD','events','*','value','during')
    restarted.kill();restarted.wait(timeout=15);restarted,_,_=emulator()
    api.complete_migration(ServerlessCacheName='target');result=ready(api,'target')
    assert 'Migration' not in result and result['Endpoint']==doc['Endpoint']
    assert call('GET','value')==b'prepared' and call('GET','paused')==b'source'
    assert 0<int(call('PTTL','expires')[1:])<=120000
    assert call('XPENDING','events','workers')[0]==b':1'
    assert call('XACK','events','workers',entry.decode())==b':1'
    assert original('XPENDING','events','workers')[0]==b':1'
    assert call('SET','target-only','yes')==b'+OK' and original('GET','target-only') is None
    assert original('SET','unpaused','yes')==b'+OK'
    events=api.describe_events(SourceType='serverless-cache',SourceIdentifier='target')['Events']
    assert any('Successfully stopped data sync' in event['Message'] for event in events)
    assert any('Successfully completed the migration' in event['Message'] for event in events)
    restarted.kill();restarted.wait(timeout=15);emulator();ready(api,'target')
    assert call('GET','target-only')==b'yes'
    api.delete_serverless_cache(ServerlessCacheName='target')


def test_serverless_migration_auto_cutover_and_empty_stop_require_clear(emulator,source):
    endpoint,original=source
    _,api,_,_,call=setup(emulator)
    api.prepare_migration(ServerlessCacheName='target',CustomerNodeEndpointList=[endpoint])
    api.start_migration(ServerlessCacheName='target')
    api.stop_migration(ServerlessCacheName='target')
    with pytest.raises(ClientError,match='InvalidParameterValue'):
        api.start_migration(ServerlessCacheName='target')
    original('SET','automatic','retained')
    api.start_migration(ServerlessCacheName='target',AutoCutover=True,ClearTargetCacheData=True)
    ready(api,'target')
    assert call('GET','automatic')==b'retained'
    # A completed migration removes its journal and can be prepared again.
    assert call('FLUSHALL')==b'+OK'
    api.prepare_migration(ServerlessCacheName='target',CustomerNodeEndpointList=[endpoint])
    api.complete_migration(ServerlessCacheName='target',Force=True)
    ready(api,'target')
    assert call('GET','automatic') is None


def test_serverless_migration_invalid_scope_and_lifecycle(emulator,source):
    endpoint,_=source
    _,api,_,_,call=setup(emulator)
    with pytest.raises(ClientError,match='ServerlessCacheNotUnderMigrationFault'):
        api.stop_migration(ServerlessCacheName='target')
    for source_endpoint in [dict(Address='192.0.2.1',Port=6379),dict(Address='localhost',Port=6379)]:
        with pytest.raises(ClientError):
            api.prepare_migration(ServerlessCacheName='target',CustomerNodeEndpointList=[source_endpoint])
    with pytest.raises(ClientError,match='Source TLS'):
        api.prepare_migration(ServerlessCacheName='target',CustomerNodeEndpointList=[endpoint],SourceTlsConfiguration={'SourceTlsMode':'verify-ca'})
    assert call('SET','existing','retained')==b'+OK'
    with pytest.raises(ClientError,match='no keys'):
        api.prepare_migration(ServerlessCacheName='target',CustomerNodeEndpointList=[endpoint])
    assert call('GET','existing')==b'retained';call('DEL','existing')
    api.prepare_migration(ServerlessCacheName='target',CustomerNodeEndpointList=[endpoint])
    with pytest.raises(ClientError,match='ServerlessCacheAlreadyUnderMigrationFault'):
        api.prepare_migration(ServerlessCacheName='target',CustomerNodeEndpointList=[endpoint])
    with pytest.raises(ClientError,match='InvalidServerlessCacheStateFault'):
        api.delete_serverless_cache(ServerlessCacheName='target')
    with pytest.raises(ClientError,match='InvalidServerlessCacheStateFault'):
        api.modify_serverless_cache(ServerlessCacheName='target',Description='blocked')
    api.complete_migration(ServerlessCacheName='target',Force=True);ready(api,'target')


def test_serverless_migration_source_loss_force_retains_last_native_sync(emulator,source):
    endpoint,original=source
    _,api,_,_,call=setup(emulator)
    original('SET','retained','native')
    api.prepare_migration(ServerlessCacheName='target',CustomerNodeEndpointList=[endpoint])
    api.start_migration(ServerlessCacheName='target')
    deadline=time.monotonic()+20
    while b'state=online' not in original('INFO','replication'):
        assert time.monotonic()<deadline;time.sleep(.05)
    original.process.terminate();original.process.wait(timeout=10)
    # Reconciliation records a permanent error, but unrelated cache descriptions work.
    api.describe_serverless_caches()
    with pytest.raises(ClientError):api.complete_migration(ServerlessCacheName='target')
    api.complete_migration(ServerlessCacheName='target',Force=True);ready(api,'target')
    assert call('GET','retained')==b'native'


def test_serverless_migration_rejects_sources_without_write_only_pause(emulator):
    import threading
    _,api,_,_,_=setup(emulator)
    for version in ['4.0.14','6.0.20']:
        observed=[]
        with socket.socket() as listener:
            listener.bind(('127.0.0.1',0));listener.listen();listener.settimeout(10)
            def respond():
                with listener.accept()[0] as conn,conn.makefile('rb') as reader:
                    observed.append(reply(reader))
                    data=f'redis_version:{version}\r\n'.encode()
                    conn.sendall(b'$'+str(len(data)).encode()+b'\r\n'+data+b'\r\n')
            thread=threading.Thread(target=respond);thread.start()
            try:
                with pytest.raises(ClientError,match='requires Redis 6.2 or newer'):
                    api.prepare_migration(ServerlessCacheName='target',CustomerNodeEndpointList=[{'Address':'127.0.0.1','Port':listener.getsockname()[1]}])
            finally:thread.join(timeout=12)
            assert not thread.is_alive() and observed==[[b'INFO',b'server']]
        assert 'Migration' not in ready(api,'target')


def test_serverless_cutover_recovers_after_target_replacement_is_journaled(emulator,source):
    from concurrent.futures import ThreadPoolExecutor
    from botocore.exceptions import BotoCoreError
    endpoint,original=source
    process,api,database,_,call=setup(emulator)
    original('SET','cutover-recovery','durable')
    api.prepare_migration(ServerlessCacheName='target',CustomerNodeEndpointList=[endpoint])
    api.start_migration(ServerlessCacheName='target')
    with ThreadPoolExecutor(max_workers=1) as executor:
        completion=executor.submit(api.complete_migration,ServerlessCacheName='target')
        deadline=time.monotonic()+20
        with sqlite3.connect(database) as db:
            while True:
                group=json.loads(db.execute("SELECT document FROM elasticache_resources WHERE kind='replicationgroup'").fetchone()[0])
                if group['Local'].get('ServerlessMigration',{}).get('Phase')=='restoring':
                    process.kill();process.wait(timeout=15);break
                assert time.monotonic()<deadline,group['Status']
                time.sleep(.002)
        try:completion.result(timeout=10)
        except (BotoCoreError,ClientError):pass
    emulator();ready(api,'target')
    assert call('GET','cutover-recovery')==b'durable'
    assert call('SET','recovered','yes')==b'+OK'
