"""Sharded Valkey keeps stream state when its native transports migrate to TLS."""
import os
import json
import socket
import sqlite3
import ssl
from contextlib import ExitStack

import pytest
import redis

from test_elasticache import runtime
from test_elasticache_replication import ready
from test_elasticache_transport import change, pids, assert_plaintext_closed
from test_sns import client


@pytest.mark.parametrize('engine',['redis','valkey'])
@pytest.mark.parametrize('mode',['disabled','preferred','required'])
def test_cluster_tls_migration_preserves_streams_and_live_mode_changes(emulator,engine,mode):
    arguments=['--redis-server',str(runtime())]
    if engine=='valkey':
        executable=os.environ.get('AWS_MOCK_VALKEY_SERVER')
        if not executable:pytest.skip('Set AWS_MOCK_VALKEY_SERVER')
        arguments+=['--cache-runtime',executable]
    process,endpoint,state=emulator(*arguments,executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api=client(endpoint,'elasticache')
    options=dict(TransitEncryptionEnabled=True,TransitEncryptionMode=mode) if mode!='disabled' else {}
    api.create_replication_group(ReplicationGroupId='replicated',ReplicationGroupDescription='TLS stream workers',
        Engine=engine,CacheNodeType='cache.t3.micro',NumNodeGroups=2,ReplicasPerNodeGroup=1,
        AutomaticFailoverEnabled=True,SnapshotRetentionLimit=0,**options)
    group=ready(api);address=group['ConfigurationEndpoint']
    ca=str(state.with_suffix('.elasticache')/'tls'/'ca.crt')
    with ExitStack() as clients:
        def connect(tls):
            options=dict(ssl=True,ssl_ca_certs=ca) if tls else {}
            connection=redis.RedisCluster(host=address['Address'],port=address['Port'],
                socket_connect_timeout=2,socket_timeout=5,**options)
            clients.callback(connection.close)
            return connection
        source=connect(mode=='required')
        keys=['{jobs}:queue','{alpha}:queue'];entries={}
        for key in keys:
            source.xgroup_create(key,'workers',id='0',mkstream=True)
            entries[key]=source.xadd(key,{'job':'keep-pending'})
            assert source.xreadgroup('workers','lost',{key:'>'})[0][1][0][0]==entries[key]
            assert source.execute_command('WAIT',1,5000,target_nodes=source.get_node_from_key(key))==1
        original=pids(state)
        change(api,TransitEncryptionEnabled=True,TransitEncryptionMode='preferred')
        group=ready(api)
        # Initial enablement replaces plaintext gossip links through native
        # restart. Later client-mode changes keep the TLS engines running.
        if mode=='disabled':assert all(pid!=original[name] for name,pid in pids(state).items())
        else:assert pids(state)==original
        original=pids(state)
        encrypted=connect(True)
        for connection in [source,encrypted,connect(False)]:
            for key in keys:
                assert connection.xrange(key)==[(entries[key],{b'job':b'keep-pending'})]
                assert connection.xpending(key,'workers')['pending']==1
        assert pids(state)==original
        # Every gossip listener uses native mutual TLS, not just the client ports.
        with sqlite3.connect(state) as db:
            nodes=[json.loads(row[0]) for row in db.execute("SELECT document FROM elasticache_resources WHERE kind='cluster'")]
        for node in nodes:
            context=ssl.create_default_context(cafile=ca)
            directory=state.with_suffix('.elasticache')/node['Local']['Id']
            context.load_cert_chain(directory/'server.crt',directory/'server.key')
            host=node['CacheNodes'][0]['Endpoint']['Address']
            with socket.create_connection((host,node['Local']['ClusterBusPort']),timeout=3) as raw:
                with context.wrap_socket(raw,server_hostname=host) as gossip:
                    assert gossip.version().startswith('TLS')
        writer=group['NodeGroups'][0]['PrimaryEndpoint'];other=group['NodeGroups'][1]['PrimaryEndpoint']
        with redis.Redis(host=writer['Address'],port=writer['Port'],ssl=True,ssl_ca_certs=ca) as first, \
                redis.Redis(host=other['Address'],port=other['Port'],ssl=True,ssl_ca_certs=ca) as second, \
                first.pubsub() as subscription:
            subscription.subscribe('events')
            assert subscription.get_message(timeout=5)['type']=='subscribe'
            second.publish('events','across-encrypted-shards')
            assert subscription.get_message(ignore_subscribe_messages=True,timeout=5)['data']==b'across-encrypted-shards'
        connections=encrypted.execute_command('CLIENT','ID',target_nodes=redis.RedisCluster.ALL_NODES)
        change(api,TransitEncryptionMode='required');ready(api)
        assert pids(state)==original
        assert encrypted.execute_command('CLIENT','ID',target_nodes=redis.RedisCluster.ALL_NODES)==connections
        for shard in group['NodeGroups']:
            for node in shard['NodeGroupMembers']:assert_plaintext_closed(node['ReadEndpoint'])
        for key in keys:
            assert encrypted.xautoclaim(key,'workers','replacement',min_idle_time=0)[1]==[(entries[key],{b'job':b'keep-pending'})]
            assert encrypted.xack(key,'workers',entries[key])==1
        api.test_failover(ReplicationGroupId='replicated',NodeGroupId='0002');ready(api)
        for key in keys:assert encrypted.xlen(key)==1
        process.kill();process.wait(timeout=15);emulator(executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
        assert ready(api)['ConfigurationEndpoint']==address
        restored=connect(True)
        for key in keys:
            assert restored.xlen(key)==1
            assert restored.xpending(key,'workers')['pending']==0
    api.delete_replication_group(ReplicationGroupId='replicated')


def test_cluster_certificate_failure_keeps_old_data_live_and_restart_resumes_migration(emulator):
    process,endpoint,state=emulator('--redis-server',str(runtime()),executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api=client(endpoint,'elasticache')
    api.create_replication_group(ReplicationGroupId='replicated',ReplicationGroupDescription='Recover transport',
        Engine='redis',CacheNodeType='cache.t3.micro',NumNodeGroups=2,ReplicasPerNodeGroup=1,
        AutomaticFailoverEnabled=True,SnapshotRetentionLimit=0)
    group=ready(api);address=group['ConfigurationEndpoint']
    source=redis.RedisCluster(host=address['Address'],port=address['Port'],socket_timeout=5)
    try:
        for key in ['{jobs}:queue','{alpha}:queue']:
            source.xgroup_create(key,'workers',id='0',mkstream=True)
            source.xadd(key,{'job':'saved'})
            source.xreadgroup('workers','lost',{key:'>'})
            assert source.execute_command('WAIT',1,5000,target_nodes=source.get_node_from_key(key))==1
        original=pids(state)
        authority=state.with_suffix('.elasticache')/'tls'
        authority.write_text('injected certificate directory failure')
        pending=change(api,TransitEncryptionEnabled=True,TransitEncryptionMode='preferred')
        assert pending['Status']=='modifying'
        assert pids(state)==original
        for key in ['{jobs}:queue','{alpha}:queue']:assert source.xpending(key,'workers')['pending']==1
        process.kill();process.wait(timeout=15);authority.unlink()
        emulator(executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
        recovered=ready(api)
        assert recovered['ConfigurationEndpoint']==address
        with redis.RedisCluster(host=address['Address'],port=address['Port'],ssl=True,
                ssl_ca_certs=str(authority/'ca.crt'),socket_timeout=5) as encrypted:
            for key in ['{jobs}:queue','{alpha}:queue']:
                assert encrypted.xpending(key,'workers')['pending']==1
                assert encrypted.xautoclaim(key,'workers','recovered',min_idle_time=0)[1][0][1]=={b'job':b'saved'}
    finally:source.close()
    api.delete_replication_group(ReplicationGroupId='replicated')
