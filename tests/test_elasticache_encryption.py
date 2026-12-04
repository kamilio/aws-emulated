import os
from pathlib import Path

import pytest
from botocore.exceptions import ClientError
from test_elasticache import runtime, redis
from test_elasticache_replication import create, ready
from test_elasticache_snapshots import snapshot
from test_elasticache_tls import connect, command, TOKEN
from test_sns import client


def encrypted(emulator):
    binary = os.environ.get('AWS_MOCK_CACHE_CRYPTFS')
    if not binary:
        pytest.skip('Set AWS_MOCK_CACHE_CRYPTFS; gocryptfs, fusermount and /dev/fuse are required')
    process, endpoint, database = emulator('--redis-server', str(runtime()), '--cache-cryptfs', str(Path(binary).resolve()))
    return process, client(endpoint,'elasticache'), database


def test_encrypted_aof_snapshots_copies_final_backup_and_crash_recovery(emulator):
    process,api,database=encrypted(emulator)
    create(api,NumCacheClusters=2,TransitEncryptionEnabled=True,AuthToken=TOKEN,AtRestEncryptionEnabled=True)
    group=ready(api); assert group['AtRestEncryptionEnabled']
    writer=group['NodeGroups'][0]['PrimaryEndpoint']
    ca=database.with_suffix('.elasticache')/'tls'/'ca.crt'
    payload=b'cache-plaintext-must-not-reach-disk-492e5bbd'*100
    with connect(writer,ca) as connection:
        assert command(connection,'AUTH',TOKEN)==b'+OK'
        assert command(connection,'SET','private-data',payload)==b'+OK'
        assert command(connection,'WAIT','1','5000')==b':1'
    api.create_snapshot(ReplicationGroupId='replicated',SnapshotName='backup');snapshot(api,'backup')
    api.copy_snapshot(SourceSnapshotName='backup',TargetSnapshotName='copy');snapshot(api,'copy')
    ciphertext=database.with_suffix('.elasticache-cipher')
    assert ciphertext.is_dir()
    for path in ciphertext.rglob('*'):
        if path.is_file(): assert payload not in path.read_bytes()
    assert payload not in database.read_bytes()
    key=database.with_suffix('.elasticache-key')
    assert key.stat().st_mode & 0o777 == 0o600
    process.kill();process.wait(timeout=15);emulator()
    group=ready(api)
    assert group['NodeGroups'][0]['PrimaryEndpoint']==writer
    with connect(writer,ca) as connection:
        assert command(connection,'AUTH',TOKEN)==b'+OK'
        assert command(connection,'GET','private-data')==payload
    api.delete_replication_group(ReplicationGroupId='replicated',FinalSnapshotIdentifier='final')
    snapshot(api,'final')
    for source in ['backup','copy','final']:
        cache=api.create_cache_cluster(CacheClusterId='restored',Engine='redis',EngineVersion='7.0',CacheNodeType='cache.t3.micro',NumCacheNodes=1,SnapshotName=source)['CacheCluster']
        assert redis(cache['CacheNodes'][0]['Endpoint'],'GET','private-data')==payload
        api.delete_cache_cluster(CacheClusterId='restored')
        api.delete_snapshot(SnapshotName=source)


def test_encrypted_cache_missing_key_fails_without_overwriting_data(emulator):
    process,api,database=encrypted(emulator)
    create(api,NumCacheClusters=1,AutomaticFailoverEnabled=False,MultiAZEnabled=False,AtRestEncryptionEnabled=True)
    node=ready(api)['NodeGroups'][0]['PrimaryEndpoint']
    assert redis(node,'SET','durable','preserve')==b'OK'
    process.terminate();process.wait(timeout=20)
    key=database.with_suffix('.elasticache-key');saved=key.with_suffix('.saved-key');key.rename(saved)
    try:
        with pytest.raises(AssertionError,match='key is missing'):
            emulator()
        assert not key.exists()
    finally:
        saved.rename(key)
    emulator()
    assert redis(node,'GET','durable')==b'preserve'
    api.delete_replication_group(ReplicationGroupId='replicated')
