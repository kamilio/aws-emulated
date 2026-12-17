"""Storage policy simulation preserves Logs access; SQLite has no tier billing."""
import concurrent.futures
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from test_logs import client, messages, setup


def test_storage_tier_transitions_preserve_events_retention_and_restart(emulator):
    process,address,_=emulator();api=client(address)
    assert api.get_storage_tier_policy().get('storageTier')=='STANDARD'
    assert 'lastUpdatedTime' not in api.get_storage_tier_policy()
    setup(api,'before')
    timestamp=int(time.time()*1000)
    api.put_log_events(logGroupName='before',logStreamName='app',logEvents=[{'timestamp':timestamp,'message':'before policy'}])
    api.put_retention_policy(logGroupName='before',retentionInDays=7)
    old=api.describe_log_groups(logGroupNamePrefix='before')['logGroups'][0]
    for tier in ['INTELLIGENT_TIERING','STANDARD','INTELLIGENT_TIERING']:
        started=int(time.time()*1000)
        changed=api.put_storage_tier_policy(storageTier=tier)
        assert changed['storageTier']==tier and started<=changed['lastUpdatedTime']<=int(time.time()*1000)
        saved=api.get_storage_tier_policy()
        assert saved['storageTier']==tier and saved['lastUpdatedTime']==changed['lastUpdatedTime']
        assert messages(api.get_log_events(logGroupName='before',logStreamName='app',startFromHead=True))==['before policy']
        current=api.describe_log_groups(logGroupNamePrefix='before')['logGroups'][0]
        assert current==old
    setup(api,'after')
    api.put_log_events(logGroupName='after',logStreamName='app',logEvents=[{'timestamp':timestamp,'message':'after policy'}])
    assert api.describe_log_groups(logGroupNamePrefix='after')['logGroups'][0]['logGroupClass']=='STANDARD'
    assert messages(api.filter_log_events(logGroupName='after'))==['after policy']
    process.kill();process.wait(timeout=10);emulator()
    restored=api.get_storage_tier_policy()
    assert restored['storageTier']==saved['storageTier'] and restored['lastUpdatedTime']==saved['lastUpdatedTime']
    assert messages(api.get_log_events(logGroupName='before',logStreamName='app',startFromHead=True))==['before policy']
    assert messages(api.get_log_events(logGroupName='after',logStreamName='app',startFromHead=True))==['after policy']
    api.delete_log_group(logGroupName='before');api.delete_log_group(logGroupName='after')
    assert api.get_storage_tier_policy()['lastUpdatedTime']==saved['lastUpdatedTime']


def test_storage_tier_scope_validation_and_transaction_rollback(emulator):
    _,address,database=emulator();api=client(address)
    saved=api.put_storage_tier_policy(storageTier='INTELLIGENT_TIERING')
    for other in [client(address,account='111111111111'),client(address,region='us-west-2')]:
        assert other.get_storage_tier_policy()['storageTier']=='STANDARD'
        assert 'lastUpdatedTime' not in other.get_storage_tier_policy()
        other.put_storage_tier_policy(storageTier='STANDARD')
        assert api.get_storage_tier_policy()['storageTier']=='INTELLIGENT_TIERING'
    for request in [{},{'storageTier':'standard'},{'storageTier':'INFREQUENT_ACCESS'},{'storageTier':''}]:
        with pytest.raises(ClientError,match='InvalidParameterException'):api.put_storage_tier_policy(**request)
    assert api.get_storage_tier_policy()['lastUpdatedTime']==saved['lastUpdatedTime']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_tier BEFORE UPDATE ON logs_storage_tier_policies BEGIN SELECT RAISE(ABORT,'policy storage failure'); END")
    with pytest.raises(ClientError):api.put_storage_tier_policy(storageTier='STANDARD')
    restored=api.get_storage_tier_policy()
    assert restored['storageTier']=='INTELLIGENT_TIERING' and restored['lastUpdatedTime']==saved['lastUpdatedTime']
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM logs_storage_tier_policies').fetchone()[0]==3
        db.execute('DROP TRIGGER reject_tier')
    assert api.put_storage_tier_policy(storageTier='STANDARD')['storageTier']=='STANDARD'


def test_storage_tier_concurrent_changes_leave_a_complete_policy(emulator):
    _,address,_=emulator();api=client(address)
    def update(n):return api.put_storage_tier_policy(storageTier='STANDARD' if n%2 else 'INTELLIGENT_TIERING')
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as workers:
        updates=list(workers.map(update,range(24)))
    saved=api.get_storage_tier_policy()
    assert any(saved['storageTier']==value['storageTier'] and saved['lastUpdatedTime']==value['lastUpdatedTime'] for value in updates)
