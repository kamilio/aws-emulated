"""Native ElastiCache notifications use SNS topics and survive restart.

https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/ElastiCacheSNS.html
https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/ECEvents.SNS.html
"""
import json

import pytest
from botocore.exceptions import ClientError

from test_elasticache import create, describe, runtime
from test_elasticache_replication import create as create_group, ready
from test_sns import client, messages, queue


def topic_queue(endpoint, name):
    sns, sqs = client(endpoint, 'sns'), client(endpoint, 'sqs')
    topic = sns.create_topic(Name=name)['TopicArn']
    url, arn = queue(sqs, name)
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=arn)
    return topic, sqs, url


def notification(sqs, url, topic, event, name):
    received = messages(sqs, url, wait=5)
    assert len(received) == 1, received
    envelope = json.loads(received[0]['Body'])
    assert envelope['Type'] == 'Notification'
    assert envelope['TopicArn'] == topic
    assert envelope['Message'] == f'ElastiCache:{event} : {name}'


def test_cluster_notification_creation_replacement_and_deletion(emulator):
    _, endpoint, _ = emulator('--redis-server', str(runtime()))
    api = client(endpoint, 'elasticache')
    first, sqs, first_url = topic_queue(endpoint, 'original')
    second, _, second_url = topic_queue(endpoint, 'replacement')
    cluster = create(api, NotificationTopicArn=first)
    assert cluster['NotificationConfiguration'] == {'TopicArn': first, 'TopicStatus': 'active'}
    notification(sqs, first_url, first, 'CacheClusterProvisioningComplete', 'cache')
    modified = api.modify_cache_cluster(CacheClusterId='cache', NotificationTopicArn=second,
                                        ApplyImmediately=True)['CacheCluster']
    assert modified['NotificationConfiguration'] == {'TopicArn': second, 'TopicStatus': 'active'}
    assert describe(api)['NotificationConfiguration'] == modified['NotificationConfiguration']
    api.delete_cache_cluster(CacheClusterId='cache')
    notification(sqs, second_url, second, 'DeleteCacheClusterComplete', 'cache')
    assert messages(sqs, first_url, wait=1) == []


@pytest.mark.parametrize('status', ['inactive', 'active'])
def test_cluster_notification_status_and_delivery_persist(emulator, status):
    process, endpoint, _ = emulator('--redis-server', str(runtime()))
    api = client(endpoint, 'elasticache')
    topic, sqs, url = topic_queue(endpoint, 'persistent')
    create(api)
    attached = api.modify_cache_cluster(CacheClusterId='cache', NotificationTopicArn=topic,
                                       ApplyImmediately=True)['CacheCluster']
    assert attached['NotificationConfiguration'] == {'TopicArn': topic, 'TopicStatus': 'active'}
    api.modify_cache_cluster(CacheClusterId='cache', NotificationTopicStatus='inactive', ApplyImmediately=True)
    if status == 'active':
        api.modify_cache_cluster(CacheClusterId='cache', NotificationTopicStatus='active', ApplyImmediately=True)
    expected = {'TopicArn': topic, 'TopicStatus': status}
    assert describe(api)['NotificationConfiguration'] == expected
    assert messages(sqs, url, wait=1) == []
    process.terminate()
    process.wait(timeout=20)
    emulator()
    assert describe(api)['NotificationConfiguration'] == expected
    api.delete_cache_cluster(CacheClusterId='cache')
    if status == 'active':
        notification(sqs, url, topic, 'DeleteCacheClusterComplete', 'cache')
    else:
        assert messages(sqs, url, wait=1) == []


def test_replication_group_notifications_propagate_to_members_and_persist(emulator):
    process, endpoint, _ = emulator('--redis-server', str(runtime()))
    api = client(endpoint, 'elasticache')
    sns = client(endpoint, 'sns')
    first = sns.create_topic(Name='group-original')['TopicArn']
    second = sns.create_topic(Name='group-replacement')['TopicArn']
    create_group(api, NotificationTopicArn=first, NumCacheClusters=2)
    members = ready(api)['MemberClusters']
    assert len(members) == 2
    for name in members:
        assert describe(api, name)['NotificationConfiguration'] == {'TopicArn': first, 'TopicStatus': 'active'}
    for changes, expected in [
        ({'NotificationTopicStatus': 'inactive'}, {'TopicArn': first, 'TopicStatus': 'inactive'}),
        ({'NotificationTopicArn': second, 'NotificationTopicStatus': 'active'},
         {'TopicArn': second, 'TopicStatus': 'active'}),
    ]:
        api.modify_replication_group(ReplicationGroupId='replicated', ApplyImmediately=True, **changes)
        ready(api)
        for name in members:
            assert describe(api, name)['NotificationConfiguration'] == expected
    process.terminate()
    process.wait(timeout=20)
    emulator()
    ready(api)
    for name in members:
        assert describe(api, name)['NotificationConfiguration'] == {'TopicArn': second, 'TopicStatus': 'active'}
    api.delete_replication_group(ReplicationGroupId='replicated')


@pytest.mark.parametrize('group', [False, True], ids=['cluster', 'replication-group'])
def test_invalid_notification_configuration_is_atomic(emulator, group):
    _, endpoint, _ = emulator('--redis-server', str(runtime()))
    api, sns = client(endpoint, 'elasticache'), client(endpoint, 'sns')
    topic = sns.create_topic(Name='valid')['TopicArn']
    foreign_account = client(endpoint, 'sns', account='111222333444').create_topic(Name='foreign')['TopicArn']
    foreign_region = client(endpoint, 'sns', region='eu-west-1').create_topic(Name='foreign')['TopicArn']
    invalid_topics = ['not-an-arn', topic.replace(':sns:', ':sqs:'), foreign_account,
                      foreign_region, topic.rsplit(':', 1)[0] + ':missing']
    factory = create_group if group else create
    for arn in invalid_topics:
        with pytest.raises(ClientError, match='InvalidParameterValue'):
            factory(api, NotificationTopicArn=arn)
        assert api.describe_cache_clusters()['CacheClusters'] == []
        assert api.describe_replication_groups()['ReplicationGroups'] == []
    factory(api, NotificationTopicArn=topic)
    names = ready(api)['MemberClusters'] if group else ['cache']
    before = {name: describe(api, name)['NotificationConfiguration'] for name in names}
    events = api.describe_events()['Events']
    modify = api.modify_replication_group if group else api.modify_cache_cluster
    identifier = {'ReplicationGroupId': 'replicated'} if group else {'CacheClusterId': 'cache'}
    for changes in [*[{'NotificationTopicArn': arn} for arn in invalid_topics],
                    {'NotificationTopicStatus': 'enabled'}, {'NotificationTopicStatus': 'ACTIVE'}]:
        with pytest.raises(ClientError, match='InvalidParameterValue'):
            modify(**identifier, ApplyImmediately=True, **changes)
        assert {name: describe(api, name)['NotificationConfiguration'] for name in names} == before
        assert api.describe_events()['Events'] == events
    if group:
        api.delete_replication_group(ReplicationGroupId='replicated')
    else:
        api.delete_cache_cluster(CacheClusterId='cache')


def test_reboot_snapshot_and_deleted_topic(emulator):
    from test_elasticache_snapshots import snapshot

    _, endpoint, _ = emulator('--redis-server', str(runtime()))
    api = client(endpoint, 'elasticache')
    topic, sqs, url = topic_queue(endpoint, 'maintenance')
    create(api, NotificationTopicArn=topic)
    notification(sqs, url, topic, 'CacheClusterProvisioningComplete', 'cache')
    api.reboot_cache_cluster(CacheClusterId='cache', CacheNodeIdsToReboot=['0001'])
    notification(sqs, url, topic, 'CacheNodesRebooted', 'cache')
    api.create_snapshot(CacheClusterId='cache', SnapshotName='manual')
    snapshot(api, 'manual')
    notification(sqs, url, topic, 'SnapshotComplete', 'cache')
    client(endpoint, 'sns').delete_topic(TopicArn=topic)
    api.delete_cache_cluster(CacheClusterId='cache')
    assert api.describe_cache_clusters()['CacheClusters'] == []


def test_parameter_change_and_resizing(emulator):
    _, endpoint, _ = emulator('--redis-server', str(runtime()))
    api = client(endpoint, 'elasticache')
    topic, sqs, url = topic_queue(endpoint, 'changes')
    api.create_cache_parameter_group(CacheParameterGroupName='app', CacheParameterGroupFamily='redis7',
                                     Description='Application cache')
    create(api, NotificationTopicArn=topic, CacheParameterGroupName='app')
    notification(sqs, url, topic, 'CacheClusterProvisioningComplete', 'cache')
    api.modify_cache_parameter_group(CacheParameterGroupName='app',
                                     ParameterNameValues=[{'ParameterName': 'timeout', 'ParameterValue': '39'}])
    notification(sqs, url, topic, 'CacheClusterParametersChanged', 'cache')
    api.modify_cache_cluster(CacheClusterId='cache', CacheNodeType='cache.t3.small', ApplyImmediately=True)
    notification(sqs, url, topic, 'CacheClusterScalingComplete', 'cache')


@pytest.mark.parametrize('sharded', [False, True])
def test_replica_promotion_emits_completion_once(emulator, sharded):
    from test_elasticache_replication import primary

    _, endpoint, _ = emulator('--redis-server', str(runtime()))
    api = client(endpoint, 'elasticache')
    topic, sqs, url = topic_queue(endpoint, 'promotion')
    if sharded:
        api.create_replication_group(ReplicationGroupId='replicated', ReplicationGroupDescription='Shards',
                                     Engine='redis', CacheNodeType='cache.t3.micro', NumNodeGroups=2,
                                     ReplicasPerNodeGroup=1, AutomaticFailoverEnabled=True,
                                     NotificationTopicArn=topic)
    else:
        create_group(api, NotificationTopicArn=topic, NumCacheClusters=2)
    group = ready(api)
    initial = [json.loads(m['Body'])['Message'] for m in messages(sqs, url, count=len(group['MemberClusters']) + 1)]
    assert sorted(initial) == sorted([
        'ElastiCache:CreateReplicationGroupComplete : replicated',
        *[f'ElastiCache:CacheClusterProvisioningComplete : {name}' for name in group['MemberClusters']],
    ])
    api.test_failover(ReplicationGroupId='replicated', NodeGroupId='0001')
    ready(api, previous=primary(group))
    events = [json.loads(m['Body'])['Message'] for m in messages(sqs, url, count=10, wait=2)]
    assert events.count('ElastiCache:FailoverComplete : replicated') == 1


def test_failed_delete_rolls_back_notification_before_retry(emulator):
    import sqlite3
    import time

    _, endpoint, database = emulator('--redis-server', str(runtime()))
    api = client(endpoint, 'elasticache')
    topic, sqs, url = topic_queue(endpoint, 'transaction')
    create(api, NotificationTopicArn=topic)
    notification(sqs, url, topic, 'CacheClusterProvisioningComplete', 'cache')
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TRIGGER reject_delete BEFORE DELETE ON elasticache_resources
                      WHEN OLD.kind='cluster' BEGIN SELECT RAISE(ABORT, 'deletion interrupted'); END""")
    with pytest.raises(ClientError):
        api.delete_cache_cluster(CacheClusterId='cache')
    # Cache API calls also retry pending deletions, so inspect the committed state directly.
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT json_extract(document, '$.CacheClusterStatus') FROM elasticache_resources WHERE kind='cluster'").fetchone() == ('deleting',)
        assert db.execute("SELECT COUNT(*) FROM sns_deliveries").fetchone() == (0,)
    assert messages(sqs, url, wait=1) == []
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_delete')
    deadline = time.monotonic() + 10
    while api.describe_cache_clusters()['CacheClusters']:
        assert time.monotonic() < deadline
        time.sleep(.1)
    notification(sqs, url, topic, 'DeleteCacheClusterComplete', 'cache')
