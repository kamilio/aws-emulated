"""Native RDS lifecycle events reach SNS and SQS through durable subscriptions."""
import json
import os
import sqlite3
import time

import pytest

from test_discovered_logs import services
from test_rds import client, error
from test_rds_instances import postgres
from test_sns import queue, messages


def topic(sns, name='database-events'):
    arn = sns.create_topic(Name=name)['TopicArn']
    sns.set_topic_attributes(TopicArn=arn, AttributeName='Policy', AttributeValue=json.dumps({
        'Version':'2012-10-17', 'Statement':[{'Effect':'Allow', 'Principal':{'Service':'rds.amazonaws.com'},
        'Action':'sns:Publish', 'Resource':arn}]}))
    return arn


def test_subscription_catalog_validation_pagination_tags_and_restart(emulator):
    process, endpoint, _ = emulator()
    api, sns = client(endpoint), client(endpoint, 'sns')
    target = topic(sns)
    doc = api.create_event_subscription(SubscriptionName='application', SnsTopicArn=target,
        SourceType='db-instance', EventCategories=['creation'], Enabled=False,
        Tags=[dict(Key='Owner', Value='local')])['EventSubscription']
    assert doc['CustomerAwsId'] == '000000000000'
    assert doc['CustSubscriptionId'] == 'application' and doc['Status'] == 'active'
    assert doc['Enabled'] is False and doc['EventCategoriesList'] == ['creation']
    assert doc.get('SourceIdsList', []) == []
    assert api.list_tags_for_resource(ResourceName=doc['EventSubscriptionArn'])['TagList'] == [dict(Key='Owner', Value='local')]
    error('SubscriptionAlreadyExist', api.create_event_subscription, SubscriptionName='application', SnsTopicArn=target)
    error('SNSTopicArnNotFound', api.create_event_subscription, SubscriptionName='missing-topic', SnsTopicArn=target+'-absent')
    error('SNSInvalidTopic', api.create_event_subscription, SubscriptionName='fifo', SnsTopicArn=target+'.fifo')
    error('SubscriptionCategoryNotFound', api.modify_event_subscription, SubscriptionName='application', EventCategories=['imaginary'])
    error('InvalidParameterCombination', api.create_event_subscription, SubscriptionName='no-source-type', SnsTopicArn=target, SourceIds=['missing'])
    error('SourceNotFound', api.create_event_subscription, SubscriptionName='missing-source', SnsTopicArn=target, SourceType='db-instance', SourceIds=['missing'])
    api.modify_event_subscription(SubscriptionName='application', Enabled=True, EventCategories=['notification'])
    for i in range(20):
        api.create_event_subscription(SubscriptionName=f'other-{i:02}', SnsTopicArn=target, Enabled=False)
    first = api.describe_event_subscriptions(MaxRecords=20)
    assert len(first['EventSubscriptionsList']) == 20
    second = api.describe_event_subscriptions(MaxRecords=20, Marker=first['Marker'])
    assert len(second['EventSubscriptionsList']) == 1 and 'Marker' not in second
    assert len({d['CustSubscriptionId'] for d in first['EventSubscriptionsList']+second['EventSubscriptionsList']}) == 21
    assert client(endpoint, region='eu-west-1').describe_event_subscriptions()['EventSubscriptionsList'] == []
    process.terminate(); process.wait(timeout=30)
    emulator()
    saved = api.describe_event_subscriptions(SubscriptionName='application')['EventSubscriptionsList'][0]
    assert saved['Enabled'] is True and saved['EventCategoriesList'] == ['notification']
    assert api.delete_event_subscription(SubscriptionName='application')['EventSubscription']['Status'] == 'deleting'
    error('SubscriptionNotFound', api.describe_event_subscriptions, SubscriptionName='application')


def drain(sqs, url, count):
    result = []
    deadline = time.monotonic()+15
    while len(result)<count and time.monotonic()<deadline:
        result += messages(sqs, url, wait=1)
    assert len(result) == count, result
    return [json.loads(json.loads(item['Body'])['Message']) for item in result]


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')
def test_native_sns_sqs_filters_source_changes_and_durable_retry(emulator, postgres):
    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api, sns, sqs = client(endpoint), client(endpoint, 'sns'), client(endpoint, 'sqs')
    target = topic(sns)
    url, arn = queue(sqs, 'rds-event-queue')
    sns.subscribe(TopicArn=target, Protocol='sqs', Endpoint=arn)
    api.create_db_instance(DBInstanceIdentifier='application', DBInstanceClass='db.t3.micro', Engine='postgres',
        MasterUsername='developer', MasterUserPassword='local-password', DBName='app', AllocatedStorage=20, BackupRetentionPeriod=0)
    sub = api.create_event_subscription(SubscriptionName='application', SnsTopicArn=target,
        SourceType='db-instance', EventCategories=['notification'], SourceIds=['application'])['EventSubscription']
    assert sub['SourceIdsList'] == ['application']
    assert messages(sqs,url,wait=1) == []  # Existing event history isn't replayed.
    added = api.add_source_identifier_to_subscription(SubscriptionName='application', SourceIdentifier='application')['EventSubscription']
    assert added['SourceIdsList'] == ['application']
    error('SourceNotFound', api.add_source_identifier_to_subscription, SubscriptionName='application', SourceIdentifier='missing')
    error('SourceNotFound', api.remove_source_identifier_from_subscription, SubscriptionName='application', SourceIdentifier='missing')
    api.stop_db_instance(DBInstanceIdentifier='application')
    received = drain(sqs,url,2)
    assert {item['Event Message'] for item in received} == {'db-instance application stopping','DB instance stopped.'}
    assert all(item['Event Source']=='db-instance' and item['Source ID']=='application' and item['Event Categories']==['notification'] for item in received)
    for _ in range(3): api.describe_db_instances()
    assert messages(sqs,url,wait=1) == []
    api.modify_event_subscription(SubscriptionName='application', Enabled=False)
    api.start_db_instance(DBInstanceIdentifier='application')
    assert messages(sqs,url,wait=1) == []
    api.modify_event_subscription(SubscriptionName='application', Enabled=True, EventCategories=['creation'])
    api.stop_db_instance(DBInstanceIdentifier='application')
    assert messages(sqs,url,wait=1) == []
    api.remove_source_identifier_from_subscription(SubscriptionName='application', SourceIdentifier='application')
    api.modify_event_subscription(SubscriptionName='application', EventCategories=['notification'])
    # Simulate local SNS topic outage after validation. Events stay queued across restart.
    sns.delete_topic(TopicArn=target)
    api.start_db_instance(DBInstanceIdentifier='application')
    deadline=time.monotonic()+5
    while True:
        with sqlite3.connect(state) as db:
            pending=db.execute('SELECT count(*),max(attempts) FROM rds_event_deliveries').fetchone()
        if pending[0]==2 and pending[1]>0: break
        assert time.monotonic()<deadline
        time.sleep(.1)
    process.terminate(); process.wait(timeout=30)
    emulator('--postgres-bin', str(postgres))
    assert api.describe_event_subscriptions(SubscriptionName='application')['EventSubscriptionsList'][0]['SourceIdsList'] == []
    assert topic(sns)==target
    sns.subscribe(TopicArn=target, Protocol='sqs', Endpoint=arn)
    received=drain(sqs,url,2)
    assert {item['Event Message'] for item in received}=={'db-instance application starting','DB instance started.'}
    assert messages(sqs,url,wait=1)==[]
    with sqlite3.connect(state) as db: assert db.execute('SELECT count(*) FROM rds_event_deliveries').fetchone()[0]==0
    api.delete_event_subscription(SubscriptionName='application')
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    assert messages(sqs,url,wait=1)==[]


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')
def test_native_data_group_events_source_filters_and_deleted_history(emulator, postgres):
    from test_discovered_logs import until
    from test_rds_clusters import create as create_cluster
    from test_rds_data_groups import ready
    from test_rds_members import create as create_member
    _, endpoint, _ = emulator('--postgres-bin', str(postgres))
    api, sns, sqs = client(endpoint), client(endpoint, 'sns'), client(endpoint, 'sqs')
    target = topic(sns)
    url, arn = queue(sqs, 'data-group-events')
    sns.subscribe(TopicArn=target, Protocol='sqs', Endpoint=arn)
    create_cluster(api, StorageType='aurora-iopt1')
    create_member(api)
    group = api.create_data_group(DBClusterIdentifier='application', DataGroupName='tenant42')['DataGroup']
    identifier = group['DataGroupIdentifier']
    ready(api, identifier)
    api.create_event_subscription(SubscriptionName='tenant', SnsTopicArn=target,
        SourceType='data-group', SourceIds=[identifier], EventCategories=['deletion'])
    other = api.create_data_group(DBClusterIdentifier='application', DataGroupName='other')['DataGroup']
    ready(api, other['DataGroupIdentifier'])
    api.delete_data_group(DataGroupIdentifier=other['DataGroupIdentifier'])
    until(lambda: len(api.describe_data_groups()['DataGroups']) == 1)
    assert messages(sqs,url,wait=1) == []
    api.delete_data_group(DataGroupIdentifier=identifier)
    until(lambda: api.describe_data_groups()['DataGroups'] == [])
    deleted, = drain(sqs,url,1)
    assert deleted['Event Source'] == 'data-group' and deleted['Source ID'] == identifier
    assert deleted['Event Message'] == 'Data group deleted' and deleted['Event Categories'] == ['deletion']
    history = api.describe_events(SourceType='data-group', SourceIdentifier=identifier)['Events']
    assert [event['Message'] for event in history] == ['Data group created', 'Data group deleted']
    assert all(event['SourceArn'] == group['DataGroupArn'] for event in history)
    api.remove_source_identifier_from_subscription(SubscriptionName='tenant', SourceIdentifier=identifier)
    api.modify_event_subscription(SubscriptionName='tenant', EventCategories=['creation'])
    group = api.create_data_group(DBClusterIdentifier='application', DataGroupName='tenant42')['DataGroup']
    ready(api, group['DataGroupIdentifier'])
    created, = drain(sqs,url,1)
    assert created['Event Source'] == 'data-group' and created['Source ID'] == group['DataGroupIdentifier']
    assert created['Event Message'] == 'Data group created' and created['Event Categories'] == ['creation']
    api.delete_data_group(DataGroupIdentifier=group['DataGroupIdentifier'])
    until(lambda: api.describe_data_groups()['DataGroups'] == [])
    assert messages(sqs,url,wait=1) == []
    api.delete_event_subscription(SubscriptionName='tenant')
    api.delete_db_instance(DBInstanceIdentifier='writer')
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')
def test_independent_sns_delivery_retries_without_blocking_native_lifecycle(services, postgres):
    rds_process, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    sns_process, sns_endpoint, _ = services('sns')
    sns = client(sns_endpoint, 'sns')
    _, sqs_endpoint, _ = services('sqs')
    sqs = client(sqs_endpoint, 'sqs')
    target = topic(sns)
    url, arn = queue(sqs, 'independent-events')
    sns.subscribe(TopicArn=target, Protocol='sqs', Endpoint=arn)
    api.create_event_subscription(SubscriptionName='database', SnsTopicArn=target,
        SourceType='db-instance', EventCategories=['creation'])
    api.create_db_instance(DBInstanceIdentifier='application', DBInstanceClass='db.t3.micro', Engine='postgres',
        MasterUsername='developer', MasterUserPassword='local-password', DBName='app', AllocatedStorage=20, BackupRetentionPeriod=0)
    assert len(drain(sqs,url,2)) == 2
    api.add_source_identifier_to_subscription(SubscriptionName='database', SourceIdentifier='application')
    api.modify_event_subscription(SubscriptionName='database', EventCategories=['notification'])
    sns_process.terminate(); sns_process.wait(timeout=30)
    api.stop_db_instance(DBInstanceIdentifier='application')
    with sqlite3.connect(state) as db: assert db.execute('SELECT count(*) FROM rds_event_deliveries').fetchone()[0] == 2
    # Restart RDS while SNS is absent. A stopped native database stays stopped.
    rds_process.terminate(); rds_process.wait(timeout=30)
    _, endpoint, _ = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    assert api.describe_db_instances()['DBInstances'][0]['DBInstanceStatus']=='stopped'
    api.start_db_instance(DBInstanceIdentifier='application')
    services('sns')
    received=drain(sqs,url,4)
    assert {item['Event Message'] for item in received}=={'db-instance application stopping','DB instance stopped.','db-instance application starting','DB instance started.'}
    assert messages(sqs,url,wait=1)==[]
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    # Deleted sources must not prevent subsequent subscription configuration changes.
    api.modify_event_subscription(SubscriptionName='database', Enabled=False)
    api.delete_event_subscription(SubscriptionName='database')
