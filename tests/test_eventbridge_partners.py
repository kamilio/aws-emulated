"""Partner/customer lifecycle and actual recipient queue delivery through existing rules."""
import json
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from test_eventbridge import client, rule
from test_sns import client as service, queue, messages

OWNER='111111111111'
ACCOUNT='222222222222'
SOURCE='aws.partner/example.com/cleanup'


def entry(**kwargs):
    return dict(Source=SOURCE,DetailType='Expired',Detail='{"id":42}',**kwargs)


def test_partner_lifecycle_real_delivery_pause_restart_and_deleted_tombstone(emulator):
    process,endpoint,database=emulator()
    partner,customer=client(endpoint,OWNER),client(endpoint,ACCOUNT)
    created=partner.create_partner_event_source(Name=SOURCE,Account=ACCOUNT)
    assert created['EventSourceArn']==f'arn:aws:events:us-east-1::event-source/{SOURCE}'
    source=customer.describe_event_source(Name=SOURCE)
    assert source['State']=='PENDING' and source['CreatedBy']=='example.com'
    assert partner.put_partner_events(Entries=[entry()])['FailedEntryCount']==0
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM eventbridge_deliveries').fetchone()[0]==0
        assert db.execute('SELECT COUNT(*) FROM eventbridge_archived_events').fetchone()[0]==0

    assert (source['ExpirationTime']-source['CreationTime']).total_seconds()==pytest.approx(14*86400,abs=1)
    assert partner.list_partner_event_source_accounts(EventSourceName=SOURCE)['PartnerEventSourceAccounts'][0]['Account']==ACCOUNT
    with pytest.raises(ClientError):partner.create_partner_event_source(Name=SOURCE,Account=ACCOUNT)
    with pytest.raises(ClientError):customer.activate_event_source(Name=SOURCE)
    with pytest.raises(ClientError):partner.create_event_bus(Name=SOURCE,EventSourceName=SOURCE)
    with pytest.raises(ClientError):customer.create_event_bus(Name='wrong',EventSourceName=SOURCE)
    bus=customer.create_event_bus(Name=SOURCE,EventSourceName=SOURCE)['EventBusArn']
    assert customer.describe_event_source(Name=SOURCE)['State']=='ACTIVE'
    sqs=service(endpoint,'sqs',account=ACCOUNT)
    url,arn=queue(sqs,'partner-events')
    rule(customer,'cleanup',bus,{'source':[SOURCE]})
    assert customer.put_targets(Rule='cleanup',EventBusName=bus,Targets=[{'Id':'queue','Arn':arn}])['FailedEntryCount']==0
    result=partner.put_partner_events(Entries=[entry(),dict(Source=SOURCE,DetailType='bad',Detail='not-json')])
    assert result['FailedEntryCount']==1 and result['Entries'][1]['ErrorCode']=='MalformedDetail'
    envelope=json.loads(messages(sqs,url)[0]['Body'])
    assert envelope['id']==result['Entries'][0]['EventId'] and envelope['account']==ACCOUNT
    assert envelope['source']==SOURCE and envelope['detail']=={'id':42}
    assert customer.put_events(Entries=[dict(Source='application',DetailType='bad',Detail='{}',EventBusName=bus)])['FailedEntryCount']==1
    assert customer.put_partner_events(Entries=[entry()])['FailedEntryCount']==1
    customer.deactivate_event_source(Name=SOURCE)
    assert customer.describe_event_source(Name=SOURCE)['State']=='PENDING'
    assert partner.put_partner_events(Entries=[entry()])['FailedEntryCount']==0
    assert not sqs.receive_message(QueueUrl=url).get('Messages')
    process.kill();process.wait(timeout=15);emulator()
    assert customer.describe_event_source(Name=SOURCE)['State']=='PENDING'
    customer.activate_event_source(Name=SOURCE)
    assert partner.put_partner_events(Entries=[entry() for _ in range(20)])['FailedEntryCount']==0
    assert len(messages(sqs,url,count=20))==20
    partner.delete_partner_event_source(Name=SOURCE,Account=ACCOUNT)
    assert customer.describe_event_source(Name=SOURCE)['State']=='DELETED'
    assert partner.list_partner_event_source_accounts(EventSourceName=SOURCE)['PartnerEventSourceAccounts'][0]['State']=='DELETED'
    assert partner.put_partner_events(Entries=[entry()])['FailedEntryCount']==1
    with pytest.raises(ClientError):customer.activate_event_source(Name=SOURCE)
    customer.remove_targets(Rule='cleanup',EventBusName=bus,Ids=['queue'])
    customer.delete_rule(Name='cleanup',EventBusName=bus)
    customer.delete_event_bus(Name=bus)
    with pytest.raises(ClientError):customer.describe_event_source(Name=SOURCE)
    partner.create_partner_event_source(Name=SOURCE,Account=ACCOUNT)
    assert customer.describe_event_source(Name=SOURCE)['State']=='PENDING'


def test_partner_scoping_pagination_validation_and_expiry(emulator):
    _,endpoint,database=emulator()
    partner,customer=client(endpoint,OWNER),client(endpoint,ACCOUNT)
    for suffix in ['a','b','c']:
        partner.create_partner_event_source(Name=f'aws.partner/example.com/{suffix}',Account=ACCOUNT)
    page=partner.list_partner_event_sources(NamePrefix='aws.partner/example.com/',Limit=1)
    assert page['PartnerEventSources'][0]['Name'].endswith('/a')
    assert len(partner.list_partner_event_sources(NamePrefix='aws.partner/example.com/',Limit=2,NextToken=page['NextToken'])['PartnerEventSources'])==2
    for other in [customer,client(endpoint,OWNER,'eu-west-1')]:
        assert other.list_partner_event_sources(NamePrefix='aws.partner/example.com/')['PartnerEventSources']==[]
        with pytest.raises(ClientError):other.list_partner_event_sources(NamePrefix='aws.partner/example.com/',NextToken=page['NextToken'])
    assert len(customer.list_event_sources(NamePrefix='aws.partner/example.com/')['EventSources'])==3
    for bad in ['aws.partner/example.com','aws.partner/example.com/','aws.partner/example.com/a b','application/a/b']:
        with pytest.raises(ClientError):partner.create_partner_event_source(Name=bad,Account=ACCOUNT)
    with pytest.raises(ClientError):partner.create_partner_event_source(Name=SOURCE,Account='bad')
    with pytest.raises(ClientError):partner.put_partner_events(Entries=[entry() for _ in range(21)])
    with pytest.raises(ClientError):partner.list_partner_event_sources(NamePrefix='aws.partner/example.com/',Limit=101)
    with pytest.raises(ClientError):partner.list_partner_event_sources(NamePrefix='invalid')
    with pytest.raises(ClientError):partner.put_partner_events(Entries=[{'Source':SOURCE}])
    with sqlite3.connect(database) as db:
        db.execute("UPDATE eventbridge_partner_sources SET document=json_set(document,'$.ExpirationTime',?)",(time.time()-1,))
    assert customer.list_event_sources()['EventSources']==[]
    partner.create_partner_event_source(Name=SOURCE,Account=ACCOUNT)
    customer.create_event_bus(Name=SOURCE,EventSourceName=SOURCE)
    customer.deactivate_event_source(Name=SOURCE)
    with sqlite3.connect(database) as db:
        db.execute("UPDATE eventbridge_partner_sources SET document=json_set(document,'$.ExpirationTime',?)",(time.time()-1,))
    assert customer.describe_event_source(Name=SOURCE)['State']=='DELETED'
    assert partner.list_partner_event_sources(NamePrefix='aws.partner/example.com/')['PartnerEventSources']==[]
    assert customer.describe_event_bus(Name=SOURCE)['Name']==SOURCE


def test_partner_archive_replay_after_restart_scopes_rules_and_never_rearchives(emulator):
    from test_eventbridge_archives import stamp, replay, finished

    process,endpoint,_=emulator()
    partner,customer=client(endpoint,OWNER),client(endpoint,ACCOUNT)
    sqs=service(endpoint,'sqs',account=ACCOUNT)
    partner.create_partner_event_source(Name=SOURCE,Account=ACCOUNT)
    bus=customer.create_event_bus(Name=SOURCE,EventSourceName=SOURCE)['EventBusArn']
    archive=customer.create_archive(ArchiveName='partner-history',EventSourceArn=bus)['ArchiveArn']
    base=int(time.time())-60
    result=partner.put_partner_events(Entries=[{
        'Source':SOURCE,'DetailType':'Expired','Detail':json.dumps({'index':i}),'Time':stamp(base+i)
    } for i in range(3)])
    assert result['FailedEntryCount']==0
    ids={entry['EventId'] for entry in result['Entries']}
    assert customer.describe_archive(ArchiveName='partner-history')['EventCount']==3
    forwarded=customer.create_event_bus(Name='forwarded')['EventBusArn']
    customer.create_archive(ArchiveName='forwarded-history',EventSourceArn=forwarded)
    direct_url,direct_arn=queue(sqs,'partner-replay-direct')
    forwarded_url,forwarded_arn=queue(sqs,'partner-replay-forwarded')
    excluded_url,excluded_arn=queue(sqs,'partner-replay-excluded')
    pattern={'source':[SOURCE],'replay-name':[{'exists':True}]}
    selected=[]
    for name,target in [('direct',direct_arn),('forward',forwarded),('excluded',excluded_arn)]:
        selected_rule=rule(customer,name,bus,pattern)
        customer.put_targets(Rule=name,EventBusName=bus,Targets=[{'Id':'target','Arn':target}])
        if name!='excluded':selected.append(selected_rule)
    other_rule=rule(customer,'recipient','forwarded',pattern)
    customer.put_targets(Rule='recipient',EventBusName='forwarded',Targets=[{'Id':'queue','Arn':forwarded_arn}])
    with pytest.raises(ClientError):replay(customer,'wrong-bus',archive,forwarded,base,base+2)
    with pytest.raises(ClientError):replay(customer,'wrong-rule',archive,bus,base,base+2,[other_rule])
    process.kill();process.wait(timeout=15);emulator()
    replay(customer,'partner-retry',archive,bus,base,base+2,selected)
    assert finished(customer,'partner-retry')['Destination']['Arn']==bus
    for url in [direct_url,forwarded_url]:
        received=[json.loads(message['Body']) for message in messages(sqs,url,count=3)]
        assert {event['id'] for event in received}==ids
        assert all(event['source']==SOURCE and event['account']==ACCOUNT and event['replay-name']=='partner-retry' for event in received)
    assert not sqs.receive_message(QueueUrl=excluded_url).get('Messages')
    assert customer.describe_archive(ArchiveName='partner-history')['EventCount']==3
    assert customer.describe_archive(ArchiveName='forwarded-history')['EventCount']==0
