import datetime as dt
import json
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from test_eventbridge import client, rule, event
from test_sns import client as service, queue, messages


def stamp(seconds):
    return dt.datetime.fromtimestamp(seconds, dt.timezone.utc)


def replay(api,name,archive,bus,start,end,filters=None):
    destination={'Arn':bus}
    if filters is not None:destination['FilterArns']=filters
    return api.start_replay(ReplayName=name,EventSourceArn=archive,EventStartTime=stamp(start),EventEndTime=stamp(end),Destination=destination)


def finished(api,name,status='COMPLETED'):
    deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        value=api.describe_replay(ReplayName=name)
        if value['State'] not in ['STARTING','RUNNING']:
            assert value['State']==status,value
            return value
        time.sleep(.02)
    raise AssertionError(value)


def test_archive_filter_boundaries_sqs_sns_rule_selection_and_restart(emulator):
    process,endpoint,_=emulator();api=client(endpoint);sqs=service(endpoint,'sqs');sns=service(endpoint,'sns')
    bus=api.create_event_bus(Name='jobs')['EventBusArn']
    archive=api.create_archive(ArchiveName='jobs',EventSourceArn=bus,RetentionDays=0,EventPattern=json.dumps({'detail':{'keep':[True]}}))['ArchiveArn']
    base=int(time.time())-600;ids={}
    for offset in [-1,0,60,120,121]:ids[offset]=event(api,'jobs',{'keep':True,'offset':offset},Time=stamp(base+offset))
    event(api,'jobs',{'keep':False},Time=stamp(base+60))
    event(api,'default',{'keep':True},Time=stamp(base+60))
    assert api.describe_archive(ArchiveName='jobs')['EventCount']==5
    api.update_archive(ArchiveName='jobs',Description='new filter',EventPattern=json.dumps({'detail':{'keep':[False]}}))
    event(api,'jobs',{'keep':False,'offset':1000},Time=stamp(base+300))
    saved=api.describe_archive(ArchiveName='jobs')
    assert saved['EventCount']==6 and saved['SizeBytes']>0 and saved['Description']=='new filter'
    api.update_archive(ArchiveName='jobs',EventPattern='{}')
    direct,direct_arn=queue(sqs,'direct');fanout,fanout_arn=queue(sqs,'fanout');excluded,excluded_arn=queue(sqs,'excluded')
    topic=sns.create_topic(Name='archive-replay')['TopicArn']
    sns.set_topic_attributes(TopicArn=topic,AttributeName='Policy',AttributeValue=json.dumps({'Statement':[{'Effect':'Allow','Principal':{'Service':'events.amazonaws.com'},'Action':'sns:Publish','Resource':topic}]}))
    sns.subscribe(TopicArn=topic,Protocol='sqs',Endpoint=fanout_arn,Attributes={'RawMessageDelivery':'true'})
    forwarded_bus=api.create_event_bus(Name='forwarded')['EventBusArn']
    api.create_archive(ArchiveName='forwarded',EventSourceArn=forwarded_bus)
    forwarded,forwarded_arn=queue(sqs,'forwarded')
    rule(api,'forwarded','forwarded');api.put_targets(Rule='forwarded',EventBusName='forwarded',Targets=[{'Id':'queue','Arn':forwarded_arn}])
    selected=[]
    for name,target in [('direct',direct_arn),('fanout',topic),('excluded',excluded_arn),('forward',forwarded_bus)]:
        arn=rule(api,name,'jobs');api.put_targets(Rule=name,EventBusName='jobs',Targets=[{'Id':'target','Arn':target}])
        if name!='excluded':selected.append(arn)
    process.kill();process.wait(timeout=10);emulator()
    assert api.describe_archive(ArchiveName='jobs')['EventCount']==6
    replay(api,'retry-jobs',archive,bus,base,base+120,selected)
    progress=finished(api,'retry-jobs')
    assert progress['EventLastReplayedTime']==stamp(base+120)
    for url in [direct,fanout,forwarded]:
        bodies=[json.loads(m['Body']) for m in messages(sqs,url,count=3,wait=1)]
        assert {v['id'] for v in bodies}=={ids[0],ids[60],ids[120]}
        assert all(v['replay-name']=='retry-jobs' for v in bodies)
    assert sqs.receive_message(QueueUrl=excluded,WaitTimeSeconds=0).get('Messages',[])==[]
    assert api.describe_archive(ArchiveName='jobs')['EventCount']==6
    assert api.describe_archive(ArchiveName='forwarded')['EventCount']==0
    with pytest.raises(ClientError,match='IllegalStatusException'):api.cancel_replay(ReplayName='retry-jobs')


def test_replay_identical_timestamps_high_water_restart_and_cancel(emulator):
    process,endpoint,database=emulator();api=client(endpoint);sqs=service(endpoint,'sqs')
    bus=api.describe_event_bus()['Arn'];archive=api.create_archive(ArchiveName='backlog',EventSourceArn=bus)['ArchiveArn']
    base=int(time.time())-60
    for start in range(0,500,10):
        assert api.put_events(Entries=[{'Source':'application','DetailType':'job','Detail':json.dumps({'index':i}),'Time':stamp(base)} for i in range(start,start+10)])['FailedEntryCount']==0
    url,target=queue(sqs,'replayed')
    rule(api,'replayed',pattern={'replay-name':[{'exists':True}]})
    api.put_targets(Rule='replayed',Targets=[{'Id':'queue','Arn':target}])
    replay(api,'first',archive,bus,base,base,[])
    event(api,detail={'index':'late'},Time=stamp(base))
    deadline=time.monotonic()+5
    progress=api.describe_replay(ReplayName='first')
    while progress['State']=='STARTING':
        assert time.monotonic()<deadline;time.sleep(.01)
        progress=api.describe_replay(ReplayName='first')
    assert progress['State']=='RUNNING'
    with sqlite3.connect(database) as db:
        cursor,cutoff=db.execute("SELECT cursor_sequence,cutoff FROM eventbridge_replays WHERE name='first'").fetchone()
        assert 0<cursor<cutoff
    process.kill();process.wait(timeout=10);emulator()
    finished(api,'first')
    received=[json.loads(m['Body']) for m in messages(sqs,url,count=500,wait=1)]
    assert len(received)==500 and {v['detail']['index'] for v in received}==set(range(500))
    assert len({v['id'] for v in received})==500
    assert api.describe_archive(ArchiveName='backlog')['EventCount']==501
    replay(api,'cancelled',archive,bus,base,base)
    with pytest.raises(ClientError,match='ConcurrentModificationException'):api.delete_archive(ArchiveName='backlog')
    assert api.cancel_replay(ReplayName='cancelled')['State']=='CANCELLED'
    cancelled=api.describe_replay(ReplayName='cancelled');cancelled.pop('ResponseMetadata')
    time.sleep(.3)
    after=api.describe_replay(ReplayName='cancelled');after.pop('ResponseMetadata')
    assert after==cancelled
    api.delete_archive(ArchiveName='backlog')
    assert api.describe_replay(ReplayName='first')['State']=='COMPLETED'


def test_archive_retention_update_lists_validation_and_scope(emulator):
    _,endpoint,database=emulator();api=client(endpoint)
    bus=api.describe_event_bus()['Arn']
    arns=[api.create_archive(ArchiveName=name,EventSourceArn=bus)['ArchiveArn'] for name in ['a','b','c']]
    event(api,detail={'index':1});event(api,detail={'index':2})
    with sqlite3.connect(database) as db:
        db.execute("UPDATE eventbridge_archived_events SET received=? WHERE archive=(SELECT id FROM eventbridge_archives WHERE name='a') AND sequence=(SELECT MIN(sequence) FROM eventbridge_archived_events WHERE archive=(SELECT id FROM eventbridge_archives WHERE name='a'))",(time.time()-172800,))
    assert api.describe_archive(ArchiveName='a')['EventCount']==2
    api.update_archive(ArchiveName='a',RetentionDays=1)
    assert api.describe_archive(ArchiveName='a')['EventCount']==1
    api.update_archive(ArchiveName='a',RetentionDays=0)
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT COUNT(*) FROM eventbridge_archived_events WHERE archive=(SELECT id FROM eventbridge_archives WHERE name='a') AND expires IS NOT NULL").fetchone()[0]==0
    page=api.list_archives(Limit=1);assert len(page['Archives'])==1 and 'ArchiveArn' not in page['Archives'][0]
    assert api.list_archives(NextToken=page['NextToken'],Limit=1)['Archives'][0]['ArchiveName']=='b'
    assert api.list_archives(State='DISABLED')['Archives']==[]
    for params in [{'NamePrefix':'a','State':'ENABLED'},{'State':'INVALID'},{'NextToken':page['NextToken'],'NamePrefix':'a'}]:
        with pytest.raises(ClientError):api.list_archives(**params)
    for other in [client(endpoint,account='111222333444'),client(endpoint,region='us-west-2')]:
        assert other.list_archives()['Archives']==[]
        with pytest.raises(ClientError):other.describe_archive(ArchiveName='a')
        with pytest.raises(ClientError):other.list_archives(NextToken=page['NextToken'])
    with pytest.raises(ClientError):api.create_archive(ArchiveName='a',EventSourceArn=bus)
    with pytest.raises(ClientError):api.update_archive(ArchiveName='a',EventPattern='{')
    with pytest.raises(ClientError):api.update_archive(ArchiveName='a',RetentionDays=-1)
    with pytest.raises(ClientError,match='NotImplemented'):api.update_archive(ArchiveName='a',KmsKeyIdentifier='unsupported')
    deleted_bus=api.create_event_bus(Name='deleted')['EventBusArn']
    api.create_archive(ArchiveName='deleted-source',EventSourceArn=deleted_bus)
    api.delete_event_bus(Name='deleted')
    event(api,'deleted')
    assert api.describe_archive(ArchiveName='deleted-source')['EventCount']==0
    other_bus=api.create_event_bus(Name='other')['EventBusArn'];base=int(time.time())-10
    with pytest.raises(ClientError):replay(api,'wrong',arns[0],other_bus,base,base+1)
    with pytest.raises(ClientError):replay(api,'wrong',arns[0],bus,base+1,base)
    with pytest.raises(ClientError):replay(api,'wrong',arns[0],bus,base,base+1,['arn:aws:events:us-east-1:000000000000:rule/missing'])
    for name in ['one','two']:
        replay(api,name,arns[0],bus,base,base+1);finished(api,name)
    page=api.list_replays(Limit=1);assert len(page['Replays'])==1 and 'ReplayArn' not in page['Replays'][0]
    assert api.list_replays(NextToken=page['NextToken'])['Replays'][0]['ReplayName']=='two'
    assert len(api.list_replays(State='COMPLETED')['Replays'])==2
    with pytest.raises(ClientError):replay(api,'one',arns[0],bus,base,base+1)
    with sqlite3.connect(database) as db:
        db.execute("UPDATE eventbridge_replays SET document=json_set(document,'$.ReplayEndTime',?) WHERE name='one'",(time.time()-91*86400,))
    with pytest.raises(ClientError,match='ResourceNotFoundException'):api.describe_replay(ReplayName='one')
    replay(api,'one',arns[0],bus,base,base+1);finished(api,'one')


def test_replay_fault_rolls_back_batch_without_stalling_normal_delivery(emulator):
    _,endpoint,database=emulator();api=client(endpoint);sqs=service(endpoint,'sqs')
    bus=api.describe_event_bus()['Arn'];archive=api.create_archive(ArchiveName='fault',EventSourceArn=bus)['ArchiveArn']
    base=int(time.time())-60
    for i in range(3):event(api,detail={'index':i},Time=stamp(base))
    url,target=queue(sqs,'fault-isolation');rule(api)
    api.put_targets(Rule='orders',Targets=[{'Id':'queue','Arn':target}])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_replay BEFORE INSERT ON eventbridge_deliveries WHEN json_extract(NEW.event,'$.\"replay-name\"')='broken' AND json_extract(NEW.event,'$.detail.index')=1 BEGIN SELECT RAISE(ABORT,'injected replay failure'); END")
    replay(api,'broken',archive,bus,base,base)
    failed=finished(api,'broken','FAILED');assert 'Database operation failed' in failed['StateReason']
    assert 'EventLastReplayedTime' not in failed
    event(api,detail={'normal':True})
    bodies=[json.loads(m['Body']) for m in messages(sqs,url,count=1,wait=1)]
    assert len(bodies)==1 and bodies[0]['detail']=={'normal':True}
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT cursor_sequence FROM eventbridge_replays WHERE name='broken'").fetchone()[0]==0
    replay(api,'healthy',archive,bus,base,base);finished(api,'healthy')
    assert len(messages(sqs,url,count=3,wait=1))==3
