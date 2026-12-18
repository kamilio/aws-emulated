import concurrent.futures
import time

import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError


def client(endpoint,account='test',region='us-east-1'):
    return boto3.client('logs',endpoint_url=endpoint,region_name=region,aws_access_key_id=account,aws_secret_access_key='test',config=Config(retries={'max_attempts':0},parameter_validation=False))


def setup(api,name,streams=('app',)):
    api.create_log_group(logGroupName=name)
    for stream in streams:api.create_log_stream(logGroupName=name,logStreamName=stream)


def messages(response):return [event['message'] for event in response['events']]


def test_log_groups_tags_deletion_protection_isolation_and_restart(emulator,name):
    process,endpoint,_=emulator()
    api=client(endpoint)
    assert 'logs' in requests.get(endpoint+'/health',timeout=5).json()['services']
    api.create_log_group(logGroupName=name,tags={'team':'development'},deletionProtectionEnabled=True)
    group=api.describe_log_groups(logGroupNamePrefix=name)['logGroups'][0]
    arn=group['logGroupArn']
    assert group['arn']==arn+':*'
    assert group['logGroupClass']=='STANDARD'
    assert group['storedBytes']==group['metricFilterCount']==0
    assert group['deletionProtectionEnabled'] is True
    api.tag_resource(resourceArn=arn,tags={'owner':'local'})
    api.tag_log_group(logGroupName=name,tags={'team':'staging'})
    assert api.list_tags_for_resource(resourceArn=arn)['tags']=={'team':'staging','owner':'local'}
    api.untag_resource(resourceArn=arn,tagKeys=['owner'])
    api.tag_resource(resourceArn=arn,tags={'temporary':'batch'})
    api.untag_log_group(logGroupName=name,tags=['temporary','absent'])
    assert api.list_tags_for_resource(resourceArn=arn)['tags']=={'team':'staging'}
    api.put_retention_policy(logGroupName=name,retentionInDays=3)
    for other in [client(endpoint,account='111222333444'),client(endpoint,region='us-west-2')]:
        assert other.describe_log_groups()['logGroups']==[]
        with pytest.raises(ClientError,match='ResourceNotFoundException'):other.list_tags_for_resource(resourceArn=arn)
    with pytest.raises(ClientError,match='ResourceAlreadyExistsException'):api.create_log_group(logGroupName=name)
    with pytest.raises(ClientError,match='ValidationException'):api.delete_log_group(logGroupName=name)
    for days in [0,2,8]:
        with pytest.raises(ClientError,match='InvalidParameterException'):api.put_retention_policy(logGroupName=name,retentionInDays=days)
    process.kill();process.wait(timeout=10);emulator()
    assert api.list_tags_log_group(logGroupName=name)['tags']=={'team':'staging'}
    assert api.describe_log_groups(logGroupNamePrefix=name)['logGroups'][0]['retentionInDays']==3
    api.delete_retention_policy(logGroupName=name)
    assert 'retentionInDays' not in api.describe_log_groups(logGroupNamePrefix=name)['logGroups'][0]
    api.put_log_group_deletion_protection(logGroupIdentifier=arn,deletionProtectionEnabled=False)
    api.delete_log_group(logGroupName=name)
    assert api.describe_log_groups(logGroupNamePrefix=name)['logGroups']==[]


def test_log_group_and_stream_pagination_is_bound_to_filters(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint)
    for suffix in ['c','a','b']:setup(api,name+suffix,('c','a','b'))
    pages=list(api.get_paginator('describe_log_groups').paginate(logGroupNamePrefix=name,PaginationConfig={'PageSize':1}))
    assert [g['logGroupName'] for p in pages for g in p['logGroups']]==[name+x for x in ['a','b','c']]
    first=pages[0]['nextToken']
    api.delete_log_group(logGroupName=name+'a')
    assert api.describe_log_groups(logGroupNamePrefix=name,nextToken=first,limit=1)['logGroups'][0]['logGroupName']==name+'b'
    with pytest.raises(ClientError,match='InvalidParameterException'):api.describe_log_groups(nextToken=first)
    streams=list(api.get_paginator('describe_log_streams').paginate(logGroupName=name+'b',descending=True,PaginationConfig={'PageSize':1}))
    assert [s['logStreamName'] for p in streams for s in p['logStreams']]==['c','b','a']
    with pytest.raises(ClientError):api.describe_log_streams(logGroupName=name+'b',orderBy='LastEventTime',logStreamNamePrefix='a')
    group=api.describe_log_groups(logGroupNamePattern=name+'b')['logGroups'][0]
    assert set(group)=={'logGroupName','arn','creationTime'}


def test_log_event_ingestion_tokens_forward_backward_and_restart(emulator,name):
    process,endpoint,_=emulator();api=client(endpoint);setup(api,name)
    base=int(time.time()*1000)-10000
    api.put_log_events(logGroupName=name,logStreamName='app',sequenceToken='ignored-invalid',logEvents=[{'timestamp':base+i,'message':str(i)} for i in range(5)])
    tail=api.get_log_events(logGroupName=name,logStreamName='app',limit=2)
    assert messages(tail)==['3','4']
    back=api.get_log_events(logGroupName=name,logStreamName='app',limit=2,nextToken=tail['nextBackwardToken'])
    assert messages(back)==['1','2']
    first=api.get_log_events(logGroupName=name,logStreamName='app',limit=2,nextToken=back['nextBackwardToken'])
    assert messages(first)==['0']
    empty=api.get_log_events(logGroupName=name,logStreamName='app',nextToken=first['nextBackwardToken'])
    assert messages(empty)==[] and empty['nextBackwardToken']==first['nextBackwardToken']
    with pytest.raises(ClientError):api.get_log_events(logGroupName=name,logStreamName='app',nextToken=tail['nextForwardToken'])
    end=api.get_log_events(logGroupName=name,logStreamName='app',startFromHead=True,nextToken=tail['nextForwardToken'])
    assert messages(end)==[] and end['nextForwardToken']==tail['nextForwardToken']
    api.put_log_events(logGroupName=name,logStreamName='app',sequenceToken='still-ignored',logEvents=[{'timestamp':base+5,'message':'5'}])
    process.kill();process.wait(timeout=10);emulator()
    more=api.get_log_events(logGroupName=name,logStreamName='app',startFromHead=True,nextToken=end['nextForwardToken'])
    assert messages(more)==['5']
    assert messages(api.get_log_events(logGroupName=name,logStreamName='app',startTime=base+1,endTime=base+3,startFromHead=True))==['1','2']
    stream=api.describe_log_streams(logGroupName=name)['logStreams'][0]
    assert stream['firstEventTimestamp']==base and stream['lastEventTimestamp']==base+5
    assert api.describe_log_groups(logGroupNamePrefix=name)['logGroups'][0]['storedBytes']==6
    api.delete_log_stream(logGroupName=name,logStreamName='app')
    api.create_log_stream(logGroupName=name,logStreamName='app')
    with pytest.raises(ClientError):api.get_log_events(logGroupName=name,logStreamName='app',nextToken=end['nextForwardToken'],startFromHead=True)


def test_logs_empty_stream_forward_poll_and_page_byte_limit(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint);setup(api,name)
    initial=api.get_log_events(logGroupName=name,logStreamName='app')
    assert messages(initial)==[]
    now=int(time.time()*1000)
    for i in range(2):api.put_log_events(logGroupName=name,logStreamName='app',logEvents=[{'timestamp':now+i,'message':str(i)*600000}])
    first=api.get_log_events(logGroupName=name,logStreamName='app',startFromHead=True,nextToken=initial['nextForwardToken'])
    assert messages(first)==['0'*600000]
    second=api.get_log_events(logGroupName=name,logStreamName='app',startFromHead=True,nextToken=first['nextForwardToken'])
    assert messages(second)==['1'*600000]
    assert api.describe_log_groups(logGroupNamePrefix=name)['logGroups'][0]['storedBytes']==1200000


def test_log_batches_reject_invalid_writes_atomically_and_report_expired_events(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint);setup(api,name)
    now=int(time.time()*1000)
    api.put_retention_policy(logGroupName=name,retentionInDays=1)
    response=api.put_log_events(logGroupName=name,logStreamName='app',logEvents=[
        {'timestamp':now-15*86400000,'message':'too old'},
        {'timestamp':now-25*3600000,'message':'expired'},
        {'timestamp':now-2*3600000,'message':'accepted'},
        {'timestamp':now+3*3600000,'message':'future'},
    ])
    assert response['rejectedLogEventsInfo']=={'tooOldLogEventEndIndex':1,'expiredLogEventEndIndex':2,'tooNewLogEventStartIndex':3}
    for events in [
        [{'timestamp':now-2*86400000,'message':'expired but inside ingestion window'},{'timestamp':now,'message':'new'}],
        [{'timestamp':now+1,'message':'later'},{'timestamp':now,'message':'earlier'}],
        [{'timestamp':now,'message':'x'*1048551}],
        [{'timestamp':now,'message':'雪'*400000}],
        [{'timestamp':now,'message':'first'},{'timestamp':now,'message':''}],
        [{'timestamp':now,'message':str(i)} for i in range(10001)],
    ]:
        with pytest.raises(ClientError,match='InvalidParameterException'):api.put_log_events(logGroupName=name,logStreamName='app',logEvents=events)
    assert messages(api.get_log_events(logGroupName=name,logStreamName='app'))==['accepted']
    api.delete_retention_policy(logGroupName=name)
    with pytest.raises(ClientError):api.put_log_events(logGroupName=name,logStreamName='app',logEvents=[{'timestamp':now-2*86400000,'message':'old'},{'timestamp':now,'message':'new'}])
    api.put_log_events(logGroupName=name,logStreamName='app',logEvents=[{'timestamp':now-2*86400000,'message':'retained'}])
    api.put_retention_policy(logGroupName=name,retentionInDays=1)
    assert messages(api.get_log_events(logGroupName=name,logStreamName='app'))==['accepted']
    assert api.describe_log_groups(logGroupNamePrefix=name)['logGroups'][0]['storedBytes']==len('accepted')


def test_logs_parallel_writes_and_filter_pagination_order(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint);setup(api,name,('a','b'))
    now=int(time.time()*1000)-1000
    def write(i):return api.put_log_events(logGroupName=name,logStreamName='a' if i%2==0 else 'b',sequenceToken='ignored',logEvents=[{'timestamp':now+i,'message':str(i)}])
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as workers:list(workers.map(write,range(24)))
    pages=list(api.get_paginator('filter_log_events').paginate(logGroupName=name,PaginationConfig={'PageSize':3}))
    events=[e for p in pages for e in p['events']]
    assert [e['message'] for e in events]==[str(i) for i in range(24)]
    assert len({e['eventId'] for e in events})==24
    assert messages(api.filter_log_events(logGroupName=name,logStreamNamePrefix='b',startTime=now+1,endTime=now+3))==['1','3']
    descending=api.filter_log_events(logGroupName=name,startTime=now,startFromHead=False,limit=3)
    assert messages(descending)==['23','22','21']
    assert messages(api.filter_log_events(logGroupName=name,startTime=now,startFromHead=True,nextToken=descending['nextToken'],limit=3))==['20','19','18']
    with pytest.raises(ClientError):api.filter_log_events(logGroupName=name,startFromHead=False)
    assert messages(api.filter_log_events(logGroupName=name,filterPattern='ERROR')) == []


def test_log_group_pages_report_live_byte_and_filter_counts(emulator, name):
    process, endpoint, _ = emulator(); api = client(endpoint)
    now = int(time.time() * 1000)
    names = [name + suffix for suffix in ('a', 'b', 'c')]
    for index, group in enumerate(names):
        setup(api, group, ('first', 'second'))
        api.put_log_events(logGroupName=group, logStreamName='first', logEvents=[{'timestamp': now, 'message': '界' * (index + 1)}])
        api.put_log_events(logGroupName=group, logStreamName='second', logEvents=[{'timestamp': now - 2 * 86400000, 'message': 'old'}])
        for i in range(index):
            api.put_metric_filter(logGroupName=group, filterName=f'filter-{i}', filterPattern='ERROR',
                metricTransformations=[{'metricNamespace': 'page-test', 'metricName': f'count-{i}', 'metricValue': '1'}])
    for other in [client(endpoint, account='111122223333'), client(endpoint, region='eu-west-1')]:
        setup(other, names[0])
        other.put_log_events(logGroupName=names[0], logStreamName='app', logEvents=[{'timestamp': now, 'message': 'other-account-or-region'}])
    def pages():
        return [group for page in api.get_paginator('describe_log_groups').paginate(logGroupNamePrefix=name, PaginationConfig={'PageSize': 1}) for group in page['logGroups']]
    values = pages()
    assert [v['logGroupName'] for v in values] == names
    assert [v['storedBytes'] for v in values] == [6, 9, 12]
    assert [v['metricFilterCount'] for v in values] == [0, 1, 2]
    first = api.describe_log_groups(logGroupNamePrefix=name, limit=1)
    api.delete_log_stream(logGroupName=names[1], logStreamName='first')
    api.put_retention_policy(logGroupName=names[2], retentionInDays=1)
    process.kill(); process.wait(timeout=10); emulator()
    second = api.describe_log_groups(logGroupNamePrefix=name, limit=1, nextToken=first['nextToken'])
    assert second['logGroups'][0]['storedBytes'] == 3
    assert second['logGroups'][0]['metricFilterCount'] == 1
    assert [v['storedBytes'] for v in pages()] == [6, 3, 9]
    matches = [group for page in api.get_paginator('describe_log_groups').paginate(logGroupNamePattern=name, PaginationConfig={'PageSize': 1}) for group in page['logGroups']]
    assert [v['logGroupName'] for v in matches] == names
    assert all(set(v) == {'logGroupName', 'creationTime', 'arn'} for v in matches)


def test_log_batch_storage_failure_rolls_back_earlier_events_and_metadata(emulator, name):
    import sqlite3
    _, endpoint, database = emulator(); api = client(endpoint); setup(api, name)
    now = int(time.time() * 1000)
    api.put_log_events(logGroupName=name, logStreamName='app', logEvents=[{'timestamp': now - 10, 'message': 'original'}])
    before = api.describe_log_streams(logGroupName=name)['logStreams']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_batch BEFORE INSERT ON logs_events WHEN NEW.message='fail' BEGIN SELECT RAISE(FAIL,'injected batch failure'); END")
    batch = [{'timestamp': now, 'message': text} for text in ['first', 'fail', 'last']]
    with pytest.raises(ClientError, match='InternalError'):
        api.put_log_events(logGroupName=name, logStreamName='app', logEvents=batch)
    assert messages(api.get_log_events(logGroupName=name, logStreamName='app', startFromHead=True)) == ['original']
    assert api.describe_log_streams(logGroupName=name)['logStreams'] == before
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_batch')
    api.put_log_events(logGroupName=name, logStreamName='app', logEvents=batch)
    assert messages(api.get_log_events(logGroupName=name, logStreamName='app', startFromHead=True)) == ['original', 'first', 'fail', 'last']


def test_retention_refreshes_stream_bounds_and_preserves_write_position(emulator, name):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    setup(api, name, ('mixed', 'empty', 'recent'))
    now = int(time.time() * 1000)
    old = now - 2 * 86400000

    def write(stream, stamp):
        return api.put_log_events(logGroupName=name, logStreamName=stream,
                                  logEvents=[{'timestamp': stamp, 'message': stream}])['nextSequenceToken']

    write('mixed', now - 1000)
    write('mixed', old)
    token = write('empty', old)
    write('recent', now)
    api.put_retention_policy(logGroupName=name, retentionInDays=1)
    process.kill()
    process.wait(timeout=10)
    emulator()
    streams = api.describe_log_streams(logGroupName=name, orderBy='LastEventTime', descending=True)['logStreams']
    assert [s['logStreamName'] for s in streams] == ['recent', 'mixed', 'empty']
    recent, mixed, empty = streams
    assert recent['firstEventTimestamp'] == recent['lastEventTimestamp'] == now
    assert mixed['firstEventTimestamp'] == mixed['lastEventTimestamp'] == now - 1000
    assert 'firstEventTimestamp' not in empty and 'lastEventTimestamp' not in empty
    assert empty['uploadSequenceToken'] == token
    assert messages(api.filter_log_events(logGroupName=name)) == ['mixed', 'recent']
    write('empty', now + 1000)
    revived = api.describe_log_streams(logGroupName=name, logStreamNamePrefix='empty')['logStreams'][0]
    assert revived['firstEventTimestamp'] == revived['lastEventTimestamp'] == now + 1000
