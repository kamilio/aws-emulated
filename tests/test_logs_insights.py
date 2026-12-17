"""CloudWatch Insights over persisted logs, including asynchronous failure and recovery."""
import base64
import json
import os
import sqlite3
import time
from pathlib import Path

import pytest
from botocore.exceptions import ClientError
from test_logs import client, setup
from test_logs_cli import cli


def put(api, group, messages, start=None, stream='app'):
    start = start if start is not None else int(time.time()*1000)-20000
    events = [{'timestamp':start+i, 'message':v if isinstance(v,str) else json.dumps(v,separators=(',',':'))}
              for i,v in enumerate(messages)]
    for offset in range(0,len(events),10000):
        api.put_log_events(logGroupName=group,logStreamName=stream,logEvents=events[offset:offset+10000])
    return events


def start(api, group, query='fields @timestamp, @message', **kwargs):
    request = dict(startTime=int(time.time())-3600, endTime=int(time.time())+3600, queryString=query)
    if group is not None: request['logGroupName']=group
    return api.start_query(**{**request,**kwargs})['queryId']


def wait(api, identifier, status='Complete'):
    deadline=time.monotonic()+20
    while True:
        response=api.get_query_results(queryId=identifier)
        if response['status'] not in ['Scheduled','Running']:
            assert response['status']==status,response
            return response
        assert time.monotonic()<deadline,response
        time.sleep(.02)


def rows(response):
    return [{v['field']:v['value'] for v in row} for row in response['results']]


def execute(api, group, query, **kwargs):return rows(wait(api,start(api,group,query,**kwargs)))


def test_insights_nested_filters_sort_dedup_cli_and_record(emulator,name):
    process,endpoint,_=emulator();api=client(endpoint)
    setup(api,name);setup(api,name+'-other');setup(api,name+'-unselected')
    base=int(time.time())*1000-10000
    entries=[{'level':'INFO','params':{'job_id':'JOB-1'},'text':'alpha'},
             {'level':'TRACE','params':{'job_id':'JOB-1'},'text':'hidden'},
             {'level':'INFO','params':{'job_id':'JOB-2'},'text':'other job'},
             {'level':'INFO','params':{'job_id':'JOB-1'},'text':'alpha'},
             {'level':'DEBUG','params':{'job_id':'JOB-1'},'text':'delta'}]
    events=put(api,name,entries,base)
    put(api,name+'-other',[{'level':'INFO','params':{'job_id':'JOB-1'},'text':'remote'}],base+100)
    put(api,name+'-unselected',[entries[0]],base+200)
    query="fields @timestamp, @message, params.job_id, text | filter params.job_id = 'JOB-1' | filter level != 'TRACE' | filter ispresent(text) | filter level like /INFO|DEBUG/ | sort @timestamp desc | dedup text"
    identifier=start(api,None,query,logGroupNames=[name,name+'-other',name])
    response=wait(api,identifier);result=rows(response)
    assert [v['text'] for v in result]==['remote','delta','alpha']
    assert response['statistics']['recordsScanned']==6
    assert response['statistics']['recordsMatched']==4
    assert response['statistics']['bytesScanned']>sum(len(v['message'].encode()) for v in events)
    assert all(v['params.job_id']=='JOB-1' for v in result)
    record=api.get_log_record(logRecordPointer=result[1]['@ptr'])['logRecord']
    assert record['text']=='delta' and record['params.job_id']=='JOB-1'
    assert record['@log']=='000000000000:'+name and record['@logStream']=='app'
    assert record['@message']==events[-1]['message']
    assert int(record['@timestamp'])==events[-1]['timestamp']
    assert int(record['@ingestionTime'])>=events[-1]['timestamp']
    assert len(result[1]['@timestamp'])==23
    started=json.loads(cli(endpoint,'logs','start-query','--log-group-name',name,
        '--start-time',str(base//1000),'--end-time',str(base//1000+1),'--query-string',query))['queryId']
    wait(api,started)
    assert [v['text'] for v in rows(json.loads(cli(endpoint,'logs','get-query-results','--query-id',started)))]==['delta','alpha']
    with pytest.raises(ClientError,match='InvalidParameterException'):api.stop_query(queryId=identifier)
    stats_query="filter ispresent(text) | filter level like /INFO|DEBUG/ | filter params.job_id='JOB-1' | stats count(*) as total by text | sort total desc | limit 1"
    aggregate=start(api,None,stats_query,logGroupNames=[name,name+'-other'])
    aggregate_response=wait(api,aggregate)
    assert rows(aggregate_response)==[{'total':'2','text':'alpha'}]
    assert aggregate_response['statistics']['recordsMatched']==4
    cli_result=json.loads(cli(endpoint,'logs','get-query-results','--query-id',aggregate))
    assert rows(cli_result)==rows(aggregate_response)
    assert cli_result['statistics']['recordsMatched']==4
    process.kill();process.wait(timeout=10);emulator()
    assert rows(api.get_query_results(queryId=aggregate))==rows(aggregate_response)
    assert api.get_query_results(queryId=aggregate)['statistics']==aggregate_response['statistics']
    assert rows(api.get_query_results(queryId=identifier))==result
    api.delete_log_group(logGroupName=name)
    assert rows(api.get_query_results(queryId=identifier))==result
    with pytest.raises(ClientError,match='ResourceNotFoundException'):api.get_log_record(logRecordPointer=result[1]['@ptr'])
    setup(api,name);put(api,name,['replacement'])
    with pytest.raises(ClientError,match='ResourceNotFoundException'):api.get_log_record(logRecordPointer=result[1]['@ptr'])


def test_insights_exact_numbers_or_quoted_operators_and_deep_paths(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint);setup(api,name)
    put(api,name,['{"n":2,"id":"a","type":"A","text":"REQ|42>=ok"}',
                  '{"n":2.0,"id":"b","type":"B"}',
                  '{"n":"02","id":"c","type":"C"}',
                  '{"n":2.0000000000000000000000001,"id":"d","type":"D"}',
                  '{"n":9007199254740993,"id":"e"}',
                  '{"n":9007199254740992,"id":"f"}',
                  '{"id":"g"}', 'plain log'])
    for predicate in ['n=2','n==2.0','n=02',"n=2 or n=9007199254740993 | filter n=2"]:
        assert [v['id'] for v in execute(api,name,'fields id | filter '+predicate)]==['a','b','c']
    assert [v['id'] for v in execute(api,name,'fields id | filter n = 9007199254740993')]==['e']
    assert [v['id'] for v in execute(api,name,'fields id | filter n = 2.0000000000000000000000001')]==['d']
    assert [v['id'] for v in execute(api,name,"display id | where (type='A')oR(type='B' or (type='C')) | order @timestamp desc")]==['c','b','a']
    assert [v['id'] for v in execute(api,name,"fields id | filter text='REQ|42>=ok'")]==['a']
    absent=execute(api,name,"fields missing | filter missing != 'anything' | limit 1")
    assert absent[0]['missing']==''
    nested="fields id | filter "+'n=0 or ('*1000+"type='B'"+')'*1000
    assert [v['id'] for v in execute(api,name,nested)]==['b']
    assert execute(api,name,'fields id | filter a'+'.a'*4900+' = 1')==[]
    assert execute(api,name,"fields id | filter id='"+'😀'*4990+"'")==[]
    assert execute(api,name,'fields id | limit 0')==[]


def test_insights_dedup_top_limit_ties_and_tuple_boundaries(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint);setup(api,name)
    base=int(time.time())*1000-10000
    # Later candidates replace selected duplicates, and discarded tuples can re-enter the top N.
    put(api,name,[{'id':'A','score':'z'}, {'id':'B','score':'y'}, {'id':'C','score':'x'},
                  {'id':'A','score':'a'}, {'id':'B','score':'b'}, {'id':'C','score':'c'}],base)
    assert [(v['id'],v['score']) for v in execute(api,name,'fields id, score | sort score asc | dedup id | limit 2')]==[('A','a'),('B','b')]
    assert [v['id'] for v in execute(api,name,'fields id | dedup id | limit 2')]==['C','B']
    assert [v['id'] for v in execute(api,name,'fields id | sort @timestamp desc',limit=2)]==['C','B']
    put(api,name,[{'id':'tie1','score':'same'},{'id':'tie2','score':'same'}],base+100)
    assert [v['id'] for v in execute(api,name,"fields id | filter score='same' | sort score desc")]==['tie1','tie2']
    # A second batch at exactly the same timestamp checks the timestamp tie-break.
    put(api,name,[{'id':'tie3','score':'same'}],base+101)
    assert [v['id'] for v in execute(api,name,"fields id | filter score='same' | sort @timestamp desc")]==['tie3','tie2','tie1']
    put(api,name,[{'a':'x\u0000y','b':'z'},{'a':'x','b':'y\u0000z'}],base+200)
    assert len(execute(api,name,'fields a, b | filter a != "" | dedup a,b'))==3
    # Numeric fields use Floci's lexical ordering for non-time sorts.
    put(api,name,[{'id':'n2','n':2},{'id':'n10','n':10}],base+300)
    assert [v['id'] for v in execute(api,name,'fields id | filter n=2 or n=10 | sort n asc')]==['n10','n2']


def test_insights_invalid_syntax_is_failed_not_partial_success(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint);setup(api,name);put(api,name,[{'level':'INFO','n':1}])
    predicates=["level >= 'INFO'","level <= 'INFO'","level =~ /INFO/","level > 'INFO'",
        "level in ['INFO']","level='INFO' || level='ERROR'",
        "(level='INFO' || level='ERROR')","level='INFO' or","level='INFO' and level='ERROR'",
        "not level='INFO'","level!=INFO=oops","`level`='INFO'",
        "1+1=2 or level='INFO'","level.='INFO'","level='INFO' x","(level='INFO'","level='INFO",
        "level=INFO","level=1+1","n=1or n=2","level='INFO\\' or level='ERROR'","()"]
    queries=['','  ','fields @message |','fields @message || sort @timestamp',
             'fields @message | stats percentile(n)','fields @message | parse @message "*" as x',
             'sort','sort @timestamp sideways','sort @timestamp desc ignored','dedup','limit abc','limit -1']
    for query in queries+['fields @message | filter '+v for v in predicates]:
        response=wait(api,start(api,name,query),'Failed')
        assert response['results']==[] and response['statistics']['recordsMatched']==0,query
    assert execute(api,name,"fields level | filter level='INFO'")[0]['level']=='INFO'


def test_insights_time_selectors_validation_and_account_region_scope(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint);setup(api,name)
    base=int(time.time())*1000-10000;put(api,name,['at-start','after-start'],base)
    arn=api.describe_log_groups()['logGroups'][0]['logGroupArn']
    identifier=start(api,None,logGroupIdentifiers=[name,arn,arn+':',arn+':*'],startTime=base//1000,endTime=base//1000)
    response=wait(api,identifier)
    assert [v['@message'] for v in rows(response)]==['at-start']
    assert response['statistics']['recordsScanned']==1
    for other in [client(endpoint,account='111122223333'),client(endpoint,region='us-west-2')]:
        setup(other,name);put(other,name,['other scope'],base)
        assert [v['@message'] for v in execute(other,name,'fields @message')]==['other scope']
        for call in [lambda:other.get_query_results(queryId=identifier),lambda:other.stop_query(queryId=identifier),
                     lambda:other.get_log_record(logRecordPointer=rows(response)[0]['@ptr']),
                     lambda:start(other,None,logGroupIdentifiers=[arn])]:
            with pytest.raises(ClientError,match='ResourceNotFoundException'):call()
        assert all(v['queryId']!=identifier for v in other.describe_queries()['queries'])
    for change in [{'logGroupNames':[]},{'logGroupIdentifiers':[]},{'logGroupName':''},
                   {'limit':0},{'limit':100001},{'startTime':-1},{'endTime':-1},
                   {'startTime':20,'endTime':10},{'startTime':9223372036854775807},
                   {'queryString':'a'*10001},{'queryLanguage':'nope'}]:
        with pytest.raises(ClientError,match='InvalidParameterException'):start(api,name,**change)
    with pytest.raises(ClientError,match='InvalidParameterException'):start(api,None)
    with pytest.raises(ClientError,match='InvalidParameterException'):start(api,None,logGroupNames=[name]*51)
    with pytest.raises(ClientError,match='ResourceNotFoundException'):start(api,'missing')
    for language in ['SQL','PPL']:
        with pytest.raises(ClientError,match='NotImplemented'):start(api,name,queryLanguage=language)
    for action in [api.get_query_results,api.stop_query]:
        with pytest.raises(ClientError,match='ResourceNotFoundException'):action(queryId='missing')


def test_insights_result_and_query_pagination_restart_and_expiration(emulator,name):
    process,endpoint,database=emulator();api=client(endpoint);setup(api,name)
    put(api,name,[str(i) for i in range(10025)])
    identifier=start(api,name,'fields @message | sort @timestamp asc',limit=10025)
    first=wait(api,identifier);assert len(first['results'])==10000 and 'nextToken' in first
    second=api.get_query_results(queryId=identifier,nextToken=first['nextToken'],maxItems=10)
    assert [v['@message'] for v in rows(second)]==[str(i) for i in range(10000,10010)]
    process.kill();process.wait(timeout=10);emulator()
    third=api.get_query_results(queryId=identifier,nextToken=second['nextToken'])
    assert [v['@message'] for v in rows(third)]==[str(i) for i in range(10010,10025)] and 'nextToken' not in third
    empty=api.get_query_results(queryId=identifier,maxItems=0)
    assert empty['results']==[] and 'nextToken' in empty
    assert len(api.get_query_results(queryId=identifier,nextToken=empty['nextToken'],maxItems=5)['results'])==5
    other=start(api,name,'fields @message | limit 1');wait(api,other)
    for target,ident in [(api,other),(client(endpoint,region='us-west-2'),identifier)]:
        with pytest.raises(ClientError):target.get_query_results(queryId=ident,nextToken=first['nextToken'])
    listing=api.describe_queries(logGroupName=name,status='Complete',maxResults=1)
    assert listing['queries'][0]['queryId']==other and 'nextToken' in listing
    tail=api.describe_queries(logGroupName=name,status='Complete',maxResults=2,nextToken=listing['nextToken'])
    assert [v['queryId'] for v in tail['queries']]==[identifier]
    with pytest.raises(ClientError,match='InvalidParameterException'):api.describe_queries(nextToken=listing['nextToken'])
    assert api.describe_queries(queryLanguage='SQL')['queries']==[]
    cursor=json.loads(base64.urlsafe_b64decode(first['nextToken']+'='*(-len(first['nextToken'])%4)))
    cursor['expires']=0
    expired=base64.urlsafe_b64encode(json.dumps(cursor).encode()).decode().rstrip('=')
    with pytest.raises(ClientError,match='InvalidParameterException'):api.get_query_results(queryId=identifier,nextToken=expired)
    with sqlite3.connect(database) as db:db.execute('UPDATE logs_queries SET expires=0 WHERE id=?',(identifier,))
    with pytest.raises(ClientError,match='ResourceNotFoundException'):api.get_query_results(queryId=identifier)
    deadline=time.monotonic()+5
    while True:
        with sqlite3.connect(database) as db:remaining=db.execute('SELECT COUNT(*) FROM logs_query_results WHERE query_id=?',(identifier,)).fetchone()[0]
        if remaining==0:break
        assert time.monotonic()<deadline;time.sleep(.02)
    assert len(api.filter_log_events(logGroupName=name)['events'])==10000


def test_insights_crash_snapshot_failed_completion_cancel_timeout_and_admission(emulator,name):
    process,endpoint,database=emulator();api=client(endpoint);setup(api,name);put(api,name,['original'])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_query_result BEFORE INSERT ON logs_query_results BEGIN SELECT RAISE(ABORT,'failed result commit'); END")
    identifier=start(api,name)
    deadline=time.monotonic()+10
    while api.get_query_results(queryId=identifier)['status']!='Running':
        assert time.monotonic()<deadline;time.sleep(.02)
    put(api,name,['after admission'])
    time.sleep(.15)
    assert api.get_query_results(queryId=identifier)['results']==[]
    with sqlite3.connect(database) as db:assert db.execute('SELECT COUNT(*) FROM logs_query_results').fetchone()[0]==0
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_query_result')
    process,_,_=emulator()
    assert [v['@message'] for v in rows(wait(api,identifier))]==['original']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_query_result BEFORE INSERT ON logs_query_results BEGIN SELECT RAISE(ABORT,'failed result commit'); END")
    cancelled=start(api,name)
    deadline=time.monotonic()+10
    while api.get_query_results(queryId=cancelled)['status']!='Running':
        assert time.monotonic()<deadline;time.sleep(.02)
    assert api.stop_query(queryId=cancelled)['success']
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_query_result')
    time.sleep(.15)
    assert wait(api,cancelled,'Cancelled')['results']==[]
    with pytest.raises(ClientError,match='InvalidParameterException'):api.stop_query(queryId=cancelled)
    # Hold admission in Scheduled to exercise quotas and cancellation without timing assumptions.
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER hold_query BEFORE UPDATE OF status ON logs_queries WHEN NEW.status='Running' BEGIN SELECT RAISE(ABORT,'hold scheduled'); END")
    pending=[start(api,name,'fields @message | limit 1') for _ in range(100)]
    with pytest.raises(ClientError,match='LimitExceededException'):start(api,name)
    for query in pending[:-1]:assert api.stop_query(queryId=query)['success']
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER hold_query')
        db.execute("UPDATE logs_queries SET status='Running',started=? WHERE id=?",(int(time.time()*1000)-3600001,pending[-1]))
    emulator()
    assert wait(api,pending[-1],'Timeout')['results']==[]
    assert len(wait(api,start(api,name))['results'])==2


def test_insights_upgrade_and_module_removal_preserve_results(emulator,name):
    legacy=os.environ.get('AWS_MOCK_LOGS_LEGACY_BINARY');without=os.environ.get('AWS_MOCK_WITHOUT_LOGS_BINARY')
    if not legacy or not without:pytest.skip('Set legacy and without-Logs binaries for migration checks')
    process,endpoint,_=emulator(executable=str(Path(legacy).resolve()));api=client(endpoint);setup(api,name);put(api,name,['legacy logs'])
    process.kill();process.wait(timeout=10)
    process,_,_=emulator();identifier=start(api,name);saved=wait(api,identifier)
    process.kill();process.wait(timeout=10)
    process,_,_=emulator(executable=str(Path(without).resolve()))
    process.kill();process.wait(timeout=10);emulator()
    actual=api.get_query_results(queryId=identifier)
    assert actual['results']==saved['results'] and actual['statistics']==saved['statistics']
    assert [v['@message'] for v in execute(api,name,'fields @message')]==['legacy logs']


def test_insights_bounded_selection_matches_full_sort_and_dedup(emulator,name):
    import random
    _,endpoint,_=emulator();api=client(endpoint);setup(api,name)
    randomizer=random.Random(51493)
    messages=[{'id':str(randomizer.randrange(31)), 'score':str(randomizer.randrange(100)), 'sequence':i}
              for i in range(1200)]
    put(api,name,messages)
    for descending in [False,True]:
        for dedup in [False,True]:
            expected=sorted(messages,key=lambda v:v['score'],reverse=descending)
            if dedup:
                seen=set();expected=[v for v in expected if v['id'] not in seen and not seen.add(v['id'])]
            query='fields id, score, sequence | sort score '+('desc' if descending else 'asc')
            if dedup:query+=' | dedup id'
            query+=' | limit 7'
            actual=execute(api,name,query)
            assert [(v['id'],v['score'],int(v['sequence'])) for v in actual]==[(v['id'],v['score'],v['sequence']) for v in expected[:7]]
