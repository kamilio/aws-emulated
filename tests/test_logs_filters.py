import json
import time
from pathlib import Path

import pytest
from botocore.exceptions import ClientError

from test_logs import client, messages, setup

CASES = [case for kind in ['text','json','space'] for case in json.loads(Path(f'tests/fixtures/logs-patterns-{kind}.json').read_text())['cases']]


def test_logs_patterns_match_recorded_aws_responses(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    for case in CASES:
        if 'error' in case:
            with pytest.raises(ClientError) as error:
                api.test_metric_filter(**case['request'])
            assert error.value.response['Error']['Code'] == case['error']['code'], case['id']
        else:
            response = api.test_metric_filter(**case['request'])
            assert response['matches'] == case['response']['matches'], case['id']


def test_logs_filtered_pages_cross_empty_scans_restart_and_token_scope(emulator, name):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    setup(api,name,('app','other'))
    now = int(time.time()*1000)-10000
    # An entire scan page can contain no matches. Its token still advances.
    api.put_log_events(logGroupName=name,logStreamName='app',logEvents=[{'timestamp':now+i,'message':'quiet'} for i in range(10000)])
    api.put_log_events(logGroupName=name,logStreamName='app',logEvents=[{'timestamp':now+10000+i,'message':text} for i,text in enumerate(['ERROR first','quiet','ERROR second','WARN third'])])
    first = api.filter_log_events(logGroupName=name,filterPattern='?ERROR ?WARN',limit=1)
    assert first['events'] == [] and 'nextToken' in first
    process.kill();process.wait(timeout=10);emulator()
    pages = list(api.get_paginator('filter_log_events').paginate(logGroupName=name,filterPattern='?ERROR ?WARN',nextToken=first['nextToken'],PaginationConfig={'PageSize':1}))
    assert [message for page in pages for message in messages(page)] == ['ERROR first','ERROR second','WARN third']
    for change in [{'filterPattern':'ERROR'},{'logStreamNamePrefix':'app'},{'endTime':now+20000}]:
        args = {'logGroupName':name,'filterPattern':'?ERROR ?WARN','nextToken':first['nextToken']}
        args.update(change)
        with pytest.raises(ClientError,match='InvalidParameterException'):api.filter_log_events(**args)
    descending = list(api.get_paginator('filter_log_events').paginate(logGroupName=name,filterPattern='%ERROR|WARN%',startTime=now,startFromHead=False,PaginationConfig={'PageSize':1}))
    assert [message for page in descending for message in messages(page)] == ['WARN third','ERROR second','ERROR first']
    assert messages(api.filter_log_events(logGroupName=name,logStreamNamePrefix='other',filterPattern='ERROR')) == []


def test_logs_filter_byte_pages_validation_and_ascii_regex_classes(emulator, name):
    _,endpoint,_ = emulator();api=client(endpoint);setup(api,name)
    now=int(time.time()*1000)
    for i in range(3):
        api.put_log_events(logGroupName=name,logStreamName='app',logEvents=[{'timestamp':now+i,'message':'x'*600000 if i<2 else 'ERROR'}])
    first=api.filter_log_events(logGroupName=name,filterPattern='ERROR')
    assert first['events']==[] and 'nextToken' in first
    second=api.filter_log_events(logGroupName=name,filterPattern='ERROR',nextToken=first['nextToken'])
    assert messages(second)==['ERROR'] and 'nextToken' not in second
    for pattern in ['ERROR!', '"missing', '?', 'a'*1025, '%(x)%', r'%\p{L}%', '%x++%', '%x% %y%']:
        with pytest.raises(ClientError,match='InvalidParameterException'):api.filter_log_events(logGroupName=name,filterPattern=pattern)
    for pattern, expected in [(r'%^\d$%', ['1']), (r'%^\D$%', ['١','é',' ']),(r'%^\w$%', ['1']),(r'%^\W$%', ['١','é',' ']),(r'%^[\d]$%', ['1'])]:
        result=api.test_metric_filter(filterPattern=pattern,logEventMessages=['1','١','é',' '])
        assert [m['eventMessage'] for m in result['matches']]==expected
    for invalid in [[],['x']*51,[4],['']]:
        with pytest.raises(ClientError,match='InvalidParameterException'):api.test_metric_filter(filterPattern='',logEventMessages=invalid)
    assert messages(api.filter_log_events(logGroupName=name,filterPattern='[ip, status]')) == []


def test_logs_json_patterns_boolean_precedence_selectors_and_paging(emulator, name):
    process, endpoint, _ = emulator();api=client(endpoint);setup(api,name)
    rows = [{'level':'ERROR','latency':1},{'level':'WARN','latency':10},{'level':'WARN','latency':'10'},{'level':'INFO','latency':100},{'a.b':[{}, {'name':'worker','ok':True}]}]
    now=int(time.time()*1000)
    api.put_log_events(logGroupName=name,logStreamName='app',logEvents=[{'timestamp':now+i,'message':json.dumps(row)} for i,row in enumerate(rows)])
    pattern='{ $.level = "ERROR" || ($.level = "WARN" && $.latency >= 10) }'
    first=api.filter_log_events(logGroupName=name,filterPattern=pattern,limit=1)
    assert [json.loads(message) for message in messages(first)]==rows[:1]
    process.kill();process.wait(timeout=10);emulator()
    rest=list(api.get_paginator('filter_log_events').paginate(logGroupName=name,filterPattern=pattern,nextToken=first['nextToken'],PaginationConfig={'PageSize':1}))
    assert [json.loads(message) for page in rest for message in messages(page)]==rows[1:2]
    assert [json.loads(message) for message in messages(api.filter_log_events(logGroupName=name,filterPattern="{ $.['a.b'][1].ok IS TRUE }"))]==rows[4:]
    for pattern in ['{ $.a[*].b[*] = 1 }','{ $.a[*] = 1 || $.b[*] = 1 || $.c[*] = 1 || $.d[*] = 1 }','{ '+'('*40+'$.a = 1'+')'*40+' }']:
        with pytest.raises(ClientError,match='InvalidParameterException'):api.test_metric_filter(filterPattern=pattern,logEventMessages=['{}'])
    assert api.test_metric_filter(filterPattern='{ $.a < 1e2147483647 }',logEventMessages=['{"a":1}'])['matches'][0]['eventNumber']==1


def test_logs_access_log_fields_and_extracted_values(emulator, name):
    _,endpoint,_=emulator();api=client(endpoint);setup(api,name)
    lines=[
        '127.0.0.1 - alice [25/Nov/2026:12:00:00 +0000] "GET /missing HTTP/1.1" 404 123',
        '127.0.0.1 - bob [25/Nov/2026:12:00:01 +0000] "GET /ok HTTP/1.1" 200 1200',
        '127.0.0.1 - alice [25/Nov/2026:12:00:02 +0000] "GET /denied HTTP/1.1" 403 20',
        '127.0.0.1 - alice [25/Nov/2026:12:00:03 +0000] "GET /large HTTP/1.1" 429 2e2',
    ]
    pattern='[ip, ident, user, timestamp, request, status = 4*, bytes >= 100]'
    now=int(time.time()*1000)
    api.put_log_events(logGroupName=name,logStreamName='app',logEvents=[{'timestamp':now+i,'message':line} for i,line in enumerate(lines)])
    pages=list(api.get_paginator('filter_log_events').paginate(logGroupName=name,filterPattern=pattern,PaginationConfig={'PageSize':1}))
    assert [message for page in pages for message in messages(page)] == [lines[0],lines[3]]
    matched=api.test_metric_filter(filterPattern=pattern,logEventMessages=lines)['matches']
    assert [event['eventNumber'] for event in matched]==[1,4]
    assert matched[0]['extractedValues']=={'$ip':'127.0.0.1','$ident':'-','$user':'alice','$timestamp':'25/Nov/2026:12:00:00 +0000','$request':'GET /missing HTTP/1.1','$status':'404','$bytes':'123'}
    result=api.test_metric_filter(filterPattern='[first, ..., last=%done%]',logEventMessages=['α middle words done'])['matches']
    assert result[0]['extractedValues']=={'$first':'α','$2':'middle','$3':'words','$last':'done'}
    for pattern in ['[a=%1%,b=%2%,c=%3%]','[a=(1)]','[a IS NULL]']:
        with pytest.raises(ClientError,match='InvalidParameterException'):api.test_metric_filter(filterPattern=pattern,logEventMessages=['1 2 3'])


@pytest.mark.parametrize('pattern,expected', [
    ('"ERROR" - "Unauthorized"', [1]),
    ('ERROR - Unauthorized', [1]),
    ('ERROR - \t "Unauthorized"', [1]),
    ('- "Unauthorized"', [1, 3]),
])
def test_whitespace_after_exclusion_applies_to_testing_events_and_metric_filters(emulator, name, pattern, expected):
    process, endpoint, _ = emulator(); api = client(endpoint); setup(api, name)
    lines = ['ERROR permitted', 'ERROR Unauthorized', 'INFO permitted', 'Unauthorized']
    tested = api.test_metric_filter(filterPattern=pattern, logEventMessages=lines)['matches']
    assert [row['eventNumber'] for row in tested] == expected
    api.put_metric_filter(logGroupName=name, filterName='errors', filterPattern=pattern,
        metricTransformations=[{'metricName':'Errors','metricNamespace':'Local/Spacing','metricValue':'1'}])
    now = int(time.time() * 1000)
    api.put_log_events(logGroupName=name, logStreamName='app', logEvents=[{'timestamp':now+i,'message':line} for i,line in enumerate(lines)])
    process.kill(); process.wait(timeout=10); emulator()
    assert api.describe_metric_filters(logGroupName=name)['metricFilters'][0]['filterPattern'] == pattern
    pages = api.get_paginator('filter_log_events').paginate(logGroupName=name, filterPattern=pattern, PaginationConfig={'PageSize':1})
    assert [row['message'] for page in pages for row in page['events']] == [lines[i-1] for i in expected]
    for invalid in ['- ', 'ERROR - ', 'ERROR - - "Unauthorized"']:
        with pytest.raises(ClientError, match='InvalidParameterException'):
            api.test_metric_filter(filterPattern=invalid, logEventMessages=lines)
