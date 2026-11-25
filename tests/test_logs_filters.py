import json
import time
from pathlib import Path

import pytest
from botocore.exceptions import ClientError

from test_logs import client, messages, setup

CASES = json.loads(Path('tests/fixtures/logs-patterns-text.json').read_text())['cases']


def test_logs_text_patterns_match_recorded_aws_responses(emulator):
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
    with pytest.raises(ClientError,match='NotImplemented'):api.filter_log_events(logGroupName=name,filterPattern='{ $.level = "ERROR" }')
