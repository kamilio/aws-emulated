import os
import json
import time

import pytest
from test_lambda_runtime import create, invoke
from test_logs import setup
from test_logs_subscriptions import client, put, start, wait_sql

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA')!='1',reason='Requires Docker and the official Lambda Python runtime')


def test_native_lambda_subscription_alias_and_shared_log_group_recursion(emulator):
    _,endpoint,database=start(emulator);logs,api=[client(endpoint,v) for v in ['logs','lambda']]
    setup(logs,'application')
    source='''import base64,gzip,json
received=[]
def handler(event,context):
 if event.get('inspect'): return received
 payload=json.loads(gzip.decompress(base64.b64decode(event['awslogs']['data'])))
 received.append(payload)
 print('processor-output '+json.dumps({'payload':payload,'version':context.function_version}),flush=True)
 return len(received)
'''
    function=create(api,'subscription-processor',source,Publish=True,LoggingConfig={'LogGroup':'application'})
    alias=api.create_alias(FunctionName='subscription-processor',Name='live',FunctionVersion=function['Version'])['AliasArn']
    logs.put_subscription_filter(logGroupName='application',filterName='process',filterPattern='',destinationArn=alias)
    put(logs,'manual input 界')
    def captured():
        result=[]
        for event in logs.filter_log_events(logGroupName='application')['events']:
            if event['message'].startswith('processor-output '):
                record=json.loads(event['message'].split('processor-output ',1)[1])
                assert record['version']==function['Version']
                result.append(record['payload'])
        return result
    def received(message):
        deadline=time.monotonic()+20
        while time.monotonic()<deadline:
            payloads=captured()
            if any(message in e['message'] for p in payloads for e in p['logEvents']):return payloads
            time.sleep(.2)
        raise AssertionError(payloads)
    first=received('manual input 界')
    assert first[0]['logStream']=='app' and first[0]['subscriptionFilters']==['process']
    create(api,'subscription-producer','def handler(event,context):\n print("producer-native",flush=True)\n return True\n',LoggingConfig={'LogGroup':'application'})
    response,_=invoke(api,'subscription-producer')
    assert 'FunctionError' not in response
    payloads=received('producer-native')
    assert any('subscription-producer[' in p['logStream'] for p in payloads)
    assert not any('subscription-processor[' in p['logStream'] for p in payloads)
    wait_sql(database,'SELECT count(*) FROM logs_subscription_pending',0)
    wait_sql(database,'SELECT count(*) FROM lambda_events',0)
    before=captured();time.sleep(1.5)
    after=captured()
    assert after==before
    stored=logs.filter_log_events(logGroupName='application')['events']
    assert any('processor-output' in v['message'] for v in stored)
    api.delete_function(FunctionName='subscription-producer');api.delete_alias(FunctionName='subscription-processor',Name='live')
    api.delete_function(FunctionName='subscription-processor')


def test_single_log_event_exceeding_lambda_envelope_limit_is_not_retried_forever(emulator):
    import random
    import sqlite3
    import string
    _,endpoint,database=start(emulator);logs,api=[client(endpoint,v) for v in ['logs','lambda']]
    setup(logs,'application')
    function=create(api,'oversize-subscription')
    logs.put_subscription_filter(logGroupName='application',filterName='process',filterPattern='',destinationArn=function['FunctionArn'])
    message=''.join(random.Random(882).choices(string.printable[:-6],k=1040000))
    put(logs,message)
    wait_sql(database,'SELECT disabled_until>0 FROM logs_subscription_filters',1)
    with sqlite3.connect(database) as db:
        assert 'Async Lambda payload exceeds' in db.execute('SELECT last_error FROM logs_subscription_filters').fetchone()[0]
        assert db.execute('SELECT count(*) FROM logs_subscription_pending').fetchone()[0]==0
        assert db.execute('SELECT count(*) FROM lambda_events').fetchone()[0]==0
    assert logs.get_log_events(logGroupName='application',logStreamName='app')['events'][0]['message']==message
    api.delete_function(FunctionName='oversize-subscription')
