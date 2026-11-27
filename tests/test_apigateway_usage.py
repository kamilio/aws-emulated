import datetime
import json
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor

import requests

from test_apigateway import start, deploy
from test_apigateway_mock import setup
from test_apigatewayv2 import error
from test_sns import client


def protected(api, endpoint, stage='prod'):
    aid, rid = setup(api, response_template='{"key":"$context.identity.apiKey","id":"$context.identity.apiKeyId"}')
    api.update_method(restApiId=aid, resourceId=rid, httpMethod='ANY', patchOperations=[{'op':'replace','path':'/apiKeyRequired','value':'true'}])
    deploy(api, aid, stage=stage)
    return aid, rid, endpoint + f'/_aws/apigateway-rest/{aid}/{stage}/'


def key_plan(api, aid, **settings):
    key = api.create_api_key(name='development', enabled=True)
    plan = api.create_usage_plan(name='development', apiStages=[{'apiId':aid,'stage':'prod'}], **settings)
    api.create_usage_plan_key(usagePlanId=plan['id'], keyId=key['id'], keyType='API_KEY')
    return key, plan


def call(url, key=None, method='GET'):
    return requests.request(method, url, headers={'X-API-Key':key['value']} if key else {}, timeout=10)


def usage(api, plan, key, day=None):
    day = day or datetime.datetime.now(datetime.timezone.utc).date().isoformat()
    return api.get_usage(usagePlanId=plan['id'], keyId=key['id'], startDate=day, endDate=day)['items'][key['id']][0]


def test_api_keys_scope_values_filters_tags_pagination_atomic_updates_and_restart(emulator):
    process, endpoint, database = start(emulator); api = client(endpoint,'apigateway')
    first = api.create_api_key(name='team-alpha', value='a' * 24, tags={'Team':'alpha'}, customerId='customer')
    second = api.create_api_key(name='team-beta', enabled=True)
    third = api.create_api_key(name='other', enabled=True)
    assert not first['enabled'] and len(first['value']) == 24
    assert 'value' not in api.get_api_key(apiKey=first['id'])
    assert api.get_api_key(apiKey=first['id'], includeValue=True)['value'] == first['value']
    pages = list(api.get_paginator('get_api_keys').paginate(nameQuery='team-', includeValues=False, PaginationConfig={'PageSize':1}))
    assert {v['id'] for p in pages for v in p['items']} == {first['id'],second['id']}
    assert all('value' not in v for p in pages for v in p['items'])
    error('BadRequestException',api.get_api_keys,nameQuery='other',includeValues=False,position=pages[0]['position'])
    assert api.get_api_keys(customerId='customer',includeValues=True)['items'][0]['value'] == first['value']
    error('ConflictException',api.create_api_key,value=first['value'])
    error('BadRequestException',api.create_api_key,value='short')
    for other in [client(endpoint,'apigateway',region='eu-west-1'),client(endpoint,'apigateway',account='111111111111')]:
        assert other.get_api_keys()['items'] == []
        error('NotFoundException',other.get_api_key,apiKey=first['id'])
        other.create_api_key(value=first['value'])
        legacy=other.create_api_key(value='legacySharedValue1234567890',generateDistinctId=False,name='other-account')
        assert legacy['id']==legacy['value']
    local=api.create_api_key(value='legacySharedValue1234567890',generateDistinctId=False,name='local-account')
    assert api.get_api_key(apiKey=local['id'])['name']=='local-account'
    assert client(endpoint,'apigateway',account='111111111111').get_api_key(apiKey=local['id'])['name']=='other-account'
    api.delete_api_key(apiKey=local['id'])
    assert client(endpoint,'apigateway',account='111111111111').get_api_key(apiKey=local['id'])['name']=='other-account'
    arn='arn:aws:apigateway:us-east-1::/apikeys/'+first['id']
    api.tag_resource(resourceArn=arn,tags={'Team':'updated','Remove':'yes'});api.untag_resource(resourceArn=arn,tagKeys=['Remove'])
    assert api.get_tags(resourceArn=arn)['tags'] == {'Team':'updated'}
    error('BadRequestException',api.update_api_key,apiKey=first['id'],patchOperations=[{'op':'replace','path':'/name','value':'lost'},{'op':'replace','path':'/value','value':'b'*24}])
    assert api.get_api_key(apiKey=first['id'])['name']=='team-alpha'
    expected_page=api.get_api_keys(nameQuery='team-',includeValues=False,position=pages[0]['position'],limit=1)['items']
    assert [v['id'] for v in expected_page]==[v['id'] for v in pages[1]['items']]
    process.kill();process.wait(timeout=10);start(emulator)
    assert api.get_api_key(apiKey=second['id'],includeValue=True)['value']==second['value']
    assert api.get_api_keys(nameQuery='team-',includeValues=False,position=pages[0]['position'],limit=1)['items']==expected_page
    for key in [first,second,third]:api.delete_api_key(apiKey=key['id'])
    assert api.get_api_keys()['items']==[]


def test_required_key_deployment_snapshot_live_disable_detach_and_stage_cleanup(emulator):
    _, endpoint, _ = start(emulator);api=client(endpoint,'apigateway')
    aid,rid=setup(api);deploy(api,aid);url=endpoint+f'/_aws/apigateway-rest/{aid}/prod/'
    api.update_method(restApiId=aid,resourceId=rid,httpMethod='ANY',patchOperations=[{'op':'replace','path':'/apiKeyRequired','value':'true'}])
    assert call(url).status_code==200
    deploy(api,aid);assert call(url).status_code==403
    key,plan=key_plan(api,aid)
    assert call(url,key).status_code==200 and call(url,{'value':'wrong'}).status_code==403
    assert usage(api,plan,key)==[0,0]
    api.update_api_key(apiKey=key['id'],patchOperations=[{'op':'replace','path':'/enabled','value':'false'}])
    assert call(url,key).status_code==403
    api.update_api_key(apiKey=key['id'],patchOperations=[{'op':'replace','path':'/enabled','value':'true'}])
    assert call(url,key).status_code==200
    other=api.create_usage_plan(name='overlap',apiStages=[{'apiId':aid,'stage':'prod'}])
    error('ConflictException',api.create_usage_plan_key,usagePlanId=other['id'],keyId=key['id'],keyType='API_KEY')
    empty=api.create_usage_plan(name='empty');api.create_usage_plan_key(usagePlanId=empty['id'],keyId=key['id'],keyType='API_KEY')
    error('ConflictException',api.update_usage_plan,usagePlanId=empty['id'],patchOperations=[{'op':'add','path':'/apiStages','value':aid+':prod'}])
    assert api.get_usage_plan(usagePlanId=empty['id'])['apiStages']==[]
    api.delete_usage_plan_key(usagePlanId=plan['id'],keyId=key['id']);assert call(url,key).status_code==403
    legacy=api.create_api_key(enabled=True,stageKeys=[{'restApiId':aid,'stageName':'prod'}])
    assert call(url,legacy).status_code==200
    api.delete_stage(restApiId=aid,stageName='prod')
    assert api.get_usage_plan(usagePlanId=plan['id'])['apiStages']==[]
    assert api.get_usage_plan(usagePlanId=other['id'])['apiStages']==[]
    assert api.get_api_key(apiKey=legacy['id'])['stageKeys']==[]
    deploy(api,aid);assert call(url,legacy).status_code==403


def test_usage_quota_is_shared_across_stages_atomic_and_survives_restart(emulator):
    process, endpoint, _=start(emulator);api=client(endpoint,'apigateway')
    aid,rid,url=protected(api,endpoint);second,_,other_url=protected(api,endpoint)
    key,plan=key_plan(api,aid,quota={'limit':10,'offset':2,'period':'DAY'})
    api.update_usage_plan(usagePlanId=plan['id'],patchOperations=[{'op':'add','path':'/apiStages','value':second+':prod'}])
    assert usage(api,plan,key)==[0,8]
    with ThreadPoolExecutor(max_workers=12) as pool:
        replies=list(pool.map(lambda n:call(url if n%2 else other_url,key),range(20)))
    assert sum(r.status_code==200 for r in replies)==8
    assert all(r.status_code in [200,429] for r in replies)
    assert {r.headers['x-amzn-errortype'] for r in replies if r.status_code==429}=={'LimitExceededException'}
    accepted=next(r for r in replies if r.status_code==200)
    assert accepted.json()=={'key':key['value'],'id':key['id']}
    assert usage(api,plan,key)==[8,0]
    independent=api.create_api_key(enabled=True);api.create_usage_plan_key(usagePlanId=plan['id'],keyId=independent['id'],keyType='API_KEY')
    assert call(url,independent).status_code==200 and usage(api,plan,independent)==[1,7]
    process.kill();process.wait(timeout=10);start(emulator)
    assert call(url,key).status_code==429 and usage(api,plan,key)==[8,0]
    result=api.update_usage(usagePlanId=plan['id'],keyId=key['id'],patchOperations=[{'op':'replace','path':'/remaining','value':'2'}])
    assert result['items'][key['id']]==[[8,2]]
    assert [call(url,key).status_code for _ in range(3)]==[200,200,429]
    assert usage(api,plan,key)==[10,0]
    paged=list(api.get_paginator('get_usage').paginate(usagePlanId=plan['id'],startDate=result['startDate'],endDate=result['endDate'],PaginationConfig={'PageSize':1}))
    assert {k for p in paged for k in p['items']}=={key['id'],independent['id']}
    api.delete_api_key(apiKey=key['id']);assert call(url,key).status_code==403
    assert len(api.get_usage_plan_keys(usagePlanId=plan['id'])['items'])==1
    api.delete_rest_api(restApiId=aid);assert api.get_usage_plan(usagePlanId=plan['id'])['apiStages']==[{'apiId':second,'stage':'prod'}]


def test_usage_token_buckets_method_limits_restart_and_failed_meter_write(emulator):
    process,endpoint,database=start(emulator);api=client(endpoint,'apigateway');aid,_,url=protected(api,endpoint)
    key,plan=key_plan(api,aid,throttle={'rateLimit':0,'burstLimit':3},quota={'limit':100,'period':'DAY'})
    api.update_usage_plan(usagePlanId=plan['id'],patchOperations=[{'op':'add','path':f'/apiStages/{aid}:prod/throttle','value':json.dumps({'//GET':{'rateLimit':0,'burstLimit':1}})}])
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER fail_usage BEFORE INSERT ON rest_gateway_usage BEGIN SELECT RAISE(ABORT,'meter fault'); END")
    assert call(url,key).status_code==500
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM rest_gateway_throttle').fetchone()[0]==0
        db.execute('DROP TRIGGER fail_usage')
    assert call(url,key).status_code==200
    assert call(url,key).status_code==429
    assert call(url,key,method='POST').status_code==200
    assert usage(api,plan,key)==[2,98]
    process.kill();process.wait(timeout=10);start(emulator)
    assert call(url,key).status_code==429
    assert [call(url,key,method='POST').status_code for _ in range(2)]==[200,429]
    api.update_usage_plan(usagePlanId=plan['id'],patchOperations=[{'op':'remove','path':f'/apiStages/{aid}:prod/throttle'},{'op':'replace','path':'/throttle/rateLimit','value':'5'}])
    time.sleep(.3);assert call(url,key).status_code==200
    assert usage(api,plan,key)==[4,96]
    api.delete_usage_plan(usagePlanId=plan['id']);assert call(url,key).status_code==403
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM rest_gateway_usage').fetchone()[0]==0
        assert db.execute('SELECT count(*) FROM rest_gateway_throttle').fetchone()[0]==0


def test_usage_openapi_security_roundtrip_and_combined_authorizer(emulator):
    from test_apigateway_authorizers import configure, protect
    _,endpoint,_=start(emulator);api=client(endpoint,'apigateway');aid,rid,url=protected(api,endpoint)
    for kind in ['swagger','oas30']:
        exported=api.get_export(restApiId=aid,stageName='prod',exportType=kind,parameters={'extensions':'integrations'})['body'].read()
        doc=json.loads(exported)
        assert doc['paths']['/']['x-amazon-apigateway-any-method']['security']==[{'api_key':[]}]
        cloned=api.import_rest_api(body=exported,failOnWarnings=True)['id'];deploy(api,cloned)
        clone_url=endpoint+f'/_aws/apigateway-rest/{cloned}/prod/'
        assert call(clone_url).status_code==403
        key,plan=key_plan(api,cloned);assert call(clone_url,key).json()=={'key':key['value'],'id':key['id']}
        api.delete_rest_api(restApiId=cloned);api.delete_usage_plan(usagePlanId=plan['id']);api.delete_api_key(apiKey=key['id'])
    # An explicit anonymous requirement overrides a document-wide API key.
    doc['security']=[{'api_key':[]}]
    doc['paths']['/']['x-amazon-apigateway-any-method']['security']=[{}]
    public=api.import_rest_api(body=json.dumps(doc),failOnWarnings=True)['id'];deploy(api,public)
    assert call(endpoint+f'/_aws/apigateway-rest/{public}/prod/').status_code==200
    api.delete_rest_api(restApiId=public)
    auth=configure(api,aid,'arn:aws:lambda:us-east-1:000000000000:function:authorizer');protect(api,aid,rid,auth);deploy(api,aid)
    exported=api.get_export(restApiId=aid,stageName='prod',exportType='oas30',parameters={'extensions':'integrations'})['body'].read()
    assert set(json.loads(exported)['paths']['/']['x-amazon-apigateway-any-method']['security'][0])=={'api_key',auth}
    cloned=api.import_rest_api(body=exported,failOnWarnings=True)['id']
    method=api.get_resources(restApiId=cloned)['items'][0]['resourceMethods']['ANY']
    assert method['apiKeyRequired'] and method['authorizationType']=='CUSTOM'


def test_usage_quota_periods_offsets_and_temporary_extensions(emulator):
    _,endpoint,database=start(emulator);api=client(endpoint,'apigateway');aid,_,url=protected(api,endpoint)
    today=datetime.datetime.now(datetime.timezone.utc).date()
    for period in ['DAY','WEEK','MONTH']:
        key,plan=key_plan(api,aid,quota={'limit':4,'offset':2,'period':period})
        beginning=today if period=='DAY' else today-datetime.timedelta(days=(today.weekday()+1)%7) if period=='WEEK' else today.replace(day=1)
        previous=beginning-datetime.timedelta(days=1)
        # Seed the previous period to verify both usage and temporary extensions expire.
        with sqlite3.connect(database) as db:
            db.execute('UPDATE rest_gateway_usage_resources SET created_day=? WHERE id=?',(previous.isoformat(),plan['id']))
            db.execute('INSERT INTO rest_gateway_usage(plan,key,day,used,credit,account,region) VALUES(?,?,?,?,?,?,?)',(plan['id'],key['id'],previous.isoformat(),3,10,'000000000000','us-east-1'))
        assert usage(api,plan,key)==[0,4]  # Initial offset applied only to the old period.
        assert usage(api,plan,key,previous.isoformat())==[3,9]
        assert call(url,key).status_code==200 and usage(api,plan,key)==[1,3]
        api.update_usage(usagePlanId=plan['id'],keyId=key['id'],patchOperations=[{'op':'replace','path':'/remaining','value':'6'}])
        assert usage(api,plan,key)==[1,6]
        api.delete_usage_plan(usagePlanId=plan['id']);api.delete_api_key(apiKey=key['id'])


def test_usage_throttle_concurrency_and_invalid_patch_rollback(emulator):
    _,endpoint,_=start(emulator);api=client(endpoint,'apigateway');aid,_,url=protected(api,endpoint)
    key,plan=key_plan(api,aid,throttle={'rateLimit':0,'burstLimit':5})
    with ThreadPoolExecutor(max_workers=16) as pool:codes=list(pool.map(lambda _:call(url,key).status_code,range(20)))
    assert codes.count(200)==5 and codes.count(429)==15
    before=api.get_usage_plan(usagePlanId=plan['id']);before.pop('ResponseMetadata')
    for patches in [
        [{'op':'replace','path':'/name','value':'lost'},{'op':'replace','path':'/quota/limit','value':'-1'}],
        [{'op':'replace','path':f'/apiStages/{aid}:prod/throttle','value':'"bad"'},{'op':'add','path':f'/apiStages/{aid}:prod/throttle/~1~1GET/rateLimit','value':'1'}],
        [{'op':'replace','path':f'/apiStages/{aid}:prod/throttle','value':'{"//GET":"bad"}'},{'op':'add','path':f'/apiStages/{aid}:prod/throttle/~1~1GET/rateLimit','value':'1'}],
    ]:
        error('BadRequestException',api.update_usage_plan,usagePlanId=plan['id'],patchOperations=patches)
        after=api.get_usage_plan(usagePlanId=plan['id']);after.pop('ResponseMetadata');assert before==after


def test_usage_legacy_values_keep_bindings_and_meters_isolated_between_accounts(emulator):
    _,endpoint,_=start(emulator);apis=[client(endpoint,'apigateway'),client(endpoint,'apigateway',account='111111111111')]
    groups=[]
    for api in apis:
        aid,_,url=protected(api,endpoint)
        key=api.create_api_key(value='legacySharedValue1234567890',generateDistinctId=False,enabled=True)
        plan=api.create_usage_plan(name='isolated',apiStages=[{'apiId':aid,'stage':'prod'}],quota={'limit':2,'period':'DAY'})
        api.create_usage_plan_key(usagePlanId=plan['id'],keyId=key['id'],keyType='API_KEY')
        groups.append((key,plan,url))
    key,plan,url=groups[0];assert [call(url,key).status_code for _ in range(3)]==[200,200,429]
    other_key,other_plan,other_url=groups[1];assert usage(apis[1],other_plan,other_key)==[0,2]
    assert call(other_url,other_key).status_code==200
    apis[0].delete_api_key(apiKey=key['id'])
    assert usage(apis[1],other_plan,other_key)==[1,1] and call(other_url,other_key).status_code==200
    assert call(url,key).status_code==403 and call(other_url,other_key).status_code==429


def test_usage_module_removal_preserves_keys_bindings_and_counters(emulator):
    import os
    import pytest
    minimal=os.environ.get('AWS_MOCK_NO_APIGATEWAY_BINARY')
    if not minimal:pytest.skip('Set a binary without the REST API Gateway module')
    process,endpoint,_=start(emulator);api=client(endpoint,'apigateway');aid,_,url=protected(api,endpoint)
    key,plan=key_plan(api,aid,quota={'limit':2,'period':'DAY'})
    assert call(url,key).status_code==200
    process.kill();process.wait(timeout=10)
    process,_,_=emulator(executable=minimal)
    error('404',api.get_api_key,apiKey=key['id'])
    process.kill();process.wait(timeout=10);start(emulator)
    assert usage(api,plan,key)==[1,1]
    assert [call(url,key).status_code for _ in range(2)]==[200,429]


def test_usage_partial_throttles_default_missing_fields_to_zero(emulator):
    _,endpoint,_=start(emulator);api=client(endpoint,'apigateway');aid,_,url=protected(api,endpoint)
    key=api.create_api_key(enabled=True)
    plan=api.create_usage_plan(name='partial',apiStages=[{'apiId':aid,'stage':'prod','throttle':{'//GET':{'burstLimit':1}}}],throttle={'burstLimit':2})
    assert plan['throttle']=={'burstLimit':2,'rateLimit':0.0}
    assert plan['apiStages'][0]['throttle']['//GET']=={'burstLimit':1,'rateLimit':0.0}
    api.create_usage_plan_key(usagePlanId=plan['id'],keyId=key['id'],keyType='API_KEY')
    assert [call(url,key).status_code for _ in range(2)]==[200,429]
    assert call(url,key,method='POST').status_code==200
