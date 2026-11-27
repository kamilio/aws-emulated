import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor

import pytest
from botocore.exceptions import ClientError

from test_apigateway import start
from test_apigateway_usage import call, protected, usage
from test_apigatewayv2 import error
from test_sns import client


def test_import_csv_dialects_headers_defaults_duplicates_and_unicode(emulator):
    _, endpoint, _ = start(emulator); api = client(endpoint, 'apigateway')
    plans = [api.create_usage_plan(name=name)['id'] for name in ['first', 'second']]
    body = ('\ufeffkEy,DESCRIPTION,nAmE,Enabled,UsagePlanIds,Ignored\r\n'
            + 'a' * 20 + ',"multi\nline ""quote""","name, comma",false,"' + ','.join(plans) + '",unused\r\n'
            + 'b' * 20 + ",plain,'single ''quote''',TRUE,'" + ','.join(plans) + "',unused\r"
            + 'c' * 20 + ',,first\n'
            + 'c' * 20 + ',,latest\n')
    imported = api.import_api_keys(body=body.encode(), format='csv', failOnWarnings=True)
    assert imported['ResponseMetadata']['HTTPStatusCode'] == 201 and imported['warnings'] == []
    keys = [api.get_api_key(apiKey=k, includeValue=True) for k in imported['ids']]
    assert [k['value'] for k in keys] == ['a' * 20, 'b' * 20, 'c' * 20]
    assert [(k['name'], k['description'], k['enabled']) for k in keys] == [
        ('name, comma', 'multi\nline "quote"', False), ("single 'quote'", 'plain', True), ('latest', '', True)]
    for plan in plans:
        assert {k['id'] for k in api.get_usage_plan_keys(usagePlanId=plan)['items']} == set(imported['ids'][:2])
    name = 'é' * 1024
    imported = api.import_api_keys(body=f'Name,Value\n{name},{"d" * 128}', format='csv', failOnWarnings=True)
    assert api.get_api_key(apiKey=imported['ids'][0])['name'] == name
    direct = api.create_api_key(name=name)
    api.update_api_key(apiKey=direct['id'], patchOperations=[{'op':'replace','path':'/name','value':name}])
    error('BadRequestException', api.create_api_key, name=name + 'é')
    error('BadRequestException', api.update_api_key, apiKey=direct['id'], patchOperations=[{'op':'replace','path':'/name','value':name + 'é'}])
    # Key takes precedence over the Floci Value alias.
    result = api.import_api_keys(body=f'Name,Key,Value\nprecedence,{"e" * 20},{"f" * 20}', format='csv')
    assert api.get_api_key(apiKey=result['ids'][0], includeValue=True)['value'] == 'e' * 20


def test_import_invalid_records_warn_without_exposing_values(emulator):
    _, endpoint, _ = start(emulator); api = client(endpoint, 'apigateway')
    secret = 'SecretMustNotAppear1234567890'
    body = (f'Name,Key,Enabled\nvalid,{secret},nonsense\n'
            f',\n""\nmissing-key\nlong,{"a" * 129}\ninvalid,{secret}!\n'
            f'{"é" * 1025},{secret}\nextra,{secret},true,cell\n\n,')
    result = api.import_api_keys(body=body.encode(), format='csv')
    assert len(result['ids']) == 1 and len(result['warnings']) == 9
    assert api.get_api_key(apiKey=result['ids'][0])['enabled'] is True
    assert secret not in str(result['warnings']) and 'é' not in str(result['warnings'])
    # Empty physical lines are ignored; explicit quoted empty records still warn at EOF.
    result = api.import_api_keys(body='Name,Key\n\n\r\n""', format='csv')
    assert result['ids'] == [] and len(result['warnings']) == 1
    assert api.import_api_keys(body='Name,Key\n', format='csv')['ids'] == []


def test_import_invalid_documents_do_not_write_partial_keys(emulator):
    _, endpoint, _ = start(emulator); api = client(endpoint, 'apigateway')
    valid = 'Name,Key\nvalid,abcdefghijklmnopqrst\n'
    for body in ['', '\ufeff', 'Name\nonly-name', 'Key\nabcdefghijklmnopqrst',
                 valid + '"unclosed', valid + '"closed"bad,value', valid.encode() + b'\xff',
                 b' ' * (6 * 1024 * 1024 + 1)]:
        error('BadRequestException', api.import_api_keys, body=body, format='csv')
        assert api.get_api_keys()['items'] == []
    error('BadRequestException', api.import_api_keys, body=valid, format='json')
    assert api.get_api_keys()['items'] == []


def test_reimport_preserves_identity_metadata_bindings_meters_and_restart(emulator):
    process, endpoint, _ = start(emulator); api = client(endpoint, 'apigateway')
    aid, _, url = protected(api, endpoint)
    key = api.create_api_key(name='before', value='reimportLegacyKey1234567890', generateDistinctId=False,
                             enabled=True, description='before', customerId='customer', tags={'Team':'local'},
                             stageKeys=[{'restApiId':aid,'stageName':'prod'}])
    plan = api.create_usage_plan(name='quota', apiStages=[{'apiId':aid,'stage':'prod'}], quota={'limit':2,'period':'DAY'})
    api.create_usage_plan_key(usagePlanId=plan['id'], keyId=key['id'], keyType='API_KEY')
    assert call(url, key).status_code == 200 and usage(api, plan, key) == [1, 1]
    body = f'Name,Key,UsagePlanIds\nafter,{key["value"]},"{plan["id"]},{plan["id"]}"'
    for _ in range(2):
        result = api.import_api_keys(body=body, format='csv', failOnWarnings=True)
        assert result['ids'] == [key['id']] and result['warnings'] == []
    after = api.get_api_key(apiKey=key['id'], includeValue=True)
    for field in ['id','value','createdDate','tags','customerId','stageKeys']:
        assert after[field] == key[field]
    assert after['name'] == 'after' and after['description'] == '' and after['enabled']
    assert after['lastUpdatedDate'] >= key['lastUpdatedDate']
    assert usage(api, plan, key) == [1, 1]
    assert len(api.get_usage_plan_keys(usagePlanId=plan['id'])['items']) == 1
    process.kill(); process.wait(timeout=10); start(emulator)
    assert api.get_api_key(apiKey=key['id'])['name'] == 'after'
    assert [call(url, key).status_code for _ in range(2)] == [200, 429]


def test_import_warning_rollback_covers_updates_new_keys_and_associations(emulator):
    _, endpoint, _ = start(emulator); api = client(endpoint, 'apigateway')
    aid, _, url = protected(api, endpoint)
    key = api.create_api_key(name='original', value='originalKey12345678901234', enabled=True)
    plan = api.create_usage_plan(name='first', apiStages=[{'apiId':aid,'stage':'prod'}], quota={'limit':2,'period':'DAY'})
    api.create_usage_plan_key(usagePlanId=plan['id'], keyId=key['id'], keyType='API_KEY')
    assert call(url, key).status_code == 200
    overlap = api.create_usage_plan(name='conflict', apiStages=[{'apiId':aid,'stage':'prod'}])
    extra = api.create_usage_plan(name='extra')
    body = (f'Name,Key,Enabled,UsagePlanIds\nnew,newApiKey123456789012345,true,{extra["id"]}\n'
            f'changed,{key["value"]},false,"{extra["id"]},{overlap["id"]},absent"')
    before = api.get_api_key(apiKey=key['id'], includeValue=True); before.pop('ResponseMetadata')
    with pytest.raises(ClientError) as caught:
        api.import_api_keys(body=body, format='csv', failOnWarnings=True)
    assert caught.value.response['Error']['Code'] == 'BadRequestException'
    assert key['value'] not in str(caught.value)
    after = api.get_api_key(apiKey=key['id'], includeValue=True); after.pop('ResponseMetadata')
    assert before == after and len(api.get_api_keys()['items']) == 1
    assert api.get_usage_plan_keys(usagePlanId=extra['id'])['items'] == []
    assert usage(api, plan, key) == [1, 1]
    result = api.import_api_keys(body=body, format='csv', failOnWarnings=False)
    assert len(result['ids']) == 2 and result['ids'][1] == key['id'] and len(result['warnings']) == 2
    assert key['value'] not in str(result['warnings'])
    assert len(api.get_usage_plan_keys(usagePlanId=extra['id'])['items']) == 2
    assert api.get_usage_plan_keys(usagePlanId=overlap['id'])['items'] == []
    assert call(url, key).status_code == 403 and usage(api, plan, key) == [1, 1]
    # A warning discovered before opening the transaction also rolls back valid rows.
    error('BadRequestException', api.import_api_keys, body='Name,Key\nfresh,otherKey123456789012345\ninvalid,short', format='csv', failOnWarnings=True)
    assert len(api.get_api_keys()['items']) == 2


def test_import_database_failure_rolls_back_all_rows_and_bindings(emulator):
    _, endpoint, database = start(emulator); api = client(endpoint, 'apigateway')
    key = api.create_api_key(name='original', value='originalKey12345678901234')
    plan = api.create_usage_plan(name='associated')
    body = (f'Name,Key,UsagePlanIds\nchanged,{key["value"]},{plan["id"]}\n'
            'new,newApiKey123456789012345,\nfault,faultKey123456789012345,')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER import_fault BEFORE INSERT ON rest_gateway_usage_resources WHEN json_extract(NEW.document,'$.name')='fault' BEGIN SELECT RAISE(ABORT,'import fault'); END")
    error('InternalError', api.import_api_keys, body=body, format='csv')
    assert api.get_api_key(apiKey=key['id'])['name'] == 'original'
    assert len(api.get_api_keys()['items']) == 1
    assert api.get_usage_plan_keys(usagePlanId=plan['id'])['items'] == []
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER import_fault')
        db.execute("CREATE TRIGGER association_fault BEFORE INSERT ON rest_gateway_plan_keys BEGIN SELECT RAISE(ABORT,'association fault'); END")
    error('InternalError', api.import_api_keys, body=body, format='csv')
    assert api.get_api_key(apiKey=key['id'])['name'] == 'original'
    assert len(api.get_api_keys()['items']) == 1
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER association_fault')
    assert len(api.import_api_keys(body=body, format='csv')['ids']) == 3


def test_import_scope_and_module_removal(emulator):
    process, endpoint, _ = start(emulator)
    apis = [client(endpoint, 'apigateway'), client(endpoint, 'apigateway', account='111111111111'), client(endpoint, 'apigateway', region='eu-west-1')]
    values = []
    for index, api in enumerate(apis):
        key = api.create_api_key(name='before', value='sharedLegacyKey1234567890', generateDistinctId=False)
        result = api.import_api_keys(body=f'Name,Key\nafter-{index},{key["value"]}', format='csv')
        assert result['ids'] == [key['id']]
        values.append(key)
    for index, api in enumerate(apis):
        assert api.get_api_key(apiKey=values[index]['id'])['name'] == f'after-{index}'
    foreign = apis[0].create_usage_plan(name='local-only')['id']
    result = apis[1].import_api_keys(body=f'Name,Key,UsagePlanIds\nafter-1,{values[1]["value"]},{foreign}', format='csv')
    assert result['ids'] == [values[1]['id']] and len(result['warnings']) == 1
    assert apis[0].get_usage_plan_keys(usagePlanId=foreign)['items'] == []
    minimal = os.environ.get('AWS_MOCK_NO_APIGATEWAY_BINARY')
    if minimal:
        process.kill(); process.wait(timeout=10)
        process, _, _ = emulator(executable=minimal)
        error('404', apis[0].import_api_keys, body='Name,Key\nlost,sharedLegacyKey1234567890', format='csv')
    process.kill(); process.wait(timeout=10); start(emulator)
    for index, api in enumerate(apis):
        assert api.get_api_key(apiKey=values[index]['id'])['name'] == f'after-{index}'


def test_concurrent_csv_reimports_keep_one_identity(emulator):
    _, endpoint, _ = start(emulator); api = client(endpoint, 'apigateway')
    def import_key(index):
        return api.import_api_keys(body=f'Name,Key,Description\nname-{index},concurrentKey12345678901234,description-{index}', format='csv', failOnWarnings=True)['ids'][0]
    with ThreadPoolExecutor(max_workers=8) as pool:
        ids = list(pool.map(import_key, range(16)))
    assert len(set(ids)) == 1 and len(api.get_api_keys()['items']) == 1
    key = api.get_api_key(apiKey=ids[0])
    assert key['name'].removeprefix('name-') == key['description'].removeprefix('description-')
