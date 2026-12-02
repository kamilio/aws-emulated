"""Saved Insights queries persist independently of their groups and retry tokens."""
import base64
import concurrent.futures
import json
import sqlite3
import time
import uuid

import pytest
from botocore.exceptions import ClientError
from test_logs import client
from test_logs_cli import cli


def definitions(api, **kwargs):
    return api.describe_query_definitions(**kwargs)['queryDefinitions']


def test_query_definition_lifecycle_cli_restart_and_scopes(emulator, name):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    request = dict(name=name, queryString='fields @timestamp, @message | limit 10',
                   logGroupNames=['/not/created'], parameters=[
                       {'name': 'level', 'defaultValue': '', 'description': 'Severity'}])
    before = int(time.time() * 1000)
    identifier = api.put_query_definition(**request)['queryDefinitionId']
    original = definitions(api)[0]
    assert original == {**request, 'queryDefinitionId': identifier, 'queryLanguage': 'CWLI',
                        'lastModified': original['lastModified']}
    assert before <= original['lastModified'] <= int(time.time() * 1000)
    for other in [client(endpoint, account='111122223333'), client(endpoint, region='us-west-2')]:
        assert definitions(other) == []
        for method in [other.delete_query_definition,
                       lambda **kw: other.put_query_definition(**request, **kw)]:
            with pytest.raises(ClientError, match='ResourceNotFoundException'):
                method(queryDefinitionId=identifier)
    process.kill(); process.wait(timeout=10); emulator()
    assert definitions(api) == [original]
    updated = api.put_query_definition(queryDefinitionId=identifier, name=name+'-changed',
                                      queryString='select * from logs', queryLanguage='SQL')
    assert updated['queryDefinitionId'] == identifier
    saved = json.loads(cli(endpoint, 'logs', 'describe-query-definitions',
                           '--query-language', 'SQL'))['queryDefinitions'][0]
    assert saved['name'] == name+'-changed' and saved['queryLanguage'] == 'SQL'
    assert saved['parameters'] == saved['logGroupNames'] == []
    assert saved['lastModified'] >= original['lastModified']
    assert definitions(api, queryLanguage='CWLI') == []
    # Group deletion must not cascade to a reusable definition.
    api.create_log_group(logGroupName='/not/created')
    api.delete_log_group(logGroupName='/not/created')
    assert definitions(api) == [saved]
    assert json.loads(cli(endpoint, 'logs', 'delete-query-definition',
                          '--query-definition-id', identifier))['success']
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        api.delete_query_definition(queryDefinitionId=identifier)
    assert definitions(api) == []


def test_query_definition_idempotency_concurrency_updates_and_deleted_replay(emulator, name):
    process, endpoint, _ = emulator(); api = client(endpoint)
    request = dict(name=name, queryString='fields @message', clientToken=str(uuid.uuid4()))
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        ids = list(pool.map(lambda _: api.put_query_definition(**request)['queryDefinitionId'], range(12)))
    assert len(set(ids)) == len(definitions(api)) == 1
    identifier = ids[0]
    original = definitions(api)[0]
    normalized = {**request, 'queryLanguage': 'CWLI', 'logGroupNames': [], 'parameters': []}
    assert api.put_query_definition(**normalized)['queryDefinitionId'] == identifier
    assert definitions(api) == [original]
    for change in [{'name':name+'x'}, {'queryString':'fields @timestamp'}, {'queryLanguage':'SQL'},
                   {'logGroupNames':['another']}, {'parameters':[{'name':'p'}]},
                   {'queryDefinitionId':identifier}]:
        with pytest.raises(ClientError, match='InvalidParameterException'):
            api.put_query_definition(**{**request, **change})
    other = client(endpoint, account='111122223333')
    assert other.put_query_definition(**request)['queryDefinitionId'] != identifier
    duplicate = api.put_query_definition(name=name, queryString=request['queryString'])['queryDefinitionId']
    assert duplicate != identifier  # Names are not unique.
    update = dict(name=name, queryString='fields @timestamp', queryDefinitionId=identifier,
                  clientToken=str(uuid.uuid4()))
    api.put_query_definition(**update)
    api.put_query_definition(name=name, queryString='fields @ingestionTime', queryDefinitionId=identifier)
    api.put_query_definition(**update)  # A delayed update retry must not undo a newer update.
    assert next(v for v in definitions(api) if v['queryDefinitionId']==identifier)['queryString']=='fields @ingestionTime'
    api.delete_query_definition(queryDefinitionId=identifier)
    process.kill(); process.wait(timeout=10); emulator()
    assert api.put_query_definition(**request)['queryDefinitionId'] == identifier
    assert api.put_query_definition(**update)['queryDefinitionId'] == identifier
    assert [v['queryDefinitionId'] for v in definitions(api)] == [duplicate]


def test_query_definition_pagination_filters_expiration_and_restart(emulator, name):
    process, endpoint, _ = emulator(); api = client(endpoint)
    for language in ['CWLI', 'SQL', 'PPL']:
        for suffix in ['a', 'b', 'c']:
            api.put_query_definition(name=name+suffix, queryString='saved query', queryLanguage=language)
    expected = definitions(api, queryDefinitionNamePrefix=name, queryLanguage='PPL')
    first = api.describe_query_definitions(queryDefinitionNamePrefix=name, queryLanguage='PPL', maxResults=1)
    token = first['nextToken']; first_id = first['queryDefinitions'][0]['queryDefinitionId']
    assert first_id == expected[0]['queryDefinitionId']
    api.delete_query_definition(queryDefinitionId=first_id)
    process.kill(); process.wait(timeout=10); emulator()
    rest = api.describe_query_definitions(queryDefinitionNamePrefix=name, queryLanguage='PPL', maxResults=2, nextToken=token)
    assert rest['queryDefinitions'] == expected[1:] and 'nextToken' not in rest
    for other, options in [(api, {'queryLanguage':'SQL','queryDefinitionNamePrefix':name}),
                           (api, {'queryLanguage':'PPL'}),
                           (client(endpoint, region='us-west-2'), {'queryLanguage':'PPL','queryDefinitionNamePrefix':name}),
                           (client(endpoint, account='111122223333'), {'queryLanguage':'PPL','queryDefinitionNamePrefix':name})]:
        with pytest.raises(ClientError, match='InvalidParameterException'):
            other.describe_query_definitions(nextToken=token, **options)
    cursor = json.loads(base64.urlsafe_b64decode(token+'='*(-len(token)%4)))
    cursor['expires'] = 0
    expired = base64.urlsafe_b64encode(json.dumps(cursor).encode()).decode().rstrip('=')
    with pytest.raises(ClientError, match='InvalidParameterException'):
        api.describe_query_definitions(queryDefinitionNamePrefix=name, queryLanguage='PPL', nextToken=expired)


def test_query_definition_validation_and_atomic_retry_token_write(emulator, name):
    _, endpoint, database = emulator(); api = client(endpoint)
    request = dict(name=name, queryString='fields @message', clientToken=str(uuid.uuid4()))
    for change in [{'name':''}, {'name':'a'*256}, {'queryString':''}, {'queryString':'a'*10001},
                   {'queryLanguage':'unknown'}, {'queryLanguage':'SQL','parameters':[{'name':'p'}]},
                   {'parameters':[{'name':'1bad'}]}, {'parameters':[{'name':'a-b'}]},
                   {'parameters':[{'name':'p','description':'a'*513}]},
                   {'parameters':[{'name':'p','defaultValue':'a'*1025}]},
                   {'parameters':[{'name':'p'}]*21}, {'parameters':[{}]},
                   {'logGroupNames':['']}, {'logGroupNames':['bad:group']},
                   {'clientToken':'short'}, {'clientToken':' '*36}, {'clientToken':'x'*129}]:
        with pytest.raises(ClientError, match='InvalidParameterException'):
            api.put_query_definition(**{**request, **change})
    assert definitions(api) == []
    for value in [0, 1001, -1]:
        with pytest.raises(ClientError, match='InvalidParameterException'):
            api.describe_query_definitions(maxResults=value)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_query_token BEFORE INSERT ON logs_query_definition_tokens BEGIN SELECT RAISE(ABORT,'failed token write'); END")
    with pytest.raises(ClientError): api.put_query_definition(**request)
    assert definitions(api) == []
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM logs_query_definition_tokens').fetchone()[0] == 0
        db.execute('DROP TRIGGER reject_query_token')
    identifier = api.put_query_definition(**request)['queryDefinitionId']
    saved = definitions(api)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_query_token BEFORE INSERT ON logs_query_definition_tokens BEGIN SELECT RAISE(ABORT,'failed token write'); END")
    update = {**request, 'name':name+'-changed', 'queryDefinitionId':identifier, 'clientToken':str(uuid.uuid4())}
    with pytest.raises(ClientError): api.put_query_definition(**update)
    assert definitions(api) == saved
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_query_token')
    assert api.put_query_definition(**update)['queryDefinitionId'] == identifier
    assert definitions(api)[0]['name'] == name+'-changed'


def test_query_definition_upgrade_and_temporary_module_removal(emulator, name):
    import os
    from pathlib import Path
    legacy = os.environ.get('AWS_MOCK_LOGS_LEGACY_BINARY')
    without_logs = os.environ.get('AWS_MOCK_WITHOUT_LOGS_BINARY')
    if not legacy or not without_logs:
        pytest.skip('Set legacy and without-Logs binaries to exercise module migration')
    legacy, without_logs = str(Path(legacy).resolve()), str(Path(without_logs).resolve())
    process, endpoint, _ = emulator(executable=legacy); api = client(endpoint)
    api.create_log_group(logGroupName=name)
    api.create_log_stream(logGroupName=name, logStreamName='app')
    event = {'timestamp':int(time.time()*1000), 'message':'before query schema upgrade'}
    api.put_log_events(logGroupName=name, logStreamName='app', logEvents=[event])
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator()
    request = dict(name=name, queryString='fields @message', logGroupNames=[name], clientToken=str(uuid.uuid4()))
    identifier = api.put_query_definition(**request)['queryDefinitionId']
    saved = definitions(api)
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator(executable=without_logs)
    process.kill(); process.wait(timeout=10); emulator()
    assert definitions(api) == saved
    assert api.put_query_definition(**request)['queryDefinitionId'] == identifier
    events = api.get_log_events(logGroupName=name, logStreamName='app')['events']
    assert [{k:e[k] for k in event} for e in events] == [event]
