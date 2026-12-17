import json
import sqlite3

import requests

from test_apigatewayv2 import error
from test_sns import client


SCHEMA = json.dumps({'$schema': 'http://json-schema.org/draft-04/schema#', 'type': 'object',
                     'properties': {'message': {'type': 'string'}}})


def websocket(api):
    return api.create_api(Name='socket', ProtocolType='WEBSOCKET',
                          RouteSelectionExpression='$request.body.action')['ApiId']


def test_models_lifecycle_pagination_scope_restart(emulator):
    process, endpoint, database = emulator()
    api = client(endpoint, 'apigatewayv2')
    aid = websocket(api)
    other = websocket(api)
    api.update_api(ApiId=aid, Name='updated', RouteSelectionExpression='$request.body.kind')
    assert api.get_api(ApiId=aid)['RouteSelectionExpression'] == '$request.body.kind'
    model = api.create_model(ApiId=aid, Name='Message', Schema=SCHEMA,
                             ContentType='application/json', Description='initial')
    mid = model['ModelId']
    assert model['ResponseMetadata']['HTTPStatusCode'] == 201
    assert model['Schema'] == SCHEMA
    assert api.get_model_template(ApiId=aid, ModelId=mid)['Value'] == SCHEMA
    assert api.get_model(ApiId=aid, ModelId=mid)['Name'] == 'Message'
    changed = api.update_model(ApiId=aid, ModelId=mid, Name='Renamed', Description='',
                               ContentType='application/example', Schema='{"type":"string"}')
    assert changed['Description'] == '' and changed['ModelId'] == mid
    assert changed['ContentType'] == 'application/example'
    for n in range(3):
        api.create_model(ApiId=aid, Name=f'Model{n}', Schema=SCHEMA)
    first = api.get_models(ApiId=aid, MaxResults='2')
    second = api.get_models(ApiId=aid, MaxResults='2', NextToken=first['NextToken'])
    assert len(first['Items']) == len(second['Items']) == 2
    assert 'NextToken' not in second
    assert len({m['ModelId'] for m in first['Items'] + second['Items']}) == 4
    error('BadRequestException', api.get_models, ApiId=other, NextToken=first['NextToken'])
    error('NotFoundException', api.get_model, ApiId=other, ModelId=mid)
    for scoped in [client(endpoint, 'apigatewayv2', account='111222333444'),
                   client(endpoint, 'apigatewayv2', region='eu-west-1')]:
        for operation in [scoped.get_model, scoped.get_model_template, scoped.update_model, scoped.delete_model]:
            error('NotFoundException', operation, ApiId=aid, ModelId=mid)
        error('NotFoundException', scoped.get_models, ApiId=aid)
        error('NotFoundException', scoped.create_model, ApiId=aid, Name='Hidden', Schema=SCHEMA)
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert api.get_model(ApiId=aid, ModelId=mid)['Name'] == 'Renamed'
    assert api.get_model_template(ApiId=aid, ModelId=mid)['Value'] == '{"type":"string"}'
    assert len(api.get_models(ApiId=aid, NextToken=first['NextToken'])['Items']) == 2
    assert api.delete_model(ApiId=aid, ModelId=mid)['ResponseMetadata']['HTTPStatusCode'] == 204
    for operation in [api.get_model, api.get_model_template, api.update_model, api.delete_model]:
        error('NotFoundException', operation, ApiId=aid, ModelId=mid)
    api.delete_api(ApiId=aid)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM apigateway_resources WHERE api=?', (aid,)).fetchone()[0] == 0


def test_model_validation_and_atomic_updates(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'apigatewayv2')
    aid = websocket(api)
    mid = api.create_model(ApiId=aid, Name='First', Schema=SCHEMA)['ModelId']
    api.create_model(ApiId=aid, Name='Second', Schema=SCHEMA)
    error('ConflictException', api.create_model, ApiId=aid, Name='First', Schema=SCHEMA)
    error('ConflictException', api.update_model, ApiId=aid, ModelId=mid, Name='Second', Description='rollback')
    for patch in [dict(Name='bad-name'), dict(Name=''), dict(Schema='not json'), dict(Schema='[]')]:
        error('BadRequestException', api.update_model, ApiId=aid, ModelId=mid, **patch)
    stored = api.get_model(ApiId=aid, ModelId=mid)
    assert stored['Name'] == 'First' and stored['Schema'] == SCHEMA and 'Description' not in stored
    for body in [{'name': 'NoSchema'}, {'schema': '{}'}, {'name': 3, 'schema': '{}'},
                 {'name': 'Test', 'schema': {}}, {'modelId': 'custom', 'name': 'Test', 'schema': '{}'}]:
        response = requests.post(f'{endpoint}/v2/apis/{aid}/models', json=body, timeout=5)
        assert response.status_code == 400
    for query in [dict(MaxResults='0'), dict(MaxResults='501'), dict(MaxResults='bad'), dict(NextToken='bad')]:
        error('BadRequestException', api.get_models, ApiId=aid, **query)
    http = api.create_api(Name='http', ProtocolType='HTTP')['ApiId']
    error('BadRequestException', api.create_model, ApiId=http, Name='No', Schema=SCHEMA)
    error('BadRequestException', api.get_models, ApiId=http)
    error('NotFoundException', api.create_model, ApiId='missing', Name='No', Schema=SCHEMA)
    assert len(api.get_models(ApiId=aid)['Items']) == 2
