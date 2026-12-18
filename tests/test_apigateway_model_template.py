import json

import requests
from test_apigateway import deploy, start
from test_apigateway_mock import setup
from test_apigatewayv2 import error
from test_sns import client


def test_model_template_schema_rendering_updates_and_restart(emulator):
    process, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    aid, rid = setup(api)
    schema = {
        'type': 'object',
        'properties': {
            'name': {'type': 'string'},
            'count': {'type': 'integer'},
            'ratio': {'type': 'number'},
            'enabled': {'type': 'boolean'},
            'nothing': {'type': 'null'},
            'nested': {'type': 'object', 'properties': {'label': {'type': 'string'}}},
            'items': {'type': 'array', 'items': {'type': 'object', 'properties': {'id': {'type': 'integer'}}}},
            'choice': {'type': 'string', 'enum': ['first', 'second']},
            '#if(true)$input.body#end': {'type': 'string', 'default': '#set($x=1)"\\\n$input.body'},
        },
    }
    api.create_model(restApiId=aid, name='Example', contentType='application/json', schema=json.dumps(schema))
    source = api.get_model_template(restApiId=aid, modelName='Example')['value']
    assert isinstance(source, str) and source
    fields = dict(restApiId=aid, resourceId=rid, httpMethod='ANY', statusCode='200')
    api.update_integration_response(**fields, patchOperations=[{
        'op': 'replace', 'path': '/responseTemplates/application~1json', 'value': source,
    }])
    deploy(api, aid)
    response = requests.post(endpoint + f'/_aws/apigateway-rest/{aid}/prod/', json={'ignored': 'payload'}, timeout=5)
    assert response.status_code == 200, response.text
    rendered = response.json()
    assert isinstance(rendered['name'], str)
    assert type(rendered['count']) is int
    assert type(rendered['ratio']) is float
    assert type(rendered['enabled']) is bool
    assert rendered['nothing'] is None
    assert isinstance(rendered['nested']['label'], str)
    assert type(rendered['items'][0]['id']) is int
    assert rendered['choice'] == 'first'
    assert rendered['#if(true)$input.body#end'] == schema['properties']['#if(true)$input.body#end']['default']
    api.update_model(restApiId=aid, modelName='Example', patchOperations=[{
        'op': 'replace', 'path': '/schema', 'value': '{"type":"object","properties":{"changed":{"type":"boolean"}}}',
    }])
    changed = api.get_model_template(restApiId=aid, modelName='Example')['value']
    assert changed != source and 'changed' in changed
    process.kill()
    process.wait(timeout=10)
    start(emulator)
    assert api.get_model_template(restApiId=aid, modelName='Example')['value'] == changed
    for other in [client(endpoint, 'apigateway', region='eu-west-1'), client(endpoint, 'apigateway', account='111111111111')]:
        error('NotFoundException', other.get_model_template, restApiId=aid, modelName='Example')
    error('NotFoundException', api.get_model_template, restApiId=aid, modelName='Missing')
    api.delete_model(restApiId=aid, modelName='Example')
    error('NotFoundException', api.get_model_template, restApiId=aid, modelName='Example')
    api.delete_rest_api(restApiId=aid)
    error('NotFoundException', api.get_model_template, restApiId=aid, modelName='Empty')


def test_model_template_references_recursion_and_builtin_models(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    aid, rid = setup(api)
    api.create_model(restApiId=aid, name='Shared', contentType='application/json', schema=json.dumps({
        'type': 'object', 'properties': {'shared': {'type': 'integer'}},
    }))
    api.create_model(restApiId=aid, name='References', contentType='application/json', schema=json.dumps({
        'definitions': {'a/b~c': {'type': 'boolean'}},
        'type': 'object',
        'properties': {
            'local': {'$ref': '#/definitions/a~1b~0c'},
            'remote': {'$ref': f'https://apigateway.amazonaws.com/restapis/{aid}/models/Shared'},
            'again': {'$ref': '#'},
        },
    }))
    fields = dict(restApiId=aid, resourceId=rid, httpMethod='ANY', statusCode='200')
    for name in ['Empty', 'Error', 'References']:
        source = api.get_model_template(restApiId=aid, modelName=name)['value']
        assert len(source) < 10000
        api.update_integration_response(**fields, patchOperations=[{
            'op': 'replace', 'path': '/responseTemplates/application~1json', 'value': source,
        }])
        deploy(api, aid)
        response = requests.post(endpoint + f'/_aws/apigateway-rest/{aid}/prod/', json={}, timeout=5)
        assert response.status_code == 200, response.text
        value = response.json()
        if name == 'Empty':
            assert value == {}
        elif name == 'Error':
            assert isinstance(value['message'], str)
        else:
            assert type(value['local']) is bool and type(value['remote']['shared']) is int
            assert value['again']['again'] is None
    api.delete_model(restApiId=aid, modelName='Shared')
    error('BadRequestException', api.get_model_template, restApiId=aid, modelName='References')
    api.delete_rest_api(restApiId=aid)
