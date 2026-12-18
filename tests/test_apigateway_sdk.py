import base64
import io
import json
import subprocess
import tempfile
import zipfile
from urllib.parse import parse_qs, urlsplit

from test_apigateway import deploy, setup, start
from test_apigatewayv2 import error
from test_apigatewayv2_runtime import backend
from test_sns import client


def sdk(api, aid, stage='prod'):
    response = api.get_sdk(restApiId=aid, stageName=stage, sdkType='javascript')
    assert response['ResponseMetadata']['HTTPStatusCode'] == 200
    assert response['contentType'] == 'application/zip'
    assert 'attachment' in response['contentDisposition']
    assert '.zip' in response['contentDisposition']
    payload = response['body'].read()
    with zipfile.ZipFile(io.BytesIO(payload)) as archive:
        assert archive.testzip() is None
        assert 'apiGateway-js-sdk/apigClient.js' in archive.namelist()
    return payload


def run_sdk(payload, script):
    with tempfile.TemporaryDirectory(prefix='apigateway-sdk-', dir='.work') as directory:
        with zipfile.ZipFile(io.BytesIO(payload)) as archive:
            archive.extractall(directory)
        result = subprocess.run(['node', '-e', script], cwd=directory, capture_output=True,
                                text=True, timeout=20)
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)


def pets_api(api, target):
    created = api.create_rest_api(name='sdk-pets')
    aid = created['id']
    pets = api.create_resource(restApiId=aid, parentId=created['rootResourceId'], pathPart='pets')['id']
    pet = api.create_resource(restApiId=aid, parentId=pets, pathPart='{petId}')['id']
    api.put_method(restApiId=aid, resourceId=pet, httpMethod='GET', authorizationType='NONE',
                   requestParameters={'method.request.path.petId': True,
                                      'method.request.querystring.search': False,
                                      'method.request.header.X-Client': False})
    api.put_integration(restApiId=aid, resourceId=pet, httpMethod='GET', type='HTTP_PROXY',
                        integrationHttpMethod='GET', uri=target + '/pets/{petId}',
                        requestParameters={'integration.request.path.petId': 'method.request.path.petId'})
    return aid, pets


def test_javascript_sdk_executes_native_stage_get_and_post(emulator, backend):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    aid, pets = pets_api(api, backend)
    api.put_method(restApiId=aid, resourceId=pets, httpMethod='POST', authorizationType='NONE')
    api.put_integration(restApiId=aid, resourceId=pets, httpMethod='POST', type='HTTP_PROXY',
                        integrationHttpMethod='POST', uri=backend + '/pets')
    deploy(api, aid)
    responses = run_sdk(sdk(api, aid), '''
const client = require('./apiGateway-js-sdk/apigClient.js').apigClientFactory.newClient({apiKey: 'sdk-key'});
(async () => {
    const get = client.petsPetIdGet({petId: 'pet /%?', search: 'cat & dog', 'X-Client': 'declared'}, null,
                                  {queryParams: {extra: 'one+two'}, headers: {'X-Extra': 'additional'}});
    if (!get || typeof get.then !== 'function') throw new Error('SDK must return a promise');
    const post = await client.petsPost({}, {name: 'Milo', age: 3}, {headers: {'X-Extra': 'post'}});
    console.log(JSON.stringify([await get, post]));
})().catch(error => { console.error(error); process.exitCode = 1; });
''')
    get, post = responses
    for response in responses:
        assert response['status'] == 201
        assert response['headers']['content-type'] == 'application/json'
        assert response['data']['headers']['x-api-key'] == ['sdk-key']
    assert get['data']['method'] == 'GET'
    path = urlsplit(get['data']['path'])
    assert path.path == '/pets/pet%20%2F%25%3F'
    assert parse_qs(path.query) == {'search': ['cat & dog'], 'extra': ['one+two']}
    assert get['data']['headers']['x-client'] == ['declared']
    assert get['data']['headers']['x-extra'] == ['additional']
    assert post['data']['method'] == 'POST' and post['data']['path'] == '/pets'
    assert post['data']['headers']['x-extra'] == ['post']
    assert post['data']['headers']['content-type'] == ['application/json']
    assert json.loads(base64.b64decode(post['data']['body'])) == {'name': 'Milo', 'age': 3}


def test_javascript_sdk_uses_deployed_snapshot_and_survives_restart(emulator, backend):
    process, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    aid, pets = pets_api(api, backend)
    deploy(api, aid)
    api.put_method(restApiId=aid, resourceId=pets, httpMethod='POST', authorizationType='NONE')
    api.put_integration(restApiId=aid, resourceId=pets, httpMethod='POST', type='HTTP_PROXY',
                        integrationHttpMethod='POST', uri=backend + '/pets')
    script = '''
const client = require('./apiGateway-js-sdk/apigClient.js').apigClientFactory.newClient();
console.log(JSON.stringify({get: typeof client.petsPetIdGet, post: typeof client.petsPost}));
'''
    for restart in [False, True]:
        if restart:
            process.kill()
            process.wait(timeout=10)
            start(emulator)
        assert run_sdk(sdk(api, aid), script) == {'get': 'function', 'post': 'undefined'}
    deploy(api, aid)
    assert run_sdk(sdk(api, aid), script) == {'get': 'function', 'post': 'function'}


def test_javascript_sdk_stage_and_account_scope(emulator, backend):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    aid, _ = pets_api(api, backend)
    error('NotFoundException', api.get_sdk, restApiId=aid, stageName='prod', sdkType='javascript')
    deploy(api, aid)
    error('NotFoundException', api.get_sdk, restApiId=aid, stageName='missing', sdkType='javascript')
    for other in [client(endpoint, 'apigateway', account='111111111111'),
                  client(endpoint, 'apigateway', region='eu-west-1')]:
        error('NotFoundException', other.get_sdk, restApiId=aid, stageName='prod', sdkType='javascript')
    sdk(api, aid)


def test_sdk_any_only_and_language_parameters(emulator, backend):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    aid, _, _ = setup(api, backend + '/{proxy}')
    deploy(api, aid)
    stage = dict(restApiId=aid, stageName='prod')
    response = api.get_sdk(**stage, sdkType='javascript')
    with zipfile.ZipFile(io.BytesIO(response['body'].read())) as archive:
        assert all(entry.is_dir() for entry in archive.infolist())
    error('BadRequestException', api.get_sdk, **stage, sdkType='java')
    error('NotImplemented', api.get_sdk, **stage, sdkType='java',
          parameters={'serviceName': 'Pets', 'javaPackageName': 'example.pets'})
