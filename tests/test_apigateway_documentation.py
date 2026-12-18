import json

from test_apigateway import deploy, start
from test_apigatewayv2 import error
from test_sns import client


def test_documentation_parts_crud_filters_and_pagination(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    aid = api.create_rest_api(name='documentation')['id']
    locations = [
        {'type': 'API'},
        {'type': 'METHOD', 'path': '/pets', 'method': 'GET'},
        {'type': 'QUERY_PARAMETER', 'path': '/pets', 'method': 'GET', 'name': 'petName'},
        {'type': 'QUERY_PARAMETER', 'path': '/owners', 'method': 'GET', 'name': 'ownerName'},
    ]
    parts = [api.create_documentation_part(restApiId=aid, location=location,
             properties=json.dumps({'description': f'part {index}'}))
             for index, location in enumerate(locations)]
    for index, part in enumerate(parts):
        assert part['ResponseMetadata']['HTTPStatusCode'] == 201
        fetched = api.get_documentation_part(restApiId=aid, documentationPartId=part['id'])
        assert fetched['location'] == locations[index]
        assert json.loads(fetched['properties']) == {'description': f'part {index}'}
    pages = list(api.get_paginator('get_documentation_parts').paginate(
        restApiId=aid, PaginationConfig={'PageSize': 1}))
    assert len(pages) == 4
    assert {part['id'] for page in pages for part in page['items']} == {part['id'] for part in parts}
    for filters, expected in [
        ({'type': 'METHOD'}, [parts[1]]),
        ({'path': '/pets'}, parts[1:3]),
        ({'type': 'QUERY_PARAMETER', 'nameQuery': 'pet'}, [parts[2]]),
        ({'type': 'QUERY_PARAMETER', 'path': '/owners'}, [parts[3]]),
        ({'locationStatus': 'DOCUMENTED'}, parts),
    ]:
        found = api.get_documentation_parts(restApiId=aid, **filters)['items']
        assert {part['id'] for part in found} == {part['id'] for part in expected}
    changed = api.update_documentation_part(restApiId=aid, documentationPartId=parts[1]['id'],
        patchOperations=[{'op': 'replace', 'path': '/properties',
                          'value': json.dumps({'summary': 'List pets', 'description': 'updated'})}])
    assert changed['location'] == locations[1]
    assert json.loads(changed['properties']) == {'summary': 'List pets', 'description': 'updated'}
    assert api.get_documentation_part(restApiId=aid, documentationPartId=parts[1]['id'])['properties'] == changed['properties']
    api.delete_documentation_part(restApiId=aid, documentationPartId=parts[1]['id'])
    error('NotFoundException', api.get_documentation_part, restApiId=aid, documentationPartId=parts[1]['id'])
    assert len(api.get_documentation_parts(restApiId=aid)['items']) == 3


def test_documentation_parts_validation_and_atomic_patch(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    aid = api.create_rest_api(name='documentation-validation')['id']
    part = api.create_documentation_part(restApiId=aid, location={'type': 'API'},
                                         properties='{"description":"original"}')
    error('ConflictException', api.create_documentation_part, restApiId=aid,
          location={'type': 'API'}, properties='{}')
    for location, properties in [
        ({'type': 'INVALID'}, '{}'),
        ({'type': 'API', 'name': 'invalid'}, '{}'),
        ({'type': 'MODEL'}, '{}'),
        ({'type': 'RESOURCE', 'path': '/pets'}, 'not-json'),
        ({'type': 'RESOURCE', 'path': '/pets'}, '[]'),
    ]:
        error('BadRequestException', api.create_documentation_part,
              restApiId=aid, location=location, properties=properties)
    for final_patch in [
        {'op': 'replace', 'path': '/location/type', 'value': 'MODEL'},
        {'op': 'replace', 'path': '/properties', 'value': 'not-json'},
    ]:
        error('BadRequestException', api.update_documentation_part,
              restApiId=aid, documentationPartId=part['id'], patchOperations=[
                  {'op': 'replace', 'path': '/properties', 'value': '{"description":"lost"}'}, final_patch])
        assert api.get_documentation_part(restApiId=aid, documentationPartId=part['id'])['properties'] == part['properties']
    assert len(api.get_documentation_parts(restApiId=aid)['items']) == 1
    other = api.create_rest_api(name='other')['id']
    error('NotFoundException', api.get_documentation_part, restApiId=other, documentationPartId=part['id'])


def test_documentation_import_merge_and_overwrite(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    aid = api.create_rest_api(name='documentation-import')['id']
    original = api.create_documentation_part(restApiId=aid, location={'type': 'API'},
        properties='{"description":"original","summary":"retained"}')
    retained = api.create_documentation_part(restApiId=aid, location={'type': 'RESOURCE', 'path': '/retained'},
                                             properties='{"description":"retained"}')
    body = {'documentationParts': [
        {'location': {'type': 'API'}, 'properties': {'description': 'merged'}},
        {'location': {'type': 'RESOURCE', 'path': '/new'}, 'properties': {'description': 'new'}},
    ]}
    result = api.import_documentation_parts(restApiId=aid, mode='merge', body=json.dumps(body).encode())
    assert len(result['ids']) == 2 and original['id'] in result['ids']
    parts = {part['id']: part for part in api.get_documentation_parts(restApiId=aid)['items']}
    assert len(parts) == 3 and retained['id'] in parts
    assert json.loads(parts[original['id']]['properties']) == {'description': 'merged', 'summary': 'retained'}
    body = {'documentationParts': [
        {'location': {'type': 'API'}, 'properties': {'description': 'replacement'}},
    ]}
    result = api.import_documentation_parts(restApiId=aid, mode='overwrite', body=json.dumps(body))
    parts = api.get_documentation_parts(restApiId=aid)['items']
    assert len(parts) == 1 and result['ids'] == [parts[0]['id']]
    assert parts[0]['location'] == {'type': 'API'}
    assert json.loads(parts[0]['properties']) == {'description': 'replacement'}
    error('NotFoundException', api.get_documentation_part, restApiId=aid, documentationPartId=retained['id'])


def test_documentation_import_invalid_body_is_atomic(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    aid = api.create_rest_api(name='documentation-import-atomic')['id']
    api.create_documentation_part(restApiId=aid, location={'type': 'API'}, properties='{"description":"original"}')
    before = api.get_documentation_parts(restApiId=aid)['items']
    for mode in ['merge', 'overwrite']:
        for body in ['not-json', json.dumps({'documentationParts': [
            {'location': {'type': 'API'}, 'properties': {'description': 'lost'}},
            {'location': {'type': 'INVALID'}, 'properties': {'description': 'invalid'}},
        ]})]:
            error('BadRequestException', api.import_documentation_parts, restApiId=aid,
                  mode=mode, failOnWarnings=True, body=body)
            assert api.get_documentation_parts(restApiId=aid)['items'] == before


def test_documentation_versions_stage_snapshot_export_and_restart(emulator):
    process, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    aid = api.create_rest_api(name='documentation-versions')['id']
    root = api.get_resources(restApiId=aid)['items'][0]['id']
    api.put_method(restApiId=aid, resourceId=root, httpMethod='GET', authorizationType='NONE')
    api.put_integration(restApiId=aid, resourceId=root, httpMethod='GET', type='MOCK',
                        requestTemplates={'application/json': '{"statusCode":200}'})
    deploy(api, aid)
    part = api.create_documentation_part(restApiId=aid, location={'type': 'API'},
                                         properties='{"description":"frozen"}')
    version = api.create_documentation_version(restApiId=aid, documentationVersion='v1',
                                               stageName='prod', description='first')
    assert version['version'] == 'v1' and version['description'] == 'first'
    assert version['createdDate'] is not None
    assert api.get_stage(restApiId=aid, stageName='prod')['documentationVersion'] == 'v1'
    error('ConflictException', api.create_documentation_version, restApiId=aid, documentationVersion='v1')
    changed = api.update_documentation_version(restApiId=aid, documentationVersion='v1',
        patchOperations=[{'op': 'replace', 'path': '/description', 'value': 'updated'}])
    assert changed['description'] == 'updated' and changed['createdDate'] == version['createdDate']
    assert api.get_documentation_version(restApiId=aid, documentationVersion='v1')['description'] == 'updated'
    api.update_documentation_part(restApiId=aid, documentationPartId=part['id'],
        patchOperations=[{'op': 'replace', 'path': '/properties', 'value': '{"description":"working"}'}])
    api.create_documentation_version(restApiId=aid, documentationVersion='v2', description='second')
    pages = list(api.get_paginator('get_documentation_versions').paginate(
        restApiId=aid, PaginationConfig={'PageSize': 1}))
    assert len(pages) == 2
    assert {item['version'] for page in pages for item in page['items']} == {'v1', 'v2'}
    for restart in [False, True]:
        if restart:
            process.kill(); process.wait(timeout=10); start(emulator)
        for export_type in ['swagger', 'oas30']:
            exported = api.get_export(restApiId=aid, stageName='prod', exportType=export_type,
                                      parameters={'extensions': 'documentation'}, accepts='application/json')
            document = json.loads(exported['body'].read())
            documentation = document['x-amazon-apigateway-documentation']
            assert documentation['version'] == 'v1'
            assert documentation['documentationParts'] == [
                {'location': {'type': 'API'}, 'properties': {'description': 'frozen'}}]
            assert document['info']['description'] == 'frozen'
    error('NotFoundException', api.update_stage, restApiId=aid, stageName='prod',
          patchOperations=[{'op': 'replace', 'path': '/documentationVersion', 'value': 'missing'}])
    assert api.get_stage(restApiId=aid, stageName='prod')['documentationVersion'] == 'v1'
    api.update_stage(restApiId=aid, stageName='prod',
                     patchOperations=[{'op': 'replace', 'path': '/documentationVersion', 'value': 'v2'}])
    assert api.get_stage(restApiId=aid, stageName='prod')['documentationVersion'] == 'v2'
    exported = api.get_export(restApiId=aid, stageName='prod', exportType='oas30')
    assert json.loads(exported['body'].read())['info']['description'] == 'working'
    api.delete_documentation_version(restApiId=aid, documentationVersion='v1')
    error('NotFoundException', api.get_documentation_version, restApiId=aid, documentationVersion='v1')
    assert [item['version'] for item in api.get_documentation_versions(restApiId=aid)['items']] == ['v2']


def test_openapi_documentation_roundtrip_and_inheritance(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    method = {'path': '/pets', 'method': 'GET'}
    parts = [
        {'location': {'type': 'METHOD'}, 'properties': {'summary': 'Default'}},
        {'location': {'type': 'METHOD', **method}, 'properties': {'summary': 'Pets'}},
        {'location': {'type': 'QUERY_PARAMETER', **method, 'name': 'page'},
         'properties': {'description': 'Page number'}},
        {'location': {'type': 'RESPONSE', **method, 'statusCode': '200'},
         'properties': {'description': 'Pet list'}},
    ]
    operation = {'responses': {'200': {'description': 'OK'}},
                 'parameters': [{'in': 'query', 'name': 'page', 'type': 'string'}],
                 'x-amazon-apigateway-integration': {'type': 'mock', 'responses': {'default': {'statusCode': '200'}}}}
    doc = {'swagger': '2.0', 'info': {'title': 'Pets', 'version': '1'},
           'paths': {p: {'get': operation} for p in ['/pets', '/pets/available', '/petshop']},
           'x-amazon-apigateway-documentation': {'documentationParts': parts}}
    aid = api.import_rest_api(body=json.dumps(doc))['id']
    assert len(api.get_documentation_parts(restApiId=aid)['items']) == 4
    error('NotFoundException', api.create_documentation_version, restApiId=aid,
          documentationVersion='release', stageName='missing')
    assert api.get_documentation_versions(restApiId=aid)['items'] == []
    deploy(api, aid)
    api.create_documentation_version(restApiId=aid, documentationVersion='release', stageName='prod')
    response = api.get_export(restApiId=aid, stageName='prod', exportType='swagger',
                              parameters={'extensions': 'apigateway'}, accepts='application/json')
    exported = json.loads(response['body'].read())
    paths = exported['paths']
    assert paths['/pets']['get']['summary'] == paths['/pets/available']['get']['summary'] == 'Pets'
    assert paths['/petshop']['get']['summary'] == 'Default'
    assert paths['/pets']['get']['responses']['200']['description'] == 'Pet list'
    assert paths['/pets']['get']['parameters'][0]['description'] == 'Page number'
    copied = api.import_rest_api(body=json.dumps(exported))['id']
    assert len(api.get_documentation_parts(restApiId=copied)['items']) == 4
    ignored = api.import_rest_api(body=json.dumps(exported), parameters={'ignore': 'documentation'})['id']
    assert api.get_documentation_parts(restApiId=ignored)['items'] == []


def test_documentation_yaml_warnings_and_large_import(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    aid = api.create_rest_api(name='bulk')['id']
    body = '''documentationParts:
- location: {type: API}
  properties: {description: Draft}
  extra: unknown
'''
    error('BadRequestException', api.import_documentation_parts, restApiId=aid, body=body, failOnWarnings=True)
    assert api.get_documentation_parts(restApiId=aid)['items'] == []
    assert api.import_documentation_parts(restApiId=aid, body=body)['warnings']
    entries = [{'location': {'type': 'RESOURCE', 'path': f'/item{i}'},
                'properties': {'description': str(i)}} for i in range(600)]
    ids = api.import_documentation_parts(restApiId=aid, mode='overwrite',
                                         body=json.dumps({'documentationParts': entries}))['ids']
    assert len(set(ids)) == 600
    pages = list(api.get_paginator('get_documentation_parts').paginate(
        restApiId=aid, type='RESOURCE', PaginationConfig={'PageSize': 500}))
    assert [len(page['items']) for page in pages] == [500, 100]
    assert {item['id'] for page in pages for item in page['items']} == set(ids)
