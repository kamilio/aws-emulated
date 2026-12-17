import sqlite3

import requests
from test_apigateway import deploy, start
from test_apigatewayv2 import error
from test_apigatewayv2_runtime import backend
from test_sns import client


def tree(api):
    aid = api.create_rest_api(name='resource-updates')['id']
    root = api.get_resources(restApiId=aid)['items'][0]['id']
    def add(parent, part):
        return api.create_resource(restApiId=aid, parentId=parent, pathPart=part)['id']
    parent = add(root, 'before')
    child = add(parent, 'child')
    leaf = add(child, 'leaf')
    destination = add(root, 'destination')
    return aid, root, parent, child, leaf, destination


def replace(path, value):
    return {'op': 'replace', 'path': path, 'value': value}


def test_update_resource_moves_subtree_and_preserves_deployed_routes(emulator, backend):
    process, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    aid, root, parent, child, leaf, destination = tree(api)
    api.put_method(restApiId=aid, resourceId=leaf, httpMethod='GET', authorizationType='NONE')
    api.put_integration(restApiId=aid, resourceId=leaf, httpMethod='GET', type='HTTP_PROXY',
                        integrationHttpMethod='GET', uri=backend + '/resource')
    deploy(api, aid)
    url = endpoint + '/_aws/apigateway-rest/' + aid + '/prod'
    old_path = '/before/child/leaf'
    new_path = '/destination/after/child/leaf'
    updated = api.update_resource(restApiId=aid, resourceId=parent, patchOperations=[
        replace('/pathPart', 'after'), replace('/parentId', destination)])
    assert updated['id'] == parent and updated['parentId'] == destination
    assert updated['path'] == '/destination/after'
    assert api.get_resource(restApiId=aid, resourceId=child)['path'] == '/destination/after/child'
    node = api.get_resource(restApiId=aid, resourceId=leaf)
    assert node['path'] == new_path and 'GET' in node['resourceMethods']
    assert requests.get(url + old_path, timeout=5).status_code == 201
    assert requests.get(url + new_path, timeout=5).status_code == 403
    deploy(api, aid)
    assert requests.get(url + old_path, timeout=5).status_code == 403
    assert requests.get(url + new_path, timeout=5).status_code == 201
    process.kill(); process.wait(timeout=10)
    start(emulator)
    assert api.get_resource(restApiId=aid, resourceId=leaf)['path'] == new_path
    assert requests.get(url + new_path, timeout=5).status_code == 201


def test_update_resource_validation_and_atomicity(emulator):
    _, endpoint, database = start(emulator)
    api = client(endpoint, 'apigateway')
    aid, root, parent, child, leaf, destination = tree(api)
    before = api.get_resources(restApiId=aid)['items']
    cases = [
        ('BadRequestException', [replace('/parentId', parent)]),
        ('BadRequestException', [replace('/parentId', leaf)]),
        ('NotFoundException', [replace('/parentId', 'missing')]),
        ('ConflictException', [replace('/pathPart', 'destination')]),
        ('BadRequestException', [replace('/pathPart', '{proxy+}')]),
        ('BadRequestException', [replace('/path', '/different')]),
        ('BadRequestException', [{'op': 'add', 'path': '/pathPart', 'value': 'new'}]),
        ('BadRequestException', [{'op': 'remove', 'path': '/parentId'}]),
        ('BadRequestException', [{'op': 'copy', 'path': '/pathPart', 'from': '/parentId'}]),
        ('BadRequestException', [{'op': 'replace', 'path': '/pathPart'}]),
    ]
    for part in ['', 'a/b', 'a b', '{bad', '{}', '{a+b}', '{a{b}}', 'x?', '.', '..']:
        cases.append(('BadRequestException', [replace('/pathPart', part)]))
    for code, operations in cases:
        error(code, api.update_resource, restApiId=aid, resourceId=parent, patchOperations=operations)
        assert api.get_resources(restApiId=aid)['items'] == before
    error('BadRequestException', api.update_resource, restApiId=aid, resourceId=root,
          patchOperations=[replace('/pathPart', 'new')])
    error('BadRequestException', api.update_resource, restApiId=aid, resourceId=parent,
          patchOperations=[replace('/pathPart', 'new'), replace('/parentId', leaf)])
    assert api.get_resources(restApiId=aid)['items'] == before
    # The parent update succeeds before a descendant write fails; the transaction rolls both back.
    with sqlite3.connect(database) as db:
        db.execute(f"CREATE TRIGGER reject_child_update BEFORE UPDATE ON rest_gateway_resources WHEN OLD.id='{child}' BEGIN SELECT RAISE(FAIL,'child write failed'); END")
    error('InternalError', api.update_resource, restApiId=aid, resourceId=parent,
          patchOperations=[replace('/pathPart', 'new')])
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_child_update')
    assert api.get_resources(restApiId=aid)['items'] == before


def test_update_resource_variable_siblings_greedy_parent_and_scope(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    aid, root, parent, child, leaf, destination = tree(api)
    variable = api.create_resource(restApiId=aid, parentId=root, pathPart='{id}')['id']
    error('ConflictException', api.update_resource, restApiId=aid, resourceId=destination,
          patchOperations=[replace('/pathPart', '{other}')])
    api.update_resource(restApiId=aid, resourceId=variable, patchOperations=[replace('/pathPart', '{proxy+}')])
    error('BadRequestException', api.update_resource, restApiId=aid, resourceId=parent,
          patchOperations=[replace('/parentId', variable)])
    other = api.create_rest_api(name='other')['rootResourceId']
    error('NotFoundException', api.update_resource, restApiId=aid, resourceId=parent,
          patchOperations=[replace('/parentId', other)])
    for scoped in [client(endpoint, 'apigateway', region='eu-west-1'),
                   client(endpoint, 'apigateway', account='111111111111')]:
        error('NotFoundException', scoped.update_resource, restApiId=aid, resourceId=parent,
              patchOperations=[replace('/pathPart', 'new')])
    unchanged = api.get_resource(restApiId=aid, resourceId=parent)
    updated = api.update_resource(restApiId=aid, resourceId=parent, patchOperations=[])
    assert {k: v for k, v in updated.items() if k != 'ResponseMetadata'} == {
        k: v for k, v in unchanged.items() if k != 'ResponseMetadata'}
