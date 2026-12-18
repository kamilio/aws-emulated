from test_apigateway import start
from test_apigatewayv2 import error
from test_sns import client


def test_sdk_types_catalog_and_configuration(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    values = api.get_sdk_types()['items']
    assert {value['id'] for value in values} == {
        'android', 'java', 'javascript', 'objectivec', 'ruby', 'swift'
    }
    required = {
        'android': {'groupId', 'artifactId', 'artifactVersion', 'invokerPackage'},
        'java': {'serviceName', 'javaPackageName'},
        'javascript': set(),
        'objectivec': {'classPrefix'},
        'ruby': {'service.name'},
        'swift': {'classPrefix'},
    }
    for value in values:
        result = api.get_sdk_type(id=value['id'])
        result.pop('ResponseMetadata')
        assert result == value
        assert value['friendlyName'] and value['description']
        assert {prop['name'] for prop in value['configurationProperties'] if prop['required']} == required[value['id']]
    ruby = api.get_sdk_type(id='ruby')
    properties = {prop['name']: prop for prop in ruby['configurationProperties']}
    assert not properties['ruby.gem-name']['required']
    assert properties['ruby.gem-version']['defaultValue'] == '1.0.0'
    for other in [client(endpoint, 'apigateway', account='111111111111'),
                  client(endpoint, 'apigateway', region='eu-west-1')]:
        assert other.get_sdk_types()['items'] == values
    for unknown in ['python', 'JAVA', 'missing']:
        error('NotFoundException', api.get_sdk_type, id=unknown)


def test_sdk_types_pagination_validation_and_restart(emulator):
    process, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    expected = api.get_sdk_types()['items']
    first = api.get_sdk_types(limit=2)
    assert len(first['items']) == 2 and first['position']
    second = api.get_sdk_types(limit=2, position=first['position'])
    last = api.get_sdk_types(limit=2, position=second['position'])
    assert first['items'] + second['items'] + last['items'] == expected
    assert 'position' not in last
    for limit in [0, -1, 501]:
        error('BadRequestException', api.get_sdk_types, limit=limit)
    error('BadRequestException', api.get_sdk_types, position='invalid-token')
    error('BadRequestException', api.get_rest_apis, position=first['position'])
    for other in [client(endpoint, 'apigateway', account='111111111111'),
                  client(endpoint, 'apigateway', region='eu-west-1')]:
        error('BadRequestException', other.get_sdk_types, position=first['position'])
    process.kill()
    process.wait(timeout=15)
    start(emulator)
    assert api.get_sdk_types()['items'] == expected
    assert api.get_sdk_types(limit=2, position=first['position'])['items'] == second['items']
