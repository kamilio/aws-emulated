import requests

from test_apigateway import deploy, start
from test_apigateway_mock import setup
from test_apigatewayv2 import error
from test_sns import client


def test_gateway_responses_control_pagination_scope_restart(emulator):
    process, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    aid = api.create_rest_api(name='responses')['id']
    fields = dict(restApiId=aid, responseType='RESOURCE_NOT_FOUND')
    assert api.get_gateway_response(**fields)['statusCode'] == '404'
    pages = list(api.get_paginator('get_gateway_responses').paginate(restApiId=aid, PaginationConfig={'PageSize': 3}))
    assert len([v for page in pages for v in page['items']]) == 21
    value = api.put_gateway_response(**fields, statusCode='410', responseParameters={'gatewayresponse.header.X-Reason': "'gone'"})
    assert value['defaultResponse'] is False
    api.update_gateway_response(**fields, patchOperations=[{'op': 'replace', 'path': '/statusCode', 'value': '404'}, {'op': 'add', 'path': '/templates/application~1json', 'value': '{"gone":true}'}])
    error('BadRequestException', api.update_gateway_response, **fields, patchOperations=[{'op': 'replace', 'path': '/statusCode', 'value': '999'}])
    assert api.get_gateway_response(**fields)['statusCode'] == '404'
    for other in [client(endpoint, 'apigateway', region='eu-west-1'), client(endpoint, 'apigateway', account='111111111111')]:
        error('NotFoundException', other.get_gateway_response, **fields)
    process.kill(); process.wait(timeout=10); start(emulator)
    assert api.get_gateway_response(**fields)['responseTemplates']['application/json'] == '{"gone":true}'
    api.delete_gateway_response(**fields)
    assert api.get_gateway_response(**fields)['defaultResponse'] is True
    api.delete_rest_api(restApiId=aid)


def test_gateway_response_runtime_validation_precedence_reset_and_5xx(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    aid, rid = setup(api)
    validator = api.create_request_validator(restApiId=aid, name='required', validateRequestParameters=True)['id']
    api.update_method(restApiId=aid, resourceId=rid, httpMethod='ANY', patchOperations=[
        {'op': 'replace', 'path': '/requestValidatorId', 'value': validator},
        {'op': 'add', 'path': '/requestParameters/method.request.querystring.required', 'value': 'true'},
    ])
    deploy(api, aid)
    url = endpoint + f'/_aws/apigateway-rest/{aid}/prod/'
    api.put_gateway_response(restApiId=aid, responseType='DEFAULT_4XX', statusCode='422', responseTemplates={'application/json': '{"type":"$context.error.responseType","message":$context.error.messageString}'}, responseParameters={'gatewayresponse.header.X-Request': 'context.requestId'})
    response = requests.get(url, timeout=5)
    assert response.status_code == 422
    assert response.json()['type'] == 'BAD_REQUEST_PARAMETERS'
    assert response.headers['X-Request'] == response.headers['x-amzn-requestid']
    api.put_gateway_response(restApiId=aid, responseType='BAD_REQUEST_PARAMETERS', statusCode='409', responseTemplates={'application/json': '{"specific":true}'})
    assert requests.get(url, timeout=5).json() == {'specific': True}
    api.delete_gateway_response(restApiId=aid, responseType='BAD_REQUEST_PARAMETERS')
    assert requests.get(url, timeout=5).status_code == 422
    api.delete_gateway_response(restApiId=aid, responseType='DEFAULT_4XX')
    assert requests.get(url, timeout=5).status_code == 400
    # A MOCK template that produces invalid JSON fails inside the integration.
    api.update_integration(restApiId=aid, resourceId=rid, httpMethod='ANY', patchOperations=[{'op': 'replace', 'path': '/requestTemplates/application~1json', 'value': 'invalid json'}])
    deploy(api, aid)
    api.put_gateway_response(restApiId=aid, responseType='DEFAULT_5XX', statusCode='503', responseTemplates={'application/json': '{"failed":true}'})
    response = requests.get(url + '?required=yes', timeout=5)
    assert response.status_code == 503, response.text
    assert response.json() == {'failed': True}
    api.delete_rest_api(restApiId=aid)
