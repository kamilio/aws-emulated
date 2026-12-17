from test_apigatewayv2 import error
from test_apigatewayv2_models import websocket
from test_sns import client


def test_response_lifecycle_pagination_scope_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint, 'apigatewayv2')
    aid = websocket(api)
    other = websocket(api)
    iid = api.create_integration(ApiId=aid, IntegrationType='MOCK')['IntegrationId']
    other_iid = api.create_integration(ApiId=aid, IntegrationType='MOCK')['IntegrationId']
    rid = api.create_route(ApiId=aid, RouteKey='message', Target=f'integrations/{iid}')['RouteId']
    other_rid = api.create_route(ApiId=aid, RouteKey='other')['RouteId']
    route = api.create_route_response(ApiId=aid, RouteId=rid, RouteResponseKey='$default',
                                      ResponseParameters={'route.response.header.test': {'Required': True}})
    rrid = route['RouteResponseId']
    assert route['ResponseMetadata']['HTTPStatusCode'] == 201
    assert api.get_route_response(ApiId=aid, RouteId=rid, RouteResponseId=rrid)['RouteResponseKey'] == '$default'
    changed = api.update_route_response(ApiId=aid, RouteId=rid, RouteResponseId=rrid,
                                        ResponseParameters={'route.response.header.test': {'Required': False}})
    assert changed['ResponseParameters'] == {'route.response.header.test': {'Required': False}}
    assert changed['RouteResponseId'] == rrid
    assert len(api.get_route_responses(ApiId=aid, RouteId=rid, MaxResults='1')['Items']) == 1
    response = api.create_integration_response(ApiId=aid, IntegrationId=iid, IntegrationResponseKey='$default',
                                               ResponseTemplates={'application/json': 'initial'})
    irid = response['IntegrationResponseId']
    assert response['ResponseMetadata']['HTTPStatusCode'] == 201
    changed = api.update_integration_response(ApiId=aid, IntegrationId=iid, IntegrationResponseId=irid,
                                               ResponseTemplates={'application/json': 'updated'},
                                               ContentHandlingStrategy='CONVERT_TO_TEXT')
    assert changed['IntegrationResponseId'] == irid
    assert changed['ContentHandlingStrategy'] == 'CONVERT_TO_TEXT'
    for key in ['/200/', '/400/']:
        api.create_integration_response(ApiId=aid, IntegrationId=iid, IntegrationResponseKey=key)
    first = api.get_integration_responses(ApiId=aid, IntegrationId=iid, MaxResults='1')
    following = api.get_integration_responses(ApiId=aid, IntegrationId=iid, NextToken=first['NextToken'])
    assert len(first['Items']) == 1 and len(following['Items']) == 2
    assert 'NextToken' not in following
    assert {item['IntegrationResponseKey'] for item in first['Items'] + following['Items']} == {'$default', '/200/', '/400/'}
    error('BadRequestException', api.get_integration_responses, ApiId=aid, IntegrationId=other_iid,
          NextToken=first['NextToken'])
    for parent in [dict(ApiId=aid, RouteId=other_rid), dict(ApiId=other, RouteId=rid)]:
        for operation in [api.get_route_response, api.update_route_response, api.delete_route_response]:
            error('NotFoundException', operation, **parent, RouteResponseId=rrid)
    for parent in [dict(ApiId=aid, IntegrationId=other_iid), dict(ApiId=other, IntegrationId=iid)]:
        for operation in [api.get_integration_response, api.update_integration_response, api.delete_integration_response]:
            error('NotFoundException', operation, **parent, IntegrationResponseId=irid)
    for scoped in [client(endpoint, 'apigatewayv2', account='111222333444'),
                   client(endpoint, 'apigatewayv2', region='eu-west-1')]:
        error('NotFoundException', scoped.get_route_response, ApiId=aid, RouteId=rid, RouteResponseId=rrid)
        error('NotFoundException', scoped.get_integration_response, ApiId=aid, IntegrationId=iid,
              IntegrationResponseId=irid)
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert api.get_route_response(ApiId=aid, RouteId=rid, RouteResponseId=rrid)['ResponseParameters'] == {'route.response.header.test': {'Required': False}}
    assert api.get_integration_response(ApiId=aid, IntegrationId=iid, IntegrationResponseId=irid)['ResponseTemplates'] == {'application/json': 'updated'}
    assert len(api.get_integration_responses(ApiId=aid, IntegrationId=iid, NextToken=first['NextToken'])['Items']) == 2
    assert api.delete_route_response(ApiId=aid, RouteId=rid, RouteResponseId=rrid)['ResponseMetadata']['HTTPStatusCode'] == 204
    assert api.delete_integration_response(ApiId=aid, IntegrationId=iid, IntegrationResponseId=irid)['ResponseMetadata']['HTTPStatusCode'] == 204
    error('NotFoundException', api.get_route_response, ApiId=aid, RouteId=rid, RouteResponseId=rrid)
    error('NotFoundException', api.get_integration_response, ApiId=aid, IntegrationId=iid, IntegrationResponseId=irid)
    assert api.get_route_responses(ApiId=aid, RouteId=rid)['Items'] == []
    assert len(api.get_integration_responses(ApiId=aid, IntegrationId=iid)['Items']) == 2


def test_response_validation_and_route_request_parameter_deletion(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'apigatewayv2')
    aid = websocket(api)
    iid = api.create_integration(ApiId=aid, IntegrationType='MOCK')['IntegrationId']
    rid = api.create_route(ApiId=aid, RouteKey='message', RequestParameters={
        'route.request.querystring.token': {'Required': True},
        'route.request.header.version': {'Required': False}})['RouteId']
    rrid = api.create_route_response(ApiId=aid, RouteId=rid, RouteResponseKey='$default')['RouteResponseId']
    irid = api.create_integration_response(ApiId=aid, IntegrationId=iid, IntegrationResponseKey='$default')['IntegrationResponseId']
    error('ConflictException', api.create_route_response, ApiId=aid, RouteId=rid, RouteResponseKey='$default')
    error('ConflictException', api.create_integration_response, ApiId=aid, IntegrationId=iid, IntegrationResponseKey='$default')
    for key in ['invalid', '200']:
        error('BadRequestException', api.create_route_response, ApiId=aid, RouteId=rid, RouteResponseKey=key)
        error('BadRequestException', api.update_route_response, ApiId=aid, RouteId=rid, RouteResponseId=rrid, RouteResponseKey=key)
    error('BadRequestException', api.create_integration_response, ApiId=aid, IntegrationId=iid, IntegrationResponseKey='')
    error('BadRequestException', api.update_integration_response, ApiId=aid, IntegrationId=iid, IntegrationResponseId=irid, IntegrationResponseKey='')
    assert api.get_route_response(ApiId=aid, RouteId=rid, RouteResponseId=rrid)['RouteResponseKey'] == '$default'
    assert api.get_integration_response(ApiId=aid, IntegrationId=iid, IntegrationResponseId=irid)['IntegrationResponseKey'] == '$default'
    for query in [dict(MaxResults='0'), dict(MaxResults='bad'), dict(NextToken='bad')]:
        error('BadRequestException', api.get_route_responses, ApiId=aid, RouteId=rid, **query)
        error('BadRequestException', api.get_integration_responses, ApiId=aid, IntegrationId=iid, **query)
    deleted = api.delete_route_request_parameter(ApiId=aid, RouteId=rid, RequestParameterKey='route.request.querystring.token')
    assert deleted['ResponseMetadata']['HTTPStatusCode'] == 204
    assert api.get_route(ApiId=aid, RouteId=rid)['RequestParameters'] == {'route.request.header.version': {'Required': False}}
    error('NotFoundException', api.delete_route_request_parameter, ApiId=aid, RouteId='missing', RequestParameterKey='route.request.header.version')
    http = api.create_api(Name='http', ProtocolType='HTTP')['ApiId']
    http_iid = api.create_integration(ApiId=http, IntegrationType='HTTP_PROXY', IntegrationMethod='ANY', IntegrationUri='https://example.com')['IntegrationId']
    http_rid = api.create_route(ApiId=http, RouteKey='GET /')['RouteId']
    error('BadRequestException', api.create_route_response, ApiId=http, RouteId=http_rid, RouteResponseKey='$default')
    error('BadRequestException', api.get_route_responses, ApiId=http, RouteId=http_rid)
    error('BadRequestException', api.create_integration_response, ApiId=http, IntegrationId=http_iid, IntegrationResponseKey='$default')
    error('BadRequestException', api.get_integration_responses, ApiId=http, IntegrationId=http_iid)
    error('BadRequestException', api.delete_route_request_parameter, ApiId=http, RouteId=http_rid, RequestParameterKey='route.request.header.version')


def test_response_deployment_isolation_and_parent_cleanup(emulator):
    import json
    import sqlite3

    _, endpoint, database = emulator()
    api = client(endpoint, 'apigatewayv2')
    aid = websocket(api)
    iid = api.create_integration(ApiId=aid, IntegrationType='MOCK',
                                 RequestTemplates={'application/json': '{"statusCode":200}'})['IntegrationId']
    rid = api.create_route(ApiId=aid, RouteKey='message', Target=f'integrations/{iid}',
                           RouteResponseSelectionExpression='$default')['RouteId']
    api.create_stage(ApiId=aid, StageName='live', AutoDeploy=True)
    live = lambda: api.get_stage(ApiId=aid, StageName='live')['DeploymentId']
    initial = live()
    api.create_route_response(ApiId=aid, RouteId=rid, RouteResponseKey='$default')
    routed = live()
    assert routed != initial
    response = api.create_integration_response(ApiId=aid, IntegrationId=iid, IntegrationResponseKey='$default',
                                               ResponseTemplates={'application/json': 'original'})
    first = live()
    assert first != routed
    api.create_stage(ApiId=aid, StageName='pinned', DeploymentId=first)
    api.update_integration_response(ApiId=aid, IntegrationId=iid,
                                    IntegrationResponseId=response['IntegrationResponseId'],
                                    ResponseTemplates={'application/json': 'updated'})
    updated = live()
    assert first != updated
    assert api.get_stage(ApiId=aid, StageName='pinned')['DeploymentId'] == first
    error('ConflictException', api.delete_integration, ApiId=aid, IntegrationId=iid)
    assert live() == updated
    api.delete_route(ApiId=aid, RouteId=rid)
    api.delete_integration(ApiId=aid, IntegrationId=iid)
    with sqlite3.connect(database) as db:
        for deployment, expected in [(first, 'original'), (updated, 'updated')]:
            raw, = db.execute("SELECT snapshot FROM apigateway_resources WHERE api=? AND kind='deployments' AND id=?",
                              (aid, deployment)).fetchone()
            responses = json.loads(raw)['responses']
            assert responses[f'integrationresponses/{iid}'][0]['responseTemplates']['application/json'] == expected
            assert responses[f'routeresponses/{rid}'][0]['routeResponseKey'] == '$default'
        assert db.execute("SELECT count(*) FROM apigateway_resources WHERE api=? AND kind IN (?,?)",
                          (aid, f'integrationresponses/{iid}', f'routeresponses/{rid}')).fetchone() == (0,)


def test_websocket_mapping_updates_are_atomic(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'apigatewayv2')
    aid = websocket(api)
    integration = api.create_integration(ApiId=aid, IntegrationType='HTTP', IntegrationMethod='POST',
                                         IntegrationUri=endpoint + '/local', TimeoutInMillis=29000,
                                         TemplateSelectionExpression='$request.body.action',
                                         RequestTemplates={'ping': '{"message":"ping"}'})
    target = dict(ApiId=aid, IntegrationId=integration['IntegrationId'])
    error('BadRequestException', api.update_integration, **target, TimeoutInMillis=29001,
          RequestTemplates={'ping': 'discard'})
    assert api.get_integration(**target)['RequestTemplates'] == integration['RequestTemplates']
    api.update_integration(**target, RequestTemplates={'ping': 'updated'})
    assert api.get_integration(**target)['RequestTemplates'] == {'ping': 'updated'}
    route = api.create_route(ApiId=aid, RouteKey='$connect', Target='integrations/' + target['IntegrationId'])
    parent = dict(ApiId=aid, RouteId=route['RouteId'])
    api.update_route(**parent, RequestParameters={'route.request.querystring.name': {'Required': True}})
    error('NotFoundException', api.delete_route_request_parameter, **parent, RequestParameterKey='missing')
    assert api.get_route(**parent)['RequestParameters']['route.request.querystring.name']['Required']
    api.create_route(ApiId=aid, RouteKey='$disconnect')
    error('ConflictException', api.update_route, **parent, RouteKey='$disconnect')
    assert api.get_route(**parent)['RouteKey'] == '$connect'
