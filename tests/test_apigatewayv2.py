import sqlite3

import pytest
from botocore.exceptions import ClientError
from test_sns import client


def error(code, call, **kwargs):
    with pytest.raises(ClientError) as caught:
        call(**kwargs)
    assert caught.value.response['Error']['Code'] == code


def setup(api, target='http://127.0.0.1:9876/original'):
    created = api.create_api(Name='application', ProtocolType='HTTP', Tags={'Environment': 'development'})
    aid = created['ApiId']
    integration = api.create_integration(ApiId=aid, IntegrationType='HTTP_PROXY', IntegrationMethod='ANY', IntegrationUri=target)
    route = api.create_route(ApiId=aid, RouteKey='ANY /{proxy+}', Target='integrations/' + integration['IntegrationId'])
    return created, integration, route


def test_control_lifecycle_scope_pagination_tags_and_restart(emulator):
    process, endpoint, database = emulator()
    api = client(endpoint, 'apigatewayv2')
    created, integration, route = setup(api)
    aid = created['ApiId']
    assert created['ApiEndpoint'] == endpoint + '/_aws/apigateway/' + aid
    assert created['RouteSelectionExpression'] == '$request.method $request.path'
    assert integration['TimeoutInMillis'] == 30000
    deployment = api.create_deployment(ApiId=aid, Description='first')
    did = deployment['DeploymentId']
    stage = api.create_stage(ApiId=aid, StageName='prod', DeploymentId=did, StageVariables={'Environment': 'production'})
    assert stage['DeploymentId'] == did and stage['AutoDeploy'] is False
    arn = f'arn:aws:apigateway:us-east-1::/apis/{aid}'
    api.tag_resource(ResourceArn=arn, Tags={'camelCase': 'Preserved', 'Environment': 'staging'})
    api.untag_resource(ResourceArn=arn, TagKeys=['Environment'])
    assert api.get_tags(ResourceArn=arn)['Tags'] == {'camelCase': 'Preserved'}
    stage_arn = arn + '/stages/prod'
    api.tag_resource(ResourceArn=stage_arn, Tags={'StageTag': 'yes'})
    assert api.get_stage(ApiId=aid, StageName='prod')['Tags'] == {'StageTag': 'yes'}
    for index in range(3):
        api.create_api(Name=f'other-{index}', ProtocolType='HTTP')
    page = api.get_apis(MaxResults='2')
    assert len(page['Items']) == 2
    following = api.get_apis(MaxResults='2', NextToken=page['NextToken'])
    assert len(following['Items']) == 2 and 'NextToken' not in following
    assert len({v['ApiId'] for v in page['Items'] + following['Items']}) == 4
    for other in [client(endpoint, 'apigatewayv2', account='111222333444'), client(endpoint, 'apigatewayv2', region='eu-west-1')]:
        assert other.get_apis()['Items'] == []
        error('NotFoundException', other.get_api, ApiId=aid)
        error('BadRequestException', other.get_apis, NextToken=page['NextToken'])
    error('ConflictException', api.delete_deployment, ApiId=aid, DeploymentId=did)
    api.update_api(ApiId=aid, Name='updated', Description='updated API')
    api.update_integration(ApiId=aid, IntegrationId=integration['IntegrationId'], IntegrationUri='http://127.0.0.1:9876/updated')
    api.update_route(ApiId=aid, RouteId=route['RouteId'], RouteKey='GET /updated')
    process.kill(); process.wait(timeout=10); emulator()
    assert api.get_api(ApiId=aid)['Name'] == 'updated'
    assert api.get_stage(ApiId=aid, StageName='prod')['DeploymentId'] == did
    with sqlite3.connect(database) as db:
        import json
        snapshot = json.loads(db.execute("SELECT snapshot FROM apigateway_resources WHERE kind='deployments' AND id=?", (did,)).fetchone()[0])
    assert snapshot['routes'][0]['routeKey'] == 'ANY /{proxy+}'
    assert snapshot['integrations'][0]['integrationUri'].endswith('/original')
    api.delete_stage(ApiId=aid, StageName='prod')
    api.delete_deployment(ApiId=aid, DeploymentId=did)
    api.delete_route(ApiId=aid, RouteId=route['RouteId'])
    api.delete_integration(ApiId=aid, IntegrationId=integration['IntegrationId'])
    api.delete_api(ApiId=aid)
    error('NotFoundException', api.get_api, ApiId=aid)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM apigateway_resources WHERE api=?', (aid,)).fetchone()[0] == 0


def test_auto_deployment_quick_create_and_atomic_validation(emulator):
    _, endpoint, database = emulator()
    api = client(endpoint, 'apigatewayv2')
    created = api.create_api(Name='quick', ProtocolType='HTTP', Target='http://127.0.0.1:9876/quick')
    aid = created['ApiId']
    stage = api.get_stage(ApiId=aid, StageName='$default')
    assert stage['AutoDeploy'] is True and stage['DeploymentId']
    integration = api.get_integrations(ApiId=aid)['Items'][0]
    api.update_integration(ApiId=aid, IntegrationId=integration['IntegrationId'], IntegrationUri='http://127.0.0.1:9876/updated')
    updated = api.get_stage(ApiId=aid, StageName='$default')
    assert updated['DeploymentId'] != stage['DeploymentId']
    error('BadRequestException', api.update_stage, ApiId=aid, StageName='$default', DeploymentId=stage['DeploymentId'])
    error('NotImplemented', api.create_api, Name='websocket', ProtocolType='WEBSOCKET', RouteSelectionExpression='$request.body.action')
    error('BadRequestException', api.create_api, Name='bad-quick', ProtocolType='HTTP', Target='ftp://invalid')
    error('NotImplemented', api.create_route, ApiId=aid, RouteKey='GET /private', AuthorizationType='AWS_IAM')
    error('BadRequestException', api.create_route, ApiId=aid, RouteKey='GET /{proxy+}/invalid')
    error('BadRequestException', api.update_integration, ApiId=aid, IntegrationId=integration['IntegrationId'], TimeoutInMillis=30001, Description='must rollback')
    error('ConflictException', api.create_route, ApiId=aid, RouteKey='$default')
    error('NotFoundException', api.create_route, ApiId=aid, RouteKey='GET /missing', Target='integrations/missing')
    assert len(api.get_apis()['Items']) == 1
    assert api.get_stage(ApiId=aid, StageName='$default')['DeploymentId'] == updated['DeploymentId']
    assert 'Description' not in api.get_integration(ApiId=aid, IntegrationId=integration['IntegrationId'])
    assert len(api.get_routes(ApiId=aid)['Items']) == 1


@pytest.mark.parametrize("path", ["/v2/apis", "/v2/vpclinks"])
def test_s3_signed_paths_are_not_hijacked(emulator, path):
    _, endpoint, _ = emulator()
    import requests
    response = requests.get(endpoint + path, headers={'Authorization': 'AWS4-HMAC-SHA256 Credential=test/20261125/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=test'}, timeout=5)
    assert response.status_code == 400
    assert '<Code>InvalidBucketName</Code>' in response.text


def test_route_parameter_conflicts_and_failed_updates_are_atomic(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint, 'apigatewayv2')
    created, integration, _ = setup(api)
    aid, target = created['ApiId'], 'integrations/' + integration['IntegrationId']
    first = api.create_route(ApiId=aid, RouteKey='GET /orders/{id}/items', Target=target)
    error('BadRequestException', api.create_route, ApiId=aid, RouteKey='GET /orders/{name}/billing', Target=target)
    error('BadRequestException', api.create_route, ApiId=aid, RouteKey='GET /{proxy++}', Target=target)
    second = api.create_route(ApiId=aid, RouteKey='GET /orders/latest', Target=target)
    error('BadRequestException', api.update_route, ApiId=aid, RouteId=second['RouteId'], RouteKey='GET /orders/{name}')
    assert api.get_route(ApiId=aid, RouteId=second['RouteId'])['RouteKey'] == 'GET /orders/latest'
    api.create_route(ApiId=aid, RouteKey='POST /orders/{name}', Target=target)
    assert len(api.get_routes(ApiId=aid)['Items']) == 4
