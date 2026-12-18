import pytest
from botocore.exceptions import ClientError

from test_ecs import client, start


ROLE = 'arn:aws:iam::000000000000:role/gateway'


def gateway(api, name='edge', **kwargs):
    return api.create_gateway(name=name, infrastructureRoleArn=ROLE,
                              configuration={'hostSharedAlb': {}}, **kwargs)


def test_gateway_lifecycle_tags_protection_and_restart(emulator):
    process, endpoint, _ = start(emulator)
    api = client(endpoint)
    created = gateway(api, tags=[{'key': 'env', 'value': 'dev'}])
    arn = created['gatewayArn']
    assert arn == 'arn:aws:ecs:us-east-1:000000000000:gateway/edge'
    assert created['status'] == 'ACTIVE'
    value = api.describe_gateway(gateway='edge')['gateway']
    assert value['gatewayArn'] == arn
    assert value['deletionProtection'] is True
    assert value['propagateTags'] == 'GATEWAY'
    assert value['infrastructureRoleArn'] == ROLE
    alb = value['configuration']['hostSharedAlb']
    assert alb['protocol'] == 'HTTPS' and alb['port'] == 443
    assert alb['maxAlbCount'] == 10 and alb['currentAlbCount'] == 1
    assert alb['networkConfiguration']['ipAddressType'] == 'dualstack'
    assert alb['scheme'] == 'internet-facing'
    with pytest.raises(ClientError):
        api.delete_gateway(gateway=arn)
    api.tag_resource(resourceArn=arn, tags=[{'key': 'env', 'value': 'prod'}, {'key': 'owner', 'value': 'team'}])
    api.untag_resource(resourceArn=arn, tagKeys=['owner'])
    assert api.list_tags_for_resource(resourceArn=arn)['tags'] == [{'key': 'env', 'value': 'prod'}]
    updated = api.update_gateway(gateway=arn, deletionProtection=False,
                                 propagateTags='NONE',
                                 configuration={'hostSharedAlb': {'maxAlbCount': 5}})
    assert updated['status'] == 'UPDATE_IN_PROGRESS'
    value = api.describe_gateway(gateway=arn)['gateway']
    assert value['status'] == 'UPDATE_COMPLETE'
    assert value['configuration']['hostSharedAlb']['maxAlbCount'] == 5
    assert value['configuration']['hostSharedAlb']['port'] == 443
    assert value['createdAt'] <= value['updatedAt']
    process.kill()
    process.wait(timeout=15)
    start(emulator)
    assert api.describe_gateway(gateway=arn)['gateway'] == value
    assert api.list_tags_for_resource(resourceArn=arn)['tags'] == [{'key': 'env', 'value': 'prod'}]
    assert api.delete_gateway(gateway='edge')['status'] == 'DELETED'
    assert api.list_gateways()['gateways'] == []
    with pytest.raises(ClientError, match='GatewayNotFoundException'):
        api.describe_gateway(gateway=arn)


def test_gateway_idempotency_and_invalid_requests_are_atomic(emulator):
    process, endpoint, _ = start(emulator)
    api = client(endpoint)
    first = gateway(api, clientToken='create-edge', deletionProtection=False)
    assert gateway(api, clientToken='create-edge', deletionProtection=False)['gatewayArn'] == first['gatewayArn']
    with pytest.raises(ClientError):
        gateway(api, clientToken='create-edge', deletionProtection=True)
    with pytest.raises(ClientError):
        gateway(api, clientToken='different-token')
    for configuration in [{'hostSharedAlb': {'port': 80}},
                          {'hostSharedAlb': {'protocol': 'INVALID'}},
                          {'hostSharedAlb': {'maxAlbCount': 0}}]:
        with pytest.raises(ClientError):
            api.create_gateway(name='invalid', infrastructureRoleArn=ROLE,
                               configuration=configuration, clientToken='invalid-request')
    assert len(api.list_gateways()['gateways']) == 1
    process.kill()
    process.wait(timeout=15)
    start(emulator)
    assert gateway(api, clientToken='create-edge', deletionProtection=False)['gatewayArn'] == first['gatewayArn']
    assert len(api.list_gateways()['gateways']) == 1


def test_gateway_pagination_filters_and_scope(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    arns = {gateway(api, name)['gatewayArn'] for name in ['alpha', 'beta', 'gamma']}
    page = api.list_gateways(maxResults=1)
    rest = api.list_gateways(maxResults=2, nextToken=page['nextToken'])
    assert {g['gatewayArn'] for g in page['gateways'] + rest['gateways']} == arns
    assert 'nextToken' not in rest
    assert [g['name'] for g in api.list_gateways(names=['beta'])['gateways']] == ['beta']
    assert api.list_gateways(status=['DELETED'])['gateways'] == []
    assert len(api.list_gateways(status=['ACTIVE'])['gateways']) == 3
    with pytest.raises(ClientError):
        api.list_gateways(names=['beta'], nextToken=page['nextToken'])
    with pytest.raises(ClientError):
        api.list_clusters(nextToken=page['nextToken'])
    arn = next(iter(arns))
    for other in [client(endpoint, account='111111111111'), client(endpoint, region='eu-west-1')]:
        assert other.list_gateways()['gateways'] == []
        with pytest.raises(ClientError):
            other.list_gateways(nextToken=page['nextToken'])
        for operation in [other.describe_gateway, other.delete_gateway, other.update_gateway]:
            with pytest.raises(ClientError, match='GatewayNotFoundException'):
                operation(gateway=arn)
        with pytest.raises(ClientError):
            other.tag_resource(resourceArn=arn, tags=[{'key': 'foreign', 'value': 'yes'}])
    assert len(api.list_gateways()['gateways']) == 3


def test_gateway_cluster_associations_filters_restart_and_deletion_guards(emulator):
    process, endpoint, _ = start(emulator)
    api = client(endpoint)
    arn = gateway(api, deletionProtection=False)['gatewayArn']
    clusters = [api.create_cluster(clusterName=name)['cluster']['clusterArn'] for name in ['one', 'two']]
    associations = [api.associate_gateway_with_cluster(gateway=arn, cluster=c) for c in clusters]
    assert all(a['status'] == 'ACTIVE' and a['gatewayArn'] == arn for a in associations)
    assert api.associate_gateway_with_cluster(gateway='edge', cluster='one')['status'] == 'ACTIVE'
    page = api.list_gateway_cluster_associations(gateway='edge', maxResults=1)
    rest = api.list_gateway_cluster_associations(gateway=arn, maxResults=1, nextToken=page['nextToken'])
    assert {a['clusterArn'] for a in page['gatewayClusterAssociations'] + rest['gatewayClusterAssociations']} == set(clusters)
    filtered = api.list_gateway_cluster_associations(cluster='one', status=['ACTIVE'])['gatewayClusterAssociations']
    assert len(filtered) == 1 and filtered[0]['clusterArn'] == clusters[0]
    assert api.list_gateway_cluster_associations(status=['INACTIVE'])['gatewayClusterAssociations'] == []
    with pytest.raises(ClientError):
        api.delete_gateway(gateway=arn)
    with pytest.raises(ClientError):
        api.associate_gateway_with_cluster(gateway=arn, cluster='missing')
    for other in [client(endpoint, account='111111111111'), client(endpoint, region='eu-west-1')]:
        assert other.list_gateway_cluster_associations()['gatewayClusterAssociations'] == []
        with pytest.raises(ClientError):
            other.associate_gateway_with_cluster(gateway=arn, cluster=clusters[0])
    process.kill()
    process.wait(timeout=15)
    start(emulator)
    assert len(api.list_gateway_cluster_associations(gateway=arn)['gatewayClusterAssociations']) == 2
    for cluster in clusters:
        api.disassociate_gateway_from_cluster(gateway=arn, cluster=cluster)
    assert api.list_gateway_cluster_associations(gateway=arn, status=['ACTIVE'])['gatewayClusterAssociations'] == []
    assert api.delete_gateway(gateway=arn)['status'] == 'DELETED'


def test_service_route_revisions_and_pending_disassociation(emulator):
    from test_ecs_service_connect import setup
    from test_ecs_services import settled

    process, endpoint, _ = start(emulator)
    api, _ = setup(endpoint)
    public = gateway(api, deletionProtection=False)['gatewayArn']
    private = api.create_gateway(name='private', infrastructureRoleArn=ROLE,
        configuration={'hostSharedAlb': {'scheme': 'internal'}})['gatewayArn']
    connector = {'portName': 'http', 'filters': {'accessTypes': ['PUBLIC']},
                 'healthCheck': {'healthCheckPath': '/ready', 'healthCheckProtocol': 'HTTP'}}
    service = api.create_service(cluster='app', serviceName='web', taskDefinition='app',
        desiredCount=0, gatewayConnectors=[connector])['service']['serviceArn']
    settled(api)
    for gateway_arn in (public, private):
        api.associate_gateway_with_cluster(gateway=gateway_arn, cluster='app')
    assert not api.list_gateway_routes(cluster='app')['gatewayRoutes']
    api.update_gateway(gateway=public, configuration={'hostSharedAlb': {'maxAlbCount': 3}})
    api.update_service(cluster='app', service='web', forceNewDeployment=True)
    settled(api)
    routes = api.list_gateway_routes(cluster='app', service=service, serviceContainerPortName='http')['gatewayRoutes']
    assert len(routes) == 1 and routes[0]['gatewayArn'] == public
    route = routes[0]['gatewayRouteArn']
    detail = api.describe_gateway_route(gatewayRouteArn=route)['gatewayRoute']
    assert detail['serviceArn'] == service and detail['status'] == 'ACTIVE'
    resource = api.describe_gateway_resources(gateway=public)['gatewayResources']['resources']['hostSharedAlb'][0]
    assert resource['gatewayRouteArns'] == [route]
    assert detail['resources']['hostSharedAlb'][0]['listenerArn'] == resource['listenerArn']
    revision = api.list_service_deployments(cluster='app', service='web')['serviceDeployments'][0]['targetServiceRevisionArn']

    def snapshot():
        return api.describe_service_revisions(serviceRevisionArns=[revision])['serviceRevisions'][0]

    before = snapshot()
    assert before['gatewayConnectors'] == [connector]
    connection = before['ecsManagedResources']['gatewayConnections'][0]
    assert connection['gatewayRouteArn'] == route and connection['serviceUrl'] == detail['serviceUrl']
    assert api.disassociate_gateway_from_cluster(gateway=public, cluster='app')['status'] == 'DISASSOCIATING'
    process.kill()
    process.wait(timeout=15)
    start(emulator)
    assert api.describe_gateway_route(gatewayRouteArn=route)['gatewayRoute'] == detail
    with pytest.raises(ClientError):
        api.delete_gateway(gateway=public)
    for connectors in [[connector, connector], [{'portName': 'missing'}],
                       [{'portName': 'http', 'deregistrationDelay': {'timeoutSeconds': 3601}}]]:
        with pytest.raises(ClientError):
            api.update_service(cluster='app', service='web', gatewayConnectors=connectors)
        assert api.list_gateway_routes(gateway=public)['gatewayRoutes'] == routes
    api.update_service(cluster='app', service='web', gatewayConnectors=[])
    settled(api)
    assert not api.list_gateway_routes(gateway=public)['gatewayRoutes']
    assert api.list_gateway_cluster_associations(gateway=public)['gatewayClusterAssociations'][0]['status'] == 'INACTIVE'
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        api.describe_gateway_route(gatewayRouteArn=route)
    assert api.delete_gateway(gateway=public)['status'] == 'DELETED'
    assert snapshot() == before


def test_gateway_capacity_and_cluster_recreation(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    api.create_cluster(clusterName='app')
    for i in range(6):
        gateway(api, f'edge-{i}')
    for i in range(5):
        api.associate_gateway_with_cluster(gateway=f'edge-{i}', cluster='app')
    with pytest.raises(ClientError, match='InvalidParameterException'):
        api.associate_gateway_with_cluster(gateway='edge-5', cluster='app')
    api.disassociate_gateway_from_cluster(gateway='edge-0', cluster='app')
    api.associate_gateway_with_cluster(gateway='edge-5', cluster='app')
    assert len(api.list_gateway_cluster_associations(cluster='app', status=['ACTIVE'])['gatewayClusterAssociations']) == 5
    api.delete_cluster(cluster='app')
    api.create_cluster(clusterName='app')
    assert api.list_gateway_cluster_associations(cluster='app')['gatewayClusterAssociations'] == []


def test_shared_gateway_waits_for_last_service_and_scopes_routes(emulator):
    from test_ecs_service_connect import setup
    from test_ecs_services import settled

    _, endpoint, _ = start(emulator)
    api, _ = setup(endpoint)
    arn = gateway(api, deletionProtection=False)['gatewayArn']
    api.associate_gateway_with_cluster(gateway=arn, cluster='app')
    for name in ['one', 'two']:
        api.create_service(cluster='app', serviceName=name, taskDefinition='app',
                           desiredCount=0, gatewayConnectors=[{'portName': 'http'}])
        settled(api, name)
    first = api.list_gateway_routes(gateway=arn, maxResults=1)
    last = api.list_gateway_routes(gateway='edge', nextToken=first['nextToken'])
    routes = first['gatewayRoutes'] + last['gatewayRoutes']
    assert len(routes) == 2 and 'nextToken' not in last
    resource = api.describe_gateway_resources(gateway=arn)['gatewayResources']['resources']['hostSharedAlb'][0]
    assert set(resource['gatewayRouteArns']) == {route['gatewayRouteArn'] for route in routes}
    other = client(endpoint, account='111111111111')
    assert other.list_gateway_routes()['gatewayRoutes'] == []
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        other.describe_gateway_route(gatewayRouteArn=routes[0]['gatewayRouteArn'])
    api.disassociate_gateway_from_cluster(gateway=arn, cluster='app')
    api.update_service(cluster='app', service='one', gatewayConnectors=[])
    assert len(api.list_gateway_routes(gateway=arn)['gatewayRoutes']) == 1
    assert api.list_gateway_cluster_associations(gateway=arn)['gatewayClusterAssociations'][0]['status'] == 'DISASSOCIATING'
    api.delete_service(cluster='app', service='two')
    settled(api, 'two', inactive=True)
    assert not api.list_gateway_routes(gateway=arn)['gatewayRoutes']
    assert api.delete_gateway(gateway=arn)['status'] == 'DELETED'
