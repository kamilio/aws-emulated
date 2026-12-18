"""REST private integrations against local and independently discovered ELBv2."""
import base64
import json
import os

import pytest
import requests

from test_apigateway import deploy
from test_apigatewayv2 import error
from test_apigatewayv2_vpc_links import create_link
from test_elbv2 import backend, free_port, network, wait_for
from test_gateway_discovered_elb import count, private_gateway, services
from test_service_discovery import publish
from test_sns import client


@pytest.mark.parametrize('kind,protocol', [('network', 'TCP'), ('application', 'HTTP')])
def test_rest_private_discovered_target_snapshot_outage_and_restart(private_gateway, emulator, tmp_path, kind, protocol):
    process, endpoint, _ = private_gateway.source
    destination = private_gateway.destination[1] if private_gateway.independent else endpoint
    api, http = client(endpoint, 'apigateway'), client(endpoint, 'apigatewayv2')
    ec2, elb = client(private_gateway.endpoints['ec2'], 'ec2'), client(destination, 'elbv2')
    vpc, subnets = network(ec2)
    target = elb.create_load_balancer(Name='rest-private', Subnets=subnets, Scheme='internal', Type=kind)['LoadBalancers'][0]['LoadBalancerArn']
    if kind == 'network':
        saved = api.create_vpc_link(name='rest-private', targetArns=[target])
        link = saved['id']
        assert saved['status'] == 'AVAILABLE' and saved['targetArns'] == [target]
        for other in [client(endpoint, 'apigateway', account='111111111111'), client(endpoint, 'apigateway', region='eu-west-1')]:
            assert other.get_vpc_links()['items'] == []
            error('NotFoundException', other.get_vpc_link, vpcLinkId=link)
            error('BadRequestException', other.create_vpc_link, name='foreign', targetArns=[target])
        for invalid in [target.replace('000000000000', '111111111111'), target.replace('us-east-1', 'eu-west-1'), target + '-missing']:
            error('BadRequestException', api.create_vpc_link, name='invalid', targetArns=[invalid])
    else:
        link = create_link(http, subnets)['VpcLinkId']

    with backend('rest-discovered') as (port, _):
        group = elb.create_target_group(Name='rest-private', VpcId=vpc, TargetType='ip', Protocol=protocol, Port=port,
            HealthCheckProtocol='HTTP', HealthCheckPath='/health', HealthCheckIntervalSeconds=5,
            HealthCheckTimeoutSeconds=2, HealthyThresholdCount=2)['TargetGroups'][0]['TargetGroupArn']
        elb.register_targets(TargetGroupArn=group, Targets=[{'Id':'127.0.0.1', 'Port':port}])
        listener_port = free_port()
        elb.create_listener(LoadBalancerArn=target, Protocol=protocol, Port=listener_port,
            DefaultActions=[{'Type':'forward', 'TargetGroupArn':group}])
        wait_for(lambda: elb.describe_target_health(TargetGroupArn=group)['TargetHealthDescriptions'],
            lambda values: values and all(value['TargetHealth']['State'] == 'healthy' for value in values))
        created = api.create_rest_api(name='rest-discovered')
        aid = created['id']
        resource = api.create_resource(restApiId=aid, parentId=created['rootResourceId'], pathPart='{proxy+}')['id']
        method = dict(restApiId=aid, resourceId=resource, httpMethod='ANY')
        api.put_method(**method, authorizationType='NONE', requestParameters={'method.request.path.proxy':True})
        integration = dict(**method, type='HTTP_PROXY', integrationHttpMethod='ANY', connectionType='VPC_LINK', connectionId=link,
            uri=f'http://private.invalid:{listener_port}/original/{{proxy}}',
            requestParameters={'integration.request.path.proxy':'method.request.path.proxy'})
        if kind == 'application':
            integration['integrationTarget'] = target
            other_vpc = ec2.create_vpc(CidrBlock='10.94.0.0/16')['Vpc']['VpcId']
            other_subnet = ec2.create_subnet(VpcId=other_vpc, CidrBlock='10.94.0.0/24')['Subnet']['SubnetId']
            other_link = create_link(http, [other_subnet])['VpcLinkId']
            error('BadRequestException', api.put_integration, **dict(integration, connectionId=other_link))
            for invalid in [target.replace('000000000000', '111111111111'), target.replace('us-east-1', 'eu-west-1'), target + '-missing']:
                error('BadRequestException', api.put_integration, **dict(integration, integrationTarget=invalid))
            http.delete_vpc_link(VpcLinkId=other_link)
            assert count(private_gateway.source[2], 'rest_gateway_remote_balancers') == 0
        api.put_integration(**integration)
        original = deploy(api, aid)
        api.update_deployment(restApiId=aid, deploymentId=original, patchOperations=[
            {'op':'replace','path':'/description','value':'original target'}])
        assert api.get_deployment(restApiId=aid, deploymentId=original)['description'] == 'original target'
        assert api.get_stages(restApiId=aid)['item'][0]['deploymentId'] == original
        assert aid in {item['id'] for item in api.get_rest_apis()['items']}
        assert count(private_gateway.source[2], 'rest_gateway_remote_balancers') == int(private_gateway.independent)
        headers = {'Host':f'{aid}.execute-api.us-east-1.amazonaws.com'}
        url = endpoint + '/prod'
        payload = b'\x00\xffprivate'
        response = requests.post(url + '/orders/a%2Fb?x=1&x=2', headers=headers, data=payload, timeout=10)
        assert response.status_code == 200, response.text
        value = response.json()
        assert value['backend'] == 'rest-discovered' and value['method'] == 'POST'
        assert value['path'] == '/original/orders/a%2Fb?x=1&x=2'
        assert base64.b64decode(value['body']) == payload
        assert requests.structures.CaseInsensitiveDict(value['headers'])['Host'] == f'private.invalid:{listener_port}'
        assert requests.get(url + '/scope', headers={'Host':f'{aid}.execute-api.eu-west-1.amazonaws.com'}, timeout=10).status_code == 403
        for other in [client(endpoint, 'apigateway', account='111111111111'), client(endpoint, 'apigateway', region='eu-west-1')]:
            assert other.get_rest_apis()['items'] == []
            error('NotFoundException', other.get_integration, **method)

        integration['uri'] = f'http://private.invalid:{listener_port}/updated/{{proxy}}'
        api.put_integration(**integration)
        assert requests.get(url + '/snapshot', headers=headers, timeout=10).json()['path'] == '/original/snapshot'
        if private_gateway.independent:
            # The listener is still alive: losing discovery must not use a stale address.
            publish(tmp_path, dict(private_gateway.endpoints, elasticloadbalancing=f'http://127.0.0.1:{free_port()}'))
            try:
                assert requests.get(url + '/outage', headers=headers, timeout=10).status_code == 502
            finally:
                publish(tmp_path, private_gateway.endpoints)
            assert requests.get(url + '/recovered', headers=headers, timeout=10).json()['path'] == '/original/recovered'
            destination_process, _, _ = private_gateway.destination
            destination_process.kill(); destination_process.wait(timeout=15)
            assert requests.get(url + '/stopped', headers=headers, timeout=10).status_code == 502
            private_gateway.start_destination()

        process.kill(); process.wait(timeout=15)
        emulator(executable=private_gateway.binary)
        elb = client(private_gateway.destination[1] if private_gateway.independent else endpoint, 'elbv2')
        wait_for(lambda: elb.describe_target_health(TargetGroupArn=group)['TargetHealthDescriptions'],
            lambda values: values and all(value['TargetHealth']['State'] == 'healthy' for value in values))
        response = requests.get(url + '/restarted', headers=headers, timeout=10)
        assert response.status_code == 200, response.text
        assert response.json()['path'] == '/original/restarted'
        if kind == 'network':
            assert api.get_vpc_link(vpcLinkId=link)['targetArns'] == [target]
            error('ConflictException', api.delete_vpc_link, vpcLinkId=link)
        else:
            assert api.get_integration(**method)['integrationTarget'] == target
            error('ConflictException', http.delete_vpc_link, VpcLinkId=link)
        latest = deploy(api, aid)
        deployments = api.get_paginator('get_deployments').paginate(restApiId=aid, PaginationConfig={'PageSize':1})
        assert {item['id'] for page in deployments for item in page['items']} == {original, latest}
        api.delete_deployment(restApiId=aid, deploymentId=original)
        error('NotFoundException', api.get_deployment, restApiId=aid, deploymentId=original)
        assert requests.get(url + '/redeployed', headers=headers, timeout=10).json()['path'] == '/updated/redeployed'
        api.delete_rest_api(restApiId=aid)
        assert api.get_rest_apis()['items'] == []
        if kind == 'network':
            api.delete_vpc_link(vpcLinkId=link)
        else:
            http.delete_vpc_link(VpcLinkId=link)


@pytest.mark.parametrize('private_gateway', ['independent-certificates'], indirect=True)
def test_rest_private_https_import_and_module_change(private_gateway, emulator):
    process, endpoint, _ = private_gateway.source
    api, http = client(endpoint, 'apigateway'), client(endpoint, 'apigatewayv2')
    elb = client(private_gateway.endpoints['elasticloadbalancing'], 'elbv2')
    acm = client(private_gateway.endpoints['acm'], 'acm')
    _, subnets = network(client(private_gateway.endpoints['ec2'], 'ec2'))
    link = create_link(http, subnets)['VpcLinkId']
    target = elb.create_load_balancer(Name='api-tls', Subnets=subnets, Scheme='internal')['LoadBalancers'][0]['LoadBalancerArn']
    port = free_port()
    cert = acm.request_certificate(DomainName='orders.example.com', KeyAlgorithm='EC_prime256v1')['CertificateArn']
    listener = elb.create_listener(LoadBalancerArn=target, Protocol='HTTPS', Port=port,
        Certificates=[{'CertificateArn':cert}], DefaultActions=[{'Type':'fixed-response',
        'FixedResponseConfig':{'StatusCode':'200','ContentType':'text/plain','MessageBody':'orders'}}])['Listeners'][0]
    integration = {'type':'http_proxy', 'httpMethod':'GET', 'connectionId':link, 'connectionType':'VPC_LINK',
                   'integrationTarget':target, 'uri':f'https://orders.example.com:{port}/orders'}
    spec = {'openapi':'3.0.1', 'info':{'title':'orders','version':'1'}, 'paths':{'/':{'get':{
        'responses':{'200':{'description':'ok'}}, 'x-amazon-apigateway-integration':integration}}}}
    spec['components'] = {'x-amazon-apigateway-integrations': {'orders': integration}}
    spec['paths']['/']['get']['x-amazon-apigateway-integration'] = {
        '$ref':'#/components/x-amazon-apigateway-integrations/orders'}
    aid = api.import_rest_api(body=json.dumps(spec))['id']
    deploy(api, aid)
    url = endpoint + f'/_aws/apigateway-rest/{aid}/prod/'
    assert requests.get(url, timeout=10).text == 'orders'
    if combined := os.getenv('AWS_MOCK_GATEWAY_TLS_BINARY'):
        process.kill()
        process.wait(timeout=15)
        emulator(executable=combined)
        assert requests.get(url, timeout=10).text == 'orders'
    elb.delete_listener(ListenerArn=listener['ListenerArn'])
    assert requests.get(url, timeout=10).status_code == 502
