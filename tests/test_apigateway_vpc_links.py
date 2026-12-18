import base64
import os
import sqlite3

import pytest
import requests
from test_apigateway import start, deploy
from test_apigatewayv2_vpc_links import network, free_port, backend, elb_client, ec2_client, wait_for
from test_apigatewayv2 import error
from test_sns import client


def test_rest_vpc_links_lifecycle_tags_pagination_validation_scope_and_restart(emulator):
    process, endpoint, database = start(emulator)
    api = client(endpoint, 'apigateway'); ec2 = ec2_client(endpoint); elb = elb_client(endpoint)
    _, subnets = network(ec2)
    target = elb.create_load_balancer(Name='rest-private', Subnets=subnets, Scheme='internal', Type='network')['LoadBalancers'][0]['LoadBalancerArn']
    application = elb.create_load_balancer(Name='rest-application', Subnets=subnets, Scheme='internal', Type='application')['LoadBalancers'][0]['LoadBalancerArn']
    link = api.create_vpc_link(name='private', description='original', targetArns=[target], tags={'Environment':'dev'})
    lid = link['id']; arn = f'arn:aws:apigateway:us-east-1::/vpclinks/{lid}'
    assert link['status'] == 'AVAILABLE' and link['targetArns'] == [target]
    api.tag_resource(resourceArn=arn, tags={'Remove':'yes', 'Team':'gateway'})
    api.untag_resource(resourceArn=arn, tagKeys=['Remove'])
    assert api.get_tags(resourceArn=arn)['tags'] == {'Environment':'dev', 'Team':'gateway'}
    updated = api.update_vpc_link(vpcLinkId=lid, patchOperations=[{'op':'replace','path':'/name','value':'updated'}, {'op':'replace','path':'/description','value':'changed'}])
    assert updated['name'] == 'updated' and updated['description'] == 'changed'
    for targets in [[], [target, target], [application], [target.replace('000000000000', '111111111111')], [target.replace('us-east-1', 'eu-west-1')], [target + '-missing']]:
        error('BadRequestException', api.create_vpc_link, name='invalid', targetArns=targets)
    for other in [client(endpoint,'apigateway',account='111111111111'), client(endpoint,'apigateway',region='eu-west-1')]:
        assert other.get_vpc_links()['items'] == []
        error('NotFoundException', other.get_vpc_link, vpcLinkId=lid)
        error('NotFoundException', other.get_tags, resourceArn=arn)
        error('BadRequestException', other.create_vpc_link, name='foreign', targetArns=[target])
    links = {lid}
    for n in range(2):
        extra = elb.create_load_balancer(Name='rest-extra-'+str(n), Subnets=subnets, Scheme='internal', Type='network')['LoadBalancers'][0]['LoadBalancerArn']
        links.add(api.create_vpc_link(name='extra-'+str(n), targetArns=[extra])['id'])
    page = api.get_vpc_links(limit=1)
    assert len(page['items']) == 1 and page['position']
    error('BadRequestException', api.get_rest_apis, position=page['position'])
    following = api.get_vpc_links(position=page['position'])
    assert {v['id'] for v in page['items'] + following['items']} == links
    process.kill(); process.wait(timeout=15); start(emulator)
    saved = api.get_vpc_link(vpcLinkId=lid)
    assert saved['name'] == 'updated' and saved['description'] == 'changed' and saved['targetArns'] == [target]
    assert api.get_tags(resourceArn=arn)['tags'] == {'Environment':'dev', 'Team':'gateway'}
    assert api.get_vpc_links(position=page['position'])['items'] == following['items']
    for value in links:
        api.delete_vpc_link(vpcLinkId=value)
        error('NotFoundException', api.get_vpc_link, vpcLinkId=value)
    assert api.get_vpc_links()['items'] == []
    with sqlite3.connect(database) as db:
        assert db.execute('PRAGMA foreign_key_check').fetchall() == []


@pytest.mark.parametrize('stage_variable', [False, True])
def test_rest_private_nlb_invocation_stage_snapshot_and_restart(emulator, stage_variable):
    process, endpoint, _ = start(emulator)
    api = client(endpoint,'apigateway'); ec2 = ec2_client(endpoint); elb = elb_client(endpoint)
    vpc, subnets = network(ec2)
    with backend('rest-private') as (original_port, _), backend('rest-alternate') as (alternate_port, _):
        listener_port = free_port()
        targets = []
        for name, port in [('original', original_port), ('alternate', alternate_port)]:
            group = elb.create_target_group(Name='rest-'+name, VpcId=vpc, TargetType='ip', Protocol='TCP', Port=port, HealthCheckProtocol='HTTP', HealthCheckPath='/health', HealthCheckIntervalSeconds=5, HealthCheckTimeoutSeconds=2, HealthyThresholdCount=2)['TargetGroups'][0]['TargetGroupArn']
            elb.register_targets(TargetGroupArn=group, Targets=[{'Id':'127.0.0.1','Port':port}])
            lb = elb.create_load_balancer(Name='rest-'+name, Subnets=subnets, Scheme='internal', Type='network')['LoadBalancers'][0]['LoadBalancerArn']
            elb.create_listener(LoadBalancerArn=lb, Protocol='TCP', Port=listener_port, DefaultActions=[{'Type':'forward','TargetGroupArn':group}])
            targets.append(api.create_vpc_link(name=name, targetArns=[lb])['id'])
            wait_for(lambda:elb.describe_target_health(TargetGroupArn=group)['TargetHealthDescriptions'], lambda values:values and all(v['TargetHealth']['State']=='healthy' for v in values))
        lid, alternate = targets
        created = api.create_rest_api(name='private'); aid = created['id']
        resource = api.create_resource(restApiId=aid, parentId=created['rootResourceId'], pathPart='{proxy+}')['id']
        api.put_method(restApiId=aid, resourceId=resource, httpMethod='ANY', authorizationType='NONE', requestParameters={'method.request.path.proxy':True})
        integration = dict(restApiId=aid, resourceId=resource, httpMethod='ANY', type='HTTP_PROXY', integrationHttpMethod='ANY', uri=f'http://private.invalid:{listener_port}/backend/{{proxy}}', connectionType='VPC_LINK', connectionId='${stageVariables.link}' if stage_variable else lid, requestParameters={'integration.request.path.proxy':'method.request.path.proxy'})
        api.put_integration(**integration)
        deploy(api, aid, variables={'link':lid})
        url = endpoint + f'/_aws/apigateway-rest/{aid}/prod'
        payload = b'\x00\xffprivate'
        response = requests.post(url+'/orders/a%2Fb?x=1&x=2', data=payload, timeout=10)
        assert response.status_code == 200, response.text
        value = response.json()
        assert value['backend'] == 'rest-private' and value['method'] == 'POST'
        assert value['path'] == '/backend/orders/a%2Fb?x=1&x=2' and base64.b64decode(value['body']) == payload
        assert requests.structures.CaseInsensitiveDict(value['headers'])['Host'] == f'private.invalid:{listener_port}'
        error('ConflictException', api.delete_vpc_link, vpcLinkId=lid)
        if stage_variable:
            api.update_stage(restApiId=aid, stageName='prod', patchOperations=[{'op':'replace','path':'/variables/link','value':alternate}])
            selected = requests.get(url+'/selected', timeout=10).json()
            assert selected['path'] == '/backend/selected' and selected['backend'] == 'rest-alternate'
            api.update_stage(restApiId=aid, stageName='prod', patchOperations=[{'op':'replace','path':'/variables/link','value':lid}])
        integration['connectionId'] = alternate
        integration['uri'] = f'http://private.invalid:{listener_port}/updated/{{proxy}}'
        api.put_integration(**integration)
        error('ConflictException', api.delete_vpc_link, vpcLinkId=lid)
        process.kill(); process.wait(timeout=15); start(emulator)
        assert requests.get(url+'/snapshot?keep=yes', timeout=10).json()['path'] == '/backend/snapshot?keep=yes'
        error('ConflictException', api.delete_vpc_link, vpcLinkId=lid)
        deploy(api, aid)
        api.delete_vpc_link(vpcLinkId=lid)
        redeployed = requests.get(url+'/redeployed', timeout=10).json()
        assert redeployed['path'] == '/updated/redeployed' and redeployed['backend'] == 'rest-alternate'
        api.delete_rest_api(restApiId=aid)
        api.delete_vpc_link(vpcLinkId=alternate)


@pytest.mark.parametrize('kind,protocol', [('application','HTTP'), ('network','TCP')])
def test_rest_v2_link_target_validation_http_mapping_and_export(emulator, kind, protocol):
    import json

    process, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    http = client(endpoint, 'apigatewayv2')
    ec2, elb = ec2_client(endpoint), elb_client(endpoint)
    vpc, subnets = network(ec2)
    link = http.create_vpc_link(Name='rest-v2', SubnetIds=subnets)['VpcLinkId']
    other = ec2.create_vpc(CidrBlock='10.84.0.0/16')['Vpc']['VpcId']
    subnet = ec2.create_subnet(VpcId=other, CidrBlock='10.84.0.0/24')['Subnet']['SubnetId']
    foreign = http.create_vpc_link(Name='other-vpc', SubnetIds=[subnet])['VpcLinkId']
    lb = elb.create_load_balancer(Name='rest-v2', Subnets=subnets, Scheme='internal',
                                  Type=kind)['LoadBalancers'][0]['LoadBalancerArn']
    with backend('private-v2') as (port, _):
        group = elb.create_target_group(Name='v2', VpcId=vpc, TargetType='ip', Protocol=protocol, Port=port,
            HealthCheckProtocol='HTTP', HealthCheckPath='/health', HealthCheckIntervalSeconds=5,
            HealthCheckTimeoutSeconds=2, HealthyThresholdCount=2)['TargetGroups'][0]['TargetGroupArn']
        elb.register_targets(TargetGroupArn=group, Targets=[{'Id':'127.0.0.1','Port':port}])
        listener = free_port()
        listener_arn = elb.create_listener(LoadBalancerArn=lb, Protocol=protocol, Port=listener,
            DefaultActions=[{'Type':'forward','TargetGroupArn':group}])['Listeners'][0]['ListenerArn']
        wait_for(lambda: elb.describe_target_health(TargetGroupArn=group)['TargetHealthDescriptions'],
                 lambda values: values and all(v['TargetHealth']['State']=='healthy' for v in values))
        created = api.create_rest_api(name='private-v2')
        aid = created['id']
        method = dict(restApiId=aid, resourceId=created['rootResourceId'], httpMethod='GET')
        api.put_method(**method, authorizationType='NONE')
        request = dict(**method, type='HTTP', integrationHttpMethod='GET', connectionType='VPC_LINK',
                       integrationTarget=lb, uri=f'http://local.invalid:{listener}/orders')
        error('BadRequestException', api.put_integration, **request, connectionId=foreign)
        api.put_integration(**request, connectionId=link)
        error('BadRequestException', api.update_integration, **method,
              patchOperations=[{'op':'replace', 'path':'/connectionId', 'value':foreign}])
        assert api.get_integration(**method)['connectionId'] == link
        api.put_method_response(**method, statusCode='200')
        api.put_integration_response(**method, statusCode='200', responseTemplates={
            'application/json': """{"result":"$input.path('$.backend')","path":"$input.path('$.path')"}"""})
        deploy(api, aid)
        url = endpoint + f'/_aws/apigateway-rest/{aid}/prod/'
        response = requests.get(url, timeout=10)
        assert response.status_code == 200, response.text
        assert response.json() == {'result':'private-v2', 'path':'/orders'}
        exported = api.get_export(restApiId=aid, stageName='prod', exportType='oas30',
                                  parameters={'extensions':'integrations'})['body'].read()
        fields = json.loads(exported)['paths']['/']['get']['x-amazon-apigateway-integration']
        assert fields['integrationTarget'] == lb and fields['connectionId'] == link
        copy = api.import_rest_api(body=exported)['id']
        api.delete_rest_api(restApiId=copy)
        api.delete_integration(**method)
        error('ConflictException', http.delete_vpc_link, VpcLinkId=link)
        if reduced := os.environ.get('AWS_MOCK_APIGATEWAY_ONLY_BINARY'):
            process.kill()
            process.wait(timeout=15)
            process, _, _ = emulator(executable=reduced)
            error('ConflictException', http.delete_vpc_link, VpcLinkId=link)
            process.kill()
            process.wait(timeout=15)
            start(emulator)
            assert requests.get(url, timeout=10).json()['result'] == 'private-v2'
        elb.delete_listener(ListenerArn=listener_arn)
        assert requests.get(url, timeout=10).status_code == 502
        api.delete_rest_api(restApiId=aid)
        http.delete_vpc_link(VpcLinkId=link)


def test_rest_private_https_uses_listener_and_uri_hostname(emulator):
    from test_acm import client as acm_client

    _, endpoint, _ = start(emulator)
    if 'acm' not in requests.get(endpoint+'/health', timeout=5).json()['services']:
        pytest.skip('Requires local ACM')
    api = client(endpoint, 'apigateway')
    elb = elb_client(endpoint)
    vpc, subnets = network(ec2_client(endpoint))
    lb = elb.create_load_balancer(Name='rest-tls', Type='network', Subnets=subnets,
                                  Scheme='internal')['LoadBalancers'][0]['LoadBalancerArn']
    link = api.create_vpc_link(name='private', targetArns=[lb])['id']
    cert = acm_client(endpoint).request_certificate(DomainName='orders.example.com', ValidationMethod='DNS',
                                                  KeyAlgorithm='EC_prime256v1')['CertificateArn']
    with backend('rest-tls') as (port, _):
        group = elb.create_target_group(Name='orders', VpcId=vpc, TargetType='ip',
                                        Protocol='TCP', Port=port)['TargetGroups'][0]['TargetGroupArn']
        elb.register_targets(TargetGroupArn=group, Targets=[{'Id':'127.0.0.1'}])
        listener = free_port()
        elb.create_listener(LoadBalancerArn=lb, Protocol='TLS', Port=listener,
                            Certificates=[{'CertificateArn':cert}],
                            DefaultActions=[{'Type':'forward', 'TargetGroupArn':group}])
        created = api.create_rest_api(name='orders')
        aid = created['id']
        method = dict(restApiId=aid, resourceId=created['rootResourceId'], httpMethod='GET')
        api.put_method(**method, authorizationType='NONE')
        api.put_integration(**method, type='HTTP_PROXY', integrationHttpMethod='GET',
                            uri=f'https://orders.example.com:{listener}/orders',
                            connectionType='VPC_LINK', connectionId=link)
        deploy(api, aid)
        result = requests.get(endpoint + f'/_aws/apigateway-rest/{aid}/prod/', timeout=10)
        assert result.status_code == 200, result.text
        assert result.json()['backend'] == 'rest-tls'
