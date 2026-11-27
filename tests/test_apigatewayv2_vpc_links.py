import base64
import json
import os
import sqlite3

import pytest
import requests
from test_sns import client
from test_apigatewayv2 import error
from test_elbv2 import network,free_port,backend,client as elb_client
from test_ecs_network import ec2_client
from test_autoscaling import wait_for


def create_link(api,subnets,groups=None,name='private'):
    return api.create_vpc_link(Name=name,SubnetIds=subnets,**({'SecurityGroupIds':groups} if groups is not None else {}))


def test_links_scope_tags_pagination_validation_restart_and_resource_dependencies(emulator):
    process,endpoint,database=emulator();api=client(endpoint,'apigatewayv2');ec2=ec2_client(endpoint)
    vpc,subnets=network(ec2)
    sg=ec2.create_security_group(VpcId=vpc,GroupName='link',Description='link')['GroupId']
    link=create_link(api,subnets,[sg]);lid=link['VpcLinkId']
    assert link['VpcLinkStatus']=='AVAILABLE' and link['VpcLinkVersion']=='V2'
    assert link['SubnetIds']==subnets and link['SecurityGroupIds']==[sg]
    arn=f'arn:aws:apigateway:us-east-1::/vpclinks/{lid}'
    api.tag_resource(ResourceArn=arn,Tags={'Environment':'dev','Remove':'yes'});api.untag_resource(ResourceArn=arn,TagKeys=['Remove'])
    assert api.get_tags(ResourceArn=arn)['Tags']=={'Environment':'dev'}
    api.update_vpc_link(VpcLinkId=lid,Name='updated')
    other_vpc=ec2.create_vpc(CidrBlock='10.84.0.0/16')['Vpc']['VpcId']
    other_subnet=ec2.create_subnet(VpcId=other_vpc,CidrBlock='10.84.0.0/24')['Subnet']['SubnetId']
    other_sg=ec2.create_security_group(VpcId=other_vpc,GroupName='other',Description='other')['GroupId']
    for values,groups in [([],[]),([subnets[0],subnets[0]],[]),([subnets[0],other_subnet],[]),(['subnet-00000000000000000'],[]),(subnets,[other_sg]),(subnets,[sg,sg])]:
        error('BadRequestException',api.create_vpc_link,Name='invalid',SubnetIds=values,SecurityGroupIds=groups)
    for other in [client(endpoint,'apigatewayv2',account='111111111111'),client(endpoint,'apigatewayv2',region='eu-west-1')]:
        assert other.get_vpc_links()['Items']==[]
        error('NotFoundException',other.get_vpc_link,VpcLinkId=lid)
        error('NotFoundException',other.get_tags,ResourceArn=arn)
        error('BadRequestException',other.create_vpc_link,Name='foreign',SubnetIds=subnets)
    for n in range(2):create_link(api,subnets,name='extra-'+str(n))
    page=api.get_vpc_links(MaxResults='1');assert len(page['Items'])==1
    error('BadRequestException',api.get_apis,NextToken=page['NextToken'])
    following=api.get_vpc_links(NextToken=page['NextToken']);assert len(following['Items'])==2
    default=next(v for v in following['Items']+page['Items'] if v['VpcLinkId']!=lid)
    assert ec2.describe_security_groups(GroupIds=default['SecurityGroupIds'])['SecurityGroups'][0]['GroupName']=='default'
    error('DependencyViolation',ec2.delete_subnet,SubnetId=subnets[0])
    error('DependencyViolation',ec2.delete_security_group,GroupId=sg)
    process.kill();process.wait(timeout=15);emulator()
    assert api.get_vpc_link(VpcLinkId=lid)['Name']=='updated' and api.get_tags(ResourceArn=arn)['Tags']=={'Environment':'dev'}
    for value in api.get_vpc_links()['Items']:api.delete_vpc_link(VpcLinkId=value['VpcLinkId'])
    ec2.delete_security_group(GroupId=sg)
    for subnet in subnets:ec2.delete_subnet(SubnetId=subnet)
    with sqlite3.connect(database) as db:assert db.execute('PRAGMA foreign_key_check').fetchall()==[]


@pytest.mark.parametrize('network_balancer', [False, True])
def test_private_balancer_traffic_paths_snapshots_export_update_and_restart(emulator, network_balancer):
    process,endpoint,_=emulator();api=client(endpoint,'apigatewayv2');ec2=ec2_client(endpoint);elb=elb_client(endpoint)
    vpc,subnets=network(ec2);link=create_link(api,subnets);lid=link['VpcLinkId']
    lb=elb.create_load_balancer(Name='private',Subnets=subnets,Scheme='internal',Type='network' if network_balancer else 'application')['LoadBalancers'][0]['LoadBalancerArn']
    with backend('vpc-link') as (port,_):
        group=elb.create_target_group(Name='private',VpcId=vpc,TargetType='ip',Protocol='TCP' if network_balancer else 'HTTP',Port=port,HealthCheckProtocol='HTTP',HealthCheckPath='/health',HealthCheckIntervalSeconds=5,HealthCheckTimeoutSeconds=2,HealthyThresholdCount=2)['TargetGroups'][0]['TargetGroupArn']
        elb.register_targets(TargetGroupArn=group,Targets=[{'Id':'127.0.0.1','Port':port}])
        listener=elb.create_listener(LoadBalancerArn=lb,Protocol='TCP' if network_balancer else 'HTTP',Port=free_port(),DefaultActions=[{'Type':'forward','TargetGroupArn':group}])['Listeners'][0]['ListenerArn']
        wait_for(lambda:elb.describe_target_health(TargetGroupArn=group)['TargetHealthDescriptions'],lambda v:v and all(t['TargetHealth']['State']=='healthy' for t in v))
        created=api.create_api(Name='private',ProtocolType='HTTP');aid=created['ApiId'];url=created['ApiEndpoint']
        request=dict(ApiId=aid,IntegrationType='HTTP_PROXY',IntegrationMethod='ANY',IntegrationUri=listener,ConnectionType='VPC_LINK',ConnectionId=lid)
        integration=api.create_integration(**request)['IntegrationId']
        route=api.create_route(ApiId=aid,RouteKey='ANY /{proxy+}',Target='integrations/'+integration)['RouteId']
        deployment=api.create_deployment(ApiId=aid)['DeploymentId'];api.create_stage(ApiId=aid,StageName='prod',DeploymentId=deployment)
        payload=b'\x00\xffprivate'
        response=requests.post(url+'/prod/orders/a%2Fb?x=1&x=2',data=payload,timeout=10)
        assert response.status_code==200,response.text
        result=response.json();assert result['path']=='/prod/orders/a%2Fb?x=1&x=2' and base64.b64decode(result['body'])==payload
        error('ConflictException',api.delete_vpc_link,VpcLinkId=lid)
        # A partial update uses the saved connection type; deployed snapshots stay immutable.
        api.update_integration(ApiId=aid,IntegrationId=integration,RequestParameters={'overwrite:path':'$request.path'})
        assert requests.get(url+'/prod/orders',timeout=10).json()['path']=='/prod/orders'
        api.create_deployment(ApiId=aid,StageName='prod')
        assert requests.get(url+'/prod/orders',timeout=10).json()['path']=='/orders'
        alternate=create_link(api,subnets,name='alternate')['VpcLinkId']
        api.update_integration(ApiId=aid,IntegrationId=integration,ConnectionId=alternate)
        other_vpc=ec2.create_vpc(CidrBlock='10.84.0.0/16')['Vpc']['VpcId']
        other_subnet=ec2.create_subnet(VpcId=other_vpc,CidrBlock='10.84.0.0/24')['Subnet']['SubnetId']
        other_link=create_link(api,[other_subnet],name='wrong-vpc')['VpcLinkId']
        error('BadRequestException',api.update_integration,ApiId=aid,IntegrationId=integration,ConnectionId=other_link)
        assert api.get_integration(ApiId=aid,IntegrationId=integration)['ConnectionId']==alternate
        api.delete_vpc_link(VpcLinkId=other_link)
        error('ConflictException',api.delete_vpc_link,VpcLinkId=lid)
        error('BadRequestException',api.update_integration,ApiId=aid,IntegrationId=integration,IntegrationUri=listener.replace('000000000000','111111111111'))
        assert api.get_integration(ApiId=aid,IntegrationId=integration)['IntegrationUri']==listener
        exported=api.export_api(ApiId=aid,Specification='OAS30',OutputType='JSON',IncludeExtensions=True)['body'].read().decode()
        cloned=api.import_api(Body=exported)['ApiId']
        clone=api.get_integrations(ApiId=cloned)['Items'][0]
        assert clone['ConnectionId']==alternate and clone['RequestParameters']=={'overwrite:path':'$request.path'}
        api.delete_api(ApiId=cloned)
        process.kill();process.wait(timeout=15);process,_,_=emulator()
        assert requests.get(url+'/prod/persistent',timeout=10).json()['path']=='/persistent'
        if gateway_binary := os.environ.get('AWS_MOCK_APIGATEWAY_ONLY_BINARY'):
            process.kill();process.wait(timeout=15);process,_,_=emulator(executable=gateway_binary)
            assert api.get_integration(ApiId=aid,IntegrationId=integration)['IntegrationUri']==listener
            assert requests.get(url+'/prod/module-disabled',timeout=5).status_code==502
            process.kill();process.wait(timeout=15);emulator()
            assert requests.get(url+'/prod/module-restored',timeout=10).json()['path']=='/module-restored'
        api.delete_route(ApiId=aid,RouteId=route);api.delete_integration(ApiId=aid,IntegrationId=integration)
        error('ConflictException',api.delete_vpc_link,VpcLinkId=lid)
        assert requests.get(url+'/prod/snapshot',timeout=10).json()['path']=='/snapshot'
        elb.delete_listener(ListenerArn=listener)
        assert requests.get(url+'/prod/missing-listener',timeout=5).status_code==502
        api.delete_stage(ApiId=aid,StageName='prod');api.delete_vpc_link(VpcLinkId=lid);api.delete_vpc_link(VpcLinkId=alternate)
        api.delete_api(ApiId=aid);elb.delete_load_balancer(LoadBalancerArn=lb);elb.delete_target_group(TargetGroupArn=group)


def test_vpc_link_state_and_dependencies_survive_module_selection(emulator):
    gateway_binary=os.environ.get('AWS_MOCK_APIGATEWAY_ONLY_BINARY')
    ec2_binary=os.environ.get('AWS_MOCK_EC2_ONLY_BINARY')
    if not gateway_binary or not ec2_binary:pytest.skip('Requires API Gateway-only and EC2-only builds')
    process,endpoint,_=emulator();api=client(endpoint,'apigatewayv2');ec2=ec2_client(endpoint);elb=elb_client(endpoint)
    vpc,subnets=network(ec2)
    sg=ec2.create_security_group(VpcId=vpc,GroupName='private-link',Description='private link')['GroupId']
    link=create_link(api,subnets,[sg]);lid=link['VpcLinkId']
    lb=elb.create_load_balancer(Name='private',Subnets=subnets)['LoadBalancers'][0]['LoadBalancerArn']
    listener=elb.create_listener(LoadBalancerArn=lb,Protocol='HTTP',Port=free_port(),DefaultActions=[{'Type':'fixed-response','FixedResponseConfig':{'StatusCode':'200','ContentType':'text/plain','MessageBody':'private'}}])['Listeners'][0]['ListenerArn']
    created=api.create_api(Name='private',ProtocolType='HTTP');aid=created['ApiId']
    integration=api.create_integration(ApiId=aid,IntegrationType='HTTP_PROXY',IntegrationMethod='ANY',IntegrationUri=listener,ConnectionType='VPC_LINK',ConnectionId=lid)['IntegrationId']
    api.create_route(ApiId=aid,RouteKey='$default',Target='integrations/'+integration);api.create_stage(ApiId=aid,StageName='$default',AutoDeploy=True)
    assert requests.get(created['ApiEndpoint'],timeout=5).text=='private'
    # Remove the ALB so dependency failures can only come from the retained link.
    elb.delete_load_balancer(LoadBalancerArn=lb)
    process.kill();process.wait(timeout=15);process,_,_=emulator(executable=ec2_binary)
    error('DependencyViolation',ec2.delete_subnet,SubnetId=subnets[0]);error('DependencyViolation',ec2.delete_security_group,GroupId=sg)
    process.terminate();process.wait(timeout=15);process,_,_=emulator(executable=gateway_binary)
    assert api.get_vpc_link(VpcLinkId=lid)['SubnetIds']==subnets
    assert api.get_integration(ApiId=aid,IntegrationId=integration)['IntegrationUri']==listener
    assert requests.get(created['ApiEndpoint'],timeout=5).status_code==502
    api.update_vpc_link(VpcLinkId=lid,Name='reduced')
    extra=create_link(api,subnets,[sg],name='from-saved-catalog')['VpcLinkId'];api.delete_vpc_link(VpcLinkId=extra)
    error('ConflictException',api.delete_vpc_link,VpcLinkId=lid)
    api.delete_api(ApiId=aid);api.delete_vpc_link(VpcLinkId=lid)
    process.terminate();process.wait(timeout=15);emulator()
    ec2.delete_security_group(GroupId=sg)
    for subnet in subnets:ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_vpc(VpcId=vpc)
