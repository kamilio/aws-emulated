"""Existing Gateway -> ALB/NLB -> ECS Terraform stack across independent services."""
import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
import requests

from test_discovered_logs import services, until, events
from test_ecs_discovered_credentials import independent
from test_ecs_runtime import empty
from test_ecs_native import native
from test_service_discovery import publish
from test_ecs_services import settled
from test_scheduler import records
from test_sns import client

@pytest.mark.parametrize('native_mode',[False,True],ids=['docker','native'])
@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
@pytest.mark.parametrize('network',[False,True])
def test_independent_gateway_balancer_service_lifecycle(request,services,tmp_path,monkeypatch,version,network,native_mode):
    flag = 'AWS_MOCK_TEST_ECS_NATIVE' if native_mode else 'AWS_MOCK_TEST_ECS'
    if os.environ.get(flag) != '1': pytest.skip('Requires the selected ECS runtime')
    if native_mode:
        process,endpoint,logs_endpoint,root,start = request.getfixturevalue('native')
        api,logs,database = client(endpoint,'ecs'),client(logs_endpoint,'logs'),root.with_suffix('')
        services('sts')
    else:
        if not os.environ.get('AWS_MOCK_TEST_ECS_HOST'): pytest.skip('Requires a Docker-reachable host address')
        s=request.getfixturevalue('independent')
        endpoint,api,logs,database = s.endpoint,s.api,s.logs,s.database
    peers={name:services(name) for name in ['ec2','elasticloadbalancing','apigatewayv2']}
    services.endpoints['ecs']=endpoint;publish(tmp_path,services.endpoints)
    ec2=client(peers['ec2'][1],'ec2');elb=client(peers['elasticloadbalancing'][1],'elbv2');gateway=client(peers['apigatewayv2'][1],'apigatewayv2')
    temporary=tmp_path.parent/'terraform-tmp';temporary.mkdir(exist_ok=True);monkeypatch.setenv('TMPDIR',str(temporary))
    work=tmp_path/'terraform';work.mkdir()
    configuration=Path('tests/terraform/ecs-balancer/main.tf').read_text().replace('= 6.70.0','= '+version)
    if native_mode: configuration=configuration.replace('= "2m"','= "15m"')
    (work/'main.tf').write_text(configuration)
    shutil.copyfile(f'tests/terraform/provider-compatibility/{version}.lock.hcl',work/'.terraform.lock.hcl')
    terraform=str(Path('.tools/terraform').resolve())
    variables=['-var=endpoint='+endpoint,'-var=service_endpoints='+json.dumps(services.endpoints),'-var=network_balancer='+str(network).lower()]
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,capture_output=True,text=True,timeout=1000 if native_mode else 360)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    def outputs():
        return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    def tasks():
        arns=api.list_tasks(cluster='local-service',serviceName='app')['taskArns']
        return api.describe_tasks(cluster='local-service',tasks=arns)['tasks'] if arns else []
    session=requests.Session();session.trust_env=False
    def verify(count,label):
        current=tasks();assert len(current)==count
        stopped=api.list_tasks(cluster='local-service',desiredStatus='STOPPED')['taskArns']
        if stopped:
            history=api.describe_tasks(cluster='local-service',tasks=stopped)['tasks']
            assert all(t.get('stoppedReason')!='Task failed load balancer health checks' for t in history),history
        output=outputs()
        for key in ['url','gateway_url']:
            response=session.get(output[key],timeout=20);assert response.status_code==200,response.text
            assert response.text==label
        registered=elb.describe_target_health(TargetGroupArn=output['target_group_arn'])['TargetHealthDescriptions']
        assert len(registered)==count and all(v['TargetHealth']['State']=='healthy' for v in registered)
        assert {v['Target']['Id'] for v in registered}=={v['containers'][0]['networkInterfaces'][0]['privateIpv4Address'] for v in current}
        return {v['taskArn']:v['containers'][0]['runtimeId'] for v in current}
    run('init','-lockfile=readonly');run('apply','-auto-approve',*variables)
    settled(api,'app',cluster='local-service');before=verify(1,'development');original=outputs()
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    lb=elb.describe_load_balancers()['LoadBalancers'][0]['LoadBalancerArn']
    listener=elb.describe_listeners(LoadBalancerArn=lb)['Listeners'][0]['ListenerArn']
    vpc=next(v['VpcId'] for v in ec2.describe_vpcs()['Vpcs'] if v['CidrBlock']=='10.242.0.0/16')
    subnets={v['CidrBlock']:v['SubnetId'] for v in ec2.describe_subnets(Filters=[{'Name':'vpc-id','Values':[vpc]}])['Subnets']}
    group=ec2.describe_security_groups(Filters=[{'Name':'group-name','Values':['local-fargate']}])['SecurityGroups'][0]['GroupId']
    route=gateway.get_routes(ApiId=original['api_id'])['Items'][0]['RouteId']
    imports=[('aws_ecs_cluster.app','local-service'),('aws_ecs_task_definition.app',original['definition_arn']),('aws_ecs_service.app','local-service/app'),
        ('aws_lb.app',lb),('aws_lb_target_group.app',original['target_group_arn']),('aws_lb_listener.app',listener),
        ('aws_vpc.app',vpc),('aws_subnet.app',subnets['10.242.1.0/24']),('aws_subnet.balancer',subnets['10.242.2.0/24']),
        ('aws_security_group.app',group),('aws_cloudwatch_log_group.app','/ecs/local-service'),('aws_apigatewayv2_api.app',original['api_id']),
        ('aws_apigatewayv2_vpc_link.app',original['vpc_link_id']),('aws_apigatewayv2_integration.app',original['api_id']+'/'+original['integration_id']),
        ('aws_apigatewayv2_route.app',original['api_id']+'/'+route),('aws_apigatewayv2_stage.app',original['api_id']+'/local')]
    for address,identifier in imports:
        subprocess.run([terraform,'state','rm',address],cwd=work,capture_output=True,check=True)
        run('import',*variables,address,identifier)
    run('apply','-auto-approve',*variables)
    assert verify(1,'development')==before and outputs()==original
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables+=['-var=environment=staging','-var=desired_count=2']
    run('apply','-auto-approve',*variables);settled(api,'app',cluster='local-service')
    before=verify(2,'staging');assert outputs()['definition_arn']!=original['definition_arn']
    until(lambda:any('staging' in e['message'] for e in events(logs,'/ecs/local-service')))
    if native_mode:
        process.kill();process.wait(timeout=15);start()
    else: s.restart()
    for name,(process,_,_) in peers.items():process.kill();process.wait(timeout=10);services(name)
    settled(api,'app',cluster='local-service');assert verify(2,'staging')==before
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    assert not records(database,"SELECT name FROM sqlite_master WHERE name IN ('elbv2_resources','ec2_resources')")
    run('destroy','-auto-approve',*variables)
    until(lambda:not records(database,'SELECT token FROM ecs_balancer_requests') and not records(database,'SELECT task FROM ecs_network_requests'))
    if native_mode: until(lambda:(root/'stopping').exists(),timeout=180)
    else: empty(s.owner)
    assert not elb.describe_target_groups()['TargetGroups'] and not elb.describe_load_balancers()['LoadBalancers']
    assert not ec2.describe_network_interfaces()['NetworkInterfaces']
    assert not gateway.get_apis()['Items']
