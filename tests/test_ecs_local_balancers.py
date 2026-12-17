"""Installed local HTTP programs behind the existing ECS/ELB IP-target path."""
import json
import socket
import sys
import time

import boto3
import pytest
import requests
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials

from test_elbv2 import network, free_port


def until(check, timeout=25):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(.1)
    raise AssertionError('Local ECS/ELB lifecycle did not settle')


@pytest.mark.parametrize('stop', ['scale-down', 'program-exit'])
def test_local_http_target_health_forwarding_and_removal(emulator, tmp_path, stop):
    program = tmp_path / 'server.py'
    program.write_text('''import http.server,os,sys
class Handler(http.server.BaseHTTPRequestHandler):
 def do_GET(self):
  body=b'installed local backend'
  self.send_response(200);self.send_header('Content-Length',str(len(body)));self.end_headers()
  self.wfile.write(body);self.wfile.flush()
  if self.path=='/exit':os._exit(7)
 def log_message(self,*args):pass
http.server.HTTPServer(('127.0.0.1',int(sys.argv[1])),Handler).serve_forever()
''')
    images = tmp_path / 'images.json'
    images.write_text(json.dumps({'http:local': {'entryPoint': [sys.executable, '-u', str(program)], 'workingDirectory': str(tmp_path)}}))
    _, endpoint, _ = emulator('--ecs-local', str(images), '--docker', '/nonexistent/docker')
    def client(service):
        return boto3.client(service, endpoint_url=endpoint, region_name='us-east-1', aws_access_key_id='test', aws_secret_access_key='test')
    ecs, ec2, elb = [client(name) for name in ['ecs', 'ec2', 'elbv2']]
    vpc, subnets = network(ec2)
    load_balancer = elb.create_load_balancer(Name='local-http', Subnets=subnets)['LoadBalancers'][0]
    group = elb.create_target_group(Name='local-http', Protocol='HTTP', Port=80, VpcId=vpc, TargetType='ip',
        HealthCheckProtocol='HTTP', HealthCheckPath='/', HealthCheckIntervalSeconds=5, HealthCheckTimeoutSeconds=2,
        HealthyThresholdCount=2, UnhealthyThresholdCount=2)['TargetGroups'][0]['TargetGroupArn']
    elb.modify_target_group_attributes(TargetGroupArn=group, Attributes=[{'Key':'deregistration_delay.timeout_seconds','Value':'0'}])
    listen_port, backend_port = free_port(), free_port()
    elb.create_listener(LoadBalancerArn=load_balancer['LoadBalancerArn'], Protocol='HTTP', Port=listen_port,
        DefaultActions=[{'Type':'forward','TargetGroupArn':group}])
    ecs.create_cluster(clusterName='local')
    definition = ecs.register_task_definition(family='local-http', networkMode='awsvpc', cpu='256', memory='512', requiresCompatibilities=['FARGATE'],
        containerDefinitions=[{'name':'http','image':'http:local','command':[str(backend_port)],'portMappings':[{'containerPort':backend_port}],'stopTimeout':2}])['taskDefinition']['taskDefinitionArn']
    ecs.create_service(cluster='local', serviceName='http', desiredCount=1, taskDefinition=definition, launchType='FARGATE',
        networkConfiguration={'awsvpcConfiguration':{'subnets':[subnets[0]],'assignPublicIp':'DISABLED'}},
        loadBalancers=[{'targetGroupArn':group,'containerName':'http','containerPort':backend_port}])
    task_arn = until(lambda: ecs.list_tasks(cluster='local')['taskArns'])[0]
    def task():
        return ecs.describe_tasks(cluster='local', tasks=[task_arn])['tasks'][0]
    running = until(lambda: task() if task()['lastStatus']=='RUNNING' else None)
    assert running['containers'][0]['networkBindings'] == [{'bindIP':'127.0.0.1','containerPort':backend_port,'hostPort':backend_port,'protocol':'tcp'}]
    targets = lambda: elb.describe_target_health(TargetGroupArn=group)['TargetHealthDescriptions']
    healthy = until(lambda: next((t for t in targets() if t['TargetHealth']['State']=='healthy'), None))
    ip = healthy['Target']['Id']
    session = requests.Session(); session.trust_env = False
    url = f"http://{load_balancer['DNSName']}:{listen_port}"
    assert session.get(url, timeout=3).text == 'installed local backend'
    def resolve(port):
        request = AWSRequest(method='POST', url=endpoint, data=json.dumps({'task':task_arn,'vpc':vpc,'ip':ip,'port':port}),
            headers={'X-Amz-Target':'AwsEmulatedEcs.ResolveLoadBalancerTarget','Content-Type':'application/x-amz-json-1.1'})
        SigV4Auth(Credentials('test','test'),'ecs','us-east-1').add_auth(request)
        return session.post(endpoint, data=request.data, headers=dict(request.headers), timeout=3)
    assert resolve(backend_port).json()['address'] == '127.0.0.1'
    with socket.socket() as unrelated:
        unrelated.bind(('127.0.0.1', 0)); unrelated.listen()
        assert resolve(unrelated.getsockname()[1]).status_code >= 400
    if stop == 'program-exit':
        assert session.get(f'http://127.0.0.1:{backend_port}/exit', timeout=3).status_code == 200
        until(lambda: task()['lastStatus']=='STOPPED')
        assert task()['containers'][0]['exitCode'] == 7
    ecs.update_service(cluster='local', service='http', desiredCount=0)
    until(lambda: task()['lastStatus']=='STOPPED')
    until(lambda: all(t['Target']['Id'] != ip for t in targets()))
    assert resolve(backend_port).status_code >= 400
    assert session.get(url, timeout=3).status_code == 503
    with pytest.raises(requests.ConnectionError):
        session.get(f'http://127.0.0.1:{backend_port}/', timeout=1)
    ecs.delete_service(cluster='local', service='http')
    assert not ecs.list_tasks(cluster='local')['taskArns']
    session.close()


def test_local_tcp_nlb_routes_http_and_checks_distinct_ready_endpoint(emulator, tmp_path):
    script = tmp_path / 'server.py'
    script.write_text('''import http.server,sys
from pathlib import Path
class Handler(http.server.BaseHTTPRequestHandler):
 def do_GET(self):
  body=b'tcp-routed-runtime'
  if self.path=='/ready':Path('ready-checked').touch()
  status=200 if self.path!='/ready' or Path('ready').exists() else 503
  self.send_response(status);self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
 def log_message(self,*args):pass
http.server.HTTPServer(('127.0.0.1',int(sys.argv[1])),Handler).serve_forever()
''')
    manifest = tmp_path / 'images.json'
    manifest.write_text(json.dumps({'http:local': {'entryPoint': [sys.executable, str(script)], 'workingDirectory': str(tmp_path)}}))
    _, endpoint, _ = emulator('--ecs-local', str(manifest), '--docker', '/nonexistent/docker')
    def client(service):
        return boto3.client(service, endpoint_url=endpoint, region_name='us-east-1', aws_access_key_id='test', aws_secret_access_key='test')
    ecs, ec2, elb = [client(name) for name in ['ecs', 'ec2', 'elbv2']]
    vpc, subnets = network(ec2)
    backend_port, listener_port = free_port(), free_port()
    lb = elb.create_load_balancer(Name='native-nlb', Type='network', Subnets=subnets)['LoadBalancers'][0]
    group = elb.create_target_group(Name='native-nlb', Protocol='TCP', Port=backend_port, VpcId=vpc, TargetType='ip',
        HealthCheckProtocol='HTTP', HealthCheckPath='/ready', Matcher={'HttpCode': '200'}, HealthCheckIntervalSeconds=5,
        HealthCheckTimeoutSeconds=2, HealthyThresholdCount=2, UnhealthyThresholdCount=2)['TargetGroups'][0]['TargetGroupArn']
    elb.modify_target_group_attributes(TargetGroupArn=group, Attributes=[{'Key': 'deregistration_delay.timeout_seconds', 'Value': '0'}])
    elb.create_listener(LoadBalancerArn=lb['LoadBalancerArn'], Protocol='TCP', Port=listener_port, DefaultActions=[{'Type': 'forward', 'TargetGroupArn': group}])
    ecs.create_cluster(clusterName='local')
    definition = ecs.register_task_definition(family='http', networkMode='awsvpc', cpu='256', memory='512', requiresCompatibilities=['FARGATE'],
        containerDefinitions=[{'name': 'runtime', 'image': 'http:local', 'command': [str(backend_port)], 'portMappings': [{'containerPort': backend_port}], 'stopTimeout': 2}])['taskDefinition']['taskDefinitionArn']
    ecs.create_service(cluster='local', serviceName='http', desiredCount=1, taskDefinition=definition, launchType='FARGATE',
        networkConfiguration={'awsvpcConfiguration': {'subnets': [subnets[0]]}},
        healthCheckGracePeriodSeconds=120, loadBalancers=[{'targetGroupArn': group, 'containerName': 'runtime', 'containerPort': backend_port}])
    state = lambda: elb.describe_target_health(TargetGroupArn=group)['TargetHealthDescriptions']
    until(lambda: any(row['TargetHealth']['State'] == 'unhealthy' for row in state()))
    assert (tmp_path / 'ready-checked').exists()
    session = requests.Session(); session.trust_env = False
    url = f"http://{lb['DNSName']}:{listener_port}"
    # NLB fail-open still carries application HTTP, while /ready alone marks target health.
    assert session.get(url + '/application', timeout=3).text == 'tcp-routed-runtime'
    (tmp_path / 'ready').touch()
    until(lambda: any(row['TargetHealth']['State'] == 'healthy' for row in state()))
    assert session.get(url + '/application', timeout=3).text == 'tcp-routed-runtime'
    (tmp_path / 'ready').unlink()
    until(lambda: any(row['TargetHealth']['State'] == 'unhealthy' for row in state()))
    ecs.update_service(cluster='local', service='http', desiredCount=0)
    until(lambda: not ecs.list_tasks(cluster='local')['taskArns'])
    until(lambda: not state())
    with pytest.raises(requests.ConnectionError):
        session.get(f'http://127.0.0.1:{backend_port}/application', timeout=1)
    session.close()
