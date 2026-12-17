"""Native installed ECS programs registered through the ordinary Cloud Map path."""
import json
import sqlite3
import sys

import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError

from test_ecs_local_balancers import until
from test_elbv2 import network, free_port
from test_route53_dns import query, values
from test_servicediscovery import namespace


@pytest.mark.parametrize('kind', ['A', 'SRV'])
def test_local_service_discovery_routes_replaces_and_cleans_up(emulator, tmp_path, kind):
    script = tmp_path / 'server.py'
    script.write_text('''import http.server,os,sys
class Handler(http.server.BaseHTTPRequestHandler):
 def do_GET(self):
  body=str(os.getpid()).encode()
  self.send_response(200);self.send_header('Content-Length',str(len(body)));self.end_headers()
  self.wfile.write(body);self.wfile.flush()
  if self.path=='/exit':os._exit(7)
 def log_message(self,*args):pass
http.server.HTTPServer(('127.0.0.1',int(sys.argv[1])),Handler).serve_forever()
''')
    manifest = tmp_path / 'images.json'
    manifest.write_text(json.dumps({
        'http:local': {'entryPoint': [sys.executable, '-u', str(script)], 'workingDirectory': str(tmp_path)},
        'exit:local': {'entryPoint': ['/bin/sh', '-ec', 'echo independent'], 'workingDirectory': str(tmp_path)}}))
    process, endpoint, database = emulator('--ecs-local', str(manifest), '--docker', '/nonexistent/docker', '--dns-bind', '127.0.0.1:0')
    def client(service):
        return boto3.client(service, endpoint_url=endpoint, region_name='us-east-1', aws_access_key_id='test', aws_secret_access_key='test',
            config=Config(retries={'max_attempts': 0}, inject_host_prefix=False))
    ecs, ec2, cloud = [client(name) for name in ['ecs', 'ec2', 'servicediscovery']]
    _, subnets = network(ec2)
    ns = namespace(cloud, 'local-ecs.test', 'DNS_PUBLIC')
    registry = cloud.create_service(Name='http', NamespaceId=ns['Id'], DnsConfig={'DnsRecords': [{'Type': kind, 'TTL': 1}]},
        HealthCheckCustomConfig={'FailureThreshold': 1})['Service']
    ecs.create_cluster(clusterName='local')
    port = free_port()
    definition = ecs.register_task_definition(family='http', networkMode='awsvpc', cpu='256', memory='512', requiresCompatibilities=['FARGATE'],
        containerDefinitions=[{'name': 'runtime', 'image': 'http:local', 'command': [str(port)], 'portMappings': [{'containerPort': port}], 'stopTimeout': 2}])['taskDefinition']['taskDefinitionArn']
    binding = {'registryArn': registry['Arn'], 'containerName': 'runtime', 'containerPort': port}
    service = dict(cluster='local', serviceName='http', desiredCount=1, taskDefinition=definition, launchType='FARGATE',
        networkConfiguration={'awsvpcConfiguration': {'subnets': [subnets[0]], 'assignPublicIp': 'DISABLED'}},
        deploymentConfiguration={'minimumHealthyPercent': 0, 'maximumPercent': 100})
    with pytest.raises(ClientError):
        ecs.create_service(**service, serviceRegistries=[{'registryArn': registry['Arn'], 'port': port + 1}])
    assert not ecs.list_services(cluster='local')['serviceArns']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER registry_unavailable BEFORE INSERT ON discovery_instances BEGIN SELECT RAISE(ABORT,'fixture registry unavailable'); END")
    ecs.create_service(**service, serviceRegistries=[binding])
    task_arns = lambda: ecs.list_tasks(cluster='local', serviceName='http')['taskArns']
    task = lambda arn: ecs.describe_tasks(cluster='local', tasks=[arn])['tasks'][0]
    first = until(lambda: next((arn for arn in task_arns() if task(arn)['lastStatus'] == 'RUNNING'), None))
    assert cloud.list_instances(ServiceId=registry['Id'])['Instances'] == []
    other = ecs.register_task_definition(family='independent', networkMode='host', containerDefinitions=[{'name': 'main', 'image': 'exit:local'}])['taskDefinition']['taskDefinitionArn']
    independent = ecs.run_task(cluster='local', taskDefinition=other)['tasks'][0]['taskArn']
    until(lambda: task(independent)['lastStatus'] == 'STOPPED')
    assert task(independent)['containers'][0]['exitCode'] == 0
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER registry_unavailable')
    session = requests.Session(); session.trust_env = False
    def discovered():
        return cloud.discover_instances(NamespaceName='local-ecs.test', ServiceName='http', HealthStatus='HEALTHY')['Instances']
    def ready(previous=None):
        rows = discovered()
        if len(rows) != 1 or rows[0]['InstanceId'] == previous:
            return None
        attrs = rows[0]['Attributes']
        assert attrs['AWS_INSTANCE_IPV4'] == '127.0.0.1'
        assert attrs['AWS_INSTANCE_PORT'] == str(port)
        assert attrs['ECS_SERVICE_NAME'] == 'http' and attrs['ECS_CLUSTER_NAME'] == 'local'
        try:
            response = session.get(f"http://{attrs['AWS_INSTANCE_IPV4']}:{attrs['AWS_INSTANCE_PORT']}/", timeout=1)
        except requests.ConnectionError:
            return None
        assert response.status_code == 200
        return rows[0]['InstanceId'], response.text
    instance, pid = until(ready)
    assert instance == first.rsplit('/', 1)[1]
    def dns_records():
        host, dns_port = session.get(endpoint + '/health', timeout=3).json()['dns_address'].rsplit(':', 1)
        return host, int(dns_port)
    host, dns_port = dns_records()
    if kind == 'A':
        assert values(query(host, dns_port, 'http.local-ecs.test')) == {'127.0.0.1'}
    else:
        assert values(query(host, dns_port, 'http.local-ecs.test', 'SRV')) == {f'1 1 {port} {instance}.http.local-ecs.test.'}
        assert values(query(host, dns_port, f'{instance}.http.local-ecs.test')) == {'127.0.0.1'}
    ecs.update_service(cluster='local', service='http', forceNewDeployment=True)
    replacement, replacement_pid = until(lambda: ready(instance))
    assert replacement_pid != pid
    assert task(first)['lastStatus'] == 'STOPPED'
    assert instance not in [v['Id'] for v in cloud.list_instances(ServiceId=registry['Id'])['Instances']]
    # Restart interrupts the installed process and replaces its persisted registration.
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator()
    restarted, restarted_pid = until(lambda: ready(replacement))
    assert restarted_pid != replacement_pid
    assert replacement not in [v['Id'] for v in cloud.list_instances(ServiceId=registry['Id'])['Instances']]
    session.get(f'http://127.0.0.1:{port}/exit', timeout=3)
    exited = next(arn for arn in task_arns() if arn.endswith('/' + restarted))
    until(lambda: task(exited)['lastStatus'] == 'STOPPED')
    assert task(exited)['containers'][0]['exitCode'] == 7
    final, _ = until(lambda: ready(restarted))
    assert restarted not in [v['Id'] for v in cloud.list_instances(ServiceId=registry['Id'])['Instances']]
    ecs.update_service(cluster='local', service='http', desiredCount=0)
    until(lambda: not cloud.list_instances(ServiceId=registry['Id'])['Instances'])
    until(lambda: not task_arns())
    assert discovered() == []
    host, dns_port = dns_records()
    assert not query(host, dns_port, 'http.local-ecs.test', kind).answer
    with pytest.raises(requests.ConnectionError):
        session.get(f'http://127.0.0.1:{port}/', timeout=1)
    ecs.delete_service(cluster='local', service='http')
    cloud.delete_service(Id=registry['Id'])
    cloud.delete_namespace(Id=ns['Id'])
    session.close()


def test_local_container_health_updates_discovery_and_replaces_unhealthy_service(emulator, tmp_path):
    script = tmp_path / 'server.py'
    script.write_text('''import http.server,os,sys
from pathlib import Path
Path('ready').touch()
class Handler(http.server.BaseHTTPRequestHandler):
 def do_GET(self):
  body=str(os.getpid()).encode()
  self.send_response(200 if Path('ready').exists() else 503)
  self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
 def log_message(self,*args):pass
http.server.HTTPServer(('127.0.0.1',int(sys.argv[1])),Handler).serve_forever()
''')
    probe = tmp_path / 'probe.py'
    probe.write_text("import os,urllib.request\nassert os.environ['EXPECTED']=='native'\nassert urllib.request.urlopen(os.environ['HEALTH_URL'],timeout=1).status==200\n")
    manifest = tmp_path / 'images.json'
    manifest.write_text(json.dumps({'http:local': {'entryPoint': [sys.executable, str(script)], 'workingDirectory': str(tmp_path)}}))
    _, endpoint, _ = emulator('--ecs-local', str(manifest), '--docker', '/nonexistent/docker')
    def client(service):
        return boto3.client(service, endpoint_url=endpoint, region_name='us-east-1', aws_access_key_id='test', aws_secret_access_key='test', config=Config(inject_host_prefix=False))
    ecs, ec2, cloud = [client(name) for name in ['ecs', 'ec2', 'servicediscovery']]
    _, subnets = network(ec2)
    ns = namespace(cloud, 'health.local')
    registry = cloud.create_service(Name='http', NamespaceId=ns['Id'], HealthCheckCustomConfig={'FailureThreshold': 1})['Service']
    ecs.create_cluster(clusterName='local')
    port = free_port()
    definition = ecs.register_task_definition(family='health', networkMode='awsvpc', cpu='256', memory='512', requiresCompatibilities=['FARGATE'], containerDefinitions=[{
        'name': 'runtime', 'image': 'http:local', 'command': [str(port)], 'portMappings': [{'containerPort': port}], 'stopTimeout': 2,
        'environment': [{'name': 'EXPECTED', 'value': 'native'}, {'name': 'HEALTH_URL', 'value': f'http://127.0.0.1:{port}/ready'}],
        'healthCheck': {'command': ['CMD', sys.executable, str(probe)], 'interval': 5, 'timeout': 2, 'retries': 1}}])['taskDefinition']['taskDefinitionArn']
    ecs.create_service(cluster='local', serviceName='http', desiredCount=1, taskDefinition=definition, launchType='FARGATE',
        networkConfiguration={'awsvpcConfiguration': {'subnets': [subnets[0]]}}, serviceRegistries=[{'registryArn': registry['Arn'], 'containerName': 'runtime', 'containerPort': port}],
        deploymentConfiguration={'minimumHealthyPercent': 0, 'maximumPercent': 100})
    first = until(lambda: ecs.list_tasks(cluster='local')['taskArns'])[0]
    task = lambda arn: ecs.describe_tasks(cluster='local', tasks=[arn])['tasks'][0]
    until(lambda: cloud.list_instances(ServiceId=registry['Id'])['Instances'])
    assert task(first)['healthStatus'] == 'UNKNOWN'
    healthy = lambda: cloud.discover_instances(NamespaceName='health.local', ServiceName='http', HealthStatus='HEALTHY')['Instances']
    assert healthy() == []
    original = until(healthy)[0]
    assert task(first)['healthStatus'] == 'HEALTHY'
    (tmp_path / 'ready').unlink()
    until(lambda: task(first)['lastStatus'] == 'STOPPED')
    assert task(first)['healthStatus'] == 'UNHEALTHY'
    assert task(first)['stoppedReason'] == 'Task failed container health checks'
    replacement = until(lambda: next((row for row in healthy() if row['InstanceId'] != original['InstanceId']), None))
    assert original['InstanceId'] not in [row['Id'] for row in cloud.list_instances(ServiceId=registry['Id'])['Instances']]
    session = requests.Session(); session.trust_env = False
    attrs = replacement['Attributes']
    assert session.get(f"http://{attrs['AWS_INSTANCE_IPV4']}:{attrs['AWS_INSTANCE_PORT']}/ready", timeout=2).status_code == 200
    ecs.update_service(cluster='local', service='http', desiredCount=0)
    until(lambda: not ecs.list_tasks(cluster='local')['taskArns'])
    assert cloud.list_instances(ServiceId=registry['Id'])['Instances'] == []
    session.close()
