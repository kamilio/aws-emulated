"""Native ECS networks and task-role SDK traffic across independent service owners."""
import json
import os
import shlex
import sqlite3
import subprocess
import time

from botocore.exceptions import ClientError
import pytest
import requests

from test_ecs_native import native, client, until
from test_discovered_logs import services
from test_ecs_credentials import role, stored, endpoint_credentials, api as signed_api
from test_ecs_network import network, configuration

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS_NATIVE') != '1', reason='Requires the native ECS VM runtime')
IMAGE = 'public.ecr.aws/lambda/python:3.11'
APP = '''import boto3,http.server,json,os
class Handler(http.server.BaseHTTPRequestHandler):
 def do_GET(self):
  try:
   session=boto3.Session()
   identity=session.client('sts').get_caller_identity()['Arn']
   sqs=session.client('sqs'); queue=sqs.get_queue_url(QueueName='native-roles')['QueueUrl']
   sqs.send_message(QueueUrl=queue,MessageBody=identity)
   body=json.dumps({'identity':identity,'method':session.get_credentials().method,'key':session.get_credentials().access_key}).encode()
   self.send_response(200);self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
  except Exception as error:
   self.send_response(500);self.end_headers();self.wfile.write(str(error).encode())
 def log_message(self,*args): pass
print('native-role-ready',flush=True)
http.server.HTTPServer(('0.0.0.0',int(os.environ['PORT'])),Handler).serve_forever()
'''


def podman(root, *args):
    port = json.loads((root / 'runtime.json').read_text())['ssh']
    command = ['ssh', '-T', '-i', str(root / 'key'), '-p', str(port), '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=yes', '-o', f'UserKnownHostsFile={root}/known_hosts', 'root@127.0.0.1', shlex.join(['podman', *args])]
    return subprocess.check_output(command, text=True, stderr=subprocess.STDOUT, timeout=45)


def test_native_networks_roles_sdk_traffic_recovery_and_release(native, services):
    process, endpoint, _, root, start = native
    peers = {name: services(name) for name in ['ec2', 'iam', 'sts', 'sqs']}
    clients = {name: client(value[1], name) for name, value in peers.items()}
    ecs = client(endpoint, 'ecs')
    ec2, iam, sqs = (clients[name] for name in ['ec2', 'iam', 'sqs'])
    ecs.create_cluster(clusterName='app')
    task_role = role(iam)
    vpc, subnet, group = network(ec2)
    queue = sqs.create_queue(QueueName='native-roles')['QueueUrl']
    iam.put_role_policy(RoleName='task-app', PolicyName='queue-test', PolicyDocument=json.dumps({
        'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':['sqs:GetQueueUrl','sqs:SendMessage'],
        'Resource':'arn:aws:sqs:us-east-1:000000000000:native-roles'}]}))
    tasks = []
    http = requests.Session(); http.trust_env = False
    def state(arn, expected='RUNNING'):
        value = ecs.describe_tasks(cluster='app', tasks=[arn])['tasks'][0]
        if expected == 'RUNNING':
            assert value['lastStatus'] != 'STOPPED', value.get('stoppedReason')
        return value if value['lastStatus'] == expected and (expected != 'RUNNING' or value['healthStatus'] == 'HEALTHY') else None
    def traffic(url, arn):
        response = http.get(url, timeout=30)
        assert response.status_code == 200, response.text
        value = response.json()
        assert value['identity'] == 'arn:aws:sts::000000000000:assumed-role/task-app/' + arn.rsplit('/',1)[1]
        assert value['method'] == 'container-role'
        message = sqs.receive_message(QueueUrl=queue)['Messages'][0]
        assert message['Body'] == value['identity']
        sqs.delete_message(QueueUrl=queue, ReceiptHandle=message['ReceiptHandle'])
        return value
    for index, mode in enumerate(['bridge', 'host', 'awsvpc']):
        port = 8080 + index
        definition = ecs.register_task_definition(family=mode, networkMode=mode, taskRoleArn=task_role, cpu='256', memory='512', requiresCompatibilities=['FARGATE'] if mode == 'awsvpc' else ['EC2'], containerDefinitions=[{'name': 'web', 'image': IMAGE, 'memory': 128, 'stopTimeout': 2, 'entryPoint': ['python3', '-u', '-c'], 'command': [APP], 'environment': [{'name': 'PORT', 'value': str(port)}], 'healthCheck': {'command': ['CMD', 'python3', '-c', "import os,socket;socket.create_connection(('127.0.0.1',int(os.environ['PORT'])),timeout=3).close()"], 'interval': 5, 'timeout': 5, 'retries': 3}, 'portMappings': [{'containerPort': port}]}])['taskDefinition']
        args = {'cluster': 'app', 'taskDefinition': definition['taskDefinitionArn']}
        if mode == 'awsvpc':
            args.update(launchType='FARGATE', networkConfiguration=configuration(subnet, group, True))
        arn = ecs.run_task(**args)['tasks'][0]['taskArn']
        task = until(lambda: state(arn), 900)
        cid = task['containers'][0]['runtimeId']
        if mode == 'awsvpc':
            assert podman(root, 'exec', cid, 'python3', '-c', "import socket; print(socket.gethostbyname('secretsmanager.us-east-1.amazonaws.com'))").strip() == '169.254.170.3'
            eni = ec2.describe_network_interfaces()['NetworkInterfaces'][0]
            assert task['containers'][0]['networkInterfaces'][0]['privateIpv4Address'] == eni['PrivateIpAddress']
            url = f"http://{eni['Association']['PublicIp']}:{port}"
        else:
            url = 'http://127.0.0.1:' + str(task['containers'][0]['networkBindings'][0]['hostPort'])
        value = traffic(url, arn)
        tasks.append((arn, cid, url, value['key']))
        config = json.loads(podman(root, 'inspect', cid))[0]['Config']
        assert config['Healthcheck']['Test'] == definition['containerDefinitions'][0]['healthCheck']['command']
        assert not any(v.startswith('AWS_ACCESS_KEY_ID=') for v in config['Env'])
    assert ec2.describe_subnets(SubnetIds=[subnet])['Subnets'][0]['AvailableIpAddressCount'] == 250
    process.kill(); process.wait(timeout=15)
    _, restored = start(); assert restored == endpoint
    for name in ['ec2', 'iam', 'sts']:
        peers[name][0].kill(); peers[name][0].wait(timeout=15)
        services(name)
    for arn, cid, url, key in tasks:
        assert until(lambda: state(arn))['containers'][0]['runtimeId'] == cid
        assert traffic(url, arn)['key'] == key
    arn, _, url, key = tasks[0]
    with sqlite3.connect(peers['sts'][2]) as db:
        db.execute("UPDATE local_credentials SET document=json_set(document,'$.Expiration',?) WHERE id=?", [int(time.time()) + 200, key])
    assert traffic(url, arn)['key'] != key
    saved = stored(root.with_suffix(''), arn)
    credentials = endpoint_credentials(endpoint, saved).json()
    for arn, _, _, _ in tasks:
        ecs.stop_task(cluster='app', task=arn)
        until(lambda: state(arn, 'STOPPED'))
    until(lambda: not ec2.describe_network_interfaces()['NetworkInterfaces'])
    assert ec2.describe_subnets(SubnetIds=[subnet])['Subnets'][0]['AvailableIpAddressCount'] == 251
    def released():
        with sqlite3.connect(peers['sts'][2]) as db:
            return db.execute("SELECT count(*) FROM local_credentials WHERE json_extract(document,'$.Status')='Active'").fetchone()[0] == 0
    until(released)
    with pytest.raises(ClientError, match='InvalidClientTokenId'):
        signed_api(peers['sts'][1], 'sts', credentials=credentials).get_caller_identity()
    with sqlite3.connect(root.with_suffix('')) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('ec2_resources','iam_resources','local_credentials')").fetchall()
    ec2.delete_security_group(GroupId=group);ec2.delete_subnet(SubnetId=subnet);ec2.delete_vpc(VpcId=vpc)
