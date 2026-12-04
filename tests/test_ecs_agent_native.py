"""The injected ECS agent URL controls a real native service task without Docker."""
import os
import time

import pytest
import requests
from test_ecs_native import native, client, until
from test_discovered_logs import services

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS_NATIVE') != '1', reason='Requires native QEMU runtime')


def test_task_local_protection_prevents_service_scale_in(native):
    process, endpoint, _, _, start = native
    api = client(endpoint, 'ecs')
    api.create_cluster(clusterName='app')
    code = '''import http.server,json,os,urllib.request
class Handler(http.server.BaseHTTPRequestHandler):
 def do_GET(self):
  url=os.environ['ECS_AGENT_URI']+'/task-protection/v1/state'
  request=urllib.request.Request(url)
  if self.path != '/read':
   request=urllib.request.Request(url,data=json.dumps({'ProtectionEnabled':self.path=='/protect','ExpiresInMinutes':10}).encode(),headers={'Content-Type':'application/json'},method='PUT')
  with urllib.request.urlopen(request,timeout=5) as result: body=result.read()
  self.send_response(200);self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
http.server.HTTPServer(('0.0.0.0',8080),Handler).serve_forever()
'''
    definition = api.register_task_definition(family='agent-protection', networkMode='bridge',
        containerDefinitions=[{'name': 'worker', 'image': 'docker.io/library/python:3.13-alpine',
            'command': ['python3', '-u', '-c', code], 'memory': 96, 'stopTimeout': 2,
            'portMappings': [{'containerPort': 8080}]}])['taskDefinition']['taskDefinitionArn']
    api.create_service(cluster='app', serviceName='worker', taskDefinition=definition, desiredCount=1)
    def running():
        arns = api.list_tasks(cluster='app', serviceName='worker')['taskArns']
        if not arns: return None
        tasks = api.describe_tasks(cluster='app', tasks=arns)['tasks']
        return next((task for task in tasks if task['lastStatus'] == 'RUNNING'), None)
    task = until(running, 900)
    arn = task['taskArn']
    port = task['containers'][0]['networkBindings'][0]['hostPort']
    def call(path):
        def ready():
            try:
                response = requests.get(f'http://127.0.0.1:{port}/{path}', timeout=15)
            except requests.ConnectionError:
                return None
            response.raise_for_status()
            return response.json()['protection']
        return until(ready)
    assert not call('read')['ProtectionEnabled']
    protected = call('protect')
    assert protected['TaskArn'] == arn and protected['ProtectionEnabled']
    assert api.get_task_protection(cluster='app', tasks=[arn])['protectedTasks'][0]['protectionEnabled']
    process.terminate(); process.wait(timeout=20)
    _, restored = start()
    assert restored == endpoint
    assert call('read') == protected
    api.update_service(cluster='app', service='worker', desiredCount=0)
    # Give the 500 ms service reconciler several opportunities to scale in.
    time.sleep(2)
    assert api.describe_tasks(cluster='app', tasks=[arn])['tasks'][0]['lastStatus'] == 'RUNNING'
    assert not call('release')['ProtectionEnabled']
    until(lambda: api.describe_tasks(cluster='app', tasks=[arn])['tasks'][0]['lastStatus'] == 'STOPPED')
    api.delete_service(cluster='app', service='worker', force=True)
