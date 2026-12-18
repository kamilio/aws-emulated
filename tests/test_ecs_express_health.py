"""Express deployment readiness and replacement use the configured HTTP probe."""
import json
import sys

import pytest

from test_ecs_express import client, ec2_client, free_port, network, wait


@pytest.mark.parametrize('failure', [503, 302, 204])
def test_express_waits_for_http_health_and_replaces_unhealthy_worker(emulator, tmp_path, failure):
    worker = tmp_path / 'worker.py'
    worker.write_text('''import http.server,json,os,pathlib,sys,time
root=pathlib.Path.cwd()
pid=os.getpid()
class Handler(http.server.BaseHTTPRequestHandler):
 def do_GET(self):
  if self.path=='/redirected':
   self.send_response(200);self.end_headers();(root/'redirected').touch();return
  (root/'probe-started').write_text(self.path)
  while not (root/'ready').exists():time.sleep(.01)
  failed=root/'unhealthy'
  status=404 if self.path!='/ready?token=express' else int(sys.argv[2]) if failed.exists() and failed.read_text()==str(pid) else 200
  with (root/'probes.jsonl').open('a') as log:log.write(json.dumps([pid,self.path,status])+'\\n')
  self.send_response(status)
  if status==302:self.send_header('Location','/redirected')
  self.send_header('Content-Length','0');self.end_headers()
 def log_message(self,*args):pass
class Server(http.server.HTTPServer):allow_reuse_address=True
Server(('127.0.0.1',int(sys.argv[1])),Handler).serve_forever()
''')
    manifest = tmp_path / 'images.json'
    manifest.write_text(json.dumps({'worker:health': {
        'entryPoint': [sys.executable, '-u', str(worker)],
        'workingDirectory': str(tmp_path),
    }}))
    _, endpoint, _ = emulator('--ecs-local', str(manifest), '--docker', '/nonexistent/docker')
    ecs = client(endpoint)
    _, subnets = network(ec2_client(endpoint))
    ecs.create_cluster(clusterName='app')
    port = free_port()
    arn = ecs.create_express_gateway_service(
        cluster='app', serviceName='health',
        executionRoleArn='arn:aws:iam::000000000000:role/execute',
        infrastructureRoleArn='arn:aws:iam::000000000000:role/express',
        networkConfiguration={'subnets': subnets}, cpu='256', memory='512',
        primaryContainer={'image': 'worker:health', 'containerPort': port, 'command': [str(port), str(failure)]},
        scalingTarget={'minTaskCount': 1, 'maxTaskCount': 1},
        healthCheckPath='/ready?token=express',
    )['service']['serviceArn']

    def service():
        return ecs.describe_services(cluster='app', services=[arn])['services'][0]

    def running():
        arns = ecs.list_tasks(cluster='app', serviceName='health')['taskArns']
        return ecs.describe_tasks(cluster='app', tasks=arns)['tasks'] if arns else []

    def probes():
        path = tmp_path / 'probes.jsonl'
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []

    wait(lambda: (tmp_path / 'probe-started').exists() and (tmp_path / 'probe-started').stat().st_size)
    assert (tmp_path / 'probe-started').read_text() == '/ready?token=express'
    assert service()['deployments'][0]['rolloutState'] == 'IN_PROGRESS'
    assert not probes()
    original = wait(lambda: next((task for task in running() if task['lastStatus'] == 'RUNNING'), None))
    (tmp_path / 'ready').touch()
    first_probe = wait(lambda: next((probe for probe in probes() if probe[2] == 200), None))
    wait(lambda: service()['deployments'][0]['rolloutState'] == 'COMPLETED')

    (tmp_path / 'unhealthy').write_text(str(first_probe[0]))
    wait(lambda: any(probe[0] == first_probe[0] and probe[2] == failure for probe in probes()))

    def stopped_original():
        task = ecs.describe_tasks(cluster='app', tasks=[original['taskArn']])['tasks'][0]
        return task if task['lastStatus'] == 'STOPPED' else None

    stopped = wait(stopped_original)
    assert not (tmp_path / 'redirected').exists()
    assert sum(p[0] == first_probe[0] and p[2] == failure for p in probes()) >= 2
    assert stopped['stopCode'] == 'ServiceSchedulerInitiated'
    assert stopped['stoppedReason'] == 'Task failed load balancer health checks'
    replacement = wait(lambda: next((task for task in running()
                                    if task['taskArn'] != original['taskArn'] and task['lastStatus'] == 'RUNNING'), None))
    wait(lambda: any(probe[0] != first_probe[0] and probe[2] == 200 for probe in probes()))
    wait(lambda: service()['runningCount'] == 1 and service()['deployments'][0]['rolloutState'] == 'COMPLETED')
    assert [task['taskArn'] for task in running()] == [replacement['taskArn']]
    assert all(probe[1] == '/ready?token=express' for probe in probes())
    ecs.delete_express_gateway_service(serviceArn=arn)
    wait(lambda: not running())
