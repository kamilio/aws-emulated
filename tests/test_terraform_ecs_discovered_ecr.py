"""Existing ECS image infrastructure uses independently owned ECR content."""
import base64
import hashlib
import io
import json
import os
import shlex
import shutil
import subprocess
import tarfile
import uuid
from types import SimpleNamespace
from pathlib import Path

import pytest

from test_discovered_logs import services, events, until
from test_ecs_discovered_ecr import independent_images
from test_ecs_ecr import http, cleaned
from test_ecs_native import native, client, until as native_until
from test_service_discovery import publish
from test_ecs_services import settled
from test_scheduler import records


@pytest.fixture
def native_images(request, services, tmp_path):
    peers = {name: services(name) for name in ['ecr', 'logs', 'sts']}
    process, endpoint, logs, root, start = request.getfixturevalue('native')
    database = root.with_suffix('')
    api, ecr = client(endpoint, 'ecs'), client(peers['ecr'][1], 'ecr')
    services.endpoints['ecs'] = endpoint; publish(tmp_path, services.endpoints)
    s = SimpleNamespace(peers=peers, process=process, endpoint=endpoint, database=database, api=api, ecr=ecr, logs=client(logs, 'logs'), owner=hashlib.sha256(str(database.resolve()).encode()).hexdigest(), root=root)
    # Keep one ordinary task alive while building fixtures and inspecting final image cleanup.
    api.create_cluster(clusterName='image-builder')
    api.register_task_definition(family='image-builder', networkMode='bridge', containerDefinitions=[{'name': 'builder', 'image': 'docker.io/alpine/socat:1.8.0.3', 'memory': 64, 'entryPoint': ['sh', '-c'], 'command': ['exec sleep infinity'], 'stopTimeout': 1}])
    s.bootstrap = api.run_task(cluster='image-builder', taskDefinition='image-builder')['tasks'][0]['taskArn']
    def ready():
        task = api.describe_tasks(cluster='image-builder', tasks=[s.bootstrap])['tasks'][0]
        assert task['lastStatus'] != 'STOPPED', task.get('stoppedReason')
        return task if task['lastStatus'] == 'RUNNING' else None
    s.builder = native_until(ready, 900)['containers'][0]['runtimeId']
    def docker(*args, input=None, check=True):
        port = json.loads((root/'runtime.json').read_text())['ssh']
        command = ['ssh', '-T', '-i', str(root/'key'), '-p', str(port), '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=yes', '-o', f'UserKnownHostsFile={root}/known_hosts', 'root@127.0.0.1', shlex.join(['podman', *args])]
        result = subprocess.run(command, input=input, text=not isinstance(input, bytes), capture_output=True, timeout=180)
        if check: assert result.returncode == 0, (result.stdout, result.stderr)
        return result
    s.docker = docker
    s.repo = 'independent-'+uuid.uuid4().hex[:12]
    s.uri = ecr.create_repository(repositoryName=s.repo)['repository']['repositoryUri']
    target = s.uri.replace('127.0.0.1', '10.0.2.2')
    token = ecr.get_authorization_token()['authorizationData'][0]['authorizationToken']
    docker('login', '--tls-verify=false', '--username', 'AWS', '--password-stdin', target.split('/')[0], input=base64.b64decode(token).decode().split(':', 1)[1])
    def push(version):
        body = f'build-{version}\n'
        files = {
            'Dockerfile': b'FROM docker.io/alpine/socat:1.8.0.3\nCOPY response /response\nCOPY version /version\nENTRYPOINT ["socat", "-d", "-d", "TCP-LISTEN:8080,fork,reuseaddr", "SYSTEM:cat /response"]\n',
            'response': f'HTTP/1.1 200 OK\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n{body}'.encode(),
            'version': str(version).encode(),
        }
        context = io.BytesIO()
        with tarfile.open(fileobj=context, mode='w') as archive:
            for name, content in files.items():
                entry = tarfile.TarInfo(name); entry.size = len(content)
                archive.addfile(entry, io.BytesIO(content))
        docker('build', '--pull=never', '--format=docker', '-t', target+':latest', '-', input=context.getvalue())
        docker('push', '--tls-verify=false', target+':latest')
        # Workloads must import the built image from ECR after the fixture removes it.
        docker('image', 'rm', target+':latest')
        return ecr.describe_images(repositoryName=s.repo, imageIds=[{'imageTag': 'latest'}])['imageDetails'][0]['imageDigest']
    s.push = push
    def restart():
        s.process.kill(); s.process.wait(timeout=15)
        s.process, restored = start(); assert restored == endpoint
    s.restart = restart
    return s


@pytest.mark.parametrize('native_mode', [False, True], ids=['docker', 'native'])
@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_terraform_images_import_rollout_restart_and_destroy(request,services,tmp_path,monkeypatch,version,native_mode):
    flag = 'AWS_MOCK_TEST_ECS_NATIVE' if native_mode else 'AWS_MOCK_TEST_ECS'
    if os.environ.get(flag) != '1': pytest.skip('Requires the selected ECS runtime')
    s = request.getfixturevalue('native_images' if native_mode else 'independent_images')
    temporary=tmp_path.parent/'tf-tmp';temporary.mkdir(exist_ok=True);monkeypatch.setenv('TMPDIR',str(temporary))
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve());work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/ecs-ecr',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    main=work/'main.tf';configuration=main.read_text().replace('= 6.70.0','= '+version)
    if native_mode: configuration=configuration.replace('= "2m"', '= "15m"')
    main.write_text(configuration)
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    first=s.push(1)
    variables=['-var=endpoint='+s.endpoint,'-var=service_endpoints='+json.dumps(services.endpoints),'-var=repository='+s.repo,'-var=digest='+first]
    def run(*args):
        supplied=[] if args[0]=='init' else variables
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*supplied,*args[1:]],cwd=work,text=True,capture_output=True,timeout=1000 if native_mode else 180)
        assert result.returncode==0,(result.stdout+result.stderr)[-10000:]
        return result.stdout+result.stderr
    def tasks():
        ids=s.api.list_tasks(cluster='terraform-images',serviceName='app')['taskArns']
        return s.api.describe_tasks(cluster='terraform-images',tasks=ids)['tasks'] if ids else []
    def check(digest,label):
        assert not records(s.database,"SELECT arn FROM ecs_tasks WHERE json_extract(document,'$.stopCode')='TaskFailedToStart'")
        current=tasks();assert len(current)==2
        assert {v['containers'][0]['imageDigest'] for v in current}=={digest}
        for value in current:assert http(s.docker,value).endswith(label+'\n')
        return {v['taskArn']:v['containers'][0]['runtimeId'] for v in current}
    run('init','-lockfile=readonly');run('apply','-auto-approve');check(first,'build-1')
    assert 'No changes' in run('plan','-detailed-exitcode')
    second=s.push(2);variables[-1]='-var=digest='+second
    run('apply','-auto-approve');native=check(second,'build-2');cleaned(s.docker,s.owner,first)
    until(lambda:all(any(arn.rsplit('/',1)[1] in e['logStreamName'] for e in events(s.logs,'/aws/ecs/terraform-images')) for arn in native))
    assert 'No changes' in run('plan','-detailed-exitcode')
    definition=tasks()[0]['taskDefinitionArn']
    for resource,identifier in [('aws_ecs_cluster.app','terraform-images'),('aws_ecs_task_definition.app',definition),('aws_ecs_service.app','terraform-images/app')]:
        subprocess.run([terraform,'state','rm',resource],cwd=work,capture_output=True,check=True)
        run('import',resource,identifier)
    run('apply','-auto-approve');assert check(second,'build-2')==native
    s.restart()
    for name,(process,_,_) in s.peers.items():
        process.kill();process.wait(timeout=10);services(name)
    settled(s.api,'app',cluster='terraform-images')
    assert check(second,'build-2')==native
    assert 'No changes' in run('plan','-detailed-exitcode')
    assert not records(s.database,"SELECT name FROM sqlite_master WHERE name LIKE 'ecr_%'")
    run('destroy','-auto-approve');cleaned(s.docker,s.owner,second)
    remaining=s.docker('ps','-aq','--no-trunc','--filter','label=aws-emulated.ecs.owner='+s.owner).stdout.split()
    assert remaining == [s.builder] if native_mode else not remaining
    if native_mode:
        s.api.stop_task(cluster='image-builder',task=s.bootstrap)
        native_until(lambda: (s.root/'stopping').exists())
    assert not any(v.endswith('/terraform-images') for v in s.api.list_clusters()['clusterArns'])
