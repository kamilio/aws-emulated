"""One stack command applies an existing ECS configuration and drains it on exit."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import time

import pytest

from test_ecs_native import qmp
from test_stack_applications import DEPENDENCY_SERVER, launch, python

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS_NATIVE') != '1', reason='Requires native ECS and Terraform')


def test_stack_runs_existing_terraform_tasks_and_drains_without_docker(launch, tmp_path, monkeypatch):
    binary = os.environ['AWS_MOCK_BINARY']
    terraform = str(Path('.tools/terraform').resolve())
    source = tmp_path / 'configuration'; source.mkdir()
    configuration = Path('tests/terraform/ecs-fargate/main.tf').read_text()
    # Leave room for a cold software-emulated VM; retain the actual task and network.
    configuration = configuration.replace('= 6.70.0', '= 6.74.0').replace('create = "2m"', 'create = "15m"')
    (source / 'main.tf').write_text(configuration)
    shutil.copyfile('tests/terraform/provider-compatibility/6.74.0.lock.hcl', source / '.terraform.lock.hcl')
    temporary = tmp_path.parent / 'tf-tmp'; temporary.mkdir(exist_ok=True); monkeypatch.setenv('TMPDIR', str(temporary))
    monkeypatch.setenv('AWS_MOCK_ECS_NATIVE', 'false')
    runtime = ['--ecs-native', '--docker', '/nonexistent/native-stack-docker', '--qemu', os.environ['AWS_MOCK_QEMU'],
               '--qemu-img', os.environ['AWS_MOCK_QEMU_IMG'], '--ecs-image', os.environ['AWS_MOCK_ECS_IMAGE']]
    runner = [binary, 'terraform', '--source', str(source), '--data-dir', '${data}/terraform',
              '--endpoint', '${ecs}', '--terraform', terraform, '--']
    apply = json.dumps([*runner, 'apply', '-auto-approve', '-var=endpoint=${ecs}'])
    monitor = r'''
import boto3,json,requests,signal,subprocess,sys,time
from pathlib import Path
def client(service):
    return boto3.client(service,endpoint_url=sys.argv[1],region_name='us-east-1',aws_access_key_id='000000000000',aws_secret_access_key='test')
ecs,ec2=client('ecs'),client('ec2')
tasks=ecs.list_tasks(cluster='local-service',serviceName='app')['taskArns']
assert len(tasks)==1
task=ecs.describe_tasks(cluster='local-service',tasks=tasks)['tasks'][0]
assert task['lastStatus']=='RUNNING' and task['healthStatus']=='HEALTHY'
assert task['launchType']=='FARGATE'
interface=ec2.describe_network_interfaces()['NetworkInterfaces'][0]
http=requests.Session();http.trust_env=False
assert http.get('http://'+interface['Association']['PublicIp']+':8080',timeout=10).status_code==200
dependency=json.loads(Path(sys.argv[3]).read_text())['url']
assert http.get(dependency,timeout=2).text=='local dependency'
def stop(*args):
    assert http.get(dependency,timeout=2).text=='local dependency'
    subprocess.run(sys.argv[4:],check=True,timeout=160)
    assert http.get(dependency,timeout=2).text=='local dependency'
    assert ec2.describe_network_interfaces()['NetworkInterfaces']==[]
    Path(sys.argv[2]+'.drained').touch()
    raise SystemExit(0)
signal.signal(signal.SIGTERM,stop)
Path(sys.argv[2]).touch()
while True:time.sleep(.1)
'''
    process = launch('--dependency', python(DEPENDENCY_SERVER, '${data}/dependency', '${ecs}', ''),
                     '--setup', apply, '--application', python(monitor, '${ecs}', tmp_path / 'started', '${data}/dependency',
                     *runner, 'destroy', '-auto-approve', '-var=endpoint=${ecs}'), runtime=runtime, services=[])
    try:
        deadline = time.monotonic() + 900
        while not (tmp_path / 'started').exists():
            assert process.poll() is None and time.monotonic() < deadline, (tmp_path / 'stack.log').read_text()
            time.sleep(.2)
        process.terminate(); assert process.wait(timeout=180) == 0, (tmp_path / 'stack.log').read_text()
        assert (tmp_path / 'started.drained').exists()
        assert (tmp_path / 'state/dependency.drained').exists()
        assert (source / 'main.tf').read_text() == configuration
        assert not list(source.glob('*.tfstate*'))
    finally:
        if process.poll() is None:
            process.terminate()
            try: process.wait(timeout=180)
            except subprocess.TimeoutExpired: process.kill(); process.wait(timeout=10)
        try: qmp(tmp_path / 'state/aws/state.sqlite.ecs', 'quit')
        except (OSError, ValueError): pass
