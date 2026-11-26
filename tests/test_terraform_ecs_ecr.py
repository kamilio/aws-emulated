import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_ecs_ecr import registry, http, cleaned
from test_ecs_services import settled

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS')!='1',reason='Requires Docker and cached alpine/socat:1.8.0.3')


def test_terraform_ecr_service_update_import_restart_and_destroy(registry,emulator,tmp_path):
    api,ecr,uri,repo,push,docker,database,endpoint,owner,process=registry
    terraform=str(Path('.tools/terraform').resolve())
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/ecs-ecr',work)
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    def tasks():
        arns=api.list_tasks(cluster='terraform-images',serviceName='app')['taskArns']
        return api.describe_tasks(cluster='terraform-images',tasks=arns)['tasks'] if arns else []
    first=push(1)
    variables=['-var=endpoint='+endpoint,'-var=repository='+repo,'-var=digest='+first]
    run('init','-lockfile=readonly')
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    original=tasks()
    assert len(original)==2
    for task in original:
        assert task['containers'][0]['imageDigest']==first
        assert http(docker,task).endswith('build-1\n')
    second=push(2)
    variables=['-var=endpoint='+endpoint,'-var=repository='+repo,'-var=digest='+second]
    run('apply','-auto-approve',*variables)
    deployed=tasks()
    assert len(deployed)==2
    for task in deployed:
        assert task['containers'][0]['imageDigest']==second
        assert http(docker,task).endswith('build-2\n')
    cleaned(docker,owner,first)
    before={v['taskArn']:v['containers'][0]['runtimeId'] for v in deployed}
    process.kill();process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_ECS_BINARY'))
    settled(api,'app',cluster='terraform-images')
    assert {v['taskArn']:v['containers'][0]['runtimeId'] for v in tasks()}==before
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    for resource,identifier in [('aws_ecs_cluster.app','terraform-images'),('aws_ecs_service.app','terraform-images/app')]:
        subprocess.run([terraform,'state','rm',resource],cwd=work,check=True,capture_output=True)
        run('import',*variables,resource,identifier)
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    assert {v['taskArn']:v['containers'][0]['runtimeId'] for v in tasks()}==before
    run('destroy','-auto-approve',*variables)
    cleaned(docker,owner,second)
    assert docker('ps','-aq','--filter','label=aws-emulated.ecs.owner='+owner).stdout.strip()==''
    assert not any(v.endswith('/terraform-images') for v in api.list_clusters()['clusterArns'])
