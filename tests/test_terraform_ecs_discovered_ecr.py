"""Existing ECS image infrastructure uses independently owned ECR content."""
import json
import shutil
import subprocess
from pathlib import Path

import pytest

from test_discovered_logs import services, events, until
from test_ecs_discovered_ecr import independent_images
from test_ecs_ecr import http, cleaned
from test_ecs_services import settled
from test_scheduler import records


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_terraform_images_import_rollout_restart_and_destroy(independent_images,services,tmp_path,monkeypatch,version):
    s=independent_images
    temporary=tmp_path/'tf-tmp';temporary.mkdir();monkeypatch.setenv('TMPDIR',str(temporary))
    terraform=str(Path('.tools/terraform').resolve());work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/ecs-ecr',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    main=work/'main.tf';main.write_text(main.read_text().replace('= 6.70.0','= '+version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    first=s.push(1)
    variables=['-var=endpoint='+s.endpoint,'-var=service_endpoints='+json.dumps(services.endpoints),'-var=repository='+s.repo,'-var=digest='+first]
    def run(*args):
        supplied=[] if args[0]=='init' else variables
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*supplied,*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,(result.stdout+result.stderr)[-10000:]
        return result.stdout+result.stderr
    def tasks():
        ids=s.api.list_tasks(cluster='terraform-images',serviceName='app')['taskArns']
        return s.api.describe_tasks(cluster='terraform-images',tasks=ids)['tasks'] if ids else []
    def check(digest,label):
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
    assert not s.docker('ps','-aq','--filter','label=aws-emulated.ecs.owner='+s.owner).stdout.strip()
    assert not any(v.endswith('/terraform-images') for v in s.api.list_clusters()['clusterArns'])
