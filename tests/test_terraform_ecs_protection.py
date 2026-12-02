"""Terraform waits for protected native service tasks to become eligible for scale-in."""
import json
import os
from pathlib import Path
import shutil
import subprocess
from concurrent.futures import ThreadPoolExecutor

import pytest

from test_ecs_discovered_logs import independent
from test_discovered_logs import services, events, until
from test_ecs_runtime import empty, docker
from test_logs_cli import cli
from test_ecs_services import settled

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Requires the local ECS container test runtime')


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_protection_blocks_terraform_scale_in_until_cli_release(independent, services, tmp_path, monkeypatch, version):
    process, api, _, owner, _, logs = independent
    services('sts'); services('cloudwatch')
    temporary=tmp_path.parent/'terraform-tmp';temporary.mkdir(exist_ok=True);monkeypatch.setenv('TMPDIR',str(temporary))
    work=tmp_path/'terraform';work.mkdir()
    config=Path('tests/terraform/standalone-ecs-logs/main.tf').read_text().replace('= 6.74.0','= '+version)
    (work/'main.tf').write_text(config)
    shutil.copyfile(f'tests/terraform/provider-compatibility/{version}.lock.hcl',work/'.terraform.lock.hcl')
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    variables=['-var=discovery_file='+str(tmp_path/'endpoints.json'),'-var=desired_count=2']
    def run(*arguments):
        result=subprocess.run([terraform,arguments[0],'-input=false','-no-color',*arguments[1:]],cwd=work,capture_output=True,text=True,timeout=240)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    def tasks():
        arns=api.list_tasks(cluster='local-service',serviceName='app')['taskArns']
        return api.describe_tasks(cluster='local-service',tasks=arns)['tasks'] if arns else []
    def protect(arns,enabled):
        return json.loads(cli(api.meta.endpoint_url,'ecs','update-task-protection','--cluster','local-service','--tasks',*arns,'--protection-enabled' if enabled else '--no-protection-enabled'))
    run('init','-lockfile=readonly');run('apply','-auto-approve',*variables)
    settled(api,'app',cluster='local-service')
    original=tasks();assert len(original)==2
    arns=[t['taskArn'] for t in original]
    protect(arns,True)
    saved=api.get_task_protection(cluster='local-service',tasks=arns)['protectedTasks']
    process.kill();process.wait(timeout=15);services('ecs')
    assert api.get_task_protection(cluster='local-service',tasks=arns)['protectedTasks']==saved
    assert {t['taskArn']:t['containers'][0]['runtimeId'] for t in tasks()}=={t['taskArn']:t['containers'][0]['runtimeId'] for t in original}
    variables[-1]='-var=desired_count=0'
    with ThreadPoolExecutor() as executor:
        apply=executor.submit(run,'apply','-auto-approve',*variables)
        until(lambda: api.describe_services(cluster='local-service',services=['app'])['services'][0]['desiredCount']==0)
        assert not apply.done()
        protect([arns[0]],False)
        until(lambda: len(tasks())==1 and tasks()[0]['taskArn']==arns[1])
        assert not apply.done()
        assert tasks()[0]['lastStatus']=='RUNNING'
        protect([arns[1]],False)
        apply.result(timeout=120)
    empty(owner)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables[-1]='-var=desired_count=1';variables+=['-var=environment=staging']
    run('apply','-auto-approve',*variables)
    settled(api,'app',cluster='local-service')
    current=tasks();assert len(current)==1
    native=current[0]['containers'][0]['runtimeId']
    assert docker('exec',native,'printenv','ENVIRONMENT').strip()=='staging'
    until(lambda: any(e['message'].strip()=='staging' for e in events(logs,'/ecs/local-service')))
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    protect([current[0]['taskArn']],True)
    run('destroy','-auto-approve',*variables)
    empty(owner)
