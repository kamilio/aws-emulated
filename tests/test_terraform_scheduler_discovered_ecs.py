"""Production-shaped scheduled ECS jobs across independent Terraform endpoints."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import time
from datetime import datetime, timezone

import pytest

from test_discovered_logs import services, until, events
from test_ecs_discovered_credentials import independent
from test_ecs_runtime import docker, empty, wait as task_status
from test_scheduler import records
from test_sns import client

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS')!='1' or not os.environ.get('AWS_MOCK_TEST_ECS_HOST'),reason='Requires local ECS runtime and reachable host address')


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_independent_schedule_apply_import_update_restart_and_destroy(independent,services,tmp_path,monkeypatch,version):
    s=independent;process,endpoint,database=services('scheduler');api=client(endpoint,'scheduler')
    temporary=tmp_path.parent/'terraform-tmp';temporary.mkdir(exist_ok=True);monkeypatch.setenv('TMPDIR',str(temporary))
    work=tmp_path/'terraform';work.mkdir()
    (work/'main.tf').write_text(Path('tests/terraform/scheduler-ecs/main.tf').read_text().replace('= 6.70.0','= '+version).replace('skip_requesting_account_id  = true','skip_requesting_account_id  = false'))
    shutil.copyfile(f'tests/terraform/provider-compatibility/{version}.lock.hcl',work/'.terraform.lock.hcl')
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    variables=['-var=endpoint='+endpoint,'-var=service_endpoints='+json.dumps(services.endpoints)]
    def run(*arguments):
        result=subprocess.run([terraform,arguments[0],'-input=false','-no-color',*arguments[1:]],cwd=work,capture_output=True,text=True,timeout=240)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    def jobs(expected):
        arns=until(lambda:(v if len(v:=s.api.list_tasks(cluster='app')['taskArns'])==expected else None),timeout=40)
        result={}
        for arn in arns:
            task=task_status(s.api,arn,'RUNNING');native=task['containers'][0]['runtimeId']
            tags={v['key']:v['value'] for v in task['tags']}
            assert tags['Component']=='scheduled-job' and task['group']=='scheduled-jobs'
            assert docker('exec',native,'printenv','ENVIRONMENT').strip()==tags['Environment']
            assert docker('exec',native,'python3','-c',"import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8080').status)").strip()=='200'
            result[arn]=native
        return result
    run('init','-lockfile=readonly');run('apply','-auto-approve',*variables)
    assert not s.api.list_tasks(cluster='app')['taskArns']
    # The provider constructs cluster import ARNs from its discovered account ID.
    definition=s.api.list_task_definitions(familyPrefix='scheduled')['taskDefinitionArns'][0]
    for address,identifier in [('aws_scheduler_schedule.job','default/ecs-job'),('aws_ecs_cluster.jobs','app'),('aws_ecs_task_definition.job',definition)]:
        subprocess.run([terraform,'state','rm',address],cwd=work,capture_output=True,check=True)
        run('import',*variables,address,identifier)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables+=['-var=enabled=true'];run('apply','-auto-approve',*variables)
    first=jobs(2)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    process.kill();process.wait(timeout=10);process,_,_=services('scheduler');s.restart()
    assert jobs(2)==first
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    start=datetime.fromtimestamp(int(time.time())+10,timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    variables+=['-var=environment=staging','-var=start_date='+start]
    run('apply','-auto-approve',*variables)
    all_jobs=jobs(4);assert first.items()<=all_jobs.items()
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    until(lambda:any('GET / HTTP/1.1' in e['message'] for e in events(s.logs,'/aws/ecs/scheduled')))
    until(lambda:not records(database,'SELECT id FROM scheduler_deliveries'))
    for arn in all_jobs:s.api.stop_task(cluster='app',task=arn)
    for arn in all_jobs:task_status(s.api,arn,'STOPPED')
    empty(s.owner)
    run('destroy','-auto-approve',*variables)
    assert not api.list_schedules()['Schedules'] and not s.api.list_clusters()['clusterArns']
    assert events(s.logs,'/aws/ecs/scheduled')
    assert not records(database,"SELECT name FROM sqlite_master WHERE name IN ('ecs_tasks','iam_resources','queues')")
