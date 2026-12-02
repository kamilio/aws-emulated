"""Terraform-managed task roles across independently owned ECS/IAM/STS processes."""
import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
from botocore.exceptions import ClientError

from test_ecs_discovered_credentials import independent, released
from test_discovered_logs import services, until, events
from test_ecs_credentials import sdk, stored, endpoint_credentials, api, released_bridge
from test_ecs_runtime import docker
from test_ecs_services import settled
from test_firehose_discovered_s3 import rows

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1' or not os.environ.get('AWS_MOCK_TEST_ECS_HOST'), reason='Requires the local ECS container test runtime and reachable host address')


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_independent_task_role_apply_import_update_restart_and_destroy(independent,services,tmp_path,monkeypatch,version):
    s=independent
    temporary=tmp_path.parent/'terraform-tmp';temporary.mkdir(exist_ok=True);monkeypatch.setenv('TMPDIR',str(temporary))
    work=tmp_path/'terraform';work.mkdir()
    (work/'main.tf').write_text(Path('tests/terraform/ecs-role-bridge/main.tf').read_text().replace('= 6.70.0','= '+version))
    shutil.copyfile(f'tests/terraform/provider-compatibility/{version}.lock.hcl',work/'.terraform.lock.hcl')
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    variables=['-var=endpoint='+s.endpoint,'-var=service_endpoints='+json.dumps(services.endpoints)]
    def run(*arguments):
        result=subprocess.run([terraform,arguments[0],'-input=false','-no-color',*arguments[1:]],cwd=work,capture_output=True,text=True,timeout=360)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    def outputs():
        return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    def tasks():
        arns=s.api.list_tasks(cluster='local-service',serviceName='app')['taskArns']
        return s.api.describe_tasks(cluster='local-service',tasks=arns)['tasks'] if arns else []
    def native_ids():
        return {v['taskArn']:v['containers'][0]['runtimeId'] for v in tasks()}
    queue=s.sqs.create_queue(QueueName='terraform-role-traffic')['QueueUrl']
    def verify(task):
        native=task['containers'][0]['runtimeId']
        assert sdk(native)['Arn']=='arn:aws:sts::000000000000:assumed-role/local-ecs-task/'+task['taskArn'].rsplit('/',1)[1]
        command="import boto3,urllib.request;s=boto3.client('sqs');q=s.get_queue_url(QueueName='terraform-role-traffic')['QueueUrl'];s.send_message(QueueUrl=q,MessageBody='terraform-task-role');print(urllib.request.urlopen('http://127.0.0.1:8080').status)"
        assert docker('exec',native,'python3','-c',command).strip()=='200'
        assert s.sqs.receive_message(QueueUrl=queue)['Messages'][0]['Body']=='terraform-task-role'
        return endpoint_credentials(s.endpoint,stored(s.database,task['taskArn'])).json()
    run('init','-lockfile=readonly');run('apply','-auto-approve',*variables)
    settled(s.api,'app',cluster='local-service')
    original=tasks();assert len(original)==1
    credentials=[verify(original[0])]
    first=outputs();identity=s.iam.get_role(RoleName='local-ecs-task')['Role']['RoleId']
    before=native_ids()
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    for address,identifier in [('aws_iam_role.task','local-ecs-task'),('aws_ecs_cluster.app','local-service'),('aws_ecs_task_definition.app',first['definition_arn']),('aws_ecs_service.app','local-service/app')]:
        subprocess.run([terraform,'state','rm',address],cwd=work,capture_output=True,check=True)
        run('import',*variables,address,identifier)
    # Import restores provider-only wait/timeouts and configuration defaults.
    run('apply','-auto-approve',*variables)
    assert native_ids()==before
    assert outputs()['definition_arn']==first['definition_arn']
    assert s.iam.get_role(RoleName='local-ecs-task')['Role']['RoleId']==identity
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables+=['-var=environment=staging','-var=desired_count=2']
    run('apply','-auto-approve',*variables);settled(s.api,'app',cluster='local-service')
    current=tasks();assert len(current)==2
    for task in current:
        credentials.append(verify(task))
        assert docker('exec',task['containers'][0]['runtimeId'],'printenv','ENVIRONMENT').strip()=='staging'
    assert outputs()['definition_arn']!=first['definition_arn']
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    until(lambda:any('GET / HTTP/1.1' in e['message'] for e in events(s.logs,'/aws/ecs/local-service')))
    before=native_ids();s.restart()
    for name in ['iam','sts']:
        process=s.peers[name][0];process.kill();process.wait(timeout=10);services(name)
    settled(s.api,'app',cluster='local-service');assert native_ids()==before
    for task in tasks():verify(task)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    assert not rows(s.database,"SELECT name FROM sqlite_master WHERE name IN ('local_credentials','iam_resources')")
    run('destroy','-auto-approve',*variables)
    arns=[r[0] for r in rows(s.database,'SELECT arn FROM ecs_tasks')]
    released(s,arns);released_bridge(s.database,s.owner)
    assert rows(s.peers['sts'][2],"SELECT count(*) FROM local_credentials WHERE json_extract(document,'$.Status')='Active'")==[(0,)]
    for value in credentials:
        with pytest.raises(ClientError,match='InvalidClientTokenId'):api(s.peers['sts'][1],'sts',credentials=value).get_caller_identity()
    with pytest.raises(ClientError,match='NoSuchEntity'):s.iam.get_role(RoleName='local-ecs-task')
    assert events(s.logs,'/aws/ecs/local-service')
    s.sqs.delete_queue(QueueUrl=queue)
