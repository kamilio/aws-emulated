"""Existing Fargate Terraform configuration across independent ECS/EC2/Logs."""
import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest

from test_discovered_logs import services, until, events
from test_ecs_discovered_credentials import independent
from test_ecs_runtime import docker, empty
from test_ecs_services import settled
from test_scheduler import records
from test_sns import client
from test_iam_service_linked import delete
from test_rds_discovered_network import count

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS')!='1' or not os.environ.get('AWS_MOCK_TEST_ECS_HOST'),reason='Requires native ECS test runtime and reachable host address')


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_fargate_independent_network_apply_import_rollout_restart_destroy(independent,services,tmp_path,monkeypatch,version):
    s=independent;ec2_process,endpoint,_=services('ec2');ec2=client(endpoint,'ec2')
    temporary=tmp_path.parent/'terraform-tmp';temporary.mkdir(exist_ok=True);monkeypatch.setenv('TMPDIR',str(temporary))
    work=tmp_path/'terraform';work.mkdir()
    (work/'main.tf').write_text(Path('tests/terraform/ecs-fargate/main.tf').read_text().replace('= 6.70.0','= '+version))
    shutil.copyfile(f'tests/terraform/provider-compatibility/{version}.lock.hcl',work/'.terraform.lock.hcl')
    terraform=str(Path('.tools/terraform').resolve())
    variables=['-var=endpoint='+s.endpoint,'-var=service_endpoints='+json.dumps(services.endpoints)]
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,capture_output=True,text=True,timeout=360)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    def outputs():
        return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    def tasks():
        arns=s.api.list_tasks(cluster='local-service',serviceName='app')['taskArns']
        return s.api.describe_tasks(cluster='local-service',tasks=arns)['tasks'] if arns else []
    def verify(expected,environment):
        current=tasks();assert len(current)==expected
        interfaces=ec2.describe_network_interfaces()['NetworkInterfaces']
        assert len(interfaces)==expected
        for task in current:
            assert task['launchType']=='FARGATE' and task['healthStatus']=='HEALTHY'
            native=task['containers'][0]['runtimeId']
            assert docker('exec',native,'printenv','ENVIRONMENT').strip()==environment
            assert docker('exec',native,'python3','-c',"import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8080').status)").strip()=='200'
            details={v['name']:v['value'] for v in task['attachments'][0]['details']}
            assert any(v['NetworkInterfaceId']==details['networkInterfaceId'] and v['PrivateIpAddress']==details['privateIPv4Address'] for v in interfaces)
        return {v['taskArn']:v['containers'][0]['runtimeId'] for v in current}
    run('init','-lockfile=readonly');run('apply','-auto-approve',*variables)
    settled(s.api,'app',cluster='local-service');before=verify(1,'development');original=outputs()
    service_role=s.iam.get_role(RoleName='AWSServiceRoleForECS')['Role']
    assert original['service_role_arn']==service_role['Arn']
    result=delete(s.iam,'AWSServiceRoleForECS')[1]
    assert result['Status']=='FAILED' and result['Reason']['RoleUsageList']==[{'Region':'us-east-1','Resources':[
        'arn:aws:ecs:us-east-1:000000000000:cluster/app','arn:aws:ecs:us-east-1:000000000000:cluster/local-service']}]

    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    vpc=next(v['VpcId'] for v in ec2.describe_vpcs()['Vpcs'] if v['CidrBlock']=='10.244.0.0/16')
    subnet=ec2.describe_subnets(Filters=[{'Name':'vpc-id','Values':[vpc]}])['Subnets'][0]['SubnetId']
    group=ec2.describe_security_groups(Filters=[{'Name':'group-name','Values':['local-fargate']}])['SecurityGroups'][0]['GroupId']
    for address,identifier in [('aws_ecs_cluster.app','local-service'),('aws_ecs_task_definition.app',original['definition_arn']),
        ('aws_ecs_service.app','local-service/app'),('aws_vpc.app',vpc),('aws_subnet.app',subnet),
        ('aws_security_group.app',group),('aws_cloudwatch_log_group.app','/ecs/local-service')]:
        subprocess.run([terraform,'state','rm',address],cwd=work,capture_output=True,check=True)
        run('import',*variables,address,identifier)
    run('apply','-auto-approve',*variables)
    assert verify(1,'development')==before and outputs()==original
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables+=['-var=environment=staging','-var=desired_count=2']
    run('apply','-auto-approve',*variables);settled(s.api,'app',cluster='local-service')
    until(lambda:len(ec2.describe_network_interfaces()['NetworkInterfaces'])==2)
    before=verify(2,'staging');assert outputs()['definition_arn']!=original['definition_arn']
    until(lambda:any('GET / HTTP/1.1' in e['message'] for e in events(s.logs,'/ecs/local-service')))
    s.restart();ec2_process.kill();ec2_process.wait(timeout=10);services('ec2')
    s.peers['iam'][0].kill();s.peers['iam'][0].wait(timeout=10);services('iam')
    assert s.iam.get_role(RoleName='AWSServiceRoleForECS')['Role']['RoleId']==service_role['RoleId']
    s.peers['logs'][0].kill();s.peers['logs'][0].wait(timeout=10);services('logs')
    settled(s.api,'app',cluster='local-service');assert verify(2,'staging')==before
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    assert not records(s.database,"SELECT name FROM sqlite_master WHERE name IN ('ec2_resources','iam_resources')")
    run('destroy','-auto-approve',*variables)
    until(lambda:not ec2.describe_network_interfaces()['NetworkInterfaces'] and not records(s.database,'SELECT task FROM ecs_network_requests'))
    empty(s.owner)
    assert not ec2.describe_subnets(Filters=[{'Name':'vpc-id','Values':[vpc]}])['Subnets']
    assert all(v['VpcId']!=vpc for v in ec2.describe_vpcs()['Vpcs'])
    assert not s.logs.describe_log_groups(logGroupNamePrefix='/ecs/local-service')['logGroups']
    # The fixture's pre-existing cluster still owns the shared role after Terraform destruction.
    until(lambda:count(s.database,'ecs_cluster_roles')==1)
    result=delete(s.iam,'AWSServiceRoleForECS')[1]
    assert result['Status']=='FAILED' and result['Reason']['RoleUsageList']==[{'Region':'us-east-1','Resources':['arn:aws:ecs:us-east-1:000000000000:cluster/app']}]
    s.api.delete_cluster(cluster='app');until(lambda:count(s.database,'ecs_cluster_roles')==0)
    assert delete(s.iam,'AWSServiceRoleForECS')[1]['Status']=='SUCCEEDED'
