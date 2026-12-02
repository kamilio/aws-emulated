"""Independent ELB owns ECS references and releases only the task's generations."""
from concurrent.futures import ThreadPoolExecutor
import json
import uuid

import pytest
from botocore.exceptions import ClientError

from test_discovered_logs import services, until
from test_elbv2 import free_port
from test_elbv2_autoscaling_ownership import rpc
from test_scheduler import records, execute
from test_sns import client


def setup(services,account='000000000000',region='us-east-1'):
    _,ee,_=services('ec2');process,endpoint,database=services('elasticloadbalancing')
    ec2=client(ee,'ec2',account=account,region=region);elb=client(endpoint,'elbv2',account=account,region=region)
    vpc=ec2.create_vpc(CidrBlock='10.243.0.0/16')['Vpc']['VpcId']
    subnet=ec2.create_subnet(VpcId=vpc,CidrBlock='10.243.1.0/24',AvailabilityZone=region+'a')['Subnet']['SubnetId']
    lb=elb.create_load_balancer(Name='tasks',Type='network',Subnets=[subnet])['LoadBalancers'][0]['LoadBalancerArn']
    groups=[];listeners=[]
    for name in ['first','second']:
        group=elb.create_target_group(Name=name,Protocol='TCP',Port=8080,TargetType='ip',VpcId=vpc)['TargetGroups'][0]['TargetGroupArn']
        groups.append(group)
        elb.modify_target_group_attributes(TargetGroupArn=group,Attributes=[{'Key':'deregistration_delay.timeout_seconds','Value':'0'}])
        listeners.append(elb.create_listener(LoadBalancerArn=lb,Protocol='TCP',Port=free_port(),DefaultActions=[{'Type':'forward','TargetGroupArn':group}])['Listeners'][0]['ListenerArn'])
    partition=lb.split(':')[1]
    request=dict(owner=f'arn:{partition}:ecs:{region}:{account}:service/app/web',token=uuid.uuid4().hex,groups=groups,vpc=vpc)
    task=dict(task=f'arn:{partition}:ecs:{region}:{account}:task/app/{uuid.uuid4().hex}',token=request['token'],targets=[dict(group=g,ip='10.243.1.4',port='8080') for g in groups])
    def call(action,data):
        result=rpc(endpoint,action,data,account,region)
        assert result.status_code==200,result.text
        return result.json()
    return process,endpoint,database,elb,request,task,listeners,call


@pytest.mark.parametrize('account,region',[('000000000000','us-east-1'),('111122223333','cn-north-1'),('111122223333','us-gov-west-1')])
def test_scoped_reference_task_replay_restart_and_dependency_cleanup(services,account,region):
    process,endpoint,database,elb,reference,task,listeners,call=setup(services,account,region)
    first=call('AcquireEcsTargets',reference)
    assert set(first['groups'])==set(reference['groups'])
    assert call('AcquireEcsTargets',reference)==first
    call('RegisterEcsTaskTargets',task)
    saved=records(database,'SELECT targets FROM elbv2_ecs_tasks')
    call('RegisterEcsTaskTargets',task);assert records(database,'SELECT targets FROM elbv2_ecs_tasks')==saved
    for group in reference['groups']:
        assert len(elb.describe_target_health(TargetGroupArn=group)['TargetHealthDescriptions'])==1
    assert rpc(endpoint,'AcquireEcsTargets',dict(reference,groups=reference['groups'][:1]),account,region).json()['__type']=='IdempotentParameterMismatch'
    assert rpc(endpoint,'RegisterEcsTaskTargets',dict(task,targets=task['targets'][:1]),account,region).json()['__type']=='IdempotentParameterMismatch'
    assert rpc(endpoint,'ReleaseEcsTargets',reference,account,region).json()['__type']=='ResourceInUse'
    for listener in listeners:elb.delete_listener(ListenerArn=listener)
    for group in reference['groups']:
        with pytest.raises(ClientError,match='ResourceInUse'):elb.delete_target_group(TargetGroupArn=group)
    process.kill();process.wait(timeout=10);services('elasticloadbalancing')
    call('RegisterEcsTaskTargets',task);assert records(database,'SELECT targets FROM elbv2_ecs_tasks')==saved
    assert not call('ReleaseEcsTaskTargets',{'task':task['task']})['draining']
    call('ReleaseEcsTaskTargets',{'task':task['task']});call('ReleaseEcsTargets',reference)
    assert rpc(endpoint,'RegisterEcsTaskTargets',task,account,region).status_code==400
    assert rpc(endpoint,'AcquireEcsTargets',reference,account,region).status_code==400
    for group in reference['groups']:elb.delete_target_group(TargetGroupArn=group)
    assert not records(database,"SELECT name FROM sqlite_master WHERE name IN ('ecs_tasks','ec2_resources')")


def test_release_tombstones_scope_and_concurrent_replay(services):
    _,endpoint,database,elb,reference,task,_,call=setup(services)
    cancelled=dict(reference,token=uuid.uuid4().hex)
    call('ReleaseEcsTargets',cancelled)
    assert rpc(endpoint,'AcquireEcsTargets',cancelled).status_code==400
    call('AcquireEcsTargets',reference)
    cancelled_task=dict(task,task=task['task'].rsplit('/',1)[0]+'/'+uuid.uuid4().hex)
    call('ReleaseEcsTaskTargets',cancelled_task)
    assert rpc(endpoint,'RegisterEcsTaskTargets',cancelled_task).status_code==400
    for account,region in [('111111111111','us-east-1'),('000000000000','eu-west-1')]:
        assert rpc(endpoint,'AcquireEcsTargets',reference,account,region).status_code==400
        assert rpc(endpoint,'ReleaseEcsTaskTargets',task,account,region).status_code==400
    assert rpc(endpoint,'RegisterEcsTaskTargets',dict(task,task=task['task'].replace('/app/','/other/'))).status_code==400
    with ThreadPoolExecutor(8) as pool:list(pool.map(lambda _:call('RegisterEcsTaskTargets',task),range(8)))
    assert records(database,'SELECT count(*) FROM elbv2_ecs_tasks WHERE released=0')==[(1,)]
    assert all(len(elb.describe_target_health(TargetGroupArn=g)['TargetHealthDescriptions'])==1 for g in reference['groups'])
    call('ReleaseEcsTaskTargets',task)
    call('ReleaseEcsTargets',reference)


def test_registration_and_release_failures_are_atomic(services):
    _,endpoint,database,elb,reference,task,_,call=setup(services)
    call('AcquireEcsTargets',reference)
    execute(database,"CREATE TRIGGER fail_receipt BEFORE INSERT ON elbv2_ecs_tasks BEGIN SELECT RAISE(FAIL,'failed target receipt'); END")
    assert rpc(endpoint,'RegisterEcsTaskTargets',task).status_code>=400
    assert not records(database,'SELECT task FROM elbv2_ecs_tasks')
    assert all(not elb.describe_target_health(TargetGroupArn=g)['TargetHealthDescriptions'] for g in reference['groups'])
    execute(database,'DROP TRIGGER fail_receipt');call('RegisterEcsTaskTargets',task)
    execute(database,"CREATE TRIGGER fail_release BEFORE UPDATE ON elbv2_ecs_tasks BEGIN SELECT RAISE(FAIL,'failed target release'); END")
    assert rpc(endpoint,'ReleaseEcsTaskTargets',task).status_code>=400
    assert all(len(elb.describe_target_health(TargetGroupArn=g)['TargetHealthDescriptions'])==1 for g in reference['groups'])
    execute(database,'DROP TRIGGER fail_release');call('ReleaseEcsTaskTargets',task)
    assert all(not elb.describe_target_health(TargetGroupArn=g)['TargetHealthDescriptions'] for g in reference['groups'])


def test_drain_survives_restart_and_stale_release_preserves_replacement(services):
    process,endpoint,database,elb,reference,task,_,call=setup(services)
    group=reference['groups'][0]
    call('AcquireEcsTargets',reference);call('RegisterEcsTaskTargets',task)
    elb.modify_target_group_attributes(TargetGroupArn=group,Attributes=[{'Key':'deregistration_delay.timeout_seconds','Value':'3'}])
    assert call('ReleaseEcsTaskTargets',task)['draining']
    assert rpc(endpoint,'ReleaseEcsTargets',reference).json()['__type']=='ResourceInUse'
    process.kill();process.wait(timeout=10);services('elasticloadbalancing')
    until(lambda:not call('ReleaseEcsTaskTargets',task)['draining'])
    elb.register_targets(TargetGroupArn=group,Targets=[{'Id':'10.243.1.4','Port':8080}])
    raw=records(database,"SELECT internal FROM elbv2_resources WHERE arn=?",[group])[0][0]
    replacement=json.loads(raw)['targets'][0]['generation']
    call('ReleaseEcsTaskTargets',task)
    raw=records(database,"SELECT internal FROM elbv2_resources WHERE arn=?",[group])[0][0]
    assert json.loads(raw)['targets'][0]['generation']==replacement
    assert 'removeAt' not in json.loads(raw)['targets'][0]
    call('ReleaseEcsTargets',reference)
