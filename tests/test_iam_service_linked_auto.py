import json
import os
import sqlite3

import pytest
from test_iam_service_linked import client,error,delete
from test_iam import TRUST


def test_ecs_automatic_role_collision_rollback_idempotence_and_recreation(emulator):
    _,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_ECS_IAM_BINARY'))
    iam=client(endpoint);ecs=client(endpoint,'ecs')
    name='AWSServiceRoleForECS'
    iam.create_role(RoleName=name,Path='/aws-service-role/ecs.amazonaws.com/',AssumeRolePolicyDocument=json.dumps(TRUST))
    error('InvalidInput',ecs.create_cluster,clusterName='app')
    assert ecs.list_clusters()['clusterArns']==[]
    iam.delete_role(RoleName=name)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_cluster BEFORE INSERT ON ecs_clusters BEGIN SELECT RAISE(FAIL,'injected cluster creation failure'); END")
    error('InternalError',ecs.create_cluster,clusterName='app')
    assert iam.list_roles()['Roles']==[] and ecs.list_clusters()['clusterArns']==[]
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_cluster')
    ecs.create_cluster(clusterName='app')
    original=iam.get_role(RoleName=name)['Role']['RoleId']
    ecs.create_cluster(clusterName='app')
    assert iam.get_role(RoleName=name)['Role']['RoleId']==original
    ecs.delete_cluster(cluster='app')
    _,result=delete(iam,name);assert result['Status']=='SUCCEEDED'
    ecs.create_cluster(clusterName='app')
    assert iam.get_role(RoleName=name)['Role']['RoleId']!=original
    ecs.delete_cluster(cluster='app');delete(iam,name)


def test_ecs_without_iam_still_runs_and_creates_role_when_iam_returns(emulator):
    binary=os.environ.get('AWS_MOCK_ECS_NO_IAM_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_ECS_NO_IAM_BINARY for isolated ECS')
    _,endpoint,database=emulator(executable=binary)
    ecs=client(endpoint,'ecs')
    ecs.create_cluster(clusterName='app')
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT count(*) FROM sqlite_master WHERE name='iam_resources'").fetchone()[0]==0
    emulator.stop();emulator(executable=os.environ.get('AWS_MOCK_ECS_IAM_BINARY'))
    ecs.create_cluster(clusterName='app')
    iam=client(endpoint)
    assert iam.get_role(RoleName='AWSServiceRoleForECS')['Role']['Path']=='/aws-service-role/ecs.amazonaws.com/'
    ecs.delete_cluster(cluster='app');delete(iam,'AWSServiceRoleForECS')


def test_autoscaling_selected_role_validation_and_default_role_switch(emulator):
    from test_autoscaling import network,wait_for
    _,endpoint,_=emulator()
    iam=client(endpoint);ec2=client(endpoint,'ec2');asg=client(endpoint,'autoscaling')
    vpc,subnet,template=network(ec2)
    request=dict(AutoScalingGroupName='app',MinSize=0,MaxSize=0,DesiredCapacity=0,VPCZoneIdentifier=subnet,LaunchTemplate={'LaunchTemplateId':template})
    default='arn:aws:iam::000000000000:role/aws-service-role/autoscaling.amazonaws.com/AWSServiceRoleForAutoScaling'
    try:
        for selected in [default+'_missing',default.replace('000000000000','111111111111'),default.replace('autoscaling.amazonaws.com','ecs.amazonaws.com')]:
            error('InvalidInput',asg.create_auto_scaling_group,**request,ServiceLinkedRoleARN=selected)
        assert iam.list_roles()['Roles']==[] and asg.describe_auto_scaling_groups()['AutoScalingGroups']==[]
        custom=iam.create_service_linked_role(AWSServiceName='autoscaling.amazonaws.com',CustomSuffix='app')['Role']
        asg.create_auto_scaling_group(**request,ServiceLinkedRoleARN=custom['Arn'])
        error('NoSuchEntity',iam.get_role,RoleName='AWSServiceRoleForAutoScaling')
        asg.update_auto_scaling_group(AutoScalingGroupName='app',ServiceLinkedRoleARN=default)
        assert iam.get_role(RoleName='AWSServiceRoleForAutoScaling')['Role']['Arn']==default
        _,result=delete(iam,custom['RoleName']);assert result['Status']=='SUCCEEDED'
        _,result=delete(iam,'AWSServiceRoleForAutoScaling');assert result['Status']=='FAILED'
        asg.delete_auto_scaling_group(AutoScalingGroupName='app',ForceDelete=True)
        wait_for(lambda:asg.describe_auto_scaling_groups()['AutoScalingGroups'],lambda rows:not rows)
        _,result=delete(iam,'AWSServiceRoleForAutoScaling');assert result['Status']=='SUCCEEDED'
    finally:
        for group in asg.describe_auto_scaling_groups()['AutoScalingGroups']:asg.delete_auto_scaling_group(AutoScalingGroupName=group['AutoScalingGroupName'],ForceDelete=True)
        wait_for(lambda:asg.describe_auto_scaling_groups()['AutoScalingGroups'],lambda rows:not rows)
        ec2.delete_launch_template(LaunchTemplateId=template);ec2.delete_subnet(SubnetId=subnet);ec2.delete_vpc(VpcId=vpc)
