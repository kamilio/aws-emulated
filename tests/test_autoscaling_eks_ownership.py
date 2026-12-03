"""Public Auto Scaling calls respect independent EKS handoffs and recovery."""
import copy
import uuid

import pytest
import requests
from botocore.exceptions import ClientError

from test_discovered_logs import services
from test_scheduler import records
from test_sns import client


def rpc(endpoint, action, body, account='000000000000', region='us-east-1'):
    return requests.post(endpoint, json=body, headers={
        'x-amz-target': 'AwsEmulatedAutoScaling.' + action,
        'authorization': f'AWS4-HMAC-SHA256 Credential={account}/19700101/{region}/autoscaling/aws4_request, SignedHeaders=host, Signature=local',
    }, timeout=10)


def reservation(account, region):
    owner=uuid.uuid4().hex
    name='eks-workers-'+owner
    partition='aws-cn' if region.startswith('cn-') else 'aws-us-gov' if region.startswith('us-gov-') else 'aws'
    group=dict(AutoScalingGroupName=name,AutoScalingGroupARN=f'arn:{partition}:autoscaling:{region}:{account}:autoScalingGroup:{uuid.uuid4()}:autoScalingGroupName/{name}',
        CreatedTime='2026-12-03T00:00:00Z',MinSize=0,MaxSize=3,DesiredCapacity=1,
        VPCZoneIdentifier='subnet-local',AvailabilityZones=[region+'a'],
        LaunchTemplate=dict(LaunchTemplateId='lt-local',LaunchTemplateName='managed',Version='1'),
        Instances=[],SuspendedProcesses=[],EnabledMetrics=[],LoadBalancerNames=[],TargetGroupARNs=[],TerminationPolicies=['Default'],Tags=[],
        CapacityRebalance=False,HealthCheckType='EC2',HealthCheckGracePeriod=0,DefaultCooldown=300,NewInstancesProtectedFromScaleIn=False,
        ServiceLinkedRoleARN=f'arn:{partition}:iam::{account}:role/aws-service-role/autoscaling.amazonaws.com/AWSServiceRoleForAutoScaling')
    internal=dict(eks=dict(runtime='eks',cluster='app',nodegroup='workers',groupId=owner,remote=True),memberTimes={},nextAttempt=0,createdWithTargets=[])
    return dict(owner=owner,token=uuid.uuid4().hex,sequence=1,create=dict(group=group,internal=internal))


@pytest.mark.parametrize('account,region',[('000000000000','us-east-1'),('111122223333','cn-north-1'),('111122223333','us-gov-west-1')])
def test_public_reads_mutation_contention_and_restart(services,account,region):
    process,endpoint,database=services('autoscaling')
    api=client(endpoint,'autoscaling',account=account,region=region)
    request=reservation(account,region);name=request['create']['group']['AutoScalingGroupName']
    def call(action,body):
        response=rpc(endpoint,action,body,account,region)
        assert response.status_code==200,response.text
        return response.json()
    first=call('ReserveEksScaling',request)
    assert len(api.describe_auto_scaling_groups()['AutoScalingGroups'])==1
    # Unsupported launch/refresh changes fail without consulting an absent EC2 owner.
    for operation,arguments in [(api.start_instance_refresh,{}),(api.update_auto_scaling_group,{'VPCZoneIdentifier':'subnet-other'})]:
        with pytest.raises(ClientError) as error:operation(AutoScalingGroupName=name,**arguments)
        assert error.value.response['Error']['Code']=='NotImplemented'
    for operation,arguments in [
        (api.set_desired_capacity,dict(DesiredCapacity=2)),
        (api.update_auto_scaling_group,dict(DefaultCooldown=42)),
        (api.suspend_processes,dict(ScalingProcesses=['Launch'])),
        (api.delete_auto_scaling_group,dict(ForceDelete=True)),
    ]:
        with pytest.raises(ClientError) as error:operation(AutoScalingGroupName=name,**arguments)
        assert error.value.response['Error']['Code']=='ResourceContention'
        assert error.value.response['ResponseMetadata']['HTTPStatusCode']==500
    with pytest.raises(ClientError) as error:
        api.create_or_update_tags(Tags=[dict(ResourceId=name,ResourceType='auto-scaling-group',Key='app',Value='changed')])
    assert error.value.response['Error']['Code']=='ResourceContention'
    process.kill();process.wait(timeout=10);services('autoscaling')
    assert call('ReserveEksScaling',request)==first
    finish=dict(request,result=dict(group=copy.deepcopy(first[0]),internal=first[1]))
    finish['result']['group']['Instances']=[dict(InstanceId='i-worker',InstanceType='t3.small',AvailabilityZone=region+'a',LifecycleState='InService',HealthStatus='Healthy',ProtectedFromScaleIn=False,LaunchTemplate=first[0]['LaunchTemplate'])]
    call('FinishEksScaling',finish)
    api.set_instance_protection(AutoScalingGroupName=name,InstanceIds=['i-worker'],ProtectedFromScaleIn=True)
    api.set_instance_health(InstanceId='i-worker',HealthStatus='Unhealthy')
    api.create_or_update_tags(Tags=[dict(ResourceId=name,ResourceType='auto-scaling-group',Key='app',Value='preserved',PropagateAtLaunch=True)])
    api.suspend_processes(AutoScalingGroupName=name,ScalingProcesses=['Launch'])
    api.update_auto_scaling_group(AutoScalingGroupName=name,DefaultCooldown=42)
    request=dict(request,token=uuid.uuid4().hex,sequence=2)
    second=call('ReserveEksScaling',request)
    assert second[0]['Instances'][0]['ProtectedFromScaleIn'] is True
    assert second[0]['Instances'][0]['HealthStatus']=='Unhealthy'
    assert second[0]['DefaultCooldown']==42
    with pytest.raises(ClientError) as error:api.set_instance_protection(AutoScalingGroupName=name,InstanceIds=['i-worker'],ProtectedFromScaleIn=False)
    assert error.value.response['Error']['Code']=='ResourceContention'
    with pytest.raises(ClientError) as error:api.set_instance_health(InstanceId='i-worker',HealthStatus='Healthy')
    assert error.value.response['Error']['Code']=='ResourceContention'
    assert call('FinishEksScaling',request)==second
    group=api.describe_auto_scaling_groups()['AutoScalingGroups'][0]
    assert group['Tags'][0]['Value']=='preserved' and group['SuspendedProcesses'][0]['ProcessName']=='Launch'
    assert group['Instances'][0]['ProtectedFromScaleIn'] is True
    assert len(api.describe_scaling_activities()['Activities'])==1
    assert records(database,'SELECT count(*) FROM autoscaling_eks_requests')==[(1,)]
    assert not records(database,"SELECT name FROM sqlite_master WHERE name IN ('eks_nodegroups','ec2_resources')")
