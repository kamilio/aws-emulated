import os
import sqlite3

import pytest

from test_iam_service_linked import client,error,delete
from test_ecs import definition

SCOPE={'ServiceNamespace':'ecs','ScalableDimension':'ecs:service:DesiredCount','ResourceId':'service/app/web'}


def start(emulator):
    process,endpoint,database=emulator('--docker','/usr/bin/false',executable=os.environ.get('AWS_MOCK_APPLICATION_SCALING_BINARY'))
    ecs=client(endpoint,'ecs');ecs.create_cluster(clusterName='app')
    definition(ecs)
    ecs.create_service(cluster='app',serviceName='web',taskDefinition='app',desiredCount=0)
    return process,endpoint,database,ecs,client(endpoint,'application-autoscaling')


def count(ecs):return ecs.describe_services(cluster='app',services=['web'])['services'][0]['desiredCount']


def test_targets_bounds_tags_activities_atomic_updates_and_restart(emulator):
    process,endpoint,database,ecs,api=start(emulator)
    arn=api.register_scalable_target(**SCOPE,MinCapacity=2,MaxCapacity=3,Tags={'team':'local'})['ScalableTargetARN']
    assert count(ecs)==2
    original=api.describe_scalable_targets(ServiceNamespace='ecs',ResourceIds=[SCOPE['ResourceId']],ScalableDimension=SCOPE['ScalableDimension'])['ScalableTargets'][0]
    assert original['ScalableTargetARN']==arn and original['MinCapacity']==2
    assert original['RoleARN'].endswith('/AWSServiceRoleForApplicationAutoScaling_ECSService')
    assert original['SuspendedState']=={'DynamicScalingInSuspended':False,'DynamicScalingOutSuspended':False,'ScheduledScalingSuspended':False}
    assert api.list_tags_for_resource(ResourceARN=arn)['Tags']=={'team':'local'}
    assert api.register_scalable_target(**SCOPE,MinCapacity=2,MaxCapacity=3,Tags={'team':'local'})['ScalableTargetARN']==arn
    error('ValidationException',api.register_scalable_target,**SCOPE,Tags={'team':'wrong'})
    api.tag_resource(ResourceARN=arn,Tags={'team':'updated','delete':'x'});api.untag_resource(ResourceARN=arn,TagKeys=['delete'])
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=1,SuspendedState={'DynamicScalingInSuspended':True})
    assert count(ecs)==1
    activities=api.describe_scaling_activities(**SCOPE)['ScalingActivities']
    assert len(activities)==2 and all(v['StatusCode']=='Successful' for v in activities)
    assert activities[0]['Description']=='Setting desired count to 1.'
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_target BEFORE UPDATE ON application_scaling_targets BEGIN SELECT RAISE(FAIL,'injected scaling target update failure'); END")
    error('InternalError',api.register_scalable_target,**SCOPE,MaxCapacity=0)
    assert count(ecs)==1
    assert api.describe_scaling_activities(**SCOPE)['ScalingActivities']==activities
    assert api.describe_scalable_targets(ServiceNamespace='ecs',ResourceIds=[SCOPE['ResourceId']],ScalableDimension=SCOPE['ScalableDimension'])['ScalableTargets'][0]['MaxCapacity']==1
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_target')
    process.kill();process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_APPLICATION_SCALING_BINARY'))
    target=api.describe_scalable_targets(ServiceNamespace='ecs',ResourceIds=[SCOPE['ResourceId']],ScalableDimension=SCOPE['ScalableDimension'])['ScalableTargets'][0]
    assert target['CreationTime']==original['CreationTime'] and target['ScalableTargetARN']==arn
    assert target['SuspendedState']['DynamicScalingInSuspended'] is True
    assert api.list_tags_for_resource(ResourceARN=arn)['Tags']=={'team':'updated'}
    api.deregister_scalable_target(**SCOPE)
    assert count(ecs)==1 and api.describe_scalable_targets(ServiceNamespace='ecs',ResourceIds=[SCOPE['ResourceId']],ScalableDimension=SCOPE['ScalableDimension'])['ScalableTargets']==[]
    assert api.describe_scaling_activities(**SCOPE)['ScalingActivities']==activities
    error('ObjectNotFoundException',api.list_tags_for_resource,ResourceARN=arn)


def test_scoped_pagination_validation_and_missing_services(emulator):
    _,endpoint,database,ecs,api=start(emulator)
    for name in ['web','other','third']:
        if name!='web':ecs.create_service(cluster='app',serviceName=name,taskDefinition='app',desiredCount=0)
        api.register_scalable_target(**dict(SCOPE,ResourceId='service/app/'+name),MinCapacity=0,MaxCapacity=0)
    page=api.describe_scalable_targets(ServiceNamespace='ecs',MaxResults=1)
    assert len(page['ScalableTargets'])==1
    next_page=api.describe_scalable_targets(ServiceNamespace='ecs',MaxResults=2,NextToken=page['NextToken'])
    assert len(next_page['ScalableTargets'])==2 and 'NextToken' not in next_page
    for other in [client(endpoint,'application-autoscaling',account='111111111111'),client(endpoint,'application-autoscaling',region='eu-west-1')]:
        assert other.describe_scalable_targets(ServiceNamespace='ecs')['ScalableTargets']==[]
        error('InvalidNextTokenException',other.describe_scalable_targets,ServiceNamespace='ecs',NextToken=page['NextToken'])
        error('ObjectNotFoundException',other.deregister_scalable_target,**SCOPE)
    error('InvalidNextTokenException',api.describe_scaling_activities,ServiceNamespace='ecs',NextToken=page['NextToken'])
    error('InvalidNextTokenException',api.describe_scalable_targets,ServiceNamespace='ecs',ResourceIds=['service/app/web'],NextToken=page['NextToken'])
    for change in [{'ResourceId':'service/missing/web'}, {'ScalableDimension':'ecs:wrong'}, {'ServiceNamespace':'rds'}, {'MinCapacity':2,'MaxCapacity':1}, {'MinCapacity':-1}, {'RoleARN':'arn:aws:iam::000000000000:role/ordinary'}]:
        error('ValidationException',api.register_scalable_target,**dict(SCOPE,**change))
    assert len(api.describe_scalable_targets(ServiceNamespace='ecs')['ScalableTargets'])==3
    assert count(ecs)==0
    ecs.delete_service(cluster='app',service='web')
    error('ValidationException',api.register_scalable_target,**SCOPE,MinCapacity=0,MaxCapacity=1)
    api.deregister_scalable_target(**SCOPE)


def test_scaling_service_linked_role_blocks_deletion_until_target_removed(emulator):
    _,endpoint,_,ecs,api=start(emulator)
    iam=client(endpoint)
    if os.environ.get('AWS_MOCK_APPLICATION_SCALING_NO_IAM')=='1':pytest.skip('IAM omitted from this module build')
    arn=api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=0)['ScalableTargetARN']
    role='AWSServiceRoleForApplicationAutoScaling_ECSService'
    policy=iam.list_attached_role_policies(RoleName=role)['AttachedPolicies'][0]
    assert policy['PolicyName']=='AWSApplicationAutoscalingECSServicePolicy'
    _,result=delete(iam,role)
    assert result['Status']=='FAILED' and result['Reason']['RoleUsageList']==[{'Region':'us-east-1','Resources':[arn]}]
    api.deregister_scalable_target(**SCOPE)
    _,result=delete(iam,role);assert result['Status']=='SUCCEEDED'


def test_targets_survive_switching_through_s3_only(emulator):
    import requests
    binary=os.environ.get('AWS_MOCK_S3_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_S3_BINARY for feature removal checks')
    process,endpoint,database,ecs,api=start(emulator)
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=0)
    before=api.describe_scalable_targets(ServiceNamespace='ecs')['ScalableTargets']
    process.kill();process.wait(timeout=15)
    emulator('--endpoint',endpoint,executable=binary)
    assert requests.get(endpoint+'/health',timeout=5).json()['services']=={'s3':'running'}
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM application_scaling_targets').fetchone()[0]==1
    emulator.stop();emulator('--docker','/usr/bin/false',executable=os.environ.get('AWS_MOCK_APPLICATION_SCALING_BINARY'))
    assert api.describe_scalable_targets(ServiceNamespace='ecs')['ScalableTargets']==before
