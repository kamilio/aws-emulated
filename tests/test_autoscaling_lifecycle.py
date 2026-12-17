"""SDK lifecycle state machine over seeded EC2 acknowledgements; no VM/compute launch."""
import json
import os
import sqlite3
import time
import uuid

import boto3
import pytest
from botocore.config import Config

from test_autoscaling import client, network, wait_for
from test_autoscaling_schedules import group
from test_instances import ec2_client
from test_launch_templates import error

LAUNCH='autoscaling:EC2_INSTANCE_LAUNCHING'
TERMINATE='autoscaling:EC2_INSTANCE_TERMINATING'


@pytest.fixture
def stack(emulator):
    process,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    api,ec2=client(endpoint),ec2_client(endpoint)
    resources=network(ec2)
    api.create_auto_scaling_group(AutoScalingGroupName='first',MinSize=0,MaxSize=3,DesiredCapacity=0,VPCZoneIdentifier=resources[1],LaunchTemplate={'LaunchTemplateId':resources[2]})
    api.suspend_processes(AutoScalingGroupName='first',ScalingProcesses=['Launch'])
    return process,endpoint,database,api,ec2,resources


def service(endpoint,name):
    return boto3.client(name,endpoint_url=endpoint,region_name='us-east-1',aws_access_key_id='test',aws_secret_access_key='test',config=Config(retries={'max_attempts':0}))


def hooks(api,**kwargs):
    return api.describe_lifecycle_hooks(AutoScalingGroupName='first',**kwargs)['LifecycleHooks']


def put(api,name='launch',transition=LAUNCH,**kwargs):
    return api.put_lifecycle_hook(AutoScalingGroupName='first',LifecycleHookName=name,LifecycleTransition=transition,**kwargs)


def internal(database):
    with sqlite3.connect(database) as db:
        return json.loads(db.execute("SELECT internal FROM autoscaling_groups WHERE name='first'").fetchone()[0])


def seed_launch(stack):
    """Inject a completed EC2 acknowledgement, never invoke RunInstances or QEMU."""
    _,_,database,api,_,resources=stack
    iid='i-'+uuid.uuid4().hex[:17]
    activity=str(uuid.uuid4())
    api.set_desired_capacity(AutoScalingGroupName='first',DesiredCapacity=1)
    template=group(api)['LaunchTemplate']
    with sqlite3.connect(database) as db:
        account,region,raw=db.execute("SELECT account,region,internal FROM autoscaling_groups WHERE name='first'").fetchone()
        instance={'instanceId':iid,'instanceType':'t3.micro','instanceState':{'code':16,'name':'running'},'placement':{'availabilityZone':'us-east-1a'},'subnetId':resources[1],'vpcId':resources[0],'tagSet':[],'blockDeviceMapping':[],'networkInterfaceSet':[]}
        db.execute("INSERT INTO ec2_resources(account,region,kind,id,document) VALUES(?,?,'instance',?,?)",(account,region,iid,json.dumps(instance)))
        private=json.loads(raw)
        private['lastScale']=0
        private['task']={'kind':'launch','id':activity,'instance':iid,'protected':False,'template':template,'subnet':resources[1]}
        db.execute("UPDATE autoscaling_groups SET internal=? WHERE name='first'",(json.dumps(private),))
        document={'ActivityId':activity,'AutoScalingGroupName':'first','Description':'Seeded EC2 launch acknowledgement','Cause':'Native lifecycle test','StatusCode':'InProgress','Progress':0,'Details':'{}','StartTime':'2026-12-01T00:00:00Z'}
        db.execute('INSERT INTO autoscaling_activities(id,account,region,group_name,document) VALUES(?,?,?,?,?)',(activity,account,region,'first',json.dumps(document)))
    wait_for(lambda:group(api)['Instances'],lambda rows:len(rows)==1)
    return iid


def complete(api,hook='launch',result='CONTINUE',**kwargs):
    return api.complete_lifecycle_action(AutoScalingGroupName='first',LifecycleHookName=hook,LifecycleActionResult=result,**kwargs)


def test_definitions_validation_and_restart(stack,emulator):
    process,endpoint,database,api,ec2,resources=stack
    assert set(api.describe_lifecycle_hook_types()['LifecycleHookTypes'])=={LAUNCH,TERMINATE}
    put(api,HeartbeatTimeout=30,DefaultResult='CONTINUE',NotificationMetadata='x'*4000)
    before=hooks(api)[0]
    assert before['GlobalTimeout']==3000 and before['HeartbeatTimeout']==30 and before['DefaultResult']=='CONTINUE'
    api.put_lifecycle_hook(AutoScalingGroupName='first',LifecycleHookName='launch',HeartbeatTimeout=7200)
    updated=hooks(api)[0]
    assert updated['GlobalTimeout']==172800 and updated['LifecycleTransition']==LAUNCH and updated['DefaultResult']=='CONTINUE'
    assert hooks(api,LifecycleHookNames=['missing'])==[]
    error('ValidationError',put,api=api,HeartbeatTimeout=29)
    error('ValidationError',put,api=api,DefaultResult='bad')
    error('NotImplemented',put,api=api,transition='autoscaling:WARM_POOL_LAUNCHING')
    assert hooks(api)[0]==updated
    assert client(endpoint,region='us-west-2').describe_auto_scaling_groups()['AutoScalingGroups']==[]
    error('ValidationError',client(endpoint,key='111111111111').describe_lifecycle_hooks,AutoScalingGroupName='first')
    process.kill();process.wait(timeout=15);emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    assert hooks(api)[0]==updated
    api.delete_lifecycle_hook(AutoScalingGroupName='first',LifecycleHookName='launch')
    assert hooks(api)==[]
    api.create_auto_scaling_group(AutoScalingGroupName='created',MinSize=0,MaxSize=1,DesiredCapacity=0,VPCZoneIdentifier=resources[1],LaunchTemplate={'LaunchTemplateId':resources[2]},LifecycleHookSpecificationList=[{'LifecycleHookName':'initial/hook','LifecycleTransition':LAUNCH,'DefaultResult':'CONTINUE'}])
    assert api.describe_lifecycle_hooks(AutoScalingGroupName='created')['LifecycleHooks'][0]['LifecycleHookName']=='initial/hook'


def messages(sqs,url):
    return sqs.receive_message(QueueUrl=url,MaxNumberOfMessages=10).get('Messages',[])


@pytest.mark.parametrize('termination_result',['CONTINUE','ABANDON'])
def test_seeded_launch_termination_notifications_and_heartbeat(stack,termination_result):
    _,endpoint,database,api,ec2,_=stack
    sqs,sns,events=service(endpoint,'sqs'),service(endpoint,'sns'),service(endpoint,'events')
    queue=sqs.create_queue(QueueName='direct')['QueueUrl']; arn=sqs.get_queue_attributes(QueueUrl=queue,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    event_queue=sqs.create_queue(QueueName='events')['QueueUrl']; event_arn=sqs.get_queue_attributes(QueueUrl=event_queue,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    events.put_rule(Name='lifecycle',EventPattern=json.dumps({'source':['aws.autoscaling']}))
    events.put_targets(Rule='lifecycle',Targets=[{'Id':'queue','Arn':event_arn}])
    role=f"arn:aws:iam::{arn.split(':')[4]}:role/mock-lifecycle"
    put(api,NotificationTargetARN=arn,RoleARN=role,NotificationMetadata='local')
    test=wait_for(lambda:messages(sqs,queue),bool)
    assert json.loads(test[0]['Body'])['Event']=='autoscaling:TEST_NOTIFICATION'
    assert not messages(sqs,event_queue)
    topic=sns.create_topic(Name='terminations')['TopicArn']
    sns.subscribe(TopicArn=topic,Protocol='sqs',Endpoint=arn)
    put(api,'terminate',TERMINATE,NotificationTargetARN=topic,RoleARN=role)
    assert "Event: autoscaling:TEST_NOTIFICATION" in json.loads(wait_for(lambda:messages(sqs,queue),bool)[0]["Body"])["Message"]
    iid=seed_launch(stack)
    assert group(api)['Instances'][0]['LifecycleState']=='Pending:Wait'
    activity=api.describe_scaling_activities(AutoScalingGroupName='first')['Activities'][0]
    assert activity['StatusCode']=='MidLifecycleAction' and 'EndTime' not in activity
    direct=json.loads(wait_for(lambda:messages(sqs,queue),bool)[0]['Body'])
    bridged=json.loads(wait_for(lambda:messages(sqs,event_queue),bool)[0]['Body'])
    assert direct['EC2InstanceId']==iid and direct['NotificationMetadata']=='local'
    assert bridged['detail']['LifecycleActionToken']==direct['LifecycleActionToken']
    token=direct['LifecycleActionToken']
    assert internal(database)['lastScale']==0
    api.put_scaling_policy(AutoScalingGroupName='first',PolicyName='simple',AdjustmentType='ChangeInCapacity',ScalingAdjustment=1)
    error('ScalingActivityInProgress',api.execute_policy,AutoScalingGroupName='first',PolicyName='simple',HonorCooldown=True)
    with sqlite3.connect(database) as db:
        db.execute("UPDATE autoscaling_groups SET internal=json_set(internal,'$.lifecycleActions[0].deadline',?) WHERE name='first'",(int(time.time())+10,))
    api.record_lifecycle_action_heartbeat(AutoScalingGroupName='first',LifecycleHookName='launch',LifecycleActionToken=token)
    assert internal(database)['lifecycleActions'][0]['deadline']>int(time.time())+3000
    error('ValidationError',complete,api=api,InstanceId='i-missing',LifecycleActionToken=token)
    with sqlite3.connect(database) as db:
        db.execute("UPDATE autoscaling_groups SET internal=json_set(internal,'$.lastScale',0) WHERE name='first'")
    complete(api,LifecycleActionToken=token)
    assert internal(database)['lastScale']>=int(time.time())-2
    assert group(api)['Instances'][0]['LifecycleState']=='InService'
    error('ValidationError',complete,api=api,LifecycleActionToken=token)
    api.set_desired_capacity(AutoScalingGroupName='first',DesiredCapacity=0)
    wait_for(lambda:group(api)['Instances'],lambda rows:rows[0]['LifecycleState']=='Terminating:Wait')
    notification=wait_for(lambda:messages(sqs,queue),bool)[0]['Body']
    assert iid in notification
    assert json.loads(wait_for(lambda:messages(sqs,event_queue),bool)[0]['Body'])['detail']['LifecycleTransition']==TERMINATE
    api.record_lifecycle_action_heartbeat(AutoScalingGroupName='first',LifecycleHookName='terminate',InstanceId=iid)
    complete(api,'terminate',result=termination_result,InstanceId=iid)
    wait_for(lambda:group(api)['Instances'],lambda rows:not rows)
    assert ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]['State']['Name']=='terminated'


@pytest.mark.parametrize('result',['CONTINUE','ABANDON'])
def test_seeded_timeout_and_default_result(stack,result):
    _,_,database,api,ec2,_=stack
    put(api,HeartbeatTimeout=30,DefaultResult=result)
    iid=seed_launch(stack)
    assert group(api)['Instances'][0]['LifecycleState']=='Pending:Wait'
    with sqlite3.connect(database) as db:
        db.execute("UPDATE autoscaling_groups SET internal=json_set(internal,'$.lifecycleActions[0].deadline',0) WHERE name='first'")
    if result=='CONTINUE':
        wait_for(lambda:group(api)['Instances'],lambda rows:rows[0]['LifecycleState']=='InService')
    else:
        wait_for(lambda:group(api)['Instances'],lambda rows:not rows)
        assert group(api)['DesiredCapacity']==1
        assert ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]['State']['Name']=='terminated'
    assert internal(database)['lifecycleActions']==[]


def test_seeded_multiple_hooks_delete_abandons_launch_wait(stack):
    _,_,database,api,_,_=stack
    put(api,'first-hook');put(api,'second-hook')
    iid=seed_launch(stack)
    complete(api,'first-hook',InstanceId=iid)
    assert group(api)['Instances'][0]['LifecycleState']=='Pending:Wait'
    api.delete_lifecycle_hook(AutoScalingGroupName='first',LifecycleHookName='second-hook')
    wait_for(lambda:group(api)['Instances'],lambda rows:not rows)
    assert internal(database)['lifecycleActions']==[]


def test_seeded_wait_restart_global_deadline_and_snapshot_configuration(stack,emulator):
    process,_,database,api,_,_=stack
    put(api,HeartbeatTimeout=30,DefaultResult='CONTINUE')
    token=str(uuid.uuid4());iid='i-00000000000000001';now=int(time.time())
    # Persist a wait without any EC2 runtime record: this exercises restart of
    # lifecycle state only, and deliberately cannot boot guest compute.
    with sqlite3.connect(database) as db:
        raw,private=db.execute("SELECT document,internal FROM autoscaling_groups WHERE name='first'").fetchone()
        document=json.loads(raw);private=json.loads(private)
        document['Instances']=[{'InstanceId':iid,'LifecycleState':'Pending:Wait','HealthStatus':'Healthy','ProtectedFromScaleIn':False}]
        private['nextAttempt']=now+3600
        private['lifecycleActions']=[{'token':token,'hook':'launch','instance':iid,'transition':LAUNCH,'heartbeat':30,'deadline':now+10,'globalDeadline':now+20,'default':'CONTINUE','activity':str(uuid.uuid4())}]
        db.execute("UPDATE autoscaling_groups SET document=?,internal=? WHERE name='first'",(json.dumps(document),json.dumps(private)))
    process.kill();process.wait(timeout=15);emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    assert group(api)['Instances'][0]['LifecycleState']=='Pending:Wait'
    put(api,HeartbeatTimeout=7200,DefaultResult='ABANDON')
    api.record_lifecycle_action_heartbeat(AutoScalingGroupName='first',LifecycleHookName='launch',InstanceId=iid)
    action=internal(database)['lifecycleActions'][0]
    assert action['deadline']==now+20 and action['heartbeat']==30 and action['default']=='CONTINUE'
    with sqlite3.connect(database) as db:
        db.execute("UPDATE autoscaling_groups SET internal=json_set(internal,'$.lifecycleActions[0].globalDeadline',0) WHERE name='first'")
    wait_for(lambda:group(api)['Instances'],lambda rows:rows[0]['LifecycleState']=='InService')
    error('ValidationError',api.record_lifecycle_action_heartbeat,AutoScalingGroupName='first',LifecycleHookName='launch',LifecycleActionToken=token)


def test_force_delete_releases_seeded_launch_wait(stack):
    _,_,_,api,_,_=stack
    put(api)
    seed_launch(stack)
    assert group(api)['Instances'][0]['LifecycleState']=='Pending:Wait'
    api.delete_auto_scaling_group(AutoScalingGroupName='first',ForceDelete=True)
    wait_for(lambda:api.describe_auto_scaling_groups(AutoScalingGroupNames=['first'])['AutoScalingGroups'],lambda rows:not rows)


def test_external_termination_cancels_seeded_launch_actions(stack):
    _,_,database,api,ec2,_=stack
    put(api,'first-hook');put(api,'second-hook')
    iid=seed_launch(stack)
    actions=internal(database)['lifecycleActions']
    assert len(actions)==2
    ec2.terminate_instances(InstanceIds=[iid])
    wait_for(lambda:group(api)['Instances'],lambda rows:not rows)
    assert internal(database)['lifecycleActions']==[]
    assert not internal(database).get('lifecycleAbandoned',{}).get(iid)
    for action in actions:
        error('ValidationError',complete,api=api,hook=action['hook'],LifecycleActionToken=action['token'])
    assert api.describe_scaling_activities(AutoScalingGroupName='first')['Activities'][0]['StatusCode']=='Cancelled'
