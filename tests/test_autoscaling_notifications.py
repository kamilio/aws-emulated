"""Actual SNS/SQS delivery from ASG transitions; no VM/container launches."""
import json
import sqlite3

from test_autoscaling import client,wait_for
from test_autoscaling_lifecycle import stack,seed_launch,service,put,complete
from test_autoscaling_schedules import group
from test_launch_templates import error
from test_sns import queue,messages

LAUNCH='autoscaling:EC2_INSTANCE_LAUNCH'
LAUNCH_ERROR='autoscaling:EC2_INSTANCE_LAUNCH_ERROR'
TERMINATE='autoscaling:EC2_INSTANCE_TERMINATE'
TERMINATE_ERROR='autoscaling:EC2_INSTANCE_TERMINATE_ERROR'
TEST='autoscaling:TEST_NOTIFICATION'


def destination(endpoint,name='notifications'):
    sns,sqs=service(endpoint,'sns'),service(endpoint,'sqs')
    target=sns.create_topic(Name=name)['TopicArn'];url,arn=queue(sqs,name)
    sns.subscribe(TopicArn=target,Protocol='sqs',Endpoint=arn)
    return target,sqs,url


def receive(sqs,url,event):
    found=[]
    def read():
        for row in messages(sqs,url,wait=1):
            envelope=json.loads(row['Body']);body=json.loads(envelope['Message'])
            if body['Event']==event:found.append(body)
        return found
    return wait_for(read,bool)[0]


def test_notification_configuration_validation_pagination_scope_restart(stack,emulator):
    process,endpoint,_,api,_,_=stack
    target,sqs,url=destination(endpoint)
    assert set(api.describe_auto_scaling_notification_types()['AutoScalingNotificationTypes'])=={LAUNCH,LAUNCH_ERROR,TERMINATE,TERMINATE_ERROR,TEST}
    api.put_notification_configuration(AutoScalingGroupName='first',TopicARN=target,NotificationTypes=[LAUNCH,LAUNCH_ERROR])
    test=receive(sqs,url,TEST);assert test['AutoScalingGroupName']=='first' and test['Service']=='AWS Auto Scaling'
    first=api.describe_notification_configurations(MaxRecords=1)
    assert len(first['NotificationConfigurations'])==1 and first['NextToken']
    second=api.describe_notification_configurations(NextToken=first['NextToken'],MaxRecords=100)
    assert len(second['NotificationConfigurations'])==1 and 'NextToken' not in second
    assert {first['NotificationConfigurations'][0]['NotificationType'],second['NotificationConfigurations'][0]['NotificationType']}=={LAUNCH,LAUNCH_ERROR}
    before=api.describe_notification_configurations()['NotificationConfigurations']
    error('ValidationError',api.put_notification_configuration,AutoScalingGroupName='first',TopicARN=target,NotificationTypes=['invalid'])
    error('ValidationError',api.put_notification_configuration,AutoScalingGroupName='first',TopicARN=target+'.fifo',NotificationTypes=[LAUNCH])
    error('ValidationError',api.describe_notification_configurations,NextToken=first['NextToken'],AutoScalingGroupNames=['first'])
    assert api.describe_notification_configurations()['NotificationConfigurations']==before
    assert client(endpoint,key='111111111111').describe_notification_configurations()['NotificationConfigurations']==[]
    error('ValidationError',client(endpoint,key='111111111111').describe_notification_configurations,NextToken=first['NextToken'])
    assert client(endpoint,region='us-west-2').describe_notification_configurations()['NotificationConfigurations']==[]
    process.kill();process.wait(timeout=10);emulator()
    assert api.describe_notification_configurations()['NotificationConfigurations']==before
    api.put_notification_configuration(AutoScalingGroupName='first',TopicARN=target,NotificationTypes=[TERMINATE])
    assert [row['NotificationType'] for row in api.describe_notification_configurations()['NotificationConfigurations']]==[TERMINATE]
    receive(sqs,url,TEST)
    api.delete_notification_configuration(AutoScalingGroupName='first',TopicARN=target)
    api.delete_notification_configuration(AutoScalingGroupName='first',TopicARN=target)
    assert api.describe_notification_configurations()['NotificationConfigurations']==[]


def test_native_lifecycle_completion_launch_and_termination_delivery(stack):
    _,endpoint,_,api,_,_=stack
    target,sqs,url=destination(endpoint)
    api.put_notification_configuration(AutoScalingGroupName='first',TopicARN=target,NotificationTypes=[LAUNCH,TERMINATE])
    receive(sqs,url,TEST)
    put(api,HeartbeatTimeout=30,DefaultResult='CONTINUE')
    instance=seed_launch(stack)
    assert group(api)['Instances'][0]['LifecycleState']=='Pending:Wait'
    assert messages(sqs,url,wait=1)==[]
    complete(api,InstanceId=instance)
    launched=receive(sqs,url,LAUNCH)
    assert launched['EC2InstanceId']==instance and launched['StatusCode']=='Successful'
    assert launched['ActivityId'] and launched['AutoScalingGroupARN']==group(api)['AutoScalingGroupARN']
    api.set_desired_capacity(AutoScalingGroupName='first',DesiredCapacity=0,HonorCooldown=False)
    terminated=receive(sqs,url,TERMINATE)
    assert terminated['EC2InstanceId']==instance
    wait_for(lambda:group(api)['Instances'],lambda rows:not rows)
    assert messages(sqs,url,wait=1)==[]


def test_real_failed_launch_preparation_notifies_without_compute(stack):
    _,endpoint,_,api,ec2,resources=stack
    target,sqs,url=destination(endpoint)
    api.put_notification_configuration(AutoScalingGroupName='first',TopicARN=target,NotificationTypes=[LAUNCH_ERROR])
    receive(sqs,url,TEST)
    # Remove placement before desired-capacity reconciliation. Failure occurs
    # before RunInstances, so no compute runtime can be invoked.
    ec2.delete_subnet(SubnetId=resources[1])
    api.set_desired_capacity(AutoScalingGroupName='first',DesiredCapacity=1)
    api.resume_processes(AutoScalingGroupName='first',ScalingProcesses=['Launch'])
    failed=receive(sqs,url,LAUNCH_ERROR)
    api.suspend_processes(AutoScalingGroupName='first',ScalingProcesses=['Launch'])
    assert failed['StatusCode']=='Failed' and failed['StatusMessage']
    assert ec2.describe_instances()['Reservations']==[]


def test_outbox_survives_restart_and_group_deletion_then_retries_once(stack,emulator):
    process,endpoint,db,api,_,_=stack
    target,sqs,url=destination(endpoint)
    with sqlite3.connect(db) as connection:
        connection.execute("CREATE TRIGGER notification_outage BEFORE INSERT ON sns_deliveries BEGIN SELECT RAISE(ABORT,'local SNS outage'); END")
    api.put_notification_configuration(AutoScalingGroupName='first',TopicARN=target,NotificationTypes=[LAUNCH])
    def pending():
        with sqlite3.connect(db) as connection:return connection.execute('SELECT attempts,last_error FROM autoscaling_notification_outbox').fetchall()
    wait_for(pending,lambda rows:len(rows)==1 and rows[0][0]>0)
    assert messages(sqs,url,wait=1)==[]
    api.delete_auto_scaling_group(AutoScalingGroupName='first',ForceDelete=True)
    wait_for(lambda:api.describe_auto_scaling_groups()['AutoScalingGroups'],lambda rows:not rows)
    assert api.describe_notification_configurations()['NotificationConfigurations']==[]
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(db) as connection:
        connection.execute('DROP TRIGGER notification_outage');connection.execute('UPDATE autoscaling_notification_outbox SET available=0')
    emulator()
    delivered=receive(sqs,url,TEST);assert delivered['AutoScalingGroupName']=='first'
    wait_for(pending,lambda rows:not rows)
    assert messages(sqs,url,wait=1)==[]
