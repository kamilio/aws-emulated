"""Scheduler -> Standard workflow -> Docker-free Fargate -> real bounded cleanup."""
import json
import os
import shlex

import pytest

from test_ecs_native import qmp, until
from test_ecs_network import network
from test_scheduler import config
from test_sns import client as service
from test_stepfunctions import client, machine, finished, history
from test_stepfunctions_ecs import statistics

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS_NATIVE') != '1', reason='Requires QEMU and the Debian cloud image')


def test_scheduled_fargate_cleanup_retries_restart_and_completion(emulator):
    process, endpoint, database = emulator('--ecs-native', '--docker', '/nonexistent/workflow-docker',
        '--qemu',os.environ['AWS_MOCK_QEMU'],'--qemu-img',os.environ['AWS_MOCK_QEMU_IMG'],'--ecs-image',os.environ['AWS_MOCK_ECS_IMAGE'])
    ecs,ec2,ddb,scheduler,logs,cw=[service(endpoint,s) for s in ['ecs','ec2','dynamodb','scheduler','logs','cloudwatch']]
    api=client(endpoint)
    root=database.with_name(database.name+'.ecs')
    try:
        ecs.create_cluster(clusterName='cleanup')
        _,subnet,group=network(ec2)
        ddb.create_table(TableName='Cleanup',KeySchema=[{'AttributeName':'id','KeyType':'HASH'}],AttributeDefinitions=[{'AttributeName':'id','AttributeType':'S'}],BillingMode='PAY_PER_REQUEST')
        for key,expiry in [('expired-a',1),('expired-b',2),('keep',200)]:
            ddb.put_item(TableName='Cleanup',Item={'id':{'S':key},'expires':{'N':str(expiry)}})
        definition=ecs.register_task_definition(family='cleanup',networkMode='awsvpc',cpu='256',memory='512',requiresCompatibilities=['FARGATE'],containerDefinitions=[{
            'name':'worker','image':'docker.io/library/alpine:3.21','entryPoint':['sh','-c'],'command':['exit 0'],'stopTimeout':2,
        }])['taskDefinition']['taskDefinitionArn']
        job={'Type':'Task','Resource':'arn:aws:states:::ecs:runTask.sync','TimeoutSeconds':900,
            'Parameters':{'Cluster':'cleanup','TaskDefinition':definition,'LaunchType':'FARGATE',
                'NetworkConfiguration':{'AwsvpcConfiguration':{'Subnets':[subnet],'SecurityGroups':[group],'AssignPublicIp':'ENABLED'}},
                'Overrides':{'ContainerOverrides':[{'Name':'worker','Command.$':'$.command'}]}},
            'Retry':[{'ErrorEquals':['States.TaskFailed'],'IntervalSeconds':1,'MaxAttempts':1}], 'End':True}
        arn=machine(api,{'Batch':{'Type':'Map','MaxConcurrency':2,'Iterator':{'StartAt':'Cleanup','States':{'Cleanup':job}},'End':True}},name='cleanup')['stateMachineArn']
        jobs=[]
        for key in ['expired-a','expired-b']:
            request=json.dumps({'TableName':'Cleanup','Key':{'id':{'S':key}},'ConditionExpression':'attribute_not_exists(id) OR expires <= :cutoff','ExpressionAttributeValues':{':cutoff':{'N':'100'}},'ReturnValues':'ALL_OLD'})
            # Fail after a committed deletion to verify durable retries with idempotent job logic.
            command='result=$(wget -qO- --header="X-Amz-Target: DynamoDB_20120810.DeleteItem" --header="Content-Type: application/x-amz-json-1.0" --post-data='+shlex.quote(request)+' "$AWS_ENDPOINT_URL") || exit 20; echo "$result"; case "$result" in *Attributes*) sleep 20; exit 17;; esac; echo cleanup-complete'
            jobs.append({'command':[command]})
        schedule=config('cleanup',target=arn)
        schedule['Target']['Input']=json.dumps(jobs)
        scheduler.create_schedule(**schedule)
        execution=until(lambda:api.list_executions(stateMachineArn=arn)['executions'],30)[0]['executionArn']
        def running():
            arns=ecs.list_tasks(cluster='cleanup')['taskArns']
            if len(arns)!=2: return None
            tasks=ecs.describe_tasks(cluster='cleanup',tasks=arns)['tasks']
            assert all(v['lastStatus']!='STOPPED' for v in tasks),tasks
            return tasks if all(v['lastStatus']=='RUNNING' for v in tasks) else None
        before=until(running,900)
        ids={v['taskArn']:v['containers'][0]['runtimeId'] for v in before}
        process.kill();process.wait(timeout=15);emulator()
        restored=ecs.describe_tasks(cluster='cleanup',tasks=list(ids))['tasks']
        assert {v['taskArn']:v['containers'][0]['runtimeId'] for v in restored}==ids
        result=finished(api,execution,timeout=180)
        output=json.loads(result['output'])
        assert len(output)==2 and all(v['LastStatus']=='STOPPED' and v['Containers'][0]['ExitCode']==0 for v in output)
        assert ddb.scan(TableName='Cleanup')['Items']==[{'id':{'S':'keep'},'expires':{'N':'200'}}]
        assert len(ecs.list_tasks(cluster='cleanup',desiredStatus='STOPPED')['taskArns'])==4
        assert sum(v['type']=='TaskFailed' for v in history(api,execution))==2
        def completed_logs():
            events=logs.filter_log_events(logGroupName='/aws/ecs/cleanup')['events']
            return sum(v['message']=='cleanup-complete' for v in events)==2
        until(completed_logs,30)
        dimensions=[{'Name':'StateMachineArn','Value':arn}]
        until(lambda:statistics(cw,'AWS/States','ExecutionsSucceeded',dimensions)['Sum']==1,30)
        until(lambda:not ec2.describe_network_interfaces()['NetworkInterfaces'],30)
    finally:
        emulator.stop()
        try:qmp(root,'quit')
        except (OSError,ValueError):pass
