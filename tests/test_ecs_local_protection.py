"""Task protection governs scale-in of installed Python workers without Docker or VMs."""
import json
import sys

import pytest

from test_ecs_local_balancers import until
from test_elbv2 import network
from test_sns import client


@pytest.mark.parametrize('workflow', [False, True])
def test_native_service_protection_scale_in_explicit_stop_and_replacement(emulator, tmp_path, workflow):
    program = tmp_path / 'worker.py'
    program.write_text('import time\ntime.sleep(600)\n')
    manifest = tmp_path / 'images.json'
    manifest.write_text(json.dumps({'job:local': {
        'entryPoint': [sys.executable, '-u', str(program)],
        'workingDirectory': str(tmp_path),
    }}))
    _, endpoint, _ = emulator('--ecs-local', str(manifest), '--docker', '/nonexistent/docker')
    ecs, ec2 = client(endpoint, 'ecs'), client(endpoint, 'ec2')
    vpc, subnets = network(ec2)
    ecs.create_cluster(clusterName='local')
    definition = ecs.register_task_definition(family='local-protected-worker', networkMode='awsvpc',
        cpu='256', memory='512', requiresCompatibilities=['FARGATE'], containerDefinitions=[{
            'name':'worker', 'image':'job:local', 'essential':True, 'stopTimeout':2,
        }])['taskDefinition']['taskDefinitionArn']
    ecs.create_service(cluster='local', serviceName='workers', desiredCount=2, taskDefinition=definition,
        launchType='FARGATE', networkConfiguration={'awsvpcConfiguration': {
            'subnets':[subnets[0]], 'assignPublicIp':'DISABLED',
        }})

    def running():
        arns = ecs.list_tasks(cluster='local', serviceName='workers')['taskArns']
        if not arns:
            return []
        return sorted(t['taskArn'] for t in ecs.describe_tasks(cluster='local',tasks=arns)['tasks']
            if t['lastStatus']=='RUNNING')

    def stopped(arn):
        return ecs.describe_tasks(cluster='local',tasks=[arn])['tasks'][0]['lastStatus']=='STOPPED'

    original = until(lambda: tasks if len(tasks:=running())==2 else None)
    first, second = original
    if workflow:
        from test_stepfunctions import client as states_client, finished, machine, start

        api = states_client(endpoint)
        params = {'Cluster': 'local', 'Tasks': [first]}
        arn = machine(api, {
            'Protect': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:ecs:updateTaskProtection',
                        'Parameters': {**params, 'ProtectionEnabled': True, 'ExpiresInMinutes': 5},
                        'Next': 'Read'},
            'Read': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:ecs:getTaskProtection',
                     'Parameters': params, 'End': True},
        })['stateMachineArn']
        result = json.loads(finished(api, start(api, arn))['output'])
        assert not result.get('Failures')
        assert result['ProtectedTasks'][0]['TaskArn'] == first
        assert result['ProtectedTasks'][0]['ProtectionEnabled'] is True
    else:
        result = ecs.update_task_protection(cluster='local',tasks=[first],protectionEnabled=True,expiresInMinutes=5)
        assert not result.get('failures')
        assert result['protectedTasks'][0]['taskArn']==first
        assert result['protectedTasks'][0]['protectionEnabled'] is True
    ecs.update_service(cluster='local',service='workers',desiredCount=1)
    until(lambda: running()==[first] and stopped(second))
    protection = ecs.get_task_protection(cluster='local',tasks=[first])
    assert not protection.get('failures')
    assert protection['protectedTasks'][0]['protectionEnabled'] is True

    # Protection prevents scheduler scale-in, while an explicit stop remains effective.
    ecs.stop_task(cluster='local',task=first,reason='native protection regression')
    until(lambda: stopped(first))
    replacement = until(lambda: tasks[0] if len(tasks:=running())==1 and tasks[0] not in original else None)
    service = ecs.describe_services(cluster='local',services=['workers'])['services'][0]
    assert service['desiredCount']==1
    ecs.update_service(cluster='local',service='workers',desiredCount=0)
    until(lambda: not running() and stopped(replacement))
    ecs.delete_service(cluster='local',service='workers')
    until(lambda: ecs.describe_services(cluster='local',services=['workers'])['services'][0]['status']=='INACTIVE')
    ecs.delete_cluster(cluster='local')
    for subnet in subnets:
        ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_vpc(VpcId=vpc)
