"""Unrelated tasks progress when one container runtime operation stalls."""
import fcntl
import json
import os
import sys
import time

import pytest

from test_ecs import client, definition


def test_runtime_operations_are_concurrent_and_bounded(emulator, tmp_path):
    engine=tmp_path/'engine'
    engine.write_text(f'''#!{sys.executable}
import fcntl,json,sys,time
from pathlib import Path
root=Path(__file__).parent
if sys.argv[1]!='ps':sys.exit(1)
with (root/'lock').open('a') as lock:
 fcntl.flock(lock,fcntl.LOCK_EX)
 state=json.loads((root/'calls').read_text()) if (root/'calls').exists() else {{'active':0,'maximum':0,'names':[]}}
 state['active']+=1;state['maximum']=max(state['maximum'],state['active']);state['names'].append(sys.argv[-1])
 (root/'calls').write_text(json.dumps(state))
deadline=time.monotonic()+20
while not (root/'release').exists() and time.monotonic()<deadline:time.sleep(.02)
with (root/'lock').open('a') as lock:
 fcntl.flock(lock,fcntl.LOCK_EX)
 state=json.loads((root/'calls').read_text());state['active']-=1;(root/'calls').write_text(json.dumps(state))
sys.exit(1)
''')
    engine.chmod(0o755)
    _,endpoint,_=emulator('--docker',str(engine))
    api=client(endpoint);api.create_cluster(clusterName='app')
    task=definition(api,networkMode='none')
    api.run_task(cluster='app',taskDefinition=task['taskDefinitionArn'],count=10)
    def calls():
        with (tmp_path/'lock').open('a') as lock:
            fcntl.flock(lock,fcntl.LOCK_SH)
            try:return json.loads((tmp_path/'calls').read_text())
            except FileNotFoundError:return {'names':[],'active':0,'maximum':0}
    try:
        deadline=time.monotonic()+8
        while calls()['active']<4 and time.monotonic()<deadline:time.sleep(.02)
        assert calls()['active']==4, calls()
        time.sleep(.2)
        assert len(calls()['names'])==4, calls()
    finally:
        (tmp_path/'release').touch()
    deadline=time.monotonic()+8
    while len(set(calls()['names']))<10 and time.monotonic()<deadline:time.sleep(.02)
    assert len(set(calls()['names']))==10, calls()
    assert calls()['maximum']==4, calls()


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS_NATIVE')!='1',reason='Requires native ECS')
def test_native_parallel_networks_share_helpers_and_release_interfaces(emulator):
    from test_ecs_native import client as aws, until, qmp
    from test_ecs_native_network import podman
    from test_ecs_network import configuration
    _,endpoint,database=emulator('--ecs-native','--docker','/nonexistent/docker',
        '--qemu',os.environ['AWS_MOCK_QEMU'],'--qemu-img',os.environ['AWS_MOCK_QEMU_IMG'],
        '--ecs-image',os.environ['AWS_MOCK_ECS_IMAGE'])
    root=database.with_suffix(database.suffix+'.ecs')
    ecs,ec2,dns=(aws(endpoint,s) for s in ['ecs','ec2','route53'])
    ecs.create_cluster(clusterName='app')
    task=definition(ecs,networkMode='awsvpc',cpu='256',memory='512',requiresCompatibilities=['FARGATE'],
        containerDefinitions=[{'name':'app','image':'docker.io/library/python:3.11-alpine',
        'entryPoint':['python3','-c'],'command':['import time;time.sleep(600)'],'stopTimeout':2}])
    tasks={}
    try:
        for index in range(2):
            vpc=ec2.create_vpc(CidrBlock=f'10.{80+index}.0.0/16')['Vpc']['VpcId']
            subnet=ec2.create_subnet(VpcId=vpc,CidrBlock=f'10.{80+index}.1.0/24')['Subnet']['SubnetId']
            group=ec2.create_security_group(VpcId=vpc,GroupName='app',Description='parallel tasks')['GroupId']
            zone=dns.create_hosted_zone(Name='shared.test',CallerReference=str(index),VPC={'VPCId':vpc,'VPCRegion':'us-east-1'})['HostedZone']['Id']
            address=f'192.0.2.{index+1}'
            dns.change_resource_record_sets(HostedZoneId=zone,ChangeBatch={'Changes':[{'Action':'CREATE','ResourceRecordSet':{
                'Name':'shared.test','Type':'A','TTL':0,'ResourceRecords':[{'Value':address}]}}]})
            result=ecs.run_task(cluster='app',taskDefinition=task['taskDefinitionArn'],count=2,
                launchType='FARGATE',networkConfiguration=configuration(subnet,group,False))
            assert not result.get('failures')
            tasks.update({t['taskArn']:address for t in result['tasks']})
        def running():
            current=ecs.describe_tasks(cluster='app',tasks=list(tasks))['tasks']
            assert all(t['lastStatus']!='STOPPED' for t in current),[(t['lastStatus'],t.get('stoppedReason')) for t in current]
            return current if len(current)==4 and all(t['lastStatus']=='RUNNING' for t in current) else None
        current=until(running,600)
        for t in current:
            assert podman(root,'exec',t['containers'][0]['runtimeId'],'python3','-c',
                "import socket;print(socket.gethostbyname('shared.test'))").strip()==tasks[t['taskArn']]
        for arn in tasks:ecs.stop_task(cluster='app',task=arn)
        until(lambda:all(t['lastStatus']=='STOPPED' for t in ecs.describe_tasks(cluster='app',tasks=list(tasks))['tasks']),240)
        until(lambda:not ec2.describe_network_interfaces()['NetworkInterfaces'],180)
    finally:
        emulator.stop()
        try:qmp(root,'quit')
        except (OSError,ValueError):pass
