import os
import json
import sqlite3

import pytest
from test_ecs import client
from test_ecs_runtime import runtime, docker, wait, SERVER
from test_ecs_network import ec2_client, network, app, configuration, released
from test_ecs_dependencies import container
from test_ecs_discovery import enable_dns
from test_ecs_credentials import api as aws, role, sdk
from test_ecs_dns import lookup, proxies, wait_lookup
from test_route53 import client as route53, change, record

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS')!='1',reason='Requires Docker')


def test_tasks_in_different_subnets_of_one_vpc_can_exchange_http(runtime,emulator):
    process,endpoint,database,owner=runtime
    process.terminate();process.wait(timeout=15);process,_,_=enable_dns(emulator,endpoint)
    api,ec2=client(endpoint),ec2_client(endpoint)
    vpc,subnet,group=network(ec2)
    second=ec2.create_subnet(VpcId=vpc,CidrBlock='10.243.2.0/24',AvailabilityZone='us-east-1b')['Subnet']['SubnetId']
    api.create_cluster(clusterName='app');app(api,taskRoleArn=role(aws(endpoint,'iam')),containerDefinitions=[container('web',SERVER,portMappings=[{'containerPort':8080}])])
    r53=route53(endpoint)
    zone=r53.create_hosted_zone(Name='vpc.internal',CallerReference='vpc',VPC={'VPCRegion':'us-east-1','VPCId':vpc})['HostedZone']['Id']
    tasks=[]
    for selected in (subnet,second):
        task=api.run_task(cluster='app',taskDefinition='app',launchType='FARGATE',networkConfiguration=configuration(selected,group))['tasks'][0]
        tasks.append(wait(api,task['taskArn'],'RUNNING'))
    for index,task in enumerate(tasks):
        address=task['containers'][0]['networkInterfaces'][0]['privateIpv4Address']
        change(r53,zone,('CREATE',record(f'app{index}.vpc.internal',values=(address,))))
    with sqlite3.connect(database) as db:
        networks=[json.loads(db.execute('SELECT internal FROM ecs_tasks WHERE arn=?',[t['taskArn']]).fetchone()[0])['network'] for t in tasks]
    assert len({v['name'] for v in networks})==1 and all(v['vpcBridge'] for v in networks)
    assert len(proxies(owner))==1
    for source,target in (tasks,tasks[::-1]):
        address=target['containers'][0]['networkInterfaces'][0]['privateIpv4Address']
        assert docker('exec',source['containers'][0]['runtimeId'],'python3','-c',f"import urllib.request;print(urllib.request.urlopen('http://{address}:8080',timeout=5).status)").strip()=='200'
    native=[t['containers'][0]['runtimeId'] for t in tasks]
    for index,native_container in enumerate(native):
        assert sdk(native_container)['Arn'].endswith('/'+tasks[index]['taskArn'].rsplit('/',1)[1])
        for target in range(2):
            assert docker('exec',native_container,'python3','-c',f"import urllib.request;print(urllib.request.urlopen('http://app{target}.vpc.internal:8080',timeout=5).status)").strip()=='200'
    process.kill();process.wait(timeout=15);emulator()
    for index,task in enumerate(tasks):assert wait(api,task['taskArn'],'RUNNING')['containers'][0]['runtimeId']==native[index]
    wait_lookup(native[0],'app1.vpc.internal',{networks[1]['privateIp']})
    api.stop_task(cluster='app',task=tasks[0]['taskArn']);wait(api,tasks[0]['taskArn'],'STOPPED')
    # Finishing one subnet must retain the shared network, DNS and role helper.
    assert sdk(native[1])['Arn'].endswith('/'+tasks[1]['taskArn'].rsplit('/',1)[1])
    assert lookup(native[1],'app1.vpc.internal')=={networks[1]['privateIp']}
    assert len(proxies(owner))==1
    api.stop_task(cluster='app',task=tasks[1]['taskArn']);wait(api,tasks[1]['taskArn'],'STOPPED')
    released(ec2,owner,subnet)
    ec2.delete_security_group(GroupId=group)
    for selected in (subnet,second):ec2.delete_subnet(SubnetId=selected)
    ec2.delete_vpc(VpcId=vpc)


def test_upgrade_preserves_subnet_tasks_and_switches_after_the_last_cleanup(runtime,emulator):
    binary=os.environ.get('AWS_MOCK_ECS_SUBNET_BINARY')
    if not binary:pytest.skip('Requires the earlier subnet-network binary')
    process,endpoint,database,owner=runtime
    process.terminate();process.wait(timeout=15)
    host=os.environ.get('AWS_MOCK_TEST_ECS_HOST')
    if not host:pytest.skip('Requires an emulator address reachable from Docker')
    process,_,_=emulator('--dns-bind','127.0.0.1:0','--endpoint',endpoint.replace('127.0.0.1',host),executable=binary)
    api,ec2=client(endpoint),ec2_client(endpoint)
    vpc=ec2.create_vpc(CidrBlock='10.234.0.0/16')['Vpc']['VpcId']
    subnet=ec2.create_subnet(VpcId=vpc,CidrBlock='10.234.1.0/24')['Subnet']['SubnetId']
    group=ec2.create_security_group(VpcId=vpc,GroupName='upgrade',Description='upgrade')['GroupId']
    api.create_cluster(clusterName='app')
    app(api,taskRoleArn=role(aws(endpoint,'iam')),containerDefinitions=[container('web',SERVER,portMappings=[{'containerPort':8080}])])
    r53=route53(endpoint)
    zone=r53.create_hosted_zone(Name='upgrade.internal',CallerReference='upgrade',VPC={'VPCRegion':'us-east-1','VPCId':vpc})['HostedZone']['Id']
    change(r53,zone,('CREATE',record('app.upgrade.internal',values=('192.0.2.84',))))
    def launch():
        task=api.run_task(cluster='app',taskDefinition='app',launchType='FARGATE',networkConfiguration=configuration(subnet,group))['tasks'][0]
        return wait(api,task['taskArn'],'RUNNING')
    first=launch();native=first['containers'][0]['runtimeId']
    assert lookup(native,'app.upgrade.internal')=={'192.0.2.84'}
    identity=sdk(native)['Arn']
    old_helper=proxies(owner)[0]['Name']
    with sqlite3.connect(database) as db:old=json.loads(db.execute('SELECT internal FROM ecs_tasks').fetchone()[0])['network']
    assert not old.get('vpcBridge')
    process.kill();process.wait(timeout=15);emulator()
    assert wait(api,first['taskArn'],'RUNNING')['containers'][0]['runtimeId']==first['containers'][0]['runtimeId']
    wait_lookup(native,'app.upgrade.internal',{'192.0.2.84'})
    assert sdk(native)['Arn']==identity and proxies(owner)[0]['Name']==old_helper
    second=launch()
    with sqlite3.connect(database) as db:
        networks=[json.loads(row[0])['network'] for row in db.execute('SELECT internal FROM ecs_tasks')]
    assert all(v['name']==old['name'] and not v.get('vpcBridge') for v in networks)
    for task in (first,second):api.stop_task(cluster='app',task=task['taskArn'])
    for task in (first,second):wait(api,task['taskArn'],'STOPPED')
    released(ec2,owner,subnet)
    third=launch()
    with sqlite3.connect(database) as db:new=json.loads(db.execute('SELECT internal FROM ecs_tasks WHERE arn=?',[third['taskArn']]).fetchone()[0])['network']
    assert new['vpcBridge'] and new['cidr']=='10.234.0.0/16' and new['name']!=old['name']
    native=third['containers'][0]['runtimeId']
    assert lookup(native,'app.upgrade.internal')=={'192.0.2.84'}
    assert sdk(native)['Arn'].endswith('/'+third['taskArn'].rsplit('/',1)[1])
    api.stop_task(cluster='app',task=third['taskArn']);wait(api,third['taskArn'],'STOPPED');released(ec2,owner,subnet)
