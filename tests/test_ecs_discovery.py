import json
import os
import sqlite3
import time

import pytest
import requests
from botocore.exceptions import ClientError

from test_ecs import client, definition
from test_ecs_dependencies import container
from test_ecs_runtime import docker, runtime, wait
from test_ecs_network import ec2_client, configuration, released
from test_ecs_services import service, describe, settled
from test_ecs_logs import until, failure
from test_servicediscovery import client as discovery, namespace
from test_route53_dns import query, values


def enable_dns(emulator,endpoint):
    host=os.environ.get('AWS_MOCK_TEST_ECS_HOST')
    if not host:pytest.skip('AWS_MOCK_TEST_ECS_HOST must be reachable from Docker for task DNS')
    return emulator('--dns-bind','127.0.0.1:0','--endpoint',endpoint.replace('127.0.0.1',host))


def setup(endpoint, kind='A', count=0, checked=True):
    api,ec2,cloud=client(endpoint),ec2_client(endpoint),discovery(endpoint)
    vpc=ec2.create_vpc(CidrBlock='10.239.0.0/16')['Vpc']['VpcId']
    subnet=ec2.create_subnet(VpcId=vpc,CidrBlock='10.239.1.0/24',AvailabilityZone='us-east-1a')['Subnet']['SubnetId']
    group=ec2.create_security_group(VpcId=vpc,GroupName='tasks',Description='tasks')['GroupId']
    ns=namespace(cloud,'tasks.internal','DNS_PRIVATE',Vpc=vpc)
    registry=cloud.create_service(Name='api',NamespaceId=ns['Id'],DnsConfig={'DnsRecords':[{'Type':kind,'TTL':5}]},HealthCheckCustomConfig={'FailureThreshold':1})['Service']
    api.create_cluster(clusterName='app')
    check={'healthCheck':{'command':['CMD-SHELL','test ! -f /unhealthy'],'interval':5,'timeout':2,'retries':1}} if checked else {}
    definition(api,networkMode='awsvpc',cpu='256',memory='512',requiresCompatibilities=['FARGATE'],containerDefinitions=[container('web',portMappings=[{'containerPort':8080}],**check)])
    binding={'registryArn':registry['Arn']}
    if kind=='SRV':binding|={'containerName':'web','containerPort':8080}
    service(api,launchType='FARGATE',desiredCount=count,networkConfiguration=configuration(subnet,group),serviceRegistries=[binding])
    return api,ec2,cloud,vpc,subnet,group,ns,registry


def tasks(api):
    ids=api.list_tasks(cluster='app',serviceName='web')['taskArns']
    return api.describe_tasks(cluster='app',tasks=ids)['tasks'] if ids else []


def registered(cloud, registry):return cloud.list_instances(ServiceId=registry['Id'])['Instances']


def dns_address(endpoint):
    address=requests.get(endpoint+'/health',timeout=5).json()['dns_address'];host,port=address.rsplit(':',1)
    return host,int(port)


def cleanup(state,owner):
    api,ec2,cloud,vpc,subnet,group,ns,registry=state
    api.delete_service(cluster='app',service='web',force=True);settled(api,inactive=True)
    until(lambda:not registered(cloud,registry));released(ec2,owner,subnet)
    cloud.delete_service(Id=registry['Id']);cloud.delete_namespace(Id=ns['Id'])
    api.delete_cluster(cluster='app');ec2.delete_security_group(GroupId=group);ec2.delete_subnet(SubnetId=subnet);ec2.delete_vpc(VpcId=vpc)


def test_registry_validation_updates_are_atomic_and_isolated(emulator):
    _,endpoint,_=emulator();state=setup(endpoint,kind='SRV')
    api,ec2,cloud,vpc,subnet,group,ns,registry=state
    before=describe(api)
    for binding in [[],[{'registryArn':registry['Arn'],'containerName':'web'}],[{'registryArn':registry['Arn'],'containerName':'absent','containerPort':8080}],[{'registryArn':registry['Arn'],'port':8080,'containerName':'web','containerPort':8080}],[{'registryArn':registry['Id'],'port':8080}],[{'registryArn':registry['Arn'].replace('000000000000','111111111111'),'port':8080}],[{'registryArn':registry['Arn']}]*2]:
        if not binding:continue
        with pytest.raises(ClientError):api.update_service(cluster='app',service='web',desiredCount=3,serviceRegistries=binding)
        assert describe(api)['desiredCount']==0 and describe(api)['serviceRegistries']==before['serviceRegistries']
    other_vpc=ec2.create_vpc(CidrBlock='10.238.0.0/16')['Vpc']['VpcId']
    other_ns=namespace(cloud,'other.internal','DNS_PRIVATE',Vpc=other_vpc)
    other=cloud.create_service(Name='api',NamespaceId=other_ns['Id'],DnsConfig={'DnsRecords':[{'Type':'A','TTL':5}]})['Service']
    with pytest.raises(ClientError):api.update_service(cluster='app',service='web',serviceRegistries=[{'registryArn':other['Arn']}])
    api.update_service(cluster='app',service='web',serviceRegistries=[{'registryArn':registry['Arn'],'port':9999}])
    assert describe(api)['deployments'][0]['id']!=before['deployments'][0]['id']
    api.update_service(cluster='app',service='web',serviceRegistries=[])
    assert describe(api)['serviceRegistries']==[]


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS')!='1',reason='Requires Docker')
@pytest.mark.parametrize('kind',['A','SRV'])
def test_native_registration_scaling_updates_health_dns_and_restart(runtime,emulator,kind):
    process,endpoint,database,owner=runtime
    # Restart with the same database and native owner, adding the DNS listener.
    process.terminate();process.wait(timeout=15);process,_,_=enable_dns(emulator,endpoint)
    state=setup(endpoint,kind=kind,count=2);api,_,cloud,_,_,_,ns,registry=state
    settled(api);original=tasks(api);assert len(original)==2
    items=registered(cloud,registry);assert {v['Id'] for v in items}=={t['taskArn'].rsplit('/',1)[1] for t in original}
    for task in original:
        instance=next(v for v in items if v['Id']==task['taskArn'].rsplit('/',1)[1]);attrs=instance['Attributes']
        assert attrs['AWS_INSTANCE_IPV4']==task['containers'][0]['networkInterfaces'][0]['privateIpv4Address']
        assert attrs['AVAILABILITY_ZONE']=='us-east-1a' and attrs['REGION']=='us-east-1'
        assert attrs['ECS_SERVICE_NAME']=='web' and attrs['ECS_CLUSTER_NAME']=='app' and attrs['ECS_TASK_DEFINITION_FAMILY']=='app'
        if kind=='SRV':assert attrs['AWS_INSTANCE_PORT']=='8080'
    host,port=dns_address(endpoint);answer=values(query(host,port,'api.tasks.internal',kind))
    if kind=='A':assert answer=={v['Attributes']['AWS_INSTANCE_IPV4'] for v in items}
    else:assert answer=={'1 1 8080 '+v['Id']+'.api.tasks.internal.' for v in items}
    rev=cloud.discover_instances_revision(NamespaceName=ns['Name'],ServiceName='api')['InstancesRevision']
    native={t['taskArn']:t['containers'][0]['runtimeId'] for t in original}
    process.kill();process.wait(timeout=15);process,_,_=emulator();settled(api)
    assert {t['taskArn']:t['containers'][0]['runtimeId'] for t in tasks(api)}==native
    assert cloud.discover_instances_revision(NamespaceName=ns['Name'],ServiceName='api')['InstancesRevision']==rev
    # Grace prevents replacement long enough to inspect published custom health.
    api.update_service(cluster='app',service='web',healthCheckGracePeriodSeconds=300)
    unhealthy=original[0]['taskArn'].rsplit('/',1)[1];docker('exec',original[0]['containers'][0]['runtimeId'],'touch','/unhealthy')
    until(lambda:cloud.get_instances_health_status(ServiceId=registry['Id'])['Status'][unhealthy]=='UNHEALTHY',timeout=30)
    assert cloud.discover_instances_revision(NamespaceName=ns['Name'],ServiceName='api')['InstancesRevision']==rev
    assert len(cloud.discover_instances(NamespaceName=ns['Name'],ServiceName='api')['Instances'])==1
    host,port=dns_address(endpoint);assert len(values(query(host,port,'api.tasks.internal',kind)))==1
    docker('exec',original[0]['containers'][0]['runtimeId'],'rm','/unhealthy')
    until(lambda:cloud.get_instances_health_status(ServiceId=registry['Id'])['Status'][unhealthy]=='HEALTHY',timeout=30)
    api.update_service(cluster='app',service='web',desiredCount=1);settled(api)
    assert len(registered(cloud,registry))==1
    if kind=='SRV':
        api.update_service(cluster='app',service='web',serviceRegistries=[{'registryArn':registry['Arn'],'port':9090}]);settled(api)
        assert registered(cloud,registry)[0]['Attributes']['AWS_INSTANCE_PORT']=='9090'
        assert values(query(host,port,'api.tasks.internal','SRV'))=={'1 1 9090 '+registered(cloud,registry)[0]['Id']+'.api.tasks.internal.'}
    api.update_service(cluster='app',service='web',serviceRegistries=[]);settled(api)
    assert registered(cloud,registry)==[]
    cleanup(state,owner)
    with sqlite3.connect(database) as db:assert db.execute('PRAGMA foreign_key_check').fetchall()==[]


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS')!='1',reason='Requires Docker')
def test_registration_failure_replays_native_task_and_never_takes_manual_ownership(runtime,emulator):
    process,endpoint,database,owner=runtime
    state=setup(endpoint,count=0);api,_,cloud,_,_,_,ns,registry=state
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_ecs_registration BEFORE INSERT ON discovery_ecs_instances BEGIN SELECT RAISE(ABORT,'injected ECS discovery registration failure'); END")
    api.update_service(cluster='app',service='web',desiredCount=1)
    failure(database,'injected ECS discovery registration failure')
    assert registered(cloud,registry)==[]
    with sqlite3.connect(database) as db:
        rows=db.execute('SELECT document,internal FROM ecs_tasks').fetchall();assert len(rows)==1
        task,internal=map(json.loads,rows[0]);native=json.loads(docker('inspect',internal['names'][0]))[0]['Id']
        db.execute('DROP TRIGGER reject_ecs_registration')
    process.kill();process.wait(timeout=15);emulator();settled(api)
    restored,=tasks(api);assert restored['taskArn']==task['taskArn'] and restored['containers'][0]['runtimeId']==native
    instance,=registered(cloud,registry);assert instance['Id']==task['taskArn'].rsplit('/',1)[1]
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_ecs_deregistration BEFORE DELETE ON discovery_instances BEGIN SELECT RAISE(ABORT,'injected ECS discovery cleanup failure'); END")
    with pytest.raises(ClientError):api.stop_task(cluster='app',task=task['taskArn'])
    assert registered(cloud,registry)==[instance]
    assert api.describe_tasks(cluster='app',tasks=[task['taskArn']])['tasks'][0]['desiredStatus']=='RUNNING'
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_ecs_deregistration')
    # Ordinary RunTask labels cannot acquire scheduler ownership or register instances.
    standalone=api.run_task(cluster='app',taskDefinition='app',launchType='FARGATE',networkConfiguration=configuration(state[4],state[5]),group='service:web',startedBy=describe(api)['deployments'][0]['id'])['tasks'][0]
    wait(api,standalone['taskArn'],'RUNNING');assert len(registered(cloud,registry))==1
    api.stop_task(cluster='app',task=standalone['taskArn']);wait(api,standalone['taskArn'],'STOPPED')
    # An explicit API replacement relinquishes ECS ownership; stopping cannot erase it.
    cloud.register_instance(ServiceId=registry['Id'],InstanceId=instance['Id'],Attributes={'AWS_INSTANCE_IPV4':'192.0.2.91','manual':'true'})
    failure(database,'Cloud Map instance is owned by another registration')
    api.update_service(cluster='app',service='web',desiredCount=0);settled(api)
    assert registered(cloud,registry)[0]['Attributes']=={'AWS_INSTANCE_IPV4':'192.0.2.91','manual':'true'}
    cloud.deregister_instance(ServiceId=registry['Id'],InstanceId=instance['Id'])
    cleanup(state,owner)


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS')!='1',reason='Requires Docker')
def test_missing_cloud_map_module_preserves_tasks_but_still_cleans_owned_dns(runtime,emulator):
    binary=os.environ.get('AWS_MOCK_ECS_NO_DISCOVERY_BINARY')
    if not binary:pytest.skip('An ECS build without Cloud Map is required')
    process,endpoint,database,owner=runtime
    process.terminate();process.wait(timeout=15);process,_,_=enable_dns(emulator,endpoint)
    state=setup(endpoint,kind='SRV',count=1);api,_,cloud,_,_,_,ns,registry=state
    settled(api);task,=tasks(api)
    cloud.register_instance(ServiceId=registry['Id'],InstanceId='external',Attributes={'AWS_INSTANCE_IPV4':'192.0.2.78','AWS_INSTANCE_PORT':'4444'})
    process.kill();process.wait(timeout=15);process,_,_=emulator(executable=binary)
    host,port=dns_address(endpoint)
    assert len(values(query(host,port,'api.tasks.internal','SRV')))==2
    assert task['containers'][0]['runtimeId']==tasks(api)[0]['containers'][0]['runtimeId']
    with pytest.raises(ClientError):api.update_service(cluster='app',service='web',desiredCount=2)
    api.delete_service(cluster='app',service='web',force=True);settled(api,inactive=True)
    assert values(query(host,port,'api.tasks.internal','SRV'))=={'1 1 4444 external.api.tasks.internal.'}
    assert values(query(host,port,task['taskArn'].rsplit('/',1)[1]+'.api.tasks.internal'))==set()
    process.terminate();process.wait(timeout=15);emulator()
    assert [v['Id'] for v in registered(cloud,registry)]==['external']
    cloud.deregister_instance(ServiceId=registry['Id'],InstanceId='external');cleanup(state,owner)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM discovery_ecs_instances').fetchone()[0]==0
        assert db.execute('PRAGMA foreign_key_check').fetchall()==[]
