"""ECS registrations survive independently owned DNS and module removal."""
import json
import os
import sqlite3

import pytest
import requests

from test_cloudmap_independent import namespace, operation, services, until
from test_cloudmap_route53_ownership import binary
from test_ecs import client as ecs_client, definition
from test_ecs_dependencies import container
from test_ecs_discovery import tasks, registered
from test_ecs_network import ec2_client, configuration, released
from test_ecs_runtime import runtime, docker, SERVER
from test_ecs_services import service, settled
from test_route53_dns import query, values
from test_service_discovery import publish
from test_servicediscovery import client

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Requires Docker')


@pytest.mark.parametrize('remove_module',[False,True])
def test_public_dns_registration_health_restart_and_cleanup(runtime,emulator,services,tmp_path,remove_module):
    process,endpoint,database,owner=runtime
    rp,re,_=services('route53','--dns-bind','127.0.0.1:0')
    host,port=requests.get(re+'/health',timeout=5).json()['dns_address'].rsplit(':',1);port=int(port)
    process.terminate();process.wait(timeout=15)
    source=binary('AWS_MOCK_ECS_BINARY')
    advertised=endpoint.replace('127.0.0.1',os.environ['AWS_MOCK_TEST_ECS_HOST'])
    args=('--endpoint',advertised,'--service-endpoints',str(tmp_path/'endpoints.json'))
    process,_,_=emulator(*args,executable=source)
    api,ec2,cloud=ecs_client(endpoint),ec2_client(endpoint),client(endpoint)
    vpc=ec2.create_vpc(CidrBlock='10.239.0.0/16')['Vpc']['VpcId']
    subnet=ec2.create_subnet(VpcId=vpc,CidrBlock='10.239.1.0/24',AvailabilityZone='us-east-1a')['Subnet']['SubnetId']
    group=ec2.create_security_group(VpcId=vpc,GroupName='tasks',Description='tasks')['GroupId']
    ns=namespace(cloud,'public-tasks.test')
    registry=cloud.create_service(Name='api',NamespaceId=ns['Id'],DnsConfig={'DnsRecords':[{'Type':'SRV','TTL':5}]},HealthCheckCustomConfig={'FailureThreshold':1})['Service']
    api.create_cluster(clusterName='app')
    definition(api,networkMode='awsvpc',cpu='256',memory='512',requiresCompatibilities=['FARGATE'],containerDefinitions=[container('web',SERVER,portMappings=[{'containerPort':8080}],healthCheck={'command':['CMD-SHELL','test ! -f /unhealthy'],'interval':5,'timeout':2,'retries':1})])
    service(api,launchType='FARGATE',desiredCount=2,healthCheckGracePeriodSeconds=300,networkConfiguration=configuration(subnet,group),serviceRegistries=[{'registryArn':registry['Arn'],'containerName':'web','containerPort':8080}])
    settled(api)
    original=tasks(api);assert len(original)==2
    def idle():
        with sqlite3.connect(database) as db:
            return db.execute('SELECT count(*) FROM discovery_dns_jobs').fetchone()[0]==0
    until(idle)
    instances=registered(cloud,registry);assert len(instances)==2
    expected={'1 1 8080 '+v['Id']+'.api.public-tasks.test.' for v in instances}
    assert values(query(host,port,'api.public-tasks.test','SRV'))==expected
    for task in original:
        response=json.loads(docker('exec',task['containers'][0]['runtimeId'],'python3','-c',"import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8080').read().decode())"))
        assert response['pid']==1
    revision=cloud.discover_instances_revision(NamespaceName=ns['Name'],ServiceName='api')['InstancesRevision']
    native={t['taskArn']:t['containers'][0]['runtimeId'] for t in original}
    process.kill();process.wait(timeout=15);process,_,_=emulator(*args,executable=source)
    settled(api);until(idle)
    assert {t['taskArn']:t['containers'][0]['runtimeId'] for t in tasks(api)}==native
    assert cloud.discover_instances_revision(NamespaceName=ns['Name'],ServiceName='api')['InstancesRevision']==revision
    unhealthy=original[0]['taskArn'].rsplit('/',1)[1]
    docker('exec',original[0]['containers'][0]['runtimeId'],'touch','/unhealthy')
    until(lambda:cloud.get_instances_health_status(ServiceId=registry['Id'])['Status'][unhealthy]=='UNHEALTHY',timeout=30)
    until(lambda:len(values(query(host,port,'api.public-tasks.test','SRV')))==1)
    assert cloud.discover_instances_revision(NamespaceName=ns['Name'],ServiceName='api')['InstancesRevision']==revision
    # Replacing a scheduler-owned registration explicitly must survive task cleanup.
    until(idle)
    operation(cloud,cloud.register_instance(ServiceId=registry['Id'],InstanceId=unhealthy,Attributes={'AWS_INSTANCE_IPV4':'192.0.2.78','AWS_INSTANCE_PORT':'4444'}))
    publish(tmp_path,{})
    if remove_module:
        process.kill();process.wait(timeout=15)
        process,_,_=emulator(*args,executable=binary('AWS_MOCK_ECS_ONLY_BINARY'))
    api.delete_service(cluster='app',service='web',force=True);settled(api,inactive=True)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT (SELECT count(*) FROM discovery_remote_cleanup)+(SELECT count(*) FROM discovery_dns_jobs)').fetchone()[0]==1
        assert not db.execute("SELECT name FROM sqlite_master WHERE name LIKE 'route53_%'").fetchall()
    if remove_module:
        process.kill();process.wait(timeout=15)
        process,_,_=emulator(*args,executable=source)
    publish(tmp_path,services.endpoints)
    until(lambda:len(registered(cloud,registry))==1);until(idle)
    assert registered(cloud,registry)[0]['Id']==unhealthy
    assert values(query(host,port,'api.public-tasks.test','SRV'))=={'1 1 4444 '+unhealthy+'.api.public-tasks.test.'}
    released(ec2,owner,subnet)
    operation(cloud,cloud.deregister_instance(ServiceId=registry['Id'],InstanceId=unhealthy))
    cloud.delete_service(Id=registry['Id']);operation(cloud,cloud.delete_namespace(Id=ns['Id']))
    api.delete_cluster(cluster='app');ec2.delete_security_group(GroupId=group);ec2.delete_subnet(SubnetId=subnet);ec2.delete_vpc(VpcId=vpc)
    with sqlite3.connect(database) as db:
        assert not db.execute('SELECT * FROM discovery_remote_cleanup').fetchall()
        assert not db.execute('PRAGMA foreign_key_check').fetchall()
