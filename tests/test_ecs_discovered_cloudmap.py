"""Real ECS applications discover each other through independent Cloud Map and DNS."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
import subprocess

import pytest
import requests
from botocore.exceptions import ClientError

from test_apigatewayv2_discovery import gateway
from test_autoscaling_discovered_tracking import cw_delay
from test_cloudmap_independent import namespace as dns_namespace, operation
from test_discovered_logs import services, until, events
from test_ecs import definition
from test_ecs_balancers import SERVER, tasks
from test_ecs_credentials import sdk
from test_ecs_dependencies import container
from test_ecs_discovered_credentials import independent
from test_ecs_discovery import dns_address
from test_ecs_network import configuration
from test_ecs_runtime import docker, empty
from test_ecs_services import settled, describe
from test_route53_dns import query, values
from test_scheduler import records, execute
from test_servicediscovery import client as cloud_client, namespace
from test_sns import client

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS')!='1' or not os.environ.get('AWS_MOCK_TEST_ECS_HOST'),reason='Requires native ECS runtime and reachable host address')


@pytest.fixture
def discovered(independent,services,emulator):
    s=independent
    s.ec2_process,ee,s.ec2_database=services('ec2');s.ec2=client(ee,'ec2')
    s.route_process,s.route_endpoint,s.route_database=services('route53','--dns-bind','127.0.0.1:0')
    s.cloud_process,s.cloud_endpoint,s.cloud_database=services('servicediscovery');s.cloud=cloud_client(s.cloud_endpoint)
    s.gateway_process,s.gateway_endpoint,_=services('apigatewayv2')
    def restart(executable=None,discovery=True):
        if s.process.poll() is None:s.process.kill();s.process.wait(timeout=10)
        args=['--endpoint',s.endpoint.replace('127.0.0.1',os.environ['AWS_MOCK_TEST_ECS_HOST']),'--dns-bind','127.0.0.1:0']
        if discovery:args+=['--service-endpoints',str(s.root/'endpoints.json')]
        s.process,_,_=emulator(*args,executable=executable or os.environ['AWS_MOCK_ECS_BINARY'])
    s.restart=restart;s.restart()
    s.vpc=s.ec2.create_vpc(CidrBlock='10.248.0.0/16')['Vpc']['VpcId']
    s.subnets=[s.ec2.create_subnet(VpcId=s.vpc,CidrBlock=f'10.248.{i}.0/24',AvailabilityZone='us-east-1'+zone)['Subnet']['SubnetId'] for i,zone in enumerate(['a','b'],1)]
    s.group=s.ec2.create_security_group(VpcId=s.vpc,GroupName='tasks',Description='tasks')['GroupId']
    s.configuration=configuration(s.subnets[0],s.group)
    app(s)
    return s


def app(s,label='first'):
    return definition(s.api,networkMode='awsvpc',cpu='256',memory='512',requiresCompatibilities=['FARGATE'],taskRoleArn=s.role,
        containerDefinitions=[container('web',"print('independent-cloudmap',flush=True)\n"+SERVER,memory=128,environment=[{'name':'LABEL','value':label}],portMappings=[{'containerPort':8080}],healthCheck={'command':['CMD-SHELL','test ! -f /unhealthy'],'interval':5,'timeout':2,'retries':1})])


def registry(s,kind='SRV',name='api'):
    ns=namespace(s.cloud,'tasks') if kind=='HTTP' else dns_namespace(s.cloud,'tasks.internal','private',Vpc=s.vpc)
    extra={} if kind=='HTTP' else {'DnsConfig':{'DnsRecords':[{'Type':kind,'TTL':5}]}}
    selected=s.cloud.create_service(Name=name,NamespaceId=ns['Id'],HealthCheckCustomConfig={'FailureThreshold':1},**extra)['Service']
    return ns,selected


def request(s,registry,**changes):
    return dict(dict(cluster='app',serviceName='web',taskDefinition='app',desiredCount=1,launchType='FARGATE',networkConfiguration=s.configuration,
        serviceRegistries=[{'registryArn':registry['Arn'],'containerName':'web','containerPort':8080}]),**changes)


def instances(s,registry):return s.cloud.list_instances(ServiceId=registry['Id'])['Instances']


def http(url):
    session=requests.Session();session.trust_env=False
    return session.get(url,timeout=15)


def cleaned(s,registry):
    s.api.delete_service(cluster='app',service='web',force=True);settled(s.api,inactive=True)
    until(lambda:not instances(s,registry) and not records(s.database,'SELECT task FROM ecs_network_requests'),timeout=40)
    assert not s.ec2.describe_network_interfaces()['NetworkInterfaces'];empty(s.owner)


@pytest.mark.parametrize('kind',['HTTP','A','SRV'])
def test_native_dns_gateway_health_identity_restarts_and_cleanup(discovered,services,kind):
    s=discovered;ns,selected=registry(s,kind)
    s.api.create_service(**request(s,selected,desiredCount=2));settled(s.api)
    until(lambda:len(instances(s,selected))==2)
    until(lambda:all(v=='HEALTHY' for v in s.cloud.get_instances_health_status(ServiceId=selected['Id'])['Status'].values()))
    original=tasks(s.api);before={t['taskArn']:t['containers'][0]['runtimeId'] for t in original}
    for arn,native in before.items():assert sdk(native)['Arn'].endswith('/'+arn.rsplit('/',1)[1])
    api,aid,_,link,url=gateway(s.gateway_endpoint,s.subnets,selected['Arn'])
    assert http(url).json()['label']=='first'
    def dns():
        if kind=='HTTP':return True
        host,port=dns_address(s.route_endpoint)
        entries=instances(s,selected)
        expected={v['Attributes']['AWS_INSTANCE_IPV4'] for v in entries} if kind=='A' else {'1 1 8080 '+v['Id']+'.api.tasks.internal.' for v in entries}
        return values(query(host,port,'api.tasks.internal',kind))==expected
    until(dns)
    if kind!='HTTP':
        target='api.tasks.internal' if kind=='A' else original[0]['taskArn'].rsplit('/',1)[1]+'.api.tasks.internal'
        assert docker('exec',next(iter(before.values())),'python3','-c',f"import urllib.request;print(urllib.request.urlopen('http://{target}:8080').status)").strip()=='200'
    s.api.update_service(cluster='app',service='web',healthCheckGracePeriodSeconds=300)
    first=original[0];iid=first['taskArn'].rsplit('/',1)[1];native=first['containers'][0]['runtimeId']
    docker('exec',native,'touch','/unhealthy')
    until(lambda:s.cloud.get_instances_health_status(ServiceId=selected['Id'])['Status'][iid]=='UNHEALTHY',timeout=30)
    assert len(s.cloud.discover_instances(NamespaceName=ns['Name'],ServiceName='api')['Instances'])==1
    assert http(url).json()['label']=='first'
    docker('exec',native,'rm','/unhealthy')
    until(lambda:s.cloud.get_instances_health_status(ServiceId=selected['Id'])['Status'][iid]=='HEALTHY',timeout=30)
    s.restart()
    for name,process in [('servicediscovery',s.cloud_process),('route53',s.route_process),('apigatewayv2',s.gateway_process)]:
        process.kill();process.wait(timeout=10)
        result=services(name,*(['--dns-bind','127.0.0.1:0'] if name=='route53' else []))
        if name=='route53':s.route_endpoint=result[1]
    settled(s.api);assert {t['taskArn']:t['containers'][0]['runtimeId'] for t in tasks(s.api)}==before
    assert http(url).json()['label']=='first';until(dns)
    assert events(s.logs,'/aws/ecs/app')
    assert not records(s.database,"SELECT name FROM sqlite_master WHERE name IN ('discovery_services','route53_zones','ec2_resources')")
    cleaned(s,selected)
    api.delete_api(ApiId=aid);api.delete_vpc_link(VpcLinkId=link)
    s.cloud.delete_service(Id=selected['Id']);operation(s.cloud,s.cloud.delete_namespace(Id=ns['Id']))


def test_validation_and_failed_admission_do_not_register_remote_instances(discovered,services):
    s=discovered;_,selected=registry(s);config=request(s,selected,desiredCount=0)
    execute(s.database,"CREATE TRIGGER fail_service BEFORE INSERT ON ecs_services BEGIN SELECT RAISE(FAIL,'failed service admission'); END")
    with pytest.raises(ClientError):s.api.create_service(**config)
    assert not records(s.cloud_database,'SELECT task FROM discovery_ecs_tasks')
    assert not records(s.database,'SELECT arn FROM ecs_services')
    execute(s.database,'DROP TRIGGER fail_service')
    s.api.create_service(**config);before=describe(s.api);revision=app(s,'changed')
    with cw_delay(s,services,'GetEcsRegistry',service='servicediscovery',first_only=True) as (entered,resume,_):
        with ThreadPoolExecutor(1) as pool:
            pending=pool.submit(s.api.update_service,cluster='app',service='web',desiredCount=2)
            assert entered.wait(10)
            s.api.update_service(cluster='app',service='web',taskDefinition=revision['taskDefinitionArn'])
            resume.set()
            with pytest.raises(ClientError):pending.result(timeout=15)
    assert describe(s.api)['desiredCount']==0 and describe(s.api)['taskDefinition']==revision['taskDefinitionArn']
    assert not instances(s,selected)
    s.cloud_process.kill();s.cloud_process.wait(timeout=10)
    before=describe(s.api)
    with pytest.raises(ClientError):s.api.update_service(cluster='app',service='web',desiredCount=2)
    assert describe(s.api)==before
    s.cloud_process,_,_=services('servicediscovery');cleaned(s,selected)


def test_lost_registration_reply_rollout_and_module_ownership(discovered,services):
    s=discovered;_,selected=registry(s)
    with cw_delay(s,services,'SyncEcsInstance',service='servicediscovery',lose=True,first_only=True) as (entered,resume,calls):
        s.api.create_service(**request(s,selected));assert entered.wait(30)
        assert len(instances(s,selected))==1;resume.set();settled(s.api)
        until(lambda:len(calls)>=2)
    revision=app(s,'second')
    full=os.environ.get('AWS_MOCK_ECS_CLOUDMAP_FULL_BINARY')
    before={t['taskArn']:t['containers'][0]['runtimeId'] for t in tasks(s.api)}
    if full:
        s.restart(executable=full);settled(s.api)
        assert not records(s.database,'SELECT id FROM discovery_services')
        s.restart();settled(s.api)
        assert {t['taskArn']:t['containers'][0]['runtimeId'] for t in tasks(s.api)}==before
    s.api.update_service(cluster='app',service='web',taskDefinition=revision['taskDefinitionArn'],desiredCount=2);settled(s.api)
    until(lambda:len(instances(s,selected))==2)
    assert {v['Id'] for v in instances(s,selected)}=={v['taskArn'].rsplit('/',1)[1] for v in tasks(s.api)}
    cleaned(s,selected)


@pytest.mark.parametrize('destination',['servicediscovery','route53'])
def test_release_outage_retains_workload_and_logs_until_dns_cleanup(discovered,services,destination):
    s=discovered;_,selected=registry(s);s.api.create_service(**request(s,selected));settled(s.api)
    until(lambda:len(instances(s,selected))==1 and not records(s.cloud_database,'SELECT namespace FROM discovery_dns_jobs'))
    task=tasks(s.api)[0];native=task['containers'][0]['runtimeId']
    process=s.cloud_process if destination=='servicediscovery' else s.route_process
    process.kill();process.wait(timeout=10)
    s.api.delete_service(cluster='app',service='web',force=True)
    until(lambda:s.api.describe_tasks(cluster='app',tasks=[task['taskArn']])['tasks'][0]['desiredStatus']=='STOPPED')
    docker('exec',native,'python3','-c',"open('/proc/1/fd/1','w').write('cloudmap-release-pending\\n')")
    until(lambda:any('cloudmap-release-pending' in v['message'] for v in events(s.logs,'/aws/ecs/app')))
    assert s.ec2.describe_network_interfaces()['NetworkInterfaces']
    s.restart()
    assert json.loads(docker('inspect',native))[0]['State']['Running']
    services(destination,*(['--dns-bind','127.0.0.1:0'] if destination=='route53' else []))
    settled(s.api,inactive=True)
    until(lambda:not instances(s,selected) and not records(s.database,'SELECT task FROM ecs_network_requests'),timeout=40)
    empty(s.owner)


@pytest.mark.parametrize('failure',['source-crash','checkpoint'])
def test_release_acknowledgement_failure_never_revives_registration(discovered,services,failure):
    s=discovered;_,selected=registry(s,'HTTP')
    s.api.create_service(**request(s,selected));settled(s.api)
    until(lambda:len(instances(s,selected))==1)
    task=tasks(s.api)[0];arn=task['taskArn'];native=task['containers'][0]['runtimeId']
    if failure=='checkpoint':
        execute(s.database,"CREATE TRIGGER fail_registry_release BEFORE UPDATE ON ecs_tasks WHEN json_extract(new.internal,'$.registryReleased')=1 AND coalesce(json_extract(old.internal,'$.registryReleased'),0)=0 BEGIN SELECT RAISE(FAIL,'failed release checkpoint'); END")
    with cw_delay(s,services,'ReleaseEcsInstance',service='servicediscovery',lose=True,first_only=True) as (entered,resume,calls):
        s.api.delete_service(cluster='app',service='web',force=True);assert entered.wait(30)
        assert not instances(s,selected)
        assert records(s.cloud_database,'SELECT released FROM discovery_ecs_tasks WHERE task=?',[arn])==[(1,)]
        assert json.loads(docker('inspect',native))[0]['State']['Running']
        if failure=='source-crash':
            s.process.kill();s.process.wait(timeout=10);resume.set();s.restart()
        else:
            resume.set();until(lambda:len(calls)>=3)
            assert records(s.database,"SELECT coalesce(json_extract(internal,'$.registryReleased'),0) FROM ecs_tasks WHERE arn=?",[arn])==[(0,)]
            assert json.loads(docker('inspect',native))[0]['State']['Running']
            execute(s.database,'DROP TRIGGER fail_registry_release');s.restart()
    settled(s.api,inactive=True);empty(s.owner)
    assert not instances(s,selected)
    assert records(s.database,"SELECT json_extract(internal,'$.registryReleased') FROM ecs_tasks WHERE arn=?",[arn])==[(1,)]
    until(lambda:not s.ec2.describe_network_interfaces()['NetworkInterfaces'])


def test_manual_instance_replacement_survives_task_stop(discovered):
    s=discovered;_,selected=registry(s,'HTTP')
    s.api.create_service(**request(s,selected));settled(s.api)
    until(lambda:len(instances(s,selected))==1)
    task=tasks(s.api)[0];iid=task['taskArn'].rsplit('/',1)[1]
    replacement={'AWS_INSTANCE_IPV4':'192.0.2.1','AWS_INSTANCE_PORT':'8080','manual':'preserved'}
    s.cloud.register_instance(ServiceId=selected['Id'],InstanceId=iid,Attributes=replacement)
    s.restart();settled(s.api)
    assert instances(s,selected)[0]['Attributes']==replacement
    s.api.delete_service(cluster='app',service='web',force=True);settled(s.api,inactive=True);empty(s.owner)
    assert instances(s,selected)[0]['Attributes']==replacement
    assert not s.ec2.describe_network_interfaces()['NetworkInterfaces']
    s.cloud.deregister_instance(ServiceId=selected['Id'],InstanceId=iid)


def test_legacy_local_registration_survives_upgrade_and_module_removal(independent,services):
    from test_ecs_discovery import setup, registered, cleanup
    s=independent
    legacy=os.environ.get('AWS_MOCK_ECS_CLOUDMAP_LEGACY_BINARY')
    full=os.environ.get('AWS_MOCK_ECS_CLOUDMAP_FULL_BINARY')
    reduced=os.environ.get('AWS_MOCK_ECS_NO_CLOUDMAP_LOGS_BINARY')
    if not all([legacy,full,reduced]):pytest.skip('Set legacy, full and ECS/Logs executables')
    s.restart(executable=legacy)
    state=setup(s.endpoint,count=1);settled(s.api)
    selected=state[-1];cloud=state[2];task=tasks(s.api)[0];native=task['containers'][0]['runtimeId']
    assert registered(cloud,selected)
    assert records(s.database,"SELECT json_extract(internal,'$.registrySource') FROM ecs_services")==[(None,)]
    assert not records(s.database,"SELECT name FROM sqlite_master WHERE name='discovery_ecs_tasks'")
    _,_,remote=services('servicediscovery')
    s.restart(executable=full);settled(s.api)
    assert tasks(s.api)[0]['containers'][0]['runtimeId']==native
    assert registered(cloud,selected)[0]['Id']==task['taskArn'].rsplit('/',1)[1]
    assert not records(remote,'SELECT task FROM discovery_ecs_tasks')
    s.restart(executable=reduced)
    assert tasks(s.api)[0]['containers'][0]['runtimeId']==native
    s.api.delete_service(cluster='app',service='web',force=True);settled(s.api,inactive=True)
    until(lambda:records(s.database,"SELECT json_extract(internal,'$.cleaned') FROM ecs_tasks")==[(1,)])
    empty(s.owner)
    assert not records(s.database,'SELECT task FROM discovery_ecs_instances')
    s.restart(executable=full)
    assert not registered(cloud,selected);cleanup(state,s.owner)


def test_gateway_colocated_with_cloudmap_routes_independent_ecs(discovered):
    s=discovered
    combined=os.environ.get('AWS_MOCK_CLOUDMAP_GATEWAY_BINARY')
    if not combined:pytest.skip('Set AWS_MOCK_CLOUDMAP_GATEWAY_BINARY')
    _,selected=registry(s,'HTTP')
    s.api.create_service(**request(s,selected));settled(s.api)
    until(lambda:len(instances(s,selected))==1)
    s.cloud_process.kill();s.cloud_process.wait(timeout=10)
    with (s.root/'cloudmap-gateway.log').open('w') as log:
        process=subprocess.Popen([combined,'--bind',s.cloud_endpoint.removeprefix('http://'),'--data',str(s.cloud_database),'--service-endpoints',str(s.root/'endpoints.json')],stdout=log,stderr=log)
        try:
            def ready():
                assert process.poll() is None
                try:return http(s.cloud_endpoint+'/health').status_code==200
                except requests.ConnectionError:return False
            until(ready)
            api,aid,_,link,url=gateway(s.cloud_endpoint,s.subnets,selected['Arn'])
            response=http(url);assert response.status_code==200,response.text
            assert response.json()['label']=='first'
            s.restart();settled(s.api)
            response=http(url);assert response.status_code==200,response.text
            assert response.json()['label']=='first'
            cleaned(s,selected)
            api.delete_api(ApiId=aid);api.delete_vpc_link(VpcLinkId=link)
        finally:
            process.terminate();process.wait(timeout=15)
