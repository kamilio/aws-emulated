"""ECS services register, serve and drain targets through independent ELB and EC2."""
from concurrent.futures import ThreadPoolExecutor
import json
import os

import pytest
import requests
from botocore.exceptions import ClientError

from test_autoscaling_discovered_tracking import cw_delay
from test_discovered_logs import services, until, events
from test_ecs import definition
from test_ecs_dependencies import container
from test_ecs_discovered_credentials import independent, released
from test_ecs_balancers import SERVER, tasks, health
from test_ecs_credentials import sdk
from test_ecs_network import configuration
from test_ecs_runtime import docker, empty, wait
from test_ecs_services import settled, describe
from test_elbv2 import free_port
from test_scheduler import records, execute
from test_sns import client

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS')!='1' or not os.environ.get('AWS_MOCK_TEST_ECS_HOST'),reason='Requires native ECS runtime and reachable host address')


@pytest.fixture
def balanced(independent,services):
    s=independent;s.ec2_process,ee,s.ec2_database=services('ec2');s.ec2=client(ee,'ec2')
    s.elb_process,s.elb_endpoint,s.elb_database=services('elasticloadbalancing');s.elb=client(s.elb_endpoint,'elbv2')
    s.vpc=s.ec2.create_vpc(CidrBlock='10.244.0.0/16')['Vpc']['VpcId']
    s.subnets=[s.ec2.create_subnet(VpcId=s.vpc,CidrBlock=f'10.244.{i}.0/24',AvailabilityZone='us-east-1'+zone)['Subnet']['SubnetId'] for i,zone in enumerate(['a','b'],1)]
    s.group=s.ec2.create_security_group(VpcId=s.vpc,GroupName='tasks',Description='tasks')['GroupId']
    s.configuration=configuration(s.subnets[0],s.group)
    app(s)
    return s


def app(s,label='first'):
    return definition(s.api,networkMode='awsvpc',cpu='256',memory='512',requiresCompatibilities=['FARGATE'],taskRoleArn=s.role,
        containerDefinitions=[container('web',"print('independent-balancer',flush=True)\n"+SERVER,memory=128,
            environment=[{'name':'LABEL','value':label}],portMappings=[{'containerPort':8080}])])


def target(s,name='tasks',network=False,drain=2):
    lb=s.elb.create_load_balancer(Name=name,Subnets=s.subnets,Type='network' if network else 'application')['LoadBalancers'][0]
    group=s.elb.create_target_group(Name=name,Protocol='TCP' if network else 'HTTP',Port=80,VpcId=s.vpc,TargetType='ip',
        HealthCheckProtocol='HTTP',HealthCheckPath='/health',HealthCheckIntervalSeconds=5,HealthCheckTimeoutSeconds=4,HealthyThresholdCount=2,UnhealthyThresholdCount=2)['TargetGroups'][0]['TargetGroupArn']
    s.elb.modify_target_group_attributes(TargetGroupArn=group,Attributes=[{'Key':'deregistration_delay.timeout_seconds','Value':str(drain)}])
    port=free_port()
    listener=s.elb.create_listener(LoadBalancerArn=lb['LoadBalancerArn'],Protocol='TCP' if network else 'HTTP',Port=port,DefaultActions=[{'Type':'forward','TargetGroupArn':group}])['Listeners'][0]['ListenerArn']
    return group,listener,f'http://{lb["DNSName"]}:{port}'


def request(s,group,**changes):
    return dict(dict(cluster='app',serviceName='web',taskDefinition='app',desiredCount=1,launchType='FARGATE',networkConfiguration=s.configuration,
        loadBalancers=[{'targetGroupArn':group,'containerName':'web','containerPort':8080}]),**changes)


def http(url):
    session=requests.Session();session.trust_env=False
    return session.get(url,timeout=15)


def cleaned(s):
    s.api.delete_service(cluster='app',service='web',force=True);settled(s.api,inactive=True)
    until(lambda:not records(s.database,'SELECT token FROM ecs_balancer_requests') and not records(s.database,'SELECT task FROM ecs_network_requests'),timeout=40)
    assert not s.ec2.describe_network_interfaces()['NetworkInterfaces']
    released(s,[v[0] for v in records(s.database,'SELECT arn FROM ecs_tasks')]);empty(s.owner)


@pytest.mark.parametrize('network',[False,True])
def test_real_traffic_identity_independent_restarts_and_cleanup(balanced,services,network):
    s=balanced;group,listener,url=target(s,network=network)
    s.api.create_service(**request(s,group,desiredCount=2));settled(s.api)
    before={v['taskArn']:v['containers'][0]['runtimeId'] for v in tasks(s.api)}
    assert len(before)==2 and http(url).json()['label']=='first'
    for arn,native in before.items():assert sdk(native)['Arn'].endswith('/'+arn.rsplit('/',1)[1])
    assert all(v['TargetHealth']['State']=='healthy' and v['Target']['Port']==8080 for v in health(s.elb,group))
    assert {v['Target']['Id'] for v in health(s.elb,group)}=={v['containers'][0]['networkInterfaces'][0]['privateIpv4Address'] for v in tasks(s.api)}
    assert events(s.logs,'/aws/ecs/app')
    s.restart();s.elb_process.kill();s.elb_process.wait(timeout=10);s.elb_process,_,_=services('elasticloadbalancing')
    settled(s.api);assert {v['taskArn']:v['containers'][0]['runtimeId'] for v in tasks(s.api)}==before
    assert http(url).json()['label']=='first'
    s.ec2_process.kill();s.ec2_process.wait(timeout=10)
    assert http(url).json()['label']=='first'  # Task-owned forwarding needs no EC2 round trip.
    s.ec2_process,_,_=services('ec2')
    assert not records(s.database,"SELECT name FROM sqlite_master WHERE name IN ('elbv2_resources','ec2_resources')")
    assert not records(s.elb_database,"SELECT name FROM sqlite_master WHERE name IN ('ecs_tasks','ec2_resources')")
    cleaned(s);assert not health(s.elb,group)
    s.elb.delete_listener(ListenerArn=listener);s.elb.delete_target_group(TargetGroupArn=group)


@pytest.mark.parametrize('failure',['source-write','lost-reply','source-crash'])
def test_failed_service_admission_releases_target_references(balanced,services,failure):
    s=balanced;group,_,_=target(s)
    if failure=='source-write':execute(s.database,"CREATE TRIGGER fail_service BEFORE INSERT ON ecs_services BEGIN SELECT RAISE(FAIL,'failed service checkpoint'); END")
    with cw_delay(s,services,'AcquireEcsTargets',service='elasticloadbalancing',first_only=True,lose=failure=='lost-reply') as (entered,resume,_):
        with ThreadPoolExecutor(1) as pool:
            pending=pool.submit(s.api.create_service,**request(s,group,desiredCount=0))
            assert entered.wait(10)
            s.api.create_cluster(clusterName='unrelated')
            if failure=='source-crash':s.process.kill();s.process.wait(timeout=10)
            resume.set()
            with pytest.raises(Exception):pending.result(timeout=15)
        if failure=='source-crash':s.restart()
        until(lambda:not records(s.database,'SELECT token FROM ecs_balancer_requests'))
    assert not records(s.database,'SELECT arn FROM ecs_services')
    assert not records(s.elb_database,'SELECT token FROM elbv2_ecs_references WHERE released=0')
    if failure=='source-write':execute(s.database,'DROP TRIGGER fail_service')
    s.api.create_service(**request(s,group,desiredCount=0));settled(s.api);cleaned(s)


def test_concurrent_create_replay_holds_one_reference_and_validation_failure_is_atomic(balanced,services):
    s=balanced;group,_,_=target(s);config=request(s,group,desiredCount=0,clientToken='same')
    with cw_delay(s,services,'AcquireEcsTargets',service='elasticloadbalancing',first_only=True) as (entered,resume,calls):
        with ThreadPoolExecutor(2) as pool:
            first=pool.submit(s.api.create_service,**config);assert entered.wait(10)
            second=pool.submit(s.api.create_service,**config);resume.set()
            assert first.result(timeout=15)['service']['serviceArn']==second.result(timeout=15)['service']['serviceArn']
        assert len(calls)==1
    assert records(s.elb_database,'SELECT count(*) FROM elbv2_ecs_references WHERE released=0')==[(1,)]
    before=describe(s.api)
    with pytest.raises(ClientError):s.api.update_service(cluster='app',service='web',loadBalancers=[{'targetGroupArn':group,'containerName':'missing','containerPort':8080}])
    assert describe(s.api)['loadBalancers']==before['loadBalancers']
    cleaned(s)


def test_target_registration_lost_reply_and_source_module_changes(balanced,services):
    s=balanced;group,_,url=target(s)
    with cw_delay(s,services,'RegisterEcsTaskTargets',service='elasticloadbalancing',first_only=True,lose=True) as (entered,resume,calls):
        s.api.create_service(**request(s,group));assert entered.wait(25)
        assert len(health(s.elb,group))==1
        s.api.tag_resource(resourceArn=describe(s.api)['serviceArn'],tags=[{'key':'concurrent','value':'kept'}])
        resume.set();settled(s.api)
        assert len(calls)>=2 and len(health(s.elb,group))==1
    full=os.environ.get('AWS_MOCK_ECS_ELBV2_FULL_BINARY')
    if full:
        before={v['taskArn']:v['containers'][0]['runtimeId'] for v in tasks(s.api)}
        s.restart(executable=full);settled(s.api)
        assert http(url).json()['label']=='first'
        assert not records(s.database,'SELECT arn FROM elbv2_resources')
        s.restart();settled(s.api);assert {v['taskArn']:v['containers'][0]['runtimeId'] for v in tasks(s.api)}==before
    cleaned(s)


def test_binding_rollout_releases_old_group_only_after_tasks_drain(balanced):
    s=balanced;first,old_listener,old_url=target(s,drain=3);second,_,new_url=target(s,'replacement')
    s.api.create_service(**request(s,first));settled(s.api)
    assert http(old_url).json()['label']=='first'
    app(s,'second')
    s.api.update_service(cluster='app',service='web',taskDefinition='app',loadBalancers=[{'targetGroupArn':second,'containerName':'web','containerPort':8080}])
    settled(s.api)
    assert http(new_url).json()['label']=='second'
    until(lambda:not health(s.elb,first) and records(s.database,'SELECT count(*) FROM ecs_balancer_requests')==[(1,)])
    s.elb.delete_listener(ListenerArn=old_listener);s.elb.delete_target_group(TargetGroupArn=first)
    cleaned(s)


def test_owner_outage_keeps_draining_workloads_and_collects_logs(balanced,services):
    s=balanced;group,_,_=target(s);s.api.create_service(**request(s,group));settled(s.api)
    task=tasks(s.api)[0];native=task['containers'][0]['runtimeId']
    s.elb_process.kill();s.elb_process.wait(timeout=10)
    s.api.delete_service(cluster='app',service='web',force=True)
    until(lambda:s.api.describe_tasks(cluster='app',tasks=[task['taskArn']])['tasks'][0]['desiredStatus']=='STOPPED')
    docker('exec',native,'python3','-c',"open('/proc/1/fd/1','w').write('draining-without-elb\\n')")
    until(lambda:any('draining-without-elb' in e['message'] for e in events(s.logs,'/aws/ecs/app')))
    assert s.ec2.describe_network_interfaces()['NetworkInterfaces']
    s.elb_process,_,_=services('elasticloadbalancing');settled(s.api,inactive=True)
    until(lambda:not records(s.database,'SELECT token FROM ecs_balancer_requests') and not s.ec2.describe_network_interfaces()['NetworkInterfaces'])
    empty(s.owner)


@pytest.mark.parametrize('failure',['lost-task-reply','lost-reference-reply','source-crash','source-checkpoint'])
def test_release_recovery_preserves_workload_until_acknowledged(balanced,services,failure):
    s=balanced;group,_,_=target(s,drain=0);s.api.create_service(**request(s,group));settled(s.api)
    task=tasks(s.api)[0];native=task['containers'][0]['runtimeId']
    if failure=='source-checkpoint':
        execute(s.database,"CREATE TRIGGER fail_release BEFORE UPDATE OF internal ON ecs_tasks WHEN json_extract(NEW.internal,'$.balancerReleased')=1 AND coalesce(json_extract(OLD.internal,'$.balancerReleased'),0)=0 BEGIN SELECT RAISE(FAIL,'failed release checkpoint'); END")
    operation='ReleaseEcsTargets' if failure=='lost-reference-reply' else 'ReleaseEcsTaskTargets'
    with cw_delay(s,services,operation,service='elasticloadbalancing',first_only=True,lose=failure.startswith('lost-')) as (entered,resume,calls):
        s.api.delete_service(cluster='app',service='web',force=True);assert entered.wait(30)
        assert not health(s.elb,group)
        if operation=='ReleaseEcsTaskTargets':
            assert json.loads(docker('inspect',native))[0]['State']['Running']
            assert s.ec2.describe_network_interfaces()['NetworkInterfaces']
        if failure=='source-crash':s.process.kill();s.process.wait(timeout=10)
        resume.set()
        if failure=='source-checkpoint':
            until(lambda:len(calls)>=2)
            assert json.loads(docker('inspect',native))[0]['State']['Running']
            s.process.kill();s.process.wait(timeout=10);execute(s.database,'DROP TRIGGER fail_release')
        if failure in ['source-crash','source-checkpoint']:s.restart()
        settled(s.api,inactive=True)
        until(lambda:not records(s.database,'SELECT token FROM ecs_balancer_requests') and not records(s.database,'SELECT task FROM ecs_network_requests'),timeout=40)
        assert len(calls)>=2
    assert not records(s.elb_database,'SELECT task FROM elbv2_ecs_tasks WHERE released=0')
    assert not records(s.elb_database,'SELECT token FROM elbv2_ecs_references WHERE released=0')
    assert not s.ec2.describe_network_interfaces()['NetworkInterfaces'];empty(s.owner)


def test_remote_health_replaces_failed_task_and_drains_inflight_request(balanced):
    s=balanced;group,_,url=target(s,drain=5);s.api.create_service(**request(s,group));settled(s.api)
    original=tasks(s.api)[0]
    docker('exec',original['containers'][0]['runtimeId'],'touch','/unhealthy')
    until(lambda:any(v['TargetHealth']['State']=='unhealthy' for v in health(s.elb,group)),timeout=30)
    until(lambda:any(v['taskArn']!=original['taskArn'] for v in tasks(s.api)),timeout=30)
    settled(s.api)
    assert wait(s.api,original['taskArn'],'STOPPED')['stoppedReason']=='Task failed load balancer health checks'
    replacement,=tasks(s.api);native=replacement['containers'][0]['runtimeId']
    with ThreadPoolExecutor(1) as pool:
        response=pool.submit(http,url+'/slow')
        until(lambda:docker('exec',native,'sh','-c','test -f /request-started && echo ready || true').strip()=='ready')
        s.api.update_service(cluster='app',service='web',desiredCount=0)
        until(lambda:any(v['TargetHealth']['State']=='draining' for v in health(s.elb,group)))
        assert json.loads(docker('inspect',native))[0]['State']['Running']
        assert response.result(timeout=15).status_code==200
    settled(s.api);assert not health(s.elb,group);cleaned(s)


def test_legacy_local_targets_survive_upgrade_and_module_removal(independent,services):
    from test_ecs_balancers import setup, cleanup
    s=independent
    legacy=os.environ.get('AWS_MOCK_ECS_ELBV2_LEGACY_BINARY')
    full=os.environ.get('AWS_MOCK_ECS_ELBV2_FULL_BINARY')
    reduced=os.environ.get('AWS_MOCK_ECS_NO_ELBV2_LOGS_BINARY')
    if not all([legacy,full,reduced]):pytest.skip('Set legacy, full and ECS/Logs executables')
    s.process.kill();s.process.wait(timeout=10)
    execute(s.database,'DROP TABLE ecs_balancer_requests')
    s.restart(executable=legacy)
    state=setup(s.endpoint);settled(s.api)
    original,=tasks(s.api);native=original['containers'][0]['runtimeId']
    assert records(s.database,"SELECT json_extract(internal,'$.balancerSource') FROM ecs_services")==[(None,)]
    assert not records(s.database,"SELECT name FROM sqlite_master WHERE name='ecs_balancer_requests'")
    _,_,remote=services('elasticloadbalancing')
    s.restart(executable=full);settled(s.api)
    assert http(state[-2]).json()['label']=='first'
    assert tasks(s.api)[0]['containers'][0]['runtimeId']==native
    assert not records(remote,'SELECT token FROM elbv2_ecs_references')
    s.restart(executable=reduced)
    assert tasks(s.api)[0]['containers'][0]['runtimeId']==native
    s.api.delete_service(cluster='app',service='web',force=True);settled(s.api,inactive=True)
    until(lambda:records(s.database,"SELECT json_extract(internal,'$.cleaned') FROM ecs_tasks")==[(1,)])
    empty(s.owner)
    s.restart(executable=full)
    assert not health(state[2],state[7])
    cleanup(state,s.owner)


def test_ecs_owner_outage_preserves_probe_health_and_running_tasks(balanced):
    s=balanced;group,_,url=target(s);s.api.create_service(**request(s,group));settled(s.api)
    original=tasks(s.api)[0]
    def saved():
        return json.loads(records(s.elb_database,'SELECT internal FROM elbv2_resources WHERE arn=?',[group])[0][0])['targets'][0]
    before=saved();s.process.kill();s.process.wait(timeout=10)
    until(lambda:saved()['nextCheck']>=before['nextCheck']+15000,timeout=25)
    after=saved()
    assert (after['health'],after['failures'],after['successes'])==(before['health'],before['failures'],before['successes'])
    assert http(url).status_code==503
    s.restart();settled(s.api)
    assert tasks(s.api)[0]['containers'][0]['runtimeId']==original['containers'][0]['runtimeId']
    assert http(url).json()['label']=='first';cleaned(s)
