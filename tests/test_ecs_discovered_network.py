"""Real ECS task networking with a separately owned EC2 catalog."""
from concurrent.futures import ThreadPoolExecutor
import os

import pytest
from botocore.exceptions import ClientError

from test_autoscaling_discovered_tracking import cw_delay
from test_discovered_logs import services, until, events
from test_ecs_discovered_credentials import independent, stopped, released as released_credentials
from test_ecs_credentials import sdk
from test_ecs_network import app, network, configuration
from test_ecs_runtime import docker, wait, empty, IMAGE
from test_ecs_services import settled, describe
from test_scheduler import records, execute, config as schedule
from test_sns import client

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS')!='1' or not os.environ.get('AWS_MOCK_TEST_ECS_HOST'),reason='Requires native ECS runtime with reachable host address')


@pytest.fixture
def networked(independent,services):
    s=independent;s.ec2_process,endpoint,s.ec2_database=services('ec2');s.ec2=client(endpoint,'ec2')
    s.vpc,s.subnet,s.group=network(s.ec2)
    s.configuration=configuration(s.subnet,s.group,True)
    s.definition=app(s.api,taskRoleArn=s.role)
    return s


def run(s,**changes):
    return s.api.run_task(**dict(dict(cluster='app',taskDefinition='app',launchType='FARGATE',networkConfiguration=s.configuration),**changes))['tasks']


def owned(s):
    return [v for v in s.ec2.describe_network_interfaces()['NetworkInterfaces'] if v.get('RequesterId')=='amazon-ecs']


def release(s,arns):
    for arn in arns:stopped(s,arn)
    until(lambda:not owned(s) and not records(s.database,'SELECT task FROM ecs_network_requests'),timeout=40)
    released_credentials(s,arns);empty(s.owner)


def traffic(s,arn):
    task=wait(s.api,arn,'RUNNING');native=task['containers'][0]['runtimeId']
    assert sdk(native)['Arn'].endswith('/'+arn.rsplit('/',1)[1])
    assert docker('exec',native,'python3','-c',"import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8080').status)").strip()=='200'
    return native


def test_native_network_identity_http_outage_restarts_and_cleanup(networked,services):
    s=networked;admitted=run(s,count=2,clientToken='native-network');arns=[v['taskArn'] for v in admitted]
    assert all(v['attachments'][0]['status']=='PRECREATED' for v in admitted)
    natives={arn:traffic(s,arn) for arn in arns}
    interfaces=owned(s);assert len(interfaces)==2
    private=wait(s.api,arns[1],'RUNNING')['containers'][0]['networkInterfaces'][0]['privateIpv4Address']
    assert docker('exec',natives[arns[0]],'python3','-c',f"import urllib.request;print(urllib.request.urlopen('http://{private}:8080').status)").strip()=='200'
    for interface in interfaces:
        assert interface['RequesterManaged'] and interface['Attachment']['Status']=='attached'
        response=docker('run','--rm','--network','host','--label','aws-emulated.ecs.owner='+s.owner,
            '--entrypoint','python3',IMAGE,'-c',"import urllib.request;print(urllib.request.urlopen('http://"+interface['Association']['PublicIp']+":8080').status)")
        assert response.strip()=='200'
        with pytest.raises(ClientError):s.ec2.delete_network_interface(NetworkInterfaceId=interface['NetworkInterfaceId'])
    with pytest.raises(ClientError):s.ec2.delete_subnet(SubnetId=s.subnet)
    assert not records(s.database,"SELECT name FROM sqlite_master WHERE name='ec2_resources'")
    s.ec2_process.kill();s.ec2_process.wait(timeout=10);s.restart()
    assert {arn:traffic(s,arn) for arn in arns}==natives
    assert {v['taskArn'] for v in run(s,count=2,clientToken='native-network')}==set(arns)
    for arn in arns:stopped(s,arn)
    assert len(records(s.database,'SELECT task FROM ecs_network_requests'))==2
    s.ec2_process,_,_=services('ec2')
    until(lambda:not owned(s) and not records(s.database,'SELECT task FROM ecs_network_requests'),timeout=40)
    empty(s.owner);released_credentials(s,arns)
    assert s.ec2.describe_subnets(SubnetIds=[s.subnet])['Subnets'][0]['AvailableIpAddressCount']==251
    assert events(s.logs,'/aws/ecs/app')
    s.ec2.delete_security_group(GroupId=s.group);s.ec2.delete_subnet(SubnetId=s.subnet);s.ec2.delete_vpc(VpcId=s.vpc)


def test_failed_task_batch_releases_reservations_and_does_not_issue_credentials(networked):
    s=networked
    execute(s.database,"CREATE TRIGGER fail_batch BEFORE INSERT ON ecs_tasks WHEN (SELECT count(*) FROM ecs_tasks)>0 BEGIN SELECT RAISE(FAIL,'second task failed'); END")
    with pytest.raises(ClientError,match='InternalError'):run(s,count=2,clientToken='failed-batch')
    assert not records(s.database,'SELECT arn FROM ecs_tasks')
    assert not records(s.peers['sts'][2],'SELECT id FROM local_credentials')
    until(lambda:not owned(s) and not records(s.database,'SELECT task FROM ecs_network_requests'))
    assert records(s.ec2_database,'SELECT count(*) FROM ec2_ecs_networks WHERE released=1')==[(2,)]
    execute(s.database,'DROP TRIGGER fail_batch')
    arns=[v['taskArn'] for v in run(s,count=2,clientToken='failed-batch')]
    for arn in arns:traffic(s,arn)
    release(s,arns)


@pytest.mark.parametrize('failure',['source-crash','lost-response'])
def test_reservation_recovery_after_source_crash_or_lost_reply(networked,services,failure):
    s=networked
    with cw_delay(s,services,'AcquireEcsNetwork',service='ec2',lose=failure=='lost-response',first_only=True) as (entered,resume,calls):
        with ThreadPoolExecutor(1) as pool:
            pending=pool.submit(run,s,clientToken='retry')
            assert entered.wait(10);assert len(owned(s))==1
            assert not records(s.database,'SELECT arn FROM ecs_tasks')
            s.api.create_cluster(clusterName='unrelated')
            if failure=='source-crash':s.process.kill();s.process.wait(timeout=10)
            resume.set()
            with pytest.raises(Exception):pending.result(timeout=15)
        if failure=='source-crash':s.restart()
        until(lambda:not owned(s) and not records(s.database,'SELECT task FROM ecs_network_requests'))
    arn=run(s,clientToken='retry')[0]['taskArn'];traffic(s,arn);release(s,[arn])


def test_concurrent_replay_does_not_reserve_extra_interfaces(networked,services):
    s=networked
    with cw_delay(s,services,'AcquireEcsNetwork',service='ec2',first_only=True) as (entered,resume,calls):
        with ThreadPoolExecutor(2) as pool:
            first=pool.submit(run,s,count=2,clientToken='same')
            assert entered.wait(10)
            second=pool.submit(run,s,count=2,clientToken='same')
            resume.set();a=first.result(timeout=15);b=second.result(timeout=15)
        assert {v['taskArn'] for v in a}=={v['taskArn'] for v in b}
        assert len(calls)==1 and len(owned(s))==2
    arns=[v['taskArn'] for v in a]
    for arn in arns:traffic(s,arn)
    release(s,arns)


def test_adding_local_modules_preserves_remote_network_ownership(networked):
    full=os.environ.get('AWS_MOCK_ECS_NETWORK_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_ECS_NETWORK_FULL_BINARY')
    s=networked;s.restart(executable=full)
    arn=run(s)[0]['taskArn'];traffic(s,arn)
    assert len(owned(s))==1
    assert not records(s.database,"SELECT id FROM ec2_resources WHERE kind='network-interface'")
    s.restart();assert traffic(s,arn)
    release(s,[arn])


def test_service_scaling_rolling_network_update_and_restart(networked):
    s=networked
    s.api.create_service(cluster='app',serviceName='web',taskDefinition='app',desiredCount=1,
        launchType='FARGATE',networkConfiguration=s.configuration)
    settled(s.api)
    first=s.api.list_tasks(cluster='app',serviceName='web')['taskArns']
    assert len(first)==1;traffic(s,first[0])
    s.api.update_service(cluster='app',service='web',desiredCount=2)
    settled(s.api)
    before=s.api.list_tasks(cluster='app',serviceName='web')['taskArns']
    assert len(before)==2 and len(owned(s))==2
    subnet=s.ec2.create_subnet(VpcId=s.vpc,CidrBlock='10.243.2.0/24',AvailabilityZone='us-east-1b')['Subnet']['SubnetId']
    changed=configuration(subnet,s.group)
    revision=app(s.api,taskRoleArn=s.role)
    s.api.update_service(cluster='app',service='web',taskDefinition=revision['taskDefinitionArn'],networkConfiguration=changed)
    settled(s.api)
    after=s.api.list_tasks(cluster='app',serviceName='web')['taskArns']
    assert len(after)==2 and not set(after)&set(before)
    until(lambda:len(owned(s))==2 and all(v['SubnetId']==subnet for v in owned(s)))
    natives={arn:traffic(s,arn) for arn in after}
    s.restart();settled(s.api)
    assert {arn:traffic(s,arn) for arn in after}==natives
    s.api.delete_service(cluster='app',service='web',force=True);settled(s.api,inactive=True)
    until(lambda:not owned(s) and not records(s.database,'SELECT task FROM ecs_network_requests'),timeout=40)
    released_credentials(s,before+after);empty(s.owner)
    assert s.ec2.describe_subnets(SubnetIds=[subnet])['Subnets'][0]['AvailableIpAddressCount']==251


def test_service_validation_is_read_only_and_outages_preserve_configuration(networked,services):
    s=networked
    s.api.create_service(cluster='app',serviceName='web',taskDefinition='app',desiredCount=0,
        launchType='FARGATE',networkConfiguration=s.configuration)
    settled(s.api);before=describe(s.api)
    invalid=configuration('subnet-00000000000000000',s.group)
    with pytest.raises(ClientError):s.api.update_service(cluster='app',service='web',networkConfiguration=invalid)
    assert describe(s.api)['networkConfiguration']==before['networkConfiguration']
    assert not owned(s) and not records(s.database,'SELECT task FROM ecs_network_requests')
    s.ec2_process.kill();s.ec2_process.wait(timeout=10)
    with pytest.raises(ClientError):s.api.update_service(cluster='app',service='web',desiredCount=1)
    assert describe(s.api)['desiredCount']==0
    # An existing CreateService is a replay, requiring no fresh EC2 lookup.
    assert s.api.create_service(cluster='app',serviceName='web',taskDefinition='app',desiredCount=0,
        launchType='FARGATE',networkConfiguration=s.configuration)['service']['serviceArn']==before['serviceArn']
    s.ec2_process,_,_=services('ec2')
    s.api.delete_service(cluster='app',service='web');settled(s.api,inactive=True)


def test_service_rejects_stale_network_validation(networked,services):
    s=networked
    s.api.create_service(cluster='app',serviceName='web',taskDefinition='app',desiredCount=0,
        launchType='FARGATE',networkConfiguration=s.configuration)
    settled(s.api)
    subnet=s.ec2.create_subnet(VpcId=s.vpc,CidrBlock='10.243.2.0/24',AvailabilityZone='us-east-1b')['Subnet']['SubnetId']
    changed=configuration(subnet,s.group)
    with cw_delay(s,services,'ValidateEcsNetwork',service='ec2',first_only=True) as (entered,resume,_):
        with ThreadPoolExecutor(1) as pool:
            pending=pool.submit(s.api.update_service,cluster='app',service='web',desiredCount=1)
            assert entered.wait(10)
            s.api.update_service(cluster='app',service='web',networkConfiguration=changed)
            resume.set()
            with pytest.raises(ClientError,match='ConflictException'):pending.result(timeout=15)
    doc=describe(s.api)
    assert doc['desiredCount']==0 and doc['networkConfiguration']==changed
    assert not owned(s)
    s.api.delete_service(cluster='app',service='web');settled(s.api,inactive=True)


@pytest.mark.parametrize('colocated',[False,True])
def test_scheduler_admission_releases_failed_network_batch(networked,services,colocated):
    s=networked
    if colocated:
        binary=os.environ.get('AWS_MOCK_ECS_SCHEDULER_BINARY')
        if not binary:pytest.skip('Set AWS_MOCK_ECS_SCHEDULER_BINARY')
        s.restart(executable=binary);endpoint=s.endpoint;database=s.database
    else:
        _,endpoint,database=services('scheduler')
    scheduler=client(endpoint,'scheduler')
    request=schedule('networks',target='arn:aws:ecs:us-east-1:000000000000:cluster/app')
    request['Target'].pop('Input')
    request['Target']['EcsParameters']={'TaskDefinitionArn':s.definition['taskDefinitionArn'],'TaskCount':2,
        'LaunchType':'FARGATE','NetworkConfiguration':{'awsvpcConfiguration':{
            'Subnets':[s.subnet],'SecurityGroups':[s.group],'AssignPublicIp':'ENABLED'}}}
    execute(s.database,"CREATE TRIGGER fail_batch BEFORE INSERT ON ecs_tasks WHEN (SELECT count(*) FROM ecs_tasks)>0 BEGIN SELECT RAISE(FAIL,'second task failed'); END")
    scheduler.create_schedule(**request)
    until(lambda:records(database,'SELECT attempts FROM scheduler_deliveries WHERE attempts>0'))
    assert not records(s.database,'SELECT arn FROM ecs_tasks')
    assert not records(s.peers['sts'][2],'SELECT id FROM local_credentials')
    until(lambda:records(s.ec2_database,'SELECT task FROM ec2_ecs_networks WHERE released=1'))
    execute(s.database,'DROP TRIGGER fail_batch')
    arns=until(lambda:s.api.list_tasks(cluster='app')['taskArns'])
    assert len(arns)==2
    for arn in arns:traffic(s,arn)
    until(lambda:not records(database,'SELECT id FROM scheduler_deliveries'))
    assert len(owned(s))==2
    scheduler.delete_schedule(Name='networks');release(s,arns)


@pytest.mark.parametrize('failure',['lost-response','source-checkpoint'])
def test_release_retries_after_lost_acknowledgement(networked,services,failure):
    s=networked;arn=run(s)[0]['taskArn'];traffic(s,arn)
    if failure=='source-checkpoint':
        execute(s.database,"CREATE TRIGGER fail_release BEFORE UPDATE ON ecs_network_requests WHEN NEW.released=1 BEGIN SELECT RAISE(FAIL,'network release checkpoint failed'); END")
    with cw_delay(s,services,'ReleaseEcsNetwork',service='ec2',first_only=True,lose=failure=='lost-response') as (entered,resume,calls):
        stopped(s,arn);assert entered.wait(15)
        assert not owned(s)
        assert records(s.database,'SELECT released FROM ecs_network_requests')==[(0,)]
        resume.set()
        until(lambda:len(calls)>=2)
        if failure=='source-checkpoint':
            execute(s.database,'DROP TRIGGER fail_release');s.restart()
        until(lambda:not records(s.database,'SELECT task FROM ecs_network_requests'))
    assert s.ec2.describe_subnets(SubnetIds=[s.subnet])['Subnets'][0]['AvailableIpAddressCount']==251
    released_credentials(s,[arn]);empty(s.owner)


def test_legacy_local_networks_survive_migration_and_module_removal(independent,services):
    s=independent;legacy=os.environ.get('AWS_MOCK_ECS_LEGACY_BINARY');full=os.environ.get('AWS_MOCK_ECS_NETWORK_FULL_BINARY')
    if not legacy or not full:pytest.skip('Set legacy and current full ECS binaries')
    s.restart(executable=legacy)
    execute(s.database,'ALTER TABLE ecs_task_definitions DROP COLUMN network_source')
    local=client(s.endpoint,'ec2');_,subnet,group=network(local)
    _,remote,remote_db=services('ec2')
    app(s.api);s.configuration=configuration(subnet,group)
    arn=run(s,clientToken='legacy-network')[0]['taskArn'];native=wait(s.api,arn,'RUNNING')['containers'][0]['runtimeId']
    s.restart()
    assert records(s.database,'SELECT network_source FROM ecs_task_definitions')==[('local',)]
    assert wait(s.api,arn,'RUNNING')['containers'][0]['runtimeId']==native
    assert run(s,clientToken='legacy-network')[0]['taskArn']==arn
    with pytest.raises(ClientError,match='EC2 module'):run(s)
    assert not records(remote_db,"SELECT id FROM ec2_resources WHERE kind='network-interface'")
    assert docker('exec',native,'python3','-c',"import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8080').status)").strip()=='200'
    stopped(s,arn)
    until(lambda:not records(s.database,"SELECT id FROM ec2_resources WHERE kind='network-interface'"));empty(s.owner)
    s.restart(executable=full)
    arn=run(s)[0]['taskArn'];wait(s.api,arn,'RUNNING')
    assert len(local.describe_network_interfaces()['NetworkInterfaces'])==1
    assert not client(remote,'ec2').describe_network_interfaces()['NetworkInterfaces']
    stopped(s,arn)
    until(lambda:not local.describe_network_interfaces()['NetworkInterfaces']);empty(s.owner)
