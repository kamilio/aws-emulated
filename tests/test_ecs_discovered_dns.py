"""ECS private registries and task DNS use independently owned Route 53 state."""
import json
import os
import sqlite3
import subprocess
from concurrent.futures import ThreadPoolExecutor

import dns.flags
import dns.message
import dns.rcode
import pytest
import requests
from botocore.exceptions import ClientError

from test_cloudmap_independent import namespace, operation, proxy, services, until
from test_cloudmap_route53_ownership import binary
from test_ecs import client, definition
from test_ecs_dependencies import container
from test_ecs_discovery import tasks, registered
from test_ecs_network import configuration, ec2_client
from test_ecs_runtime import runtime, docker, SERVER, wait
from test_ecs_services import describe, settled
from test_route53 import client as route53, change, record
from test_route53_dns import values, query
from test_service_discovery import publish
from test_servicediscovery import client as discovery
from test_sns import client as aws


def endpoints(services, tmp_path, endpoint):
    services.endpoints.update(ec2=endpoint, servicediscovery=endpoint, ecs=endpoint, sts=endpoint, apigatewayv2=endpoint, applicationautoscaling=endpoint)
    publish(tmp_path, services.endpoints)


@pytest.fixture
def control(emulator, services, tmp_path):
    rp, re, _ = services('route53')
    source = binary('AWS_MOCK_ECS_BINARY')
    args = ('--service-endpoints', str(tmp_path/'endpoints.json'))
    process, endpoint, database = emulator(*args, executable=source)
    endpoints(services, tmp_path, endpoint)
    return process, endpoint, database, rp, route53(re), source, args


def setup(endpoint, r53, count=0):
    api, ec2, cloud = client(endpoint), ec2_client(endpoint), discovery(endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.239.0.0/16')['Vpc']['VpcId']
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock='10.239.1.0/24', AvailabilityZone='us-east-1a')['Subnet']['SubnetId']
    group = ec2.create_security_group(VpcId=vpc, GroupName='tasks', Description='tasks')['GroupId']
    original = ec2.create_vpc(CidrBlock='10.238.0.0/16')['Vpc']['VpcId']
    ns = namespace(cloud, 'independent.internal', 'private', Vpc=original)
    zone = ns['Properties']['DnsProperties']['HostedZoneId']
    registry = cloud.create_service(Name='api', NamespaceId=ns['Id'], DnsConfig={'DnsRecords':[{'Type':'SRV','TTL':5}]}, HealthCheckCustomConfig={'FailureThreshold':1})['Service']
    api.create_cluster(clusterName='app')
    definition(api, networkMode='awsvpc', cpu='256', memory='512', requiresCompatibilities=['FARGATE'], containerDefinitions=[container('web', SERVER, portMappings=[{'containerPort':8080}], healthCheck={'command':['CMD-SHELL','test ! -f /unhealthy'],'interval':5,'timeout':2,'retries':1})])
    create = dict(cluster='app', serviceName='web', taskDefinition='app', desiredCount=count, launchType='FARGATE', networkConfiguration=configuration(subnet,group), serviceRegistries=[{'registryArn':registry['Arn'],'containerName':'web','containerPort':8080}], healthCheckGracePeriodSeconds=300)
    with pytest.raises(ClientError, match='associated with the task VPC'): api.create_service(**create)
    r53.associate_vpc_with_hosted_zone(HostedZoneId=zone, VPC={'VPCId':vpc,'VPCRegion':'us-east-1'})
    api.create_service(**create)
    return api, ec2, cloud, vpc, ns, registry, create


def rpc(endpoint, action, vpc, name='api.independent.internal', kind='A', account='000000000000', region='us-east-1'):
    return requests.post(endpoint, json={'VpcId':vpc, 'Packet':list(dns.message.make_query(name,kind).to_wire())}, headers={'x-amz-target':'AwsEmulatedRoute53.'+action,'authorization':f'AWS4-HMAC-SHA256 Credential={account}/19700101/{region}/route53/aws4_request, SignedHeaders=host, Signature=local'}, timeout=8)


def test_live_vpc_admission_idempotency_and_dns_scope(control, emulator, services):
    process, endpoint, database, rp, r53, source, args = control
    api, _, cloud, vpc, ns, registry, create = setup(endpoint, r53)
    before = describe(api)
    zone = ns['Properties']['DnsProperties']['HostedZoneId']
    operation(cloud, cloud.register_instance(ServiceId=registry['Id'], InstanceId='manual', Attributes={'AWS_INSTANCE_IPV4':'192.0.2.31','AWS_INSTANCE_PORT':'8080'}))
    response = rpc(r53.meta.endpoint_url,'ResolveVpcDns',vpc,'manual.api.independent.internal').json()
    assert response['Zone'] == {'Name':'independent.internal.','PrivateZone':True}
    assert values(dns.message.from_wire(bytes(response['Packet']))) == {'192.0.2.31'}
    for opts in [dict(account='111111111111'),dict(region='eu-west-1'),dict(vpc='vpc-00000000000000000')]:
        response = rpc(r53.meta.endpoint_url,'ResolveVpcDns',opts.pop('vpc',vpc),'manual.api.independent.internal',**opts).json()
        assert response['Zone'] is None and dns.message.from_wire(bytes(response['Packet'])).rcode() == dns.rcode.REFUSED
    zones = rpc(r53.meta.endpoint_url,'GetVpcDnsZones',vpc).json()['Zones']
    assert zones == [{'Name':'independent.internal.','PrivateZone':True}]
    r53.disassociate_vpc_from_hosted_zone(HostedZoneId=zone,VPC={'VPCId':vpc,'VPCRegion':'us-east-1'})
    with pytest.raises(ClientError, match='associated with the task VPC'): api.update_service(cluster='app',service='web',healthCheckGracePeriodSeconds=1)
    assert describe(api)['healthCheckGracePeriodSeconds'] == 300
    # Creation retries keep the original accepted binding and do not require DNS.
    assert api.create_service(**create)['service']['serviceArn'] == before['serviceArn']
    r53.associate_vpc_with_hosted_zone(HostedZoneId=zone,VPC={'VPCId':vpc,'VPCRegion':'us-east-1'})
    rp.kill(); rp.wait(timeout=15)
    assert api.create_service(**create)['service']['serviceArn'] == before['serviceArn']
    with pytest.raises(ClientError): api.update_service(cluster='app',service='web',healthCheckGracePeriodSeconds=1)
    with pytest.raises(ClientError, match='not idempotent'): api.create_service(**dict(create,healthCheckGracePeriodSeconds=1))
    process.kill();process.wait(timeout=15);emulator(*args,executable=source)
    services('route53')
    assert api.update_service(cluster='app',service='web',healthCheckGracePeriodSeconds=7)['service']['healthCheckGracePeriodSeconds'] == 7
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name LIKE 'route53_%'").fetchall()
        assert db.execute('PRAGMA foreign_key_check').fetchall() == []


@pytest.mark.parametrize('mutation',['settings','registry','delete','failed_write'])
def test_service_validation_reloads_current_state(control, services, tmp_path, mutation):
    _, endpoint, database, _, r53, _, _ = control
    api, _, cloud, vpc, _, _, _ = setup(endpoint,r53)
    ns = namespace(cloud,'other.internal','private',Vpc=vpc)
    other = cloud.create_service(Name='api',NamespaceId=ns['Id'],DnsConfig={'DnsRecords':[{'Type':'A','TTL':5}]})['Service']
    with proxy(services,tmp_path,delay=True) as (accepted,release,_), ThreadPoolExecutor() as pool:
        pending = pool.submit(api.update_service,cluster='app',service='web',desiredCount=0)
        assert accepted.wait(5)
        api.update_cluster(cluster='app',settings=[])
        if mutation=='settings': api.update_service(cluster='app',service='web',healthCheckGracePeriodSeconds=7)
        elif mutation=='registry': api.update_service(cluster='app',service='web',serviceRegistries=[{'registryArn':other['Arn']}])
        elif mutation=='delete': api.delete_service(cluster='app',service='web',force=True)
        else:
            with sqlite3.connect(database) as db: db.execute("CREATE TRIGGER fail_ecs BEFORE UPDATE ON ecs_services BEGIN SELECT RAISE(ABORT,'injected service failure'); END")
        release.set()
        if mutation=='settings': assert pending.result(timeout=8)['service']['healthCheckGracePeriodSeconds']==7
        else:
            with pytest.raises(ClientError): pending.result(timeout=8)
    if mutation=='registry': assert describe(api)['serviceRegistries']==[{'registryArn':other['Arn']}]
    if mutation=='failed_write':
        assert describe(api)['healthCheckGracePeriodSeconds']==300
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_ecs')
        api.update_service(cluster='app',service='web',healthCheckGracePeriodSeconds=7)


def task_query(task, name, kind='A', tcp=False):
    packet = dns.message.make_query(name,kind).to_wire().hex()
    script = f'''import socket,struct
address=next(line.split()[1] for line in open('/etc/resolv.conf') if line.startswith('nameserver'))
packet=bytes.fromhex({packet!r})
s=socket.socket(socket.AF_INET, socket.SOCK_STREAM if {tcp!r} else socket.SOCK_DGRAM);s.settimeout(6);s.connect((address,53))
if {tcp!r}:
 s.sendall(struct.pack('!H',len(packet))+packet);f=s.makefile('rb');length=struct.unpack('!H',f.read(2))[0];answer=f.read(length)
else:
 s.send(packet);answer=s.recv(65535)
print(answer.hex())
'''
    return dns.message.from_wire(bytes.fromhex(docker('exec',task['containers'][0]['runtimeId'],'python3','-c',script).strip()))


def wait_query(task, name, code=dns.rcode.NOERROR):
    def ready():
        try: return task_query(task,name).rcode()==code
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired): return False
    until(ready, timeout=30)


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS')!='1',reason='Requires Docker')
def test_native_dns_traffic_scope_scaling_outage_and_restart(runtime, emulator, services, tmp_path):
    process, endpoint, database, owner = runtime
    rp, re, _ = services('route53'); r53 = route53(re)
    endpoints(services,tmp_path,endpoint)
    process.terminate();process.wait(timeout=15)
    source=binary('AWS_MOCK_ECS_BINARY')
    args=('--endpoint',endpoint.replace('127.0.0.1',os.environ['AWS_MOCK_TEST_ECS_HOST']),'--dns-bind','127.0.0.1:0','--service-endpoints',str(tmp_path/'endpoints.json'))
    process,_,_=emulator(*args,executable=source)
    api,ec2,cloud,vpc,ns,registry,create=setup(endpoint,r53,count=1)
    settled(api); task,=tasks(api)
    scaling=aws(endpoint,'application-autoscaling')
    scaling.register_scalable_target(ServiceNamespace='ecs',ResourceId='service/app/web',ScalableDimension='ecs:service:DesiredCount',MinCapacity=2,MaxCapacity=3)
    settled(api); original=tasks(api);assert len(original)==2
    until(lambda:len(registered(cloud,registry))==2)
    target=original[0]['taskArn'].rsplit('/',1)[1]+'.api.independent.internal'
    expected={t['containers'][0]['networkInterfaces'][0]['privateIpv4Address'] for t in original}
    def check():
        wait_query(original[0],target)
        assert values(task_query(original[0],'api.independent.internal','SRV')) == {'1 1 8080 '+t['taskArn'].rsplit('/',1)[1]+'.api.independent.internal.' for t in original}
        for task in original:
            answer=task_query(task,target,tcp=True)
            assert values(answer) == {original[0]['containers'][0]['networkInterfaces'][0]['privateIpv4Address']}
            response=json.loads(docker('exec',task['containers'][0]['runtimeId'],'python3','-c',f"import urllib.request;print(urllib.request.urlopen('http://{target}:8080',timeout=5).read().decode())"))
            assert response['pid']==1
    check()
    zone=ns['Properties']['DnsProperties']['HostedZoneId']
    public=r53.create_hosted_zone(Name='independent.internal',CallerReference='public')['HostedZone']['Id']
    fallback=record('public-only.independent.internal',values=('192.0.2.99',));change(r53,public,('CREATE',fallback))
    assert task_query(original[0],'public-only.independent.internal').rcode()==dns.rcode.NXDOMAIN
    many=record('large.independent.internal',values=tuple('192.0.2.'+str(i) for i in range(1,75)));change(r53,zone,('CREATE',many))
    assert task_query(original[0],'large.independent.internal').flags & dns.flags.TC
    assert len(values(task_query(original[0],'large.independent.internal',tcp=True)))==74
    # DNS is scoped to the account and the task's actual VPC, not the namespace's original VPC.
    assert rpc(re,'ResolveVpcDns','vpc-00000000000000000',target).json()['Zone']['PrivateZone'] is False
    native={t['taskArn']:t['containers'][0]['runtimeId'] for t in original}
    with sqlite3.connect(database) as db:
        network = json.loads(db.execute("SELECT internal FROM ecs_tasks WHERE arn=?",[original[0]['taskArn']]).fetchone()[0])['network']['name']
    helper = json.loads(docker('inspect',network+'-dns'))[0]
    bridge_port = int(helper['Config']['Cmd'][0].rsplit('#',1)[1])
    rp.kill();rp.wait(timeout=15)
    for tcp in [False,True]:
        failed = query('127.0.0.1',bridge_port,target,tcp=tcp,edns=True)
        assert failed.rcode()==dns.rcode.SERVFAIL and failed.flags & dns.flags.RD
        assert not failed.flags & (dns.flags.AA|dns.flags.RA) and failed.edns==0
    assert task_query(original[0],target).rcode()==dns.rcode.SERVFAIL
    process.kill();process.wait(timeout=15);process,_,_=emulator(*args,executable=source)
    settled(api);assert {t['taskArn']:t['containers'][0]['runtimeId'] for t in tasks(api)}==native
    wait_query(original[0],target,dns.rcode.SERVFAIL)
    rp,re,_=services('route53');r53=route53(re);check()
    # Removing discovery keeps the saved private forwarding rules through restart.
    process.kill();process.wait(timeout=15)
    process,_,_=emulator(*args[:4],executable=source)
    settled(api);wait_query(original[0],target,dns.rcode.SERVFAIL)
    process.kill();process.wait(timeout=15);emulator(*args,executable=source);settled(api);check()
    change(r53,zone,('DELETE',many));change(r53,public,('DELETE',fallback));r53.delete_hosted_zone(Id=public)
    scaling.deregister_scalable_target(ServiceNamespace='ecs',ResourceId='service/app/web',ScalableDimension='ecs:service:DesiredCount')
    api.delete_service(cluster='app',service='web',force=True);settled(api,inactive=True)
    until(lambda:not registered(cloud,registry))
    cloud.delete_service(Id=registry['Id']);operation(cloud,cloud.delete_namespace(Id=ns['Id']))
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name LIKE 'route53_%'").fetchall()
        assert db.execute('PRAGMA foreign_key_check').fetchall()==[]


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS')!='1',reason='Requires Docker')
def test_mixed_local_remote_zones_aliases_and_module_changes(runtime, emulator, services, tmp_path):
    combined=binary('AWS_MOCK_ECS_WITH_ROUTE53_BINARY')
    process,endpoint,_,_=runtime
    rp,re,_=services('route53');remote=route53(re)
    endpoints(services,tmp_path,endpoint)
    source=binary('AWS_MOCK_ECS_BINARY')
    args=('--endpoint',endpoint.replace('127.0.0.1',os.environ['AWS_MOCK_TEST_ECS_HOST']),'--dns-bind','127.0.0.1:0','--service-endpoints',str(tmp_path/'endpoints.json'))
    process.terminate();process.wait(timeout=15);process,_,_=emulator(*args,executable=source)
    api,_,cloud,vpc,ns,registry,_=setup(endpoint,remote,count=1)
    settled(api);task,=tasks(api);ident=task['containers'][0]['runtimeId']
    target=task['taskArn'].rsplit('/',1)[1]+'.api.independent.internal'
    address=task['containers'][0]['networkInterfaces'][0]['privateIpv4Address']
    wait_query(task,target)
    process.kill();process.wait(timeout=15);process,_,_=emulator(*args,executable=combined);wait_query(task,target)
    assert tasks(api)[0]['containers'][0]['runtimeId']==ident
    local=route53(endpoint)
    zone=local.create_hosted_zone(Name='local.internal',CallerReference='local',HostedZoneConfig={'PrivateZone':True},VPC={'VPCId':vpc,'VPCRegion':'us-east-1'})['HostedZone']['Id']
    records=[record('web.local.internal',values=(address,)),record('remote.local.internal','CNAME',(target,))]
    change(local,zone,*(('CREATE',r) for r in records))
    rz=ns['Properties']['DnsProperties']['HostedZoneId']
    alias=record('local.independent.internal','CNAME',('web.local.internal',));change(remote,rz,('CREATE',alias))
    wait_query(task,'web.local.internal')
    for name in ['remote.local.internal','local.independent.internal']:
        answer=task_query(task,name,tcp=True)
        assert any(rr.rdtype==5 for rr in answer.answer) and address in values(answer)
        assert '"pid": 1' in docker('exec',ident,'python3','-c',f"import urllib.request;print(urllib.request.urlopen('http://{name}:8080',timeout=5).read().decode())")
    # A remote private zone wins over a local public zone, including negative answers.
    shadow=local.create_hosted_zone(Name='independent.internal',CallerReference='public-shadow')['HostedZone']['Id']
    negative=record('public-only.independent.internal',values=('192.0.2.99',));change(local,shadow,('CREATE',negative))
    assert task_query(task,'public-only.independent.internal').rcode()==dns.rcode.NXDOMAIN
    assert values(task_query(task,target))=={address}
    # Equal private ownership in two catalogs is ambiguous, never an arbitrary winner.
    duplicate=local.create_hosted_zone(Name='independent.internal',CallerReference='private-shadow',HostedZoneConfig={'PrivateZone':True},VPC={'VPCId':vpc,'VPCRegion':'us-east-1'})['HostedZone']['Id']
    assert task_query(task,target).rcode()==dns.rcode.SERVFAIL
    local.delete_hosted_zone(Id=duplicate)
    # Removing local DNS code preserves its records but must not substitute remote/public answers.
    process.kill();process.wait(timeout=15);process,_,_=emulator(*args,executable=source)
    wait_query(task,'web.local.internal',dns.rcode.SERVFAIL)
    process.kill();process.wait(timeout=15);emulator(*args,executable=combined);wait_query(task,'web.local.internal')
    assert tasks(api)[0]['containers'][0]['runtimeId']==ident
    change(local,zone,*(('DELETE',r) for r in records));local.delete_hosted_zone(Id=zone)
    change(local,shadow,('DELETE',negative));local.delete_hosted_zone(Id=shadow)
    change(remote,rz,('DELETE',alias))
    api.delete_service(cluster='app',service='web',force=True);settled(api,inactive=True)
    until(lambda:not registered(cloud,registry))
    cloud.delete_service(Id=registry['Id']);operation(cloud,cloud.delete_namespace(Id=ns['Id']))
