import base64
import json
import os
import socket
import sqlite3
import subprocess

import dns.message
import dns.rcode
import pytest
from test_ecs_runtime import docker,runtime,wait,empty
from test_ecs_discovery import setup,tasks,cleanup,enable_dns
from test_ecs_network import configuration
from test_ecs_services import settled
from test_ecs_logs import until
from test_route53 import client as route53,change,record

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS')!='1',reason='Requires Docker and the local DNS image')


def lookup(native,name):
    script="import socket,json;socket.setdefaulttimeout(3);print(json.dumps(sorted({v[4][0] for v in socket.getaddrinfo("+repr(name)+",80,socket.AF_INET,socket.SOCK_STREAM)})))"
    return set(json.loads(docker('exec',native,'python3','-c',script)))


def wait_lookup(native,name,expected):
    def resolved():
        try:return lookup(native,name)==expected
        except subprocess.CalledProcessError:return False
    until(resolved)


def packet(native,name,kind='A',tcp=False):
    query=base64.b64encode(dns.message.make_query(name,kind).to_wire()).decode()
    script=f'''import socket,struct,base64
q=base64.b64decode({query!r})
s=socket.socket(socket.AF_INET,{'socket.SOCK_STREAM' if tcp else 'socket.SOCK_DGRAM'})
s.settimeout(5)
s.connect(('127.0.0.11',53))
def read(n):
 out=b''
 while len(out)<n:
  value=s.recv(n-len(out))
  if not value:raise RuntimeError('truncated DNS')
  out+=value
 return out
if {tcp!r}:
 s.sendall(struct.pack('!H',len(q))+q);result=read(struct.unpack('!H',read(2))[0])
else:
 s.send(q);result=s.recv(65535)
print(base64.b64encode(result).decode())
'''
    return dns.message.from_wire(base64.b64decode(docker('exec',native,'python3','-c',script).strip()))


def proxies(owner):
    ids=docker('ps','-aq','--filter','label=aws-emulated.ecs.owner='+owner).split()
    if not ids:return []
    return [v for v in json.loads(docker('inspect',*ids)) if v['Config']['Labels'].get('aws-emulated.ecs.task','').startswith('dns:')]


def test_container_dns_vpc_scope_external_names_dynamic_zones_helper_loss_and_restart(runtime,emulator):
    process,endpoint,database,owner=runtime
    process.terminate();process.wait(timeout=15);process,_,_=enable_dns(emulator,endpoint)
    state=setup(endpoint,count=2);api,ec2,cloud,vpc,subnet,sg,ns,registry=state;r53=route53(endpoint)
    settled(api);original=tasks(api);native=original[0]['containers'][0]['runtimeId']
    expected={t['containers'][0]['networkInterfaces'][0]['privateIpv4Address'] for t in original}
    assert lookup(native,'api.tasks.internal')==expected
    assert lookup(native,'example.com')
    api.update_service(cluster='app',service='web',healthCheckGracePeriodSeconds=300)
    unhealthy=original[0]['taskArn'].rsplit('/',1)[1]
    docker('exec',native,'touch','/unhealthy')
    until(lambda:cloud.get_instances_health_status(ServiceId=registry['Id'])['Status'][unhealthy]=='UNHEALTHY',timeout=30)
    assert lookup(native,'api.tasks.internal')==expected-{original[0]['containers'][0]['networkInterfaces'][0]['privateIpv4Address']}
    docker('exec',native,'rm','/unhealthy')
    until(lambda:cloud.get_instances_health_status(ServiceId=registry['Id'])['Status'][unhealthy]=='HEALTHY',timeout=30)
    tcp=packet(native,'api.tasks.internal',tcp=True)
    assert {v.address for row in tcp.answer for v in row}==expected
    negative=packet(native,'absent.tasks.internal')
    assert negative.rcode()==dns.rcode.NXDOMAIN and negative.authority[0].name.to_text()=='tasks.internal.'
    # Overlapping private zones must resolve in their task VPC, not whichever was created first.
    other_vpc=ec2.create_vpc(CidrBlock='10.236.0.0/16')['Vpc']['VpcId']
    other_subnet=ec2.create_subnet(VpcId=other_vpc,CidrBlock='10.236.1.0/24')['Subnet']['SubnetId']
    other_sg=ec2.create_security_group(VpcId=other_vpc,GroupName='other',Description='other')['GroupId']
    zone=r53.create_hosted_zone(Name='tasks.internal',CallerReference='other-vpc',VPC={'VPCRegion':'us-east-1','VPCId':other_vpc})['HostedZone']['Id']
    entry=record('api.tasks.internal',values=('192.0.2.99',));change(r53,zone,('CREATE',entry))
    other=api.run_task(cluster='app',taskDefinition='app',launchType='FARGATE',networkConfiguration=configuration(other_subnet,other_sg))['tasks'][0]
    other=wait(api,other['taskArn'],'RUNNING');other_native=other['containers'][0]['runtimeId']
    assert lookup(other_native,'api.tasks.internal')=={'192.0.2.99'}
    assert lookup(native,'api.tasks.internal')==expected
    # SRV and its generated target addresses travel through the container resolver too.
    srv=cloud.create_service(Name='db',NamespaceId=ns['Id'],DnsConfig={'DnsRecords':[{'Type':'SRV','TTL':5}]})['Service']
    cloud.register_instance(ServiceId=srv['Id'],InstanceId='one',Attributes={'AWS_INSTANCE_IPV4':'192.0.2.10','AWS_INSTANCE_PORT':'5432'})
    assert {v.to_text() for row in packet(native,'db.tasks.internal','SRV',tcp=True).answer for v in row}=={'1 1 5432 one.db.tasks.internal.'}
    assert lookup(native,'one.db.tasks.internal')=={'192.0.2.10'}
    # New zone routing refreshes without replacing running application containers.
    added=r53.create_hosted_zone(Name='added.internal',CallerReference='added',VPC={'VPCRegion':'us-east-1','VPCId':vpc})['HostedZone']['Id']
    value=record('app.added.internal',values=('192.0.2.11',));change(r53,added,('CREATE',value))
    until(lambda:any(any('added.internal' in arg for arg in p['Config']['Cmd']) for p in proxies(owner)))
    assert lookup(native,'app.added.internal')=={'192.0.2.11'}
    helper=next(p for p in proxies(owner) if p['NetworkSettings']['Networks'].get('aws-emulated-ecs-'+owner[:12]+'-'+subnet))
    mac=next(iter(helper['NetworkSettings']['Networks'].values()))['MacAddress']
    docker('rm','-f',helper['Id'])
    until(lambda:any(p['Name']==helper['Name'] and p['State']['Running'] for p in proxies(owner)))
    replacement=next(p for p in proxies(owner) if p['Name']==helper['Name'])
    assert next(iter(replacement['NetworkSettings']['Networks'].values()))['MacAddress']==mac
    assert lookup(native,'api.tasks.internal')==expected
    ids={t['taskArn']:t['containers'][0]['runtimeId'] for t in original}
    process.kill();process.wait(timeout=15);emulator()
    until(lambda:len(proxies(owner))==2 and all(p['State']['Running'] for p in proxies(owner)))
    settled(api)
    assert {t['taskArn']:t['containers'][0]['runtimeId'] for t in tasks(api)}==ids
    assert lookup(native,'api.tasks.internal')==expected
    assert lookup(other_native,'api.tasks.internal')=={'192.0.2.99'}
    api.stop_task(cluster='app',task=other['taskArn']);wait(api,other['taskArn'],'STOPPED')
    cloud.deregister_instance(ServiceId=srv['Id'],InstanceId='one');cloud.delete_service(Id=srv['Id'])
    cleanup(state,owner);empty(owner)
    assert proxies(owner)==[]
    with sqlite3.connect(database) as db:assert db.execute('PRAGMA foreign_key_check').fetchall()==[]


def test_missing_dns_configuration_preserves_tasks_and_restoration_recovers_names(runtime,emulator):
    from test_ecs_logs import failure
    process,endpoint,database,owner=runtime
    process.terminate();process.wait(timeout=15);process,_,_=enable_dns(emulator,endpoint)
    state=setup(endpoint,count=1);api=state[0];settled(api);task,=tasks(api);native=task['containers'][0]['runtimeId']
    expected=lookup(native,'api.tasks.internal')
    process.kill();process.wait(timeout=15)
    process,_,_=emulator('--endpoint',endpoint.replace('127.0.0.1',os.environ['AWS_MOCK_TEST_ECS_HOST']))
    failure(database,'Restart with --dns-bind to restore ECS task DNS')
    assert tasks(api)[0]['containers'][0]['runtimeId']==native
    assert json.loads(docker('inspect',native))[0]['State']['Running']
    process.terminate();process.wait(timeout=15);enable_dns(emulator,endpoint)
    wait_lookup(native,'api.tasks.internal',expected)
    assert tasks(api)[0]['containers'][0]['runtimeId']==native
    cleanup(state,owner)


def test_ecs_only_can_stop_dns_tasks_and_remove_owned_forwarders(runtime,emulator):
    binary=os.environ.get('AWS_MOCK_ECS_NO_ROUTE53_BINARY')
    if not binary:pytest.skip('An ECS-only binary is required')
    process,endpoint,_,owner=runtime
    process.terminate();process.wait(timeout=15);process,_,_=enable_dns(emulator,endpoint)
    state=setup(endpoint,count=1);api=state[0];settled(api);task,=tasks(api);native=task['containers'][0]['runtimeId']
    assert lookup(native,'api.tasks.internal')
    process.kill();process.wait(timeout=15)
    process,_,_=emulator('--endpoint',endpoint.replace('127.0.0.1',os.environ['AWS_MOCK_TEST_ECS_HOST']),executable=binary)
    assert tasks(api)[0]['containers'][0]['runtimeId']==native and proxies(owner)
    api.delete_service(cluster='app',service='web',force=True);settled(api,inactive=True);empty(owner)
    assert proxies(owner)==[]
    process.terminate();process.wait(timeout=15);enable_dns(emulator,endpoint)
    cleanup(state,owner)
