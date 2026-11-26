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
    helper=next(p for p in proxies(owner) if p['NetworkSettings']['Networks'].get('aws-emulated-ecs-'+owner[:12]+'-'+vpc))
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


def test_restart_restores_dns_and_role_helpers_while_task_finishes_shutdown(runtime,emulator):
    from test_ecs import client,definition
    from test_ecs_dependencies import container
    from test_ecs_credentials import api as aws,role
    from test_ecs_network import ec2_client,released
    process,endpoint,_,owner=runtime
    process.terminate();process.wait(timeout=15);process,_,_=enable_dns(emulator,endpoint)
    api,ec2=client(endpoint),ec2_client(endpoint)
    vpc=ec2.create_vpc(CidrBlock='10.233.0.0/16')['Vpc']['VpcId']
    subnet=ec2.create_subnet(VpcId=vpc,CidrBlock='10.233.1.0/24')['Subnet']['SubnetId']
    sg=ec2.create_security_group(VpcId=vpc,GroupName='shutdown',Description='shutdown')['GroupId']
    r53=route53(endpoint)
    zone=r53.create_hosted_zone(Name='shutdown.internal',CallerReference='shutdown',VPC={'VPCRegion':'us-east-1','VPCId':vpc})['HostedZone']['Id']
    change(r53,zone,('CREATE',record('flush.shutdown.internal',values=('192.0.2.84',))))
    sqs=aws(endpoint,'sqs');queue=sqs.create_queue(QueueName='shutdown-dns')['QueueUrl']
    api.create_cluster(clusterName='app')
    code='''import os,signal,sys,time
stopping=False
def stop(*args):
 global stopping
 if stopping:return
 stopping=True
 print('stopping',flush=True)
 while not os.path.exists('/flush'):time.sleep(.05)
 try:
  import socket,boto3
  value=socket.gethostbyname('flush.shutdown.internal')
  client=boto3.client('sqs')
  queue=client.get_queue_url(QueueName='shutdown-dns')['QueueUrl']
  client.send_message(QueueUrl=queue,MessageBody=value)
  print('flushed',flush=True)
 except Exception as error:
  print(type(error).__name__,flush=True);sys.exit(42)
 sys.exit(0)
signal.signal(signal.SIGTERM,stop)
print('ready',flush=True)
while True:time.sleep(.1)
'''
    definition(api,networkMode='awsvpc',taskRoleArn=role(aws(endpoint,'iam')),containerDefinitions=[container('app',code,memory=128,stopTimeout=120)])
    arn=api.run_task(cluster='app',taskDefinition='app',networkConfiguration=configuration(subnet,sg))['tasks'][0]['taskArn']
    task=wait(api,arn,'RUNNING');native=task['containers'][0]['runtimeId']
    until(lambda:'ready' in docker('logs',native))
    assert lookup(native,'flush.shutdown.internal')=={'192.0.2.84'}
    api.stop_task(cluster='app',task=arn);until(lambda:'stopping' in docker('logs',native))
    process.kill();process.wait(timeout=15)
    helpers=[v for v in docker('ps','-a','--format','{{.Names}}','--filter','label=aws-emulated.ecs.owner='+owner).split() if v.endswith('-credentials')]
    assert len(helpers)==1;docker('rm','-fv',helpers[0])
    emulator()
    wait_lookup(native,'flush.shutdown.internal',{'192.0.2.84'})
    docker('exec',native,'touch','/flush')
    stopped=wait(api,arn,'STOPPED');released(ec2,owner,subnet)
    assert stopped['containers'][0]['exitCode']==0
    assert sqs.receive_message(QueueUrl=queue)['Messages'][0]['Body']=='192.0.2.84'
    assert proxies(owner)==[]


def test_unavailable_dns_helper_does_not_prevent_native_stop_or_cleanup(runtime,emulator,tmp_path):
    import shutil
    import sys
    from test_ecs import client,definition
    from test_ecs_dependencies import container
    from test_ecs_network import ec2_client,network,released
    from test_ecs_logs import failure
    process,endpoint,database,owner=runtime
    process.terminate();process.wait(timeout=15);process,_,_=enable_dns(emulator,endpoint)
    api,ec2=client(endpoint),ec2_client(endpoint)
    vpc,subnet,sg=network(ec2);api.create_cluster(clusterName='app')
    code='import signal,time;signal.signal(signal.SIGTERM,lambda *_:None);print("ready",flush=True);time.sleep(600)'
    definition(api,networkMode='awsvpc',containerDefinitions=[container('app',code,stopTimeout=2)])
    arn=api.run_task(cluster='app',taskDefinition='app',networkConfiguration=configuration(subnet,sg))['tasks'][0]['taskArn']
    task=wait(api,arn,'RUNNING');native=task['containers'][0]['runtimeId'];until(lambda:'ready' in docker('logs',native))
    process.kill();process.wait(timeout=15)
    helper,=proxies(owner);docker('rm','-fv',helper['Id'])
    wrapper=tmp_path/'docker-no-dns-image';executable=shutil.which('docker')
    wrapper.write_text(f'''#!{sys.executable}
import os,sys
if sys.argv[1:]==['image','inspect','aws-emulated-ecs-dns:1']:
 print('injected DNS runtime unavailable',file=sys.stderr);sys.exit(1)
os.execv({executable!r},[{executable!r},*sys.argv[1:]])
''')
    wrapper.chmod(0o700)
    emulator('--dns-bind','127.0.0.1:0','--endpoint',endpoint.replace('127.0.0.1',os.environ['AWS_MOCK_TEST_ECS_HOST']),'--docker',str(wrapper))
    api.stop_task(cluster='app',task=arn)
    failure(database,'ECS shutdown DNS helper will retry')
    stopped=wait(api,arn,'STOPPED');released(ec2,owner,subnet)
    assert stopped['containers'][0]['exitCode']==137 and proxies(owner)==[]
