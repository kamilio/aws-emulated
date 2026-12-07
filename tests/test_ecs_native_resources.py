"""Native awsvpc tasks use resource addresses unchanged, including verified TLS."""
import json
import os
import shlex
import sqlite3
import subprocess
import socket
import re

import pytest
import requests

from test_ecs_native import client, until, qmp
from test_ecs_native_network import podman
from test_ecs_network import configuration

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS_NATIVE') != '1' or os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native ECS, PostgreSQL and Valkey')

PROBE = r'''
import json,socket,ssl,struct,sys
from pathlib import Path
values=json.load(sys.stdin)
context=ssl.create_default_context()
assert context.check_hostname and context.verify_mode==ssl.CERT_REQUIRED
bundle=Path('/etc/aws-emulated/ca.pem').read_text()
assert bundle.count('-----BEGIN CERTIFICATE-----')>10 and 'PRIVATE KEY' not in bundle
def connect(endpoint):
    host,port=endpoint['Address'],endpoint['Port']
    return context.wrap_socket(socket.create_connection((host,port),timeout=5),server_hostname=host)
def command(stream,*args):
    data=[str(arg).encode() for arg in args]
    stream.sendall(b'*'+str(len(data)).encode()+b'\r\n'+b''.join(b'$'+str(len(arg)).encode()+b'\r\n'+arg+b'\r\n' for arg in data))
def read(stream):
    line=stream.readline(); kind=line[:1]; body=line[1:-2]
    if kind==b'*': return [read(stream) for _ in range(int(body))]
    if kind==b'$':
        size=int(body)
        if size<0: return None
        data=stream.read(size); assert stream.read(2)==b'\r\n'; return data
    if kind==b':': return int(body)
    assert kind==b'+',line
    return body
for endpoint in values['blocked']:
    try:
        socket.create_connection(tuple(endpoint),timeout=1).close()
    except OSError:
        pass
    else:
        raise AssertionError('Resource from another VPC was reachable')
endpoint=values['db']
with socket.create_connection((endpoint['Address'],endpoint['Port']),timeout=5) as raw:
    raw.sendall(struct.pack('!II',8,80877103)); assert raw.recv(1)==b'S'
    with context.wrap_socket(raw,server_hostname=endpoint['Address']) as secure:
        payload=struct.pack('!I',196608)+b'user\0developer\0database\0application\0\0'
        secure.sendall(struct.pack('!I',len(payload)+4)+payload)
        assert secure.recv(1)==b'R' # PostgreSQL authentication, through verified TLS.
for rejected in ['wrong-hostname', 'untrusted-ca']:
    verification=context if rejected=='wrong-hostname' else ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    endpoint=values['cache']
    try:
        with socket.create_connection((endpoint['Address'],endpoint['Port']),timeout=5) as raw:
            verification.wrap_socket(raw,server_hostname='invalid.example' if rejected=='wrong-hostname' else endpoint['Address']).close()
    except ssl.SSLCertVerificationError:
        pass
    else:
        raise AssertionError('Invalid TLS peer was accepted')
with connect(values['serverless']) as stream:
    command(stream,'PING'); assert read(stream.makefile('rb'))==b'PONG'
with connect(values['cache']) as subscriber,connect(values['cache']) as publisher:
    incoming=subscriber.makefile('rb'); replies=publisher.makefile('rb')
    if values['write']:
        command(publisher,'SET','native-persistence','value'); assert read(replies)==b'OK'
    command(publisher,'GET','native-persistence'); assert read(replies)==b'value'
    command(subscriber,'SUBSCRIBE','native-events'); assert read(incoming)==[b'subscribe',b'native-events',1]
    for index in range(30): command(publisher,'PUBLISH','native-events',index)
    for index in range(30):
        assert read(replies)==1
        assert read(incoming)==[b'message',b'native-events',str(index).encode()]
with socket.create_connection((values['lb'],values['port']),timeout=5) as stream:
    stream.sendall(b'GET / HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n')
    response=stream.makefile('rb').read()
    assert b'200 OK' in response and response.endswith(b'local resource'),response
with context.wrap_socket(socket.create_connection(tuple(values['api']),timeout=5),server_hostname=values['api'][0]) as stream:
    stream.sendall(b'GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n')
    assert b'200 OK' in stream.makefile('rb').read()
assert socket.gethostbyname('app.private.amazonaws.com')=='192.0.2.45'
assert socket.gethostbyname('sts.us-east-1.amazonaws.com')=='169.254.170.3'
assert socket.gethostbyname('sts.cn-north-1.amazonaws.com.cn')=='169.254.170.3'
try:
    with socket.create_connection(('169.254.170.3',443),timeout=5) as raw:
        context.wrap_socket(raw,server_hostname='unrelated.example').close()
except ssl.SSLError:
    pass
else:
    raise AssertionError('API issued a certificate for an unrelated hostname')
with context.wrap_socket(socket.create_connection(('sts.us-east-1.amazonaws.com',443),timeout=5),server_hostname='sts.us-east-1.amazonaws.com') as stream:
    stream.sendall(values['sts'].encode())
    response=stream.makefile('rb').read()
    assert b'200 OK' in response and b'<Account>000000000000</Account>' in response,response
print('verified')
'''


def test_native_resource_tls_pubsub_listener_updates_and_owner_restart(emulator):
    process, endpoint, database = emulator('--ecs-native', '--dns-bind', '127.0.0.1:0', '--qemu', os.environ['AWS_MOCK_QEMU'],
        '--qemu-img', os.environ['AWS_MOCK_QEMU_IMG'], '--ecs-image', os.environ['AWS_MOCK_ECS_IMAGE'])
    root=database.with_suffix(database.suffix+'.ecs')
    ecs,ec2,rds,cache,elb=(client(endpoint,name) for name in ['ecs','ec2','rds','elasticache','elbv2'])
    ecs.create_cluster(clusterName='app')
    vpc=ec2.create_vpc(CidrBlock='10.243.0.0/16')['Vpc']['VpcId']
    subnets=[ec2.create_subnet(VpcId=vpc,CidrBlock=f'10.243.{index}.0/24',AvailabilityZone=f'us-east-1{zone}')['Subnet']['SubnetId'] for index,zone in enumerate('ab',1)]
    r53=client(endpoint,'route53')
    zone=r53.create_hosted_zone(Name='private.amazonaws.com',CallerReference='native-resources',VPC={'VPCId':vpc,'VPCRegion':'us-east-1'})['HostedZone']['Id']
    r53.change_resource_record_sets(HostedZoneId=zone,ChangeBatch={'Changes':[{'Action':'CREATE','ResourceRecordSet':{
        'Name':'app.private.amazonaws.com','Type':'A','TTL':0,'ResourceRecords':[{'Value':'192.0.2.45'}]}}]})
    group=ec2.create_security_group(VpcId=vpc,GroupName='app',Description='native resource test')['GroupId']
    rds.create_db_subnet_group(DBSubnetGroupName='app',DBSubnetGroupDescription='app',SubnetIds=subnets)
    db=rds.create_db_instance(DBInstanceIdentifier='app',DBInstanceClass='db.t3.micro',Engine='postgres',EngineVersion='17',
        MasterUsername='developer',MasterUserPassword='local-password',DBName='application',AllocatedStorage=20,
        BackupRetentionPeriod=0,DBSubnetGroupName='app',VpcSecurityGroupIds=[group])['DBInstance']['Endpoint']
    cache.create_cache_subnet_group(CacheSubnetGroupName='app',CacheSubnetGroupDescription='app',SubnetIds=subnets)
    cached=cache.create_replication_group(ReplicationGroupId='app',ReplicationGroupDescription='app',Engine='valkey',EngineVersion='8.1',
        CacheNodeType='cache.t3.micro',NumCacheClusters=1,CacheSubnetGroupName='app',SecurityGroupIds=[group],
        TransitEncryptionEnabled=True,SnapshotRetentionLimit=0)['ReplicationGroup']['NodeGroups'][0]['PrimaryEndpoint']
    lb=elb.create_load_balancer(Name='app',Type='application',Scheme='internal',Subnets=subnets,SecurityGroups=[group])['LoadBalancers'][0]
    listener=elb.create_listener(LoadBalancerArn=lb['LoadBalancerArn'],Protocol='HTTP',Port=18081,
        DefaultActions=[{'Type':'fixed-response','FixedResponseConfig':{'StatusCode':'200','ContentType':'text/plain','MessageBody':'local resource'}}])['Listeners'][0]
    serverless=cache.create_serverless_cache(ServerlessCacheName='serverless',Engine='valkey',MajorEngineVersion='8',
        SubnetIds=subnets,SecurityGroupIds=[group])['ServerlessCache']['Endpoint']
    foreign_vpc=ec2.create_vpc(CidrBlock='10.244.0.0/16')['Vpc']['VpcId']
    foreign_subnets=[ec2.create_subnet(VpcId=foreign_vpc,CidrBlock=f'10.244.{i}.0/24',AvailabilityZone=f'us-east-1{z}')['Subnet']['SubnetId'] for i,z in enumerate('ab',1)]
    foreign_lb=elb.create_load_balancer(Name='foreign',Type='application',Scheme='internal',Subnets=foreign_subnets)['LoadBalancers'][0]
    elb.create_listener(LoadBalancerArn=foreign_lb['LoadBalancerArn'],Protocol='HTTP',Port=18081,
        DefaultActions=[{'Type':'fixed-response','FixedResponseConfig':{'StatusCode':'200'}}])
    # The resource is alive on the host; namespace isolation must block it.
    assert requests.get(f"http://{foreign_lb['DNSName']}:18081",timeout=5).status_code==200
    ecs.register_task_definition(family='resources',networkMode='awsvpc',requiresCompatibilities=['FARGATE'],cpu='256',memory='512',
        containerDefinitions=[{'name':'app','image':'docker.io/library/python:3.13-alpine','readonlyRootFilesystem':True,'user':'1000:1000','environment':[{'name':'SSL_CERT_FILE','value':'/app/custom-ca.pem'}],'entryPoint':['sh','-ec'],'command':['exec sleep 900'],'stopTimeout':2}])
    try:
        arn=ecs.run_task(cluster='app',taskDefinition='resources',launchType='FARGATE',networkConfiguration=configuration(subnets[0],group))['tasks'][0]['taskArn']
        def state(status):
            task=ecs.describe_tasks(cluster='app',tasks=[arn])['tasks'][0]
            if status=='RUNNING': assert task['lastStatus']!='STOPPED',task
            return task if task['lastStatus']==status else None
        running=until(lambda:state('RUNNING'),900)
        with sqlite3.connect(database) as connection:
            anchor=json.loads(connection.execute('SELECT internal FROM ecs_tasks WHERE arn=?',[arn]).fetchone()[0])['network']['anchor']
        namespace=json.loads(podman(root,'inspect',anchor))[0]['NetworkSettings']['SandboxKey']
        ssh=json.loads((root/'runtime.json').read_text())['ssh']
        command=['ssh','-T','-i',str(root/'key'),'-p',str(ssh),'-o','BatchMode=yes','-o','StrictHostKeyChecking=yes',
            '-o',f'UserKnownHostsFile={root}/known_hosts','root@127.0.0.1',shlex.join(['podman','exec','-i',running['containers'][0]['runtimeId'],'python3','-c',PROBE])]
        from urllib.parse import urlparse
        origin=urlparse(endpoint)
        values={'write':True,'db':db,'cache':cached,'serverless':serverless,'blocked':[[foreign_lb['DNSName'],18081]],'lb':lb['DNSName'],'port':18081,'api':[origin.hostname,origin.port]}
        from botocore.auth import SigV4Auth
        from botocore.awsrequest import AWSRequest
        from botocore.credentials import Credentials
        payload='Action=GetCallerIdentity&Version=2011-06-15'
        request=AWSRequest(method='POST',url='https://sts.us-east-1.amazonaws.com/',data=payload,
            headers={'Host':'sts.us-east-1.amazonaws.com','Content-Type':'application/x-www-form-urlencoded','Content-Length':str(len(payload)),'Connection':'close'})
        SigV4Auth(Credentials('000000000000','test'),'sts','us-east-1').add_auth(request)
        values['sts']='POST / HTTP/1.1\r\n'+''.join(f'{k}: {v}\r\n' for k,v in request.headers.items())+'\r\n'+payload
        last_error=''
        def probe():
            nonlocal last_error
            result=subprocess.run(command,input=json.dumps(values),text=True,capture_output=True,timeout=30)
            last_error=result.stderr
            return result.returncode==0
        def verified():
            try: until(probe)
            except AssertionError: pytest.fail(last_error)
        verified()
        values['write']=False
        elb.modify_listener(ListenerArn=listener['ListenerArn'],Port=18082)
        values['port']=18082
        verified()
        process.terminate(); assert process.wait(timeout=20)==0
        process,restored,_=emulator(); assert restored==endpoint
        until(lambda:state('RUNNING'))
        verified()
        rules=subprocess.check_output(command[:-1]+[shlex.join(['nsenter','--net='+namespace,'iptables','-t','nat','-S','AWS_EMULATED_RESOURCES'])],text=True)
        relay_ports={int(port) for port in re.findall(r'10\.0\.2\.2:(\d+)',rules)}
        assert relay_ports
        ecs.stop_task(cluster='app',task=arn)
        until(lambda:state('STOPPED'))
        def relays_closed():
            for port in relay_ports:
                try: socket.create_connection(('127.0.0.1',port),timeout=.2).close()
                except OSError: continue
                return False
            return True
        until(relays_closed)
    finally:
        process.terminate(); process.wait(timeout=20)
        try:qmp(root,'quit')
        except (OSError,ValueError):pass
