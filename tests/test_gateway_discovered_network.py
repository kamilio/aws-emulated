"""Independent EC2 owns VPC-link references and reaches real private guests."""
import json
import os
import socket
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest
import requests
from botocore.exceptions import ClientError

from test_apigatewayv2_discovery import gateway
from test_apigatewayv2_vpc_links import create_link
from test_autoscaling import wait_for
from test_cloudmap_independent import operation, register
from test_cloudmap_independent_gateway import independent_gateway, registry, services
from test_discovered_logs import until
from test_elbv2 import network
from test_instances import AMI, ec2_client, vm_tools
from test_service_discovery import publish
from test_servicediscovery import client as cloud_client
from test_sns import client

pytestmark = pytest.mark.parametrize('independent_gateway',['remote-network'],indirect=True)


def count(path,table,where='1'):
    with sqlite3.connect(path) as db:return db.execute(f'SELECT count(*) FROM {table} WHERE {where}').fetchone()[0]


def internal(endpoint,action,payload,account='000000000000',region='us-east-1'):
    return requests.post(endpoint,json=payload,headers={'x-amz-target':'AwsEmulatedEc2.'+action,'authorization':f'AWS4-HMAC-SHA256 Credential={account}/19700101/{region}/ec2/aws4_request, SignedHeaders=host, Signature=local'},timeout=8)


@contextmanager
def acquisition(services,tmp_path,lose=False):
    accepted, release = threading.Event(),threading.Event()
    calls = []
    endpoint = services.endpoints['ec2']
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_POST(self):
            data = self.rfile.read(int(self.headers['content-length']))
            action = self.headers.get('x-amz-target','').split('.')[-1]
            response = requests.post(endpoint,data=data,headers={k:v for k,v in self.headers.items() if k.lower() not in ['host','content-length']},timeout=8)
            if action == 'AcquireGatewayNetwork':
                calls.append(json.loads(data));accepted.set();release.wait(12)
                if lose:self.close_connection=True;return
            try:
                self.send_response(response.status_code);self.send_header('content-length',str(len(response.content)))
                self.end_headers();self.wfile.write(response.content)
            except (BrokenPipeError,ConnectionResetError):pass
    server = ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread = threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    publish(tmp_path,dict(services.endpoints,ec2=f'http://127.0.0.1:{server.server_port}'))
    try:yield accepted,release,calls
    finally:
        release.set();server.shutdown();server.server_close();thread.join(timeout=5)
        publish(tmp_path,services.endpoints)


def test_network_validation_scope_tags_protection_and_restarts(independent_gateway,services,emulator):
    process, endpoint, database, _, _, _, source, args = independent_gateway
    ep, ee, ed = services.ec2
    ec2, api = ec2_client(ee),client(endpoint,'apigatewayv2')
    vpc, subnets = network(ec2)
    sg = ec2.create_security_group(VpcId=vpc,GroupName='gateway',Description='gateway')['GroupId']
    lid = create_link(api,subnets,[sg])['VpcLinkId']
    default = create_link(api,subnets)['VpcLinkId']
    group = api.get_vpc_link(VpcLinkId=default)['SecurityGroupIds'][0]
    assert ec2.describe_security_groups(GroupIds=[group])['SecurityGroups'][0]['GroupName']=='default'
    arn = f'arn:aws:apigateway:us-east-1::/vpclinks/{lid}'
    api.tag_resource(ResourceArn=arn,Tags={'Env':'dev'});api.update_vpc_link(VpcLinkId=lid,Name='renamed')
    other = ec2.create_vpc(CidrBlock='10.84.0.0/16')['Vpc']['VpcId']
    other_subnet = ec2.create_subnet(VpcId=other,CidrBlock='10.84.0.0/24')['Subnet']['SubnetId']
    other_sg = ec2.create_security_group(VpcId=other,GroupName='other',Description='other')['GroupId']
    for ids,groups in [([],[]),([subnets[0]]*2,[]),([subnets[0],other_subnet],[]),(subnets,[other_sg]),(subnets,[sg,sg]),(['subnet-00000000000000000'],[])]:
        with pytest.raises(ClientError):create_link(api,ids,groups)
    for foreign in [client(endpoint,'apigatewayv2',account='111111111111'),client(endpoint,'apigatewayv2',region='eu-west-1')]:
        with pytest.raises(ClientError):create_link(foreign,subnets)
        assert foreign.get_vpc_links()['Items']==[]
    assert count(ed,'ec2_gateway_networks','released=0')==2
    assert count(database,'apigateway_networks')==2
    for action,values in [(ec2.delete_subnet,{'SubnetId':subnets[0]}),(ec2.delete_security_group,{'GroupId':sg})]:
        with pytest.raises(ClientError,match='DependencyViolation'):action(**values)
    with sqlite3.connect(database) as db:assert not db.execute("SELECT name FROM sqlite_master WHERE name='ec2_resources'").fetchall()
    process.kill();process.wait(timeout=15);process,_,_=emulator(*args,executable=source)
    ep.kill();ep.wait(timeout=15);services('ec2')
    assert api.get_vpc_link(VpcLinkId=lid)['Name']=='renamed' and api.get_tags(ResourceArn=arn)['Tags']=={'Env':'dev'}
    with pytest.raises(ClientError,match='DependencyViolation'):ec2.delete_subnet(SubnetId=subnets[0])
    api.delete_vpc_link(VpcLinkId=lid);api.delete_vpc_link(VpcLinkId=default)
    until(lambda:count(database,'apigateway_networks')==0)
    assert count(ed,'ec2_gateway_networks','released=0')==0
    ec2.delete_security_group(GroupId=sg)
    for subnet in subnets:ec2.delete_subnet(SubnetId=subnet)


def test_failed_source_and_destination_writes_preserve_cleanup(independent_gateway,services):
    _, endpoint, database, _, _, _, _, _ = independent_gateway
    _, ee, ed = services.ec2
    ec2, api = ec2_client(ee),client(endpoint,'apigatewayv2')
    _, subnets = network(ec2)
    for path,sql in [(ed,"CREATE TRIGGER injected BEFORE INSERT ON ec2_gateway_networks BEGIN SELECT RAISE(ABORT,'failed EC2 receipt'); END"),(database,"CREATE TRIGGER injected BEFORE INSERT ON apigateway_vpc_links BEGIN SELECT RAISE(ABORT,'failed gateway commit'); END")]:
        with sqlite3.connect(path) as db:db.execute(sql)
        with pytest.raises(ClientError):create_link(api,subnets)
        assert api.get_vpc_links()['Items']==[] and count(ed,'ec2_gateway_networks','released=0')==0
        with sqlite3.connect(path) as db:db.execute('DROP TRIGGER injected')
        until(lambda:count(database,'apigateway_networks')==0)
    lid = create_link(api,subnets)['VpcLinkId']
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER injected BEFORE DELETE ON apigateway_networks BEGIN SELECT RAISE(ABORT,'failed cleanup acknowledgement'); END")
    api.delete_vpc_link(VpcLinkId=lid)
    until(lambda:count(ed,'ec2_gateway_networks','released=0')==0)
    assert count(database,'apigateway_networks')==1
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER injected')
    until(lambda:count(database,'apigateway_networks')==0)


def test_cleanup_survives_outage_missing_discovery_and_restarts(independent_gateway,services,emulator):
    process, endpoint, database, _, _, _, source, args = independent_gateway
    ep, ee, ed = services.ec2
    ec2, api = ec2_client(ee),client(endpoint,'apigatewayv2')
    _, subnets = network(ec2)
    lid = create_link(api,subnets)['VpcLinkId']
    ep.kill();ep.wait(timeout=15)
    api.delete_vpc_link(VpcLinkId=lid)
    assert api.get_vpc_links()['Items']==[] and count(database,'apigateway_networks')==1
    process.kill();process.wait(timeout=15);process,_,_=emulator('--endpoint',endpoint,executable=source)
    services('ec2')
    with pytest.raises(ClientError,match='DependencyViolation'):ec2.delete_subnet(SubnetId=subnets[0])
    assert count(database,'apigateway_networks')==1
    process.kill();process.wait(timeout=15);emulator(*args,executable=source)
    until(lambda:count(database,'apigateway_networks')==0)
    for subnet in subnets:ec2.delete_subnet(SubnetId=subnet)


@pytest.mark.parametrize('crash',[False,True])
def test_lost_acquisition_response_and_process_crash(independent_gateway,services,emulator,tmp_path,crash):
    process, endpoint, database, _, _, _, source, args = independent_gateway
    _, ee, ed = services.ec2
    ec2, api = ec2_client(ee),client(endpoint,'apigatewayv2')
    _, subnets = network(ec2)
    with acquisition(services,tmp_path,lose=True) as (accepted,release,calls),ThreadPoolExecutor() as pool:
        pending = pool.submit(create_link,api,subnets)
        assert accepted.wait(5)
        api.create_api(Name='unrelated',ProtocolType='HTTP')
        assert api.get_vpc_links()['Items']==[]
        with pytest.raises(ClientError,match='DependencyViolation'):ec2.delete_subnet(SubnetId=subnets[0])
        if crash:
            process.kill();process.wait(timeout=15)
            emulator(*args,executable=source)
            until(lambda:count(ed,'ec2_gateway_networks','released=0')==0)
        release.set()
        with pytest.raises(Exception):pending.result(timeout=12)
        until(lambda:count(database,'apigateway_networks')==0)
        assert len(calls)==1
        assert internal(ee,'AcquireGatewayNetwork',calls[0]).status_code==400
    assert api.get_vpc_links()['Items']==[] and count(ed,'ec2_gateway_networks','released=0')==0
    for subnet in subnets:ec2.delete_subnet(SubnetId=subnet)


def test_remote_network_identity_and_late_acquisition(independent_gateway,services):
    _, _, _, _, _, _, _, _ = independent_gateway
    _, ee, ed = services.ec2
    ec2 = ec2_client(ee);_,subnets=network(ec2)
    owner='arn:aws:apigateway:us-east-1:000000000000:/vpclinks/0123456789'
    request={'owner':owner,'subnetIds':subnets,'securityGroupIds':[]}
    first=internal(ee,'AcquireGatewayNetwork',request)
    assert first.status_code==200,first.text
    assert internal(ee,'AcquireGatewayNetwork',request).json()==first.json()
    assert internal(ee,'AcquireGatewayNetwork',dict(request,subnetIds=subnets[:1])).status_code==400
    for account,region in [('111111111111','us-east-1'),('000000000000','eu-west-1')]:
        assert internal(ee,'ReleaseGatewayNetwork',{'owner':owner},account,region).status_code==400
        assert internal(ee,'ResolveGatewayTarget',{'owner':owner,'address':'127.0.0.1','port':8080},account,region).status_code==400
    assert count(ed,'ec2_gateway_networks','released=0')==1
    assert internal(ee,'ReleaseGatewayNetwork',{'owner':owner}).status_code==200
    assert internal(ee,'AcquireGatewayNetwork',request).status_code==400
    request['owner']=owner[:-10]+'abcdef0123'
    assert internal(ee,'ReleaseGatewayNetwork',{'owner':request['owner']}).status_code==200
    assert internal(ee,'AcquireGatewayNetwork',request).status_code==400


def test_real_guest_traffic_forwarding_rollback_and_independent_restarts(independent_gateway,services,emulator,vm_tools):
    process, endpoint, database, _, _, _, source, args = independent_gateway
    ep, ee, ed = services.ec2
    qemu,qemu_img,image=vm_tools
    ep.terminate();ep.wait(timeout=20)
    vm_args=('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}')
    ep,_,_=services('ec2',*vm_args)
    ec2,cloud=ec2_client(ee),cloud_client(services.endpoints['servicediscovery'])
    vpc,subnets=network(ec2)
    instance=ec2.run_instances(ImageId=AMI,MinCount=1,MaxCount=1,InstanceType='t3.micro',SubnetId=subnets[0],UserData=Path('tests/terraform/instance/user-data.sh').read_text().replace('echo AWS_MOCK_USER_DATA_COMPLETED','sync\necho AWS_MOCK_USER_DATA_COMPLETED'))['Instances'][0]
    ns,svc=registry(cloud,vpc);register(cloud,svc,address=instance['PrivateIpAddress'],AWS_INSTANCE_PORT='8080')
    api,aid,_,link,url=gateway(endpoint,subnets,svc['Arn'])
    try:
        wait_for(lambda:ec2.get_console_output(InstanceId=instance['InstanceId']).get('Output',''),lambda v:'AWS_MOCK_USER_DATA_COMPLETED' in v,timeout=180)
        with sqlite3.connect(ed) as db:db.execute("CREATE TRIGGER fail_forward BEFORE UPDATE ON ec2_resources WHEN NEW.kind='instance' AND json_array_length(NEW.attributes,'$.ports')>json_array_length(OLD.attributes,'$.ports') BEGIN SELECT RAISE(ABORT,'failed guest forwarding'); END")
        assert requests.get(url,timeout=8).status_code==502
        with sqlite3.connect(ed) as db:
            address,ports=db.execute("SELECT json_extract(attributes,'$.localAddress'),json_array_length(attributes,'$.ports') FROM ec2_resources WHERE kind='instance'").fetchone()
            assert ports==0
            db.execute('DROP TRIGGER fail_forward')
        with socket.socket() as listener:listener.bind((address,8080))
        def application():
            try:return requests.get(url,timeout=5).text
            except requests.RequestException:return ''
        wait_for(application,lambda v:'Terraform launched a real Linux application' in v,timeout=30)
        process.kill();process.wait(timeout=15);process,_,_=emulator(*args,executable=source)
        assert 'Terraform launched a real Linux application' in application()
        if combined:=os.environ.get('AWS_MOCK_GATEWAY_NETWORK_COMBINED_BINARY'):
            process.kill();process.wait(timeout=15);process,_,_=emulator(*args,executable=combined)
            assert client(endpoint,'ec2').describe_instances()['Reservations']==[]
            assert 'Terraform launched a real Linux application' in application()
        ep.kill();ep.wait(timeout=15)
        assert requests.get(url,timeout=8).status_code==502
        ep,_,_=services('ec2',*vm_args)
        wait_for(application,lambda v:'Terraform launched a real Linux application' in v,timeout=180)
        process.kill();process.wait(timeout=15);process,_,_=emulator('--endpoint',endpoint,executable=source)
        assert requests.get(url,timeout=8).status_code==502
        process.kill();process.wait(timeout=15);emulator(*args,executable=source)
        assert 'Terraform launched a real Linux application' in application()
    finally:
        api.delete_api(ApiId=aid);api.delete_vpc_link(VpcLinkId=link)
        until(lambda:count(database,'apigateway_networks')==0)
        operation(cloud,cloud.deregister_instance(ServiceId=svc['Id'],InstanceId='one'));cloud.delete_service(Id=svc['Id']);operation(cloud,cloud.delete_namespace(Id=ns['Id']))
        ec2.terminate_instances(InstanceIds=[instance['InstanceId']])


@pytest.mark.parametrize('account,region,partition',[('111111111111','cn-north-1','aws-cn'),('222222222222','us-gov-west-1','aws-us-gov')])
def test_independent_network_scope_in_other_partitions(independent_gateway,services,account,region,partition):
    _,endpoint,database,_,_,_,_,_=independent_gateway
    _,ee,_=services.ec2
    ec2=client(ee,'ec2',account,region);api=client(endpoint,'apigatewayv2',account,region)
    vpc=ec2.create_vpc(CidrBlock='10.94.0.0/16')['Vpc']['VpcId']
    subnet=ec2.create_subnet(VpcId=vpc,CidrBlock='10.94.0.0/24',AvailabilityZone=region+'a')['Subnet']['SubnetId']
    lid=create_link(api,[subnet])['VpcLinkId']
    owner=f'arn:{partition}:apigateway:{region}:{account}:/vpclinks/{lid}'
    result=internal(ee,'ResolveGatewayTarget',{'owner':owner,'address':'::1','port':8080},account,region)
    assert result.status_code==200 and result.json()=={'owner':owner,'address':'::1'},result.text
    assert internal(ee,'ResolveGatewayTarget',{'owner':owner,'address':'localhost','port':8080},account,region).status_code==400
    assert internal(ee,'ResolveGatewayTarget',{'owner':owner,'address':'127.0.0.1','port':0},account,region).status_code==400
    assert client(endpoint,'apigatewayv2').get_vpc_links()['Items']==[]
    with pytest.raises(ClientError,match='InvalidSubnetID.NotFound'):ec2_client(ee).describe_subnets(SubnetIds=[subnet])
    api.delete_vpc_link(VpcLinkId=lid)
    until(lambda:count(database,'apigateway_networks')==0)
    ec2.delete_subnet(SubnetId=subnet);ec2.delete_vpc(VpcId=vpc)
