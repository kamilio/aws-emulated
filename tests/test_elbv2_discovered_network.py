"""Independent EC2 owns load-balancer networks and forwards actual guest targets."""
import json
import os
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest
import requests
from botocore.exceptions import ClientError

from test_discovered_logs import services, until
from test_elbv2 import backend, free_port, network
from test_instances import AMI, vm_tools
from test_autoscaling import wait_for
from test_service_discovery import publish
from test_sns import client


@pytest.fixture
def independent(services, emulator, tmp_path):
    binary = os.environ.get('AWS_MOCK_ELBV2_NETWORK_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_ELBV2_NETWORK_BINARY to cli,elbv2')
    ep, ee, ed = services('ec2')
    args = ('--service-endpoints',str(tmp_path/'endpoints.json'))
    process, endpoint, database = emulator(*args,executable=binary)
    services.endpoints.update({'elasticloadbalancing':endpoint,'acm':endpoint})
    publish(tmp_path,services.endpoints)
    return process,endpoint,database,ep,ee,ed,binary,args


def count(path, table, where='1'):
    with sqlite3.connect(path) as db: return db.execute(f'SELECT count(*) FROM {table} WHERE {where}').fetchone()[0]


def token(path, arn):
    with sqlite3.connect(path) as db: return db.execute("SELECT json_extract(internal,'$.network') FROM elbv2_resources WHERE arn=?",[arn]).fetchone()[0]


def internal(endpoint, action, payload, account='000000000000', region='us-east-1'):
    return requests.post(endpoint,json=payload,headers={'x-amz-target':'AwsEmulatedEc2.'+action,'authorization':f'AWS4-HMAC-SHA256 Credential={account}/19700101/{region}/ec2/aws4_request, SignedHeaders=host, Signature=local'},timeout=8)


@pytest.mark.parametrize('kind',['application','network'])
def test_network_updates_retries_scope_and_reference_cleanup(independent, services, emulator, kind):
    process,endpoint,database,ep,ee,ed,binary,args=independent
    ec2,elb=client(ee,'ec2'),client(endpoint,'elbv2')
    vpc,subnets=network(ec2)
    sg=ec2.create_security_group(VpcId=vpc,GroupName='initial',Description='initial')['GroupId']
    other_sg=ec2.create_security_group(VpcId=vpc,GroupName='replacement',Description='replacement')['GroupId']
    config=dict(Name='network',Type=kind,Subnets=subnets,SecurityGroups=[sg])
    lb=elb.create_load_balancer(**config)['LoadBalancers'][0];arn=lb['LoadBalancerArn']
    first=token(database,arn)
    assert elb.create_load_balancer(**config)['LoadBalancers'][0]['LoadBalancerArn']==arn
    until(lambda:count(database,'elbv2_networks')==1)
    assert count(ed,'ec2_elbv2_networks','released=0')==1
    for action,params in [(ec2.delete_subnet,{'SubnetId':subnets[0]}),(ec2.delete_security_group,{'GroupId':sg})]:
        with pytest.raises(ClientError,match='DependencyViolation'):action(**params)
    with pytest.raises(ClientError):elb.create_load_balancer(**dict(config,Name='duplicate-zone',Subnets=[subnets[0],subnets[0]]))
    other_vpc=ec2.create_vpc(CidrBlock='10.91.0.0/16')['Vpc']['VpcId']
    other=ec2.create_subnet(VpcId=other_vpc,CidrBlock='10.91.0.0/24')['Subnet']['SubnetId']
    with pytest.raises(ClientError):elb.set_subnets(LoadBalancerArn=arn,Subnets=[subnets[0],other])
    for other_api in [client(endpoint,'elbv2',account='111111111111'),client(endpoint,'elbv2',region='eu-west-1')]:
        with pytest.raises(ClientError):other_api.create_load_balancer(**config)
    assert token(database,arn)==first
    elb.set_security_groups(LoadBalancerArn=arn,SecurityGroups=[other_sg])
    until(lambda:count(database,'elbv2_networks')==1)
    ec2.delete_security_group(GroupId=sg)
    with pytest.raises(ClientError,match='DependencyViolation'):ec2.delete_security_group(GroupId=other_sg)
    replacements=[ec2.create_subnet(VpcId=vpc,CidrBlock=f'10.83.{i+10}.0/24',AvailabilityZone='us-east-1'+zone)['Subnet']['SubnetId'] for i,zone in enumerate(['a','b'])]
    elb.set_subnets(LoadBalancerArn=arn,Subnets=replacements)
    until(lambda:count(database,'elbv2_networks')==1)
    for subnet in subnets:ec2.delete_subnet(SubnetId=subnet)
    before=elb.describe_load_balancers(LoadBalancerArns=[arn])['LoadBalancers'][0]
    process.kill();process.wait(timeout=15);process,_,_=emulator(*args,executable=binary)
    ep.kill();ep.wait(timeout=15);services('ec2')
    assert elb.describe_load_balancers(LoadBalancerArns=[arn])['LoadBalancers'][0]==before
    with sqlite3.connect(database) as db:assert not db.execute("SELECT name FROM sqlite_master WHERE name='ec2_resources'").fetchall()
    if full:=os.environ.get('AWS_MOCK_ELBV2_NETWORK_FULL_BINARY'):
        process.kill();process.wait(timeout=15);emulator(*args,executable=full)
        assert client(endpoint,'ec2').describe_vpcs()['Vpcs']  # Only newly initialized local defaults.
        elb.set_security_groups(LoadBalancerArn=arn,SecurityGroups=[other_sg])
        until(lambda:count(database,'elbv2_networks')==1)
    elb.delete_load_balancer(LoadBalancerArn=arn)
    until(lambda:count(database,'elbv2_networks')==0)
    assert count(ed,'ec2_elbv2_networks','released=0')==0
    for subnet in replacements:ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_security_group(GroupId=other_sg);ec2.delete_vpc(VpcId=vpc)


def test_failed_writes_keep_previous_network_and_release_orphans(independent):
    _,endpoint,database,_,ee,ed,_,_=independent
    ec2,elb=client(ee,'ec2'),client(endpoint,'elbv2')
    vpc,subnets=network(ec2)
    config=dict(Name='atomic',Subnets=subnets)
    for path,table in [(ed,'ec2_elbv2_networks'),(database,'elbv2_resources')]:
        with sqlite3.connect(path) as db:db.execute(f"CREATE TRIGGER injected BEFORE INSERT ON {table} BEGIN SELECT RAISE(ABORT,'failed acquisition'); END")
        with pytest.raises(ClientError):elb.create_load_balancer(**config)
        with sqlite3.connect(path) as db:db.execute('DROP TRIGGER injected')
        until(lambda:count(database,'elbv2_networks')==0)
        assert count(ed,'ec2_elbv2_networks','released=0')==0
        assert elb.describe_load_balancers()['LoadBalancers']==[]
    lb=elb.create_load_balancer(**config)['LoadBalancers'][0];arn=lb['LoadBalancerArn']
    old=token(database,arn)
    sg=ec2.create_security_group(VpcId=vpc,GroupName='new',Description='new')['GroupId']
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER injected BEFORE UPDATE ON elbv2_resources BEGIN SELECT RAISE(ABORT,'failed update'); END")
    with pytest.raises(ClientError):elb.set_security_groups(LoadBalancerArn=arn,SecurityGroups=[sg])
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER injected')
    until(lambda:count(database,'elbv2_networks')==1)
    assert token(database,arn)==old and count(ed,'ec2_elbv2_networks','released=0')==1
    ec2.delete_security_group(GroupId=sg)
    for subnet in subnets:
        with pytest.raises(ClientError,match='DependencyViolation'):ec2.delete_subnet(SubnetId=subnet)
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER injected BEFORE DELETE ON elbv2_networks BEGIN SELECT RAISE(ABORT,'failed release acknowledgement'); END")
    elb.delete_load_balancer(LoadBalancerArn=arn)
    until(lambda:count(ed,'ec2_elbv2_networks','released=0')==0)
    assert count(database,'elbv2_networks')==1
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER injected')
    until(lambda:count(database,'elbv2_networks')==0)


def test_target_group_vpc_reference_late_acquisition_and_outage_cleanup(independent,services,emulator,tmp_path):
    process,endpoint,database,ep,ee,ed,binary,args=independent
    ec2,elb=client(ee,'ec2'),client(endpoint,'elbv2')
    vpc=ec2.create_vpc(CidrBlock='10.99.0.0/16')['Vpc']['VpcId']
    group=elb.create_target_group(Name='vpc',VpcId=vpc,TargetType='ip',Protocol='HTTP',Port=8080)['TargetGroups'][0]['TargetGroupArn']
    with pytest.raises(ClientError,match='DependencyViolation'):ec2.delete_vpc(VpcId=vpc)
    saved=token(database,group)
    request={'owner':group,'token':saved,'type':'targetgroup','vpcId':vpc}
    assert internal(ee,'AcquireLoadBalancerNetwork',request).status_code==200
    assert internal(ee,'AcquireLoadBalancerNetwork',dict(request,vpcId='different')).status_code==400
    for account,region in [('111111111111','us-east-1'),('000000000000','eu-west-1')]:
        assert internal(ee,'ReleaseLoadBalancerNetwork',request,account,region).status_code==400
    ep.kill();ep.wait(timeout=15)
    elb.delete_target_group(TargetGroupArn=group)
    assert count(database,'elbv2_networks')==1
    process.kill();process.wait(timeout=15);process,_,_=emulator('--endpoint',endpoint,executable=binary)
    services('ec2')
    with pytest.raises(ClientError,match='DependencyViolation'):ec2.delete_vpc(VpcId=vpc)
    process.kill();process.wait(timeout=15);emulator(*args,executable=binary)
    until(lambda:count(database,'elbv2_networks')==0)
    assert internal(ee,'AcquireLoadBalancerNetwork',request).status_code==400
    request['token']='abcdef0123456789abcdef0123456789'
    assert internal(ee,'ReleaseLoadBalancerNetwork',request).status_code==200
    assert internal(ee,'AcquireLoadBalancerNetwork',request).status_code==400
    ec2.delete_vpc(VpcId=vpc)


@contextmanager
def delayed(services,tmp_path):
    accepted,release=threading.Event(),threading.Event()
    calls=[];destination=services.endpoints['ec2']
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_POST(self):
            data=self.rfile.read(int(self.headers['content-length']))
            response=requests.post(destination,data=data,headers={k:v for k,v in self.headers.items() if k.lower() not in ['host','content-length']},timeout=8)
            if self.headers.get('x-amz-target','').endswith('AcquireLoadBalancerNetwork'):
                calls.append(json.loads(data));accepted.set();release.wait(8)
                self.close_connection=True;return
            self.send_response(response.status_code);self.send_header('content-length',str(len(response.content)))
            self.end_headers();self.wfile.write(response.content)
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    publish(tmp_path,dict(services.endpoints,ec2=f'http://127.0.0.1:{server.server_port}'))
    try:yield accepted,release,calls
    finally:
        release.set();server.shutdown();server.server_close();thread.join(timeout=5)
        publish(tmp_path,services.endpoints)


@pytest.mark.parametrize('crash',[False,True])
def test_lost_acquisition_response_is_released_after_failure_or_crash(independent,services,emulator,tmp_path,crash):
    process,endpoint,database,_,ee,ed,binary,args=independent
    ec2,elb=client(ee,'ec2'),client(endpoint,'elbv2')
    _,subnets=network(ec2)
    with delayed(services,tmp_path) as (accepted,release,calls),ThreadPoolExecutor() as pool:
        pending=pool.submit(elb.create_load_balancer,Name='interrupted',Subnets=subnets)
        assert accepted.wait(4)
        assert elb.describe_load_balancers()['LoadBalancers']==[]
        with pytest.raises(ClientError,match='DependencyViolation'):ec2.delete_subnet(SubnetId=subnets[0])
        if crash:
            process.kill();process.wait(timeout=15);emulator(*args,executable=binary)
            until(lambda:count(ed,'ec2_elbv2_networks','released=0')==0)
        release.set()
        with pytest.raises(Exception):pending.result(timeout=10)
        until(lambda:count(database,'elbv2_networks')==0)
        assert len(calls)==1 and internal(ee,'AcquireLoadBalancerNetwork',calls[0]).status_code==400
    for subnet in subnets:ec2.delete_subnet(SubnetId=subnet)


@pytest.mark.parametrize('kind',['application','network'])
def test_real_guest_instance_and_ip_targets_restarts_and_forwarding_rollback(independent,services,emulator,vm_tools,kind):
    process,endpoint,database,ep,ee,ed,binary,args=independent
    qemu,qemu_img,image=vm_tools
    ep.terminate();ep.wait(timeout=20)
    vm_args=('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}')
    ep,_,_=services('ec2',*vm_args)
    ec2,elb=client(ee,'ec2'),client(endpoint,'elbv2')
    vpc,subnets=network(ec2)
    user_data=Path('tests/terraform/instance/user-data.sh').read_text().replace('echo AWS_MOCK_USER_DATA_COMPLETED','sync\necho AWS_MOCK_USER_DATA_COMPLETED')
    instance=ec2.run_instances(ImageId=AMI,MinCount=1,MaxCount=1,InstanceType='t3.micro',SubnetId=subnets[0],UserData=user_data)['Instances'][0]
    lb=elb.create_load_balancer(Name='guest',Type=kind,Subnets=subnets)['LoadBalancers'][0];arn=lb['LoadBalancerArn']
    groups=[];urls=[]
    session=requests.Session();session.trust_env=False
    try:
        wait_for(lambda:ec2.get_console_output(InstanceId=instance['InstanceId']).get('Output',''),lambda v:'AWS_MOCK_USER_DATA_COMPLETED' in v,timeout=180)
        for target_type,target_id in [('instance',instance['InstanceId']),('ip',instance['PrivateIpAddress'])]:
            group=elb.create_target_group(Name=target_type,VpcId=vpc,TargetType=target_type,Protocol='TCP' if kind=='network' else 'HTTP',Port=8080,HealthCheckProtocol='HTTP',HealthCheckIntervalSeconds=5,HealthyThresholdCount=2)['TargetGroups'][0]['TargetGroupArn'];groups.append(group)
            request={'owner':group,'token':token(database,group),'type':target_type,'id':target_id,'port':8080}
            if target_type=='instance':
                with sqlite3.connect(ed) as db:db.execute("CREATE TRIGGER injected BEFORE UPDATE ON ec2_resources WHEN NEW.kind='instance' AND json_array_length(NEW.attributes,'$.ports')>json_array_length(OLD.attributes,'$.ports') BEGIN SELECT RAISE(ABORT,'failed forwarding'); END")
                assert internal(ee,'ResolveLoadBalancerTarget',request).status_code==500
                with sqlite3.connect(ed) as db:
                    assert db.execute("SELECT json_array_length(attributes,'$.ports') FROM ec2_resources WHERE kind='instance' AND id=?",[target_id]).fetchone()[0]==0
                    db.execute('DROP TRIGGER injected')
                with pytest.raises(ClientError):elb.register_targets(TargetGroupArn=group,Targets=[{'Id':'i-00000000000000000'}])
            assert internal(ee,'ResolveLoadBalancerTarget',request).status_code==200
            elb.register_targets(TargetGroupArn=group,Targets=[{'Id':target_id}])
            port=free_port()
            elb.create_listener(LoadBalancerArn=arn,Protocol='TCP' if kind=='network' else 'HTTP',Port=port,DefaultActions=[{'Type':'forward','TargetGroupArn':group}])
            urls.append(f'http://{lb["DNSName"]}:{port}')
        def application(url):
            try:return session.get(url,timeout=4).text
            except requests.RequestException:return ''
        for url in urls:wait_for(lambda:application(url),lambda v:'Terraform launched a real Linux application' in v,timeout=30)
        for group in groups:
            wait_for(lambda:elb.describe_target_health(TargetGroupArn=group)['TargetHealthDescriptions'],lambda v:v and v[0]['TargetHealth']['State']=='healthy',timeout=20)
        process.kill();process.wait(timeout=15);process,_,_=emulator(*args,executable=binary)
        for url in urls:assert 'Terraform launched a real Linux application' in application(url)
        if full:=os.environ.get('AWS_MOCK_ELBV2_NETWORK_FULL_BINARY'):
            process.kill();process.wait(timeout=15);process,_,_=emulator(*args,executable=full)
            assert client(endpoint,'ec2').describe_instances()['Reservations']==[]
            for url in urls:assert 'Terraform launched a real Linux application' in application(url)
        ep.kill();ep.wait(timeout=15)
        for url in urls:assert 'Terraform launched a real Linux application' not in application(url)
        ep,_,_=services('ec2',*vm_args)
        for url in urls:wait_for(lambda:application(url),lambda v:'Terraform launched a real Linux application' in v,timeout=180)
        ec2.terminate_instances(InstanceIds=[instance['InstanceId']])
        for group in groups:
            if ':targetgroup/instance/' in group:
                with pytest.raises(ClientError):elb.register_targets(TargetGroupArn=group,Targets=[{'Id':instance['InstanceId']}])
    finally:
        elb.delete_load_balancer(LoadBalancerArn=arn)
        for group in groups:elb.delete_target_group(TargetGroupArn=group)
        until(lambda:count(database,'elbv2_networks')==0)
        ec2.terminate_instances(InstanceIds=[instance['InstanceId']])


def test_saved_local_network_catalog_requires_its_original_module(independent,emulator):
    process,endpoint,database,_,_,_,binary,args=independent
    full=os.environ.get('AWS_MOCK_ELBV2_NETWORK_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_ELBV2_NETWORK_FULL_BINARY')
    process.kill();process.wait(timeout=15);process,_,_=emulator(*args,executable=full)
    ec2,elb=client(endpoint,'ec2'),client(endpoint,'elbv2')
    vpc,subnets=network(ec2)
    lb=elb.create_load_balancer(Name='local',Subnets=subnets)['LoadBalancers'][0]
    with backend('local') as (port,_):
        group=elb.create_target_group(Name='local',VpcId=vpc,Protocol='HTTP',Port=port,TargetType='ip')['TargetGroups'][0]['TargetGroupArn']
        elb.register_targets(TargetGroupArn=group,Targets=[{'Id':'127.0.0.1'}])
        listener_port=free_port()
        elb.create_listener(LoadBalancerArn=lb['LoadBalancerArn'],Port=listener_port,Protocol='HTTP',DefaultActions=[{'Type':'forward','TargetGroupArn':group}])
        session=requests.Session();session.trust_env=False
        url=f'http://{lb["DNSName"]}:{listener_port}'
        assert session.get(url,timeout=5).json()['backend']=='local'
        process.kill();process.wait(timeout=15);process,_,_=emulator(*args,executable=binary)
        assert session.get(url,timeout=5).status_code==502
        with pytest.raises(ClientError,match='Restore EC2'):
            elb.set_subnets(LoadBalancerArn=lb['LoadBalancerArn'],Subnets=subnets)
        assert count(database,'elbv2_networks')==0
        assert elb.describe_load_balancers()['LoadBalancers'][0]['LoadBalancerArn']==lb['LoadBalancerArn']
        process.kill();process.wait(timeout=15);emulator(*args,executable=full)
        assert session.get(url,timeout=5).json()['backend']=='local'
        elb.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn']);elb.delete_target_group(TargetGroupArn=group)


@pytest.mark.parametrize('account,region,partition',[('111111111111','cn-north-1','aws-cn'),('222222222222','us-gov-west-1','aws-us-gov')])
def test_independent_network_partition_and_explicit_nlb_groups(independent,account,region,partition):
    _,endpoint,database,_,ee,ed,_,_=independent
    ec2,elb=client(ee,'ec2',account,region),client(endpoint,'elbv2',account,region)
    vpc=ec2.create_vpc(CidrBlock='10.92.0.0/16')['Vpc']['VpcId']
    subnet=ec2.create_subnet(VpcId=vpc,CidrBlock='10.92.0.0/24',AvailabilityZone=region+'a')['Subnet']['SubnetId']
    lb=elb.create_load_balancer(Name='scoped',Type='network',Subnets=[subnet])['LoadBalancers'][0]
    assert lb['LoadBalancerArn'].startswith(f'arn:{partition}:elasticloadbalancing:{region}:{account}:')
    assert lb.get('SecurityGroups',[])==[]
    group=ec2.create_security_group(VpcId=vpc,GroupName='new',Description='new')['GroupId']
    with pytest.raises(ClientError,match='initial use'):elb.set_security_groups(LoadBalancerArn=lb['LoadBalancerArn'],SecurityGroups=[group])
    until(lambda:count(database,'elbv2_networks')==1)
    ec2.delete_security_group(GroupId=group)
    assert client(endpoint,'elbv2').describe_load_balancers()['LoadBalancers']==[]
    with pytest.raises(ClientError,match='DependencyViolation'):ec2.delete_subnet(SubnetId=subnet)
    elb.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])
    until(lambda:count(database,'elbv2_networks')==0)
    assert count(ed,'ec2_elbv2_networks','released=0')==0
    ec2.delete_subnet(SubnetId=subnet);ec2.delete_vpc(VpcId=vpc)


@pytest.mark.parametrize('local',[False,True])
def test_subnet_update_cannot_move_nlb_to_another_vpc(independent,emulator,local):
    process,endpoint,database,_,ee,_,_,args=independent
    if local:
        full=os.environ.get('AWS_MOCK_ELBV2_NETWORK_FULL_BINARY')
        if not full:pytest.skip('Set AWS_MOCK_ELBV2_NETWORK_FULL_BINARY')
        process.kill();process.wait(timeout=15);emulator(*args,executable=full)
        ee=endpoint
    ec2,elb=client(ee,'ec2'),client(endpoint,'elbv2')
    vpc,subnets=network(ec2)
    lb=elb.create_load_balancer(Name='fixed-vpc',Type='network',Subnets=subnets)['LoadBalancers'][0]
    other=ec2.create_vpc(CidrBlock='10.94.0.0/16')['Vpc']['VpcId']
    subnet=ec2.create_subnet(VpcId=other,CidrBlock='10.94.0.0/24')['Subnet']['SubnetId']
    with pytest.raises(ClientError,match='VPC') as failure:
        elb.set_subnets(LoadBalancerArn=lb['LoadBalancerArn'],Subnets=[subnet])
    assert failure.value.response['Error']['Code']=='InvalidConfigurationRequest'
    assert elb.describe_load_balancers()['LoadBalancers']==[lb]
    if not local:until(lambda:count(database,'elbv2_networks')==1)
    ec2.delete_subnet(SubnetId=subnet);ec2.delete_vpc(VpcId=other)
