import base64
import json
import socket
import threading
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import boto3
import requests
from botocore.config import Config

from test_autoscaling import wait_for
from test_instances import ec2_client
from test_launch_templates import error


def client(endpoint,region='us-east-1',key='test'):
    return boto3.client('elbv2',endpoint_url=endpoint,region_name=region,aws_access_key_id=key,aws_secret_access_key='test',config=Config(retries={'max_attempts':0}))


def network(ec2):
    vpc=ec2.create_vpc(CidrBlock='10.83.0.0/16')['Vpc']['VpcId']
    subnets=[ec2.create_subnet(VpcId=vpc,CidrBlock=f'10.83.{index}.0/24',AvailabilityZone=f'us-east-1{zone}')['Subnet']['SubnetId'] for index,zone in enumerate(['a','b'])]
    return vpc,subnets


def free_port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1',0));return sock.getsockname()[1]


@contextmanager
def backend(label, host='127.0.0.1'):
    state={'healthy':True}
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path=='/health':
                self.send_response(200 if state['healthy'] else 503);self.end_headers();return
            if self.path=='/redirect':
                self.send_response(302);self.send_header('Location','/destination');self.end_headers();return
            if self.path=='/slow' and 'entered' in state:
                state['entered'].set()
                if 'started' in state:state['started'].put(label)
                assert state['release'].wait(10)
            size=int(self.headers.get('Content-Length',0))
            body=self.rfile.read(size)
            data=json.dumps({'backend':label,'path':self.path,'method':self.command,'headers':dict(self.headers),'body':base64.b64encode(body).decode()}).encode()
            self.send_response(200);self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(data)))
            self.send_header('Set-Cookie','a=one');self.send_header('Set-Cookie','b=two');self.send_header('Connection','x-private');self.send_header('x-private','secret');self.end_headers()
            if self.path=='/slow-body' and 'headers_done' in state:
                state['headers_done'].set();assert state['body_release'].wait(10)
            try:self.wfile.write(data)
            except (BrokenPipeError,ConnectionResetError):pass
        do_POST=do_GET
        def log_message(self,*args):pass
    class Server(ThreadingHTTPServer):
        address_family=socket.AF_INET6 if ':' in host else socket.AF_INET
    server=Server((host,0),Handler)
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    try:yield server.server_port,state
    finally:server.shutdown();server.server_close();thread.join(timeout=5)


def test_elbv2_real_http_rules_health_tags_restart_and_delete(emulator):
    process,endpoint,_=emulator();ec2=ec2_client(endpoint);api=client(endpoint)
    vpc,subnets=network(ec2)
    session=requests.Session();session.trust_env=False
    lb=api.create_load_balancer(Name='http-balancer',Subnets=subnets,Tags=[{'Key':'Environment','Value':'local'}])['LoadBalancers'][0]
    error('DependencyViolation',ec2.delete_subnet,SubnetId=subnets[0])
    lb_arn=lb['LoadBalancerArn'];port=free_port();url=f'http://{lb["DNSName"]}:{port}'
    with backend('first') as (first,first_state),backend('second') as (second,second_state):
        group=api.create_target_group(Name='http-targets',Protocol='HTTP',Port=first,VpcId=vpc,TargetType='ip',HealthCheckPath='/health',HealthCheckIntervalSeconds=5,HealthCheckTimeoutSeconds=2,HealthyThresholdCount=2,UnhealthyThresholdCount=2)['TargetGroups'][0]
        tg=group['TargetGroupArn']
        api.modify_target_group_attributes(TargetGroupArn=tg,Attributes=[{'Key':'deregistration_delay.timeout_seconds','Value':'2'}])
        api.register_targets(TargetGroupArn=tg,Targets=[{'Id':'127.0.0.1','Port':first},{'Id':'127.0.0.1','Port':second}])
        assert {t['TargetHealth']['Reason'] for t in api.describe_target_health(TargetGroupArn=tg)['TargetHealthDescriptions']}=={'Target.NotInUse'}
        listener=api.create_listener(LoadBalancerArn=lb_arn,Protocol='HTTP',Port=port,DefaultActions=[{'Type':'forward','TargetGroupArn':tg}])['Listeners'][0]
        lid=listener['ListenerArn']
        def health():return api.describe_target_health(TargetGroupArn=tg)['TargetHealthDescriptions']
        try:
            wait_for(health,lambda rows:len(rows)==2 and all(t['TargetHealth']['State']=='healthy' for t in rows))
            assert {session.get(url+'/hello?value=1',timeout=5).json()['backend'] for _ in range(4)}=={'first','second'}
            payload=b'\x00\xffbinary\n'
            response=session.post(url+'/echo',data=payload,headers={'X-Forwarded-For':'10.1.2.3','Connection':'x-hop','x-hop':'remove-me'},timeout=5)
            data=response.json();assert base64.b64decode(data['body'])==payload and data['method']=='POST'
            headers={k.lower():v for k,v in data['headers'].items()}
            assert headers['x-forwarded-for']=='10.1.2.3, 127.0.0.1' and headers['x-forwarded-proto']=='http' and headers['x-forwarded-port']==str(port)
            assert 'x-hop' not in headers and 'x-private' not in response.headers
            assert response.raw.headers.getlist('Set-Cookie')==['a=one','b=two']
            redirect=session.get(url+'/redirect',allow_redirects=False,timeout=5);assert redirect.status_code==302 and redirect.headers['Location']=='/destination'
            rule=api.create_rule(ListenerArn=lid,Priority=10,Conditions=[{'Field':'path-pattern','Values':['/fixed/*']}],Actions=[{'Type':'fixed-response','FixedResponseConfig':{'StatusCode':'418','ContentType':'text/plain','MessageBody':'local rule'}}],Tags=[{'Key':'Owner','Value':'test'}])['Rules'][0]
            redirect_rule=api.create_rule(ListenerArn=lid,Priority=20,Conditions=[{'Field':'path-pattern','PathPatternConfig':{'Values':['/old/*']}}],Actions=[{'Type':'redirect','RedirectConfig':{'StatusCode':'HTTP_302','Path':'/new/#{path}','Query':'#{query}'}}])['Rules'][0]
            assert session.get(url+'/fixed/example',timeout=5).text=='local rule'
            response=session.get(url+'/old/item?q=1',allow_redirects=False,timeout=5);assert response.status_code==302 and response.headers['Location']==url+'/new/old/item?q=1'
            error('PriorityInUse',api.set_rule_priorities,RulePriorities=[{'RuleArn':rule['RuleArn'],'Priority':20}])
            api.set_rule_priorities(RulePriorities=[{'RuleArn':rule['RuleArn'],'Priority':20},{'RuleArn':redirect_rule['RuleArn'],'Priority':10}])
            assert [r['Priority'] for r in api.describe_rules(ListenerArn=lid)['Rules']]==['10','20','default']
            api.add_tags(ResourceArns=[lb_arn,tg,lid],Tags=[{'Key':'Changed','Value':'yes'}])
            assert all({'Key':'Changed','Value':'yes'} in row['Tags'] for row in api.describe_tags(ResourceArns=[lb_arn,tg,lid])['TagDescriptions'])
            assert api.describe_target_groups(TargetGroupArns=[tg])['TargetGroups'][0]['LoadBalancerArns']==[lb_arn]
            assert client(endpoint,region='eu-west-1').describe_load_balancers()['LoadBalancers']==[]
            error('LoadBalancerNotFound',client(endpoint,key='111122223333').describe_load_balancers,LoadBalancerArns=[lb_arn])
            first_state['healthy']=False
            wait_for(health,lambda rows:any(t['Target']['Port']==first and t['TargetHealth']['State']=='unhealthy' for t in rows),timeout=20)
            assert {session.get(url,timeout=5).json()['backend'] for _ in range(3)}=={'second'}
            second_state['healthy']=False
            wait_for(health,lambda rows:all(t['TargetHealth']['State']=='unhealthy' for t in rows),timeout=20)
            assert {session.get(url,timeout=5).json()['backend'] for _ in range(4)}=={'first','second'}
            first_state['healthy']=True;second_state['healthy']=True
            wait_for(health,lambda rows:all(t['TargetHealth']['State']=='healthy' for t in rows),timeout=20)
            process.kill();process.wait(timeout=10);emulator()
            assert api.describe_load_balancers(LoadBalancerArns=[lb_arn])['LoadBalancers'][0]['DNSName']==lb['DNSName']
            assert session.get(url+'/fixed/persistent',timeout=5).text=='local rule'
            api.deregister_targets(TargetGroupArn=tg,Targets=[{'Id':'127.0.0.1','Port':first}])
            assert any(t['Target']['Port']==first and t['TargetHealth']['State']=='draining' for t in health())
            assert {session.get(url,timeout=5).json()['backend'] for _ in range(3)}=={'second'}
            wait_for(health,lambda rows:len(rows)==1)
            assert api.describe_target_health(TargetGroupArn=tg,Targets=[{'Id':'127.0.0.1','Port':first}])['TargetHealthDescriptions'][0]['TargetHealth']['Reason']=='Target.NotRegistered'
            error('ResourceInUse',api.delete_target_group,TargetGroupArn=tg)
            api.modify_load_balancer_attributes(LoadBalancerArn=lb_arn,Attributes=[{'Key':'deletion_protection.enabled','Value':'true'}])
            error('OperationNotPermitted',api.delete_load_balancer,LoadBalancerArn=lb_arn)
        finally:
            api.modify_load_balancer_attributes(LoadBalancerArn=lb_arn,Attributes=[{'Key':'deletion_protection.enabled','Value':'false'}])
            api.delete_load_balancer(LoadBalancerArn=lb_arn);api.delete_target_group(TargetGroupArn=tg)
            for subnet in subnets:ec2.delete_subnet(SubnetId=subnet)
            ec2.delete_vpc(VpcId=vpc)
        assert api.describe_listeners()['Listeners']==[] and api.describe_rules()['Rules']==[]
        assert api.describe_target_groups()['TargetGroups']==[]


def test_elbv2_listener_failures_pagination_and_module_switch(emulator):
    import os
    import sqlite3
    import pytest
    ec2_binary=os.environ.get('AWS_MOCK_EC2_ONLY_BINARY')
    elb_binary=os.environ.get('AWS_MOCK_ELBV2_ONLY_BINARY')
    if not ec2_binary or not elb_binary:pytest.skip('Set standalone EC2 and ELBv2 binary paths')
    process,endpoint,database=emulator();ec2=ec2_client(endpoint);api=client(endpoint)
    vpc,subnets=network(ec2);session=requests.Session();session.trust_env=False
    lbs=[api.create_load_balancer(Name=name,Subnets=subnets)['LoadBalancers'][0] for name in ['module-first','module-second']]
    page=api.describe_load_balancers(PageSize=1);assert len(page['LoadBalancers'])==1
    next_page=api.describe_load_balancers(PageSize=1,Marker=page['NextMarker']);assert len(next_page['LoadBalancers'])==1 and next_page['LoadBalancers'][0]!=page['LoadBalancers'][0]
    error('ValidationError',client(endpoint,region='eu-west-1').describe_load_balancers,PageSize=1,Marker=page['NextMarker'])
    lb=lbs[0];port=free_port();action=[{'Type':'fixed-response','FixedResponseConfig':{'StatusCode':'200','MessageBody':'persistent listener'}}]
    with socket.socket() as conflict:
        conflict.bind((lb['DNSName'],port));conflict.listen()
        error('InvalidConfigurationRequest',api.create_listener,LoadBalancerArn=lb['LoadBalancerArn'],Protocol='HTTP',Port=port,DefaultActions=action)
        assert api.describe_listeners(LoadBalancerArn=lb['LoadBalancerArn'])['Listeners']==[]
    listener=api.create_listener(LoadBalancerArn=lb['LoadBalancerArn'],Protocol='HTTP',Port=port,DefaultActions=action)['Listeners'][0]
    url=f'http://{lb["DNSName"]}:{port}';assert session.get(url,timeout=5).text=='persistent listener'
    replacement=free_port()
    with socket.socket() as conflict:
        conflict.bind((lb['DNSName'],replacement));conflict.listen()
        error('InvalidConfigurationRequest',api.modify_listener,ListenerArn=listener['ListenerArn'],Port=replacement)
    assert api.describe_listeners(ListenerArns=[listener['ListenerArn']])['Listeners'][0]['Port']==port
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_listener_update BEFORE UPDATE ON elbv2_resources WHEN NEW.kind='listener' BEGIN SELECT RAISE(ABORT,'listener fault'); END")
    error('InternalError',api.modify_listener,ListenerArn=listener['ListenerArn'],Port=replacement)
    with socket.socket() as available:available.bind((lb['DNSName'],replacement))
    assert session.get(url,timeout=5).text=='persistent listener'
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_listener_update')
    process.kill();process.wait(timeout=10);process,_,_=emulator(executable=ec2_binary)
    error('NotImplemented',api.describe_load_balancers)
    error('DependencyViolation',ec2.delete_subnet,SubnetId=subnets[0])
    process.kill();process.wait(timeout=10);process,_,_=emulator(executable=elb_binary)
    assert session.get(url,timeout=5).text=='persistent listener'
    assert len(api.describe_load_balancers()['LoadBalancers'])==2
    for lb in lbs:api.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])
    process.kill();process.wait(timeout=10);emulator(executable=ec2_binary)
    for subnet in subnets:ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_vpc(VpcId=vpc)


def test_create_retries_preserve_resources_targets_and_listener_sockets(emulator):
    from concurrent.futures import ThreadPoolExecutor
    process,endpoint,_=emulator();ec2=ec2_client(endpoint);api=client(endpoint);vpc,subnets=network(ec2)
    tags=[{'Key':'Environment','Value':'local'},{'Key':'Owner','Value':'test'}]
    lb_args={'Name':'replayed-lb','Subnets':subnets,'Tags':tags}
    with ThreadPoolExecutor(max_workers=4) as pool:
        lbs=list(pool.map(lambda _:api.create_load_balancer(**lb_args)['LoadBalancers'][0],range(8)))
    assert all(lb==lbs[0] for lb in lbs);lb=lbs[0];lb_arn=lb['LoadBalancerArn']
    assert api.create_load_balancer(**{**lb_args,'Subnets':list(reversed(subnets)),'Tags':list(reversed(tags)),'SecurityGroups':lb['SecurityGroups'],'Scheme':'internet-facing','Type':'application','IpAddressType':'ipv4'})['LoadBalancers']==[lb]
    error('DuplicateLoadBalancerName',api.create_load_balancer,**{**lb_args,'Scheme':'internal'})
    error('DuplicateLoadBalancerName',api.create_load_balancer,**{**lb_args,'Tags':[{'Key':'Owner','Value':'changed'}]})
    tg_args={'Name':'replayed-target','Protocol':'HTTP','Port':free_port(),'VpcId':vpc,'Tags':tags,'TargetType':'ip'}
    tg=api.create_target_group(**tg_args)['TargetGroups'][0]['TargetGroupArn']
    api.register_targets(TargetGroupArn=tg,Targets=[{'Id':'127.0.0.1'}])
    api.modify_target_group_attributes(TargetGroupArn=tg,Attributes=[{'Key':'deregistration_delay.timeout_seconds','Value':'0'}])
    listener_args={'LoadBalancerArn':lb_arn,'Port':free_port(),'Protocol':'HTTP','DefaultActions':[{'Type':'forward','TargetGroupArn':tg}]}
    listener=api.create_listener(**listener_args)['Listeners'][0]
    assert api.create_listener(**{**listener_args,'DefaultActions':[{'Type':'forward','Order':1,'ForwardConfig':{'TargetGroups':[{'TargetGroupArn':tg,'Weight':1}]}}]})['Listeners']==[listener]
    error('DuplicateListener',api.create_listener,**{**listener_args,'DefaultActions':[{'Type':'fixed-response','FixedResponseConfig':{'StatusCode':'200','MessageBody':'different'}}]})
    repeated=api.create_target_group(**{**tg_args,'Tags':list(reversed(tags)),'ProtocolVersion':'HTTP1','IpAddressType':'ipv4'})
    assert repeated['TargetGroups'][0]['TargetGroupArn']==tg and repeated['TargetGroups'][0]['LoadBalancerArns']==[lb_arn]
    error('DuplicateTargetGroupName',api.create_target_group,**{**tg_args,'Port':tg_args['Port']-1})
    # Keep an active fixed response while replaying a different listener after restart.
    fixed_args={'LoadBalancerArn':lb_arn,'Port':free_port(),'Protocol':'HTTP','DefaultActions':[{'Type':'fixed-response','FixedResponseConfig':{'StatusCode':'200','ContentType':'text/plain','MessageBody':'retry-safe'}}]}
    fixed=api.create_listener(**fixed_args)['Listeners'][0]
    assert api.create_listener(**{**fixed_args,'DefaultActions':[{'Type':'fixed-response','FixedResponseConfig':{'StatusCode':'200','MessageBody':'retry-safe'}}]})['Listeners']==[fixed]
    session=requests.Session();session.trust_env=False;url=f'http://{lb["DNSName"]}:{fixed_args["Port"]}'
    assert session.get(url,timeout=5).text=='retry-safe'
    process.kill();process.wait(timeout=10);emulator()
    assert api.create_load_balancer(**lb_args)['LoadBalancers']==[lb]
    assert api.create_listener(**fixed_args)['Listeners']==[fixed]
    assert api.create_listener(**listener_args)['Listeners']==[listener]
    assert api.create_target_group(**tg_args)['TargetGroups'][0]['TargetGroupArn']==tg
    assert len(api.describe_load_balancers()['LoadBalancers'])==1 and len(api.describe_target_groups()['TargetGroups'])==1
    assert len(api.describe_listeners(LoadBalancerArn=lb_arn)['Listeners'])==2
    assert session.get(url,timeout=5).text=='retry-safe'
    assert len(api.describe_target_health(TargetGroupArn=tg)['TargetHealthDescriptions'])==1
    assert {a['Key']:a['Value'] for a in api.describe_target_group_attributes(TargetGroupArn=tg)['Attributes']}['deregistration_delay.timeout_seconds']=='0'
    api.delete_load_balancer(LoadBalancerArn=lb_arn);api.delete_target_group(TargetGroupArn=tg)
    for subnet in subnets:ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_vpc(VpcId=vpc)
