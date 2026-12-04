"""Real DNS forwarding and native EC2 workloads with an independent Resolver owner."""
import http.client
import json
import os
from pathlib import Path
import socketserver
import sqlite3
import struct
import threading

import dns.flags
import dns.message
import dns.rcode
import dns.rrset
import pytest
import requests

from test_discovered_logs import services
from test_rds import client
from test_route53resolver import network
from test_route53_dns import values
from test_service_discovery import publish
from test_instances import AMI, vm_tools
from test_ec2_cpu_options import instance
from test_ec2_route53 import packet, ready, lookup
from test_ebs_attachments import network as guest_network
from test_route53 import client as route53, change, record


@pytest.fixture
def authority():
    running = []
    def start(value='192.0.2.42', mode='answer'):
        state = {'value':value,'mode':mode,'queries':[]}
        def answer(wire, tcp):
            request = dns.message.from_wire(wire)
            name = request.question[0].name.to_text()
            state['queries'].append((name,tcp))
            if state['mode'] == 'drop': return None
            reply = dns.message.make_response(request)
            reply.flags |= dns.flags.RA
            if state['mode'] == 'refused': reply.set_rcode(dns.rcode.REFUSED)
            elif state['mode'] == 'negative': reply.set_rcode(dns.rcode.NXDOMAIN)
            elif state['mode'] == 'mismatch':
                reply.id = (reply.id+1)%65536
                reply.answer.append(dns.rrset.from_text(name,0,'IN','A','192.0.2.99'))
            elif state['mode'] == 'truncated' and not tcp: reply.flags |= dns.flags.TC
            elif state['mode'] == 'alias': reply.answer.append(dns.rrset.from_text(name,0,'IN','CNAME',state['value']))
            elif state['mode'] == 'large':
                reply.answer.append(dns.rrset.from_text(name,0,'IN','TXT',*['"'+str(i)+'x'*180+'"' for i in range(16)]))
            elif request.question[0].rdtype == 1:
                reply.answer.append(dns.rrset.from_text(name,0,'IN','A',state['value']))
            return reply.to_wire()
        class UDP(socketserver.BaseRequestHandler):
            def handle(self):
                wire, sock = self.request
                reply = answer(wire,False)
                if reply is not None: sock.sendto(reply,self.client_address)
        class TCP(socketserver.StreamRequestHandler):
            def handle(self):
                length = self.rfile.read(2)
                if len(length)!=2: return
                reply=answer(self.rfile.read(struct.unpack('!H',length)[0]),True)
                if reply is not None: self.wfile.write(struct.pack('!H',len(reply))+reply)
        tcp=socketserver.ThreadingTCPServer(('127.0.0.1',0),TCP)
        tcp.daemon_threads=True
        udp=socketserver.ThreadingUDPServer(tcp.server_address,UDP)
        udp.daemon_threads=True
        for server in [tcp,udp]:
            worker=threading.Thread(target=server.serve_forever,daemon=True);worker.start()
            running.append((server,worker))
        state['target']={'Ip':'127.0.0.1','Port':tcp.server_address[1]}
        return state
    yield start
    for server,worker in reversed(running):
        server.shutdown();server.server_close();worker.join(timeout=5)


def rule(api,vpc,domain,targets=(),kind='FORWARD',name='forward'):
    args=dict(CreatorRequestId=name,Name=name,RuleType=kind,DomainName=domain)
    if kind == 'FORWARD': args.update(ResolverEndpointId='rslvr-out-local',TargetIps=list(targets))
    doc=api.create_resolver_rule(**args)['ResolverRule']
    api.associate_resolver_rule(ResolverRuleId=doc['Id'],VPCId=vpc)
    return doc


def rpc(endpoint,vpc,name,account='test',region='us-east-1',kind='A'):
    request=dns.message.make_query(name,kind)
    with requests.Session() as http:
        http.trust_env=False
        response=http.post(endpoint,json={'VpcId':vpc,'Packet':list(request.to_wire())},headers={
            'x-amz-target':'AwsEmulatedResolver.ResolveVpcQuery',
            'authorization':f'AWS4-HMAC-SHA256 Credential={account}/19700101/{region}/route53resolver/aws4_request, SignedHeaders=host, Signature=local'},timeout=8)
    if response.status_code != 200:return response,None
    wire=response.json()['Packet']
    reply=dns.message.from_wire(bytes(wire)) if wire is not None else None
    if reply: assert reply.id == request.id and reply.question == request.question
    return response,reply


def test_longest_rule_system_override_scope_and_live_updates(services,authority):
    _,ec2_endpoint,_=services('ec2')
    source,endpoint,_=services('route53resolver')
    ec2,vpc,_,_=network(ec2_endpoint);api=client(endpoint,'route53resolver')
    first=authority();second=authority('192.0.2.77')
    broad=rule(api,vpc,'corp.internal',[first['target']])
    assert values(rpc(endpoint,vpc,'app.corp.internal')[1])=={'192.0.2.42'}
    assert rpc(endpoint,vpc,'notcorp.internal')[1] is None
    narrow=rule(api,vpc,'branch.corp.internal',[second['target']],name='narrow')
    assert values(rpc(endpoint,vpc,'app.branch.corp.internal')[1])=={'192.0.2.77'}
    system=rule(api,vpc,'local.branch.corp.internal',kind='SYSTEM',name='system')
    assert rpc(endpoint,vpc,'app.local.branch.corp.internal')[1] is None
    for scope in [dict(account='111122223333'),dict(region='eu-west-1')]:
        assert rpc(endpoint,vpc,'app.corp.internal',**scope)[1] is None
    assert rpc(endpoint,'vpc-other','app.corp.internal')[1] is None
    api.disassociate_resolver_rule(ResolverRuleId=narrow['Id'],VPCId=vpc)
    assert values(rpc(endpoint,vpc,'app.branch.corp.internal')[1])=={'192.0.2.42'}
    api.update_resolver_rule(ResolverRuleId=broad['Id'],Config={'TargetIps':[second['target']]})
    source.kill();source.wait(timeout=10);services('route53resolver')
    assert values(rpc(endpoint,vpc,'app.corp.internal')[1])=={'192.0.2.77'}
    rule(api,vpc,'.',[first['target']],name='root')
    assert values(rpc(endpoint,vpc,'root.example.test')[1])=={'192.0.2.42'}
    for name in ['ip-10-0-0-4.ec2.internal','ip-10-0-0-4.eu-west-1.compute.internal','api.localhost.floci.io','localhost']:
        assert rpc(endpoint,vpc,name)[1] is None
    assert not any('ec2.internal' in name for name,_ in first['queries'])


@pytest.mark.parametrize('mode',['drop','mismatch','refused'])
def test_failed_targets_retry_and_never_fall_back_to_public_dns(services,authority,mode):
    _,ec2_endpoint,_=services('ec2');_,endpoint,_=services('route53resolver')
    _,vpc,_,_=network(ec2_endpoint);api=client(endpoint,'route53resolver')
    failed=authority(mode=mode);healthy=authority()
    doc=rule(api,vpc,'example.com',[failed['target'],healthy['target']])
    for _ in range(4): assert values(rpc(endpoint,vpc,'example.com')[1])=={'192.0.2.42'}
    api.update_resolver_rule(ResolverRuleId=doc['Id'],Config={'TargetIps':[failed['target']]})
    response,reply=rpc(endpoint,vpc,'example.com')
    assert response.status_code==500 and reply is None
    negative=authority(mode='negative')
    api.update_resolver_rule(ResolverRuleId=doc['Id'],Config={'TargetIps':[negative['target']]})
    assert rpc(endpoint,vpc,'example.com')[1].rcode()==dns.rcode.NXDOMAIN


def test_forwarder_recovers_truncated_udp_over_tcp(services,authority):
    _,ec2_endpoint,_=services('ec2');_,endpoint,_=services('route53resolver')
    _,vpc,_,_=network(ec2_endpoint);api=client(endpoint,'route53resolver')
    target=authority(mode='truncated');rule(api,vpc,'tcp.internal',[target['target']])
    assert values(rpc(endpoint,vpc,'tcp.internal')[1])=={'192.0.2.42'}
    assert target['queries']==[('tcp.internal.',False),('tcp.internal.',True)]


def test_native_guest_forwarding_private_zone_override_outage_restart_and_module_change(emulator,services,vm_tools,authority,tmp_path):
    qemu,qemu_img,image=vm_tools
    source_binary=os.environ['AWS_MOCK_EC2_ROUTE53_BINARY']
    args=('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}','--service-endpoints',str(tmp_path/'endpoints.json'))
    process,endpoint,database=emulator(*args,executable=source_binary)
    services.endpoints['ec2']=endpoint
    owner,resolver_endpoint,_=services('route53resolver')
    api=client(resolver_endpoint,'route53resolver');ec2=client(endpoint,'ec2');r53=route53(endpoint)
    vpc,subnet,group=guest_network(ec2)
    ec2.modify_vpc_attribute(VpcId=vpc,EnableDnsHostnames={'Value':True})
    target=authority('127.0.0.1')
    forward=rule(api,vpc,'corp.internal',[target['target']])
    rule(api,vpc,'local.corp.internal',kind='SYSTEM',name='system')
    zone=r53.create_hosted_zone(Name='corp.internal',CallerReference='zone',VPC={'VPCId':vpc,'VPCRegion':'us-east-1'})['HostedZone']['Id']
    change(r53,zone,('CREATE',record('api.corp.internal',values=('192.0.2.99',))),('CREATE',record('app.local.corp.internal',values=('127.0.0.2',))),('CREATE',record('alias.local.corp.internal','CNAME',('api.corp.internal.',))))
    iid=ec2.run_instances(ImageId=AMI,InstanceType='t3.micro',MinCount=1,MaxCount=1,SubnetId=subnet,SecurityGroupIds=[group],
        UserData=Path('tests/terraform/ec2-route53/user-data.sh').read_text(),MetadataOptions={'HttpEndpoint':'disabled'})['Instances'][0]['InstanceId']
    connection=None
    try:
        original=ready(ec2,iid)
        def connect():return http.client.HTTPConnection(instance(ec2,iid)['PublicIpAddress'],8080,timeout=30)
        connection=connect()
        for tcp in [False,True]:
            assert values(packet(connection,'api.corp.internal',tcp=tcp))=={'127.0.0.1'}
            assert values(packet(connection,'app.local.corp.internal',tcp=tcp))=={'127.0.0.2'}
            assert values(packet(connection,'alias.local.corp.internal',tcp=tcp))=={'api.corp.internal.','127.0.0.1'}
        assert lookup(connection,'api.corp.internal',fetch=True)['application']['identity']==original['identity']
        target['mode']='alias';target['value']='app.local.corp.internal.'
        assert values(packet(connection,'outside.corp.internal'))=={'app.local.corp.internal.','127.0.0.2'}
        target['mode']='large'
        assert packet(connection,'large.corp.internal','TXT').flags & dns.flags.TC
        assert len(values(packet(connection,'large.corp.internal','TXT',tcp=True)))==16
        assert len(values(packet(connection,'large.corp.internal','TXT',edns=True)))==16
        target['mode']='answer';target['value']='127.0.0.3'
        owner.kill();owner.wait(timeout=10)
        assert packet(connection,'api.corp.internal').rcode()==dns.rcode.SERVFAIL
        assert not any(value.to_text()=='192.0.2.99' for rr in packet(connection,'api.corp.internal').answer for value in rr)
        owner,_,_=services('route53resolver')
        assert values(packet(connection,'api.corp.internal'))=={'127.0.0.3'}
        connection.close();connection=None
        process.kill();process.wait(timeout=15)
        # Adding the Resolver module must retain the independently bound owner.
        process,_,_=emulator(*args,executable=os.environ['AWS_MOCK_BINARY'])
        assert ready(ec2,iid)['identity']==original['identity']
        connection=connect();assert values(packet(connection,'api.corp.internal'))=={'127.0.0.3'}
        with sqlite3.connect(database) as db:
            assert db.execute('SELECT owner FROM dns_resolver_owners WHERE vpc=?',[vpc]).fetchone()[0]=='remote'
            assert db.execute('SELECT count(*) FROM resolver_resources').fetchone()[0]==0
        publish(tmp_path,{'ec2':endpoint})
        assert packet(connection,'api.corp.internal').rcode()==dns.rcode.SERVFAIL
        publish(tmp_path,services.endpoints)
        assert values(packet(connection,'api.corp.internal'))=={'127.0.0.3'}
        api.disassociate_resolver_rule(ResolverRuleId=forward['Id'],VPCId=vpc)
        assert values(packet(connection,'api.corp.internal'))=={'192.0.2.99'}
    finally:
        if connection:connection.close()
        ec2.terminate_instances(InstanceIds=[iid],Force=True)
