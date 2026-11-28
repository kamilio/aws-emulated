import concurrent.futures
import http.server
import json
import socket
import threading
import time
import urllib.parse
from pathlib import Path

import pytest
import requests
from test_ec2_network import request, start
from test_instances import AMI, ec2_client, vm_tools, wait_application


@pytest.fixture
def external_servers():
    with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as sock:
        try:sock.connect(('192.0.2.1',80)); host=sock.getsockname()[0]
        except OSError:pytest.skip('Requires a host IPv4 interface')
    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'
        def log_message(self,*args):pass
        def do_GET(self):
            gate = self.server.gate
            if gate:
                self.server.entered.set(); gate.wait(8)
            body = json.dumps({'identity':'external-host','peer':self.client_address[0]}).encode()
            try:
                self.send_response(200);self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
            except (BrokenPipeError,ConnectionResetError):pass
    server = http.server.ThreadingHTTPServer((host,0),Handler)
    server.gate = None; server.entered = threading.Event()
    thread = threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    datagrams = socket.socket(socket.AF_INET,socket.SOCK_DGRAM);datagrams.bind((host,0));datagrams.settimeout(.2)
    stopped = threading.Event()
    def udp():
        while not stopped.is_set():
            try:
                body,peer=datagrams.recvfrom(65535)
                datagrams.sendto(b'external-host|'+peer[0].encode()+b'|'+body,peer)
            except socket.timeout:pass
    udp_thread=threading.Thread(target=udp,daemon=True);udp_thread.start()
    try:yield host,server,datagrams.getsockname()[1]
    finally:
        if server.gate:server.gate.set()
        stopped.set();udp_thread.join(2);datagrams.close()
        server.shutdown();server.server_close();thread.join(2)


@pytest.mark.parametrize('secondary',[False,True],ids=['primary','secondary'])
def test_private_nat_and_public_internet_routes_filter_live_tcp_udp_and_replies(emulator,vm_tools,external_servers,secondary):
    host,server,udp_port=external_servers
    process,endpoint,database=start(emulator,vm_tools);ec2=ec2_client(endpoint)
    vpc=ec2.create_vpc(CidrBlock='10.93.0.0/16')['Vpc']['VpcId']
    group=ec2.create_security_group(VpcId=vpc,GroupName='egress',Description='Native egress')['GroupId']
    ec2.authorize_security_group_ingress(GroupId=group,IpPermissions=[{'IpProtocol':'tcp','FromPort':8080,'ToPort':8080,'IpRanges':[{'CidrIp':'127.0.0.0/8'},{'CidrIp':'10.93.0.0/16'}]}])
    control_group=ec2.create_security_group(VpcId=vpc,GroupName='egress-control',Description='Control guest')['GroupId']
    ec2.authorize_security_group_ingress(GroupId=control_group,IpPermissions=[{'IpProtocol':'tcp','FromPort':8080,'ToPort':8080,'IpRanges':[{'CidrIp':'127.0.0.0/8'},{'CidrIp':'10.93.0.0/16'}]}])
    gateway=ec2.create_internet_gateway()['InternetGateway']['InternetGatewayId']
    ec2.attach_internet_gateway(InternetGatewayId=gateway,VpcId=vpc)
    allocation=ec2.allocate_address(Domain='vpc')['AllocationId']
    subnets,tables,associations,guests,acls=[],[],[],[],[]
    nat=None; unused=None
    try:
        for index in range(2):
            subnet=ec2.create_subnet(VpcId=vpc,CidrBlock=f'10.93.{index}.0/24')['Subnet']['SubnetId'];subnets.append(subnet)
            ec2.modify_subnet_attribute(SubnetId=subnet,MapPublicIpOnLaunch={'Value':index==0})
            table=ec2.create_route_table(VpcId=vpc)['RouteTable']['RouteTableId'];tables.append(table)
            associations.append(ec2.associate_route_table(RouteTableId=table,SubnetId=subnet)['AssociationId'])
            guests.append(ec2.run_instances(ImageId=AMI,InstanceType='t3.micro',MinCount=1,MaxCount=1,SubnetId=subnet,SecurityGroupIds=[control_group if index==0 else group],BlockDeviceMappings=[{'DeviceName':'/dev/sda1','Ebs':{'VolumeSize':25}}],UserData=Path('tests/terraform/ec2-network/user-data.sh').read_text())['Instances'][0])
        assert 'PublicIpAddress' not in guests[1]
        wait_application(guests[0]['PublicIpAddress'],ec2,guests[0]['InstanceId'])
        with requests.Session() as session:
            session.trust_env=False
            def private(path):
                url='http://'+guests[1]['PrivateIpAddress']+':8080'+path
                result=request(session,guests[0],'/fetch?url='+urllib.parse.quote(url,safe=''))
                assert 'error' not in result,result
                return result['response']
            deadline=time.monotonic()+150
            while True:
                try:identity=private('/')['identity'];break
                except AssertionError:
                    assert time.monotonic()<deadline,ec2.get_console_output(InstanceId=guests[1]['InstanceId'])
                    time.sleep(1)
            tcp=f'/stream?ip={host}&port={server.server_port}'
            udp=f'/datagram?ip={host}&port={udp_port}'
            primary_tcp=tcp
            source=''
            if secondary:
                for i,guest in enumerate(guests):
                    guest['secondary']=f'10.93.{i}.99'
                    ec2.assign_private_ip_addresses(NetworkInterfaceId=guest['NetworkInterfaces'][0]['NetworkInterfaceId'],PrivateIpAddresses=[guest['secondary']])
                request(session,guests[0],'/addresses?sync=1');private('/addresses?sync=1')
                source='&source='+guests[1]['secondary']
                tcp+=source;udp+=source
            def check(allowed):
                for path in [tcp,udp]:
                    result=private(path)
                    assert ('error' not in result)==allowed,result
                    if allowed:assert result['remote']=='external-host' and result['source']==host,result
            check(False)
            route={'RouteTableId':tables[1],'DestinationCidrBlock':'0.0.0.0/0'}
            ec2.create_route(**route,GatewayId=gateway);check(False)  # No public address on this ENI.
            public_route={'RouteTableId':tables[0],'DestinationCidrBlock':'0.0.0.0/0'}
            ec2.create_route(**public_route,GatewayId=gateway)
            assert 'error' not in request(session,guests[0],primary_tcp)
            if secondary:assert 'error' in request(session,guests[0],primary_tcp+'&name=secondary-igw&source='+guests[0]['secondary'])
            check(False)
            nat=ec2.create_nat_gateway(SubnetId=subnets[0],AllocationId=allocation)['NatGateway']['NatGatewayId']
            ec2.replace_route(**route,NatGatewayId=nat);check(True)
            result=private(f'/probe?transport=udp&ip={host}&port={udp_port}'+source)
            assert result['correct'] and result['received']==59904,result
            ec2.delete_route(**public_route);check(False)
            ec2.create_route(**public_route,GatewayId=gateway);check(True)
            # A more-specific unavailable next hop cannot fall back to the NAT route.
            unused=ec2.create_network_interface(SubnetId=subnets[0])['NetworkInterface']['NetworkInterfaceId']
            specific={'RouteTableId':tables[1],'DestinationCidrBlock':host+'/32'}
            ec2.create_route(**specific,NetworkInterfaceId=unused);check(False)
            ec2.delete_route(**specific);check(True)
            # Revoke egress: existing tracked sockets survive; fresh TCP is denied.
            outbound={'IpProtocol':'-1','IpRanges':[{'CidrIp':'0.0.0.0/0'}]}
            ec2.revoke_security_group_egress(GroupId=group,IpPermissions=[outbound]);check(True)
            assert 'error' in private(tcp+'&name=new')
            ec2.authorize_security_group_egress(GroupId=group,IpPermissions=[outbound])
            # Source and NAT-subnet ACLs both apply to existing connections and replies.
            for subnet in subnets:
                acl=ec2.create_network_acl(VpcId=vpc)['NetworkAcl']['NetworkAclId'];acls.append(acl)
                for egress in [False,True]:ec2.create_network_acl_entry(NetworkAclId=acl,RuleNumber=100,Protocol='-1',RuleAction='allow',Egress=egress,CidrBlock='0.0.0.0/0')
                association=next(a['NetworkAclAssociationId'] for row in ec2.describe_network_acls()['NetworkAcls'] for a in row['Associations'] if a['SubnetId']==subnet)
                ec2.replace_network_acl_association(NetworkAclId=acl,AssociationId=association)
                for egress in [False,True]:
                    ec2.create_network_acl_entry(NetworkAclId=acl,RuleNumber=50,Protocol='-1',RuleAction='deny',Egress=egress,CidrBlock=host+'/32');check(False)
                    ec2.delete_network_acl_entry(NetworkAclId=acl,RuleNumber=50,Egress=egress);check(True)
            # The response uses the NAT subnet return route, not the private outbound route.
            server.gate=threading.Event();server.entered.clear()
            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                pending=pool.submit(private,tcp+'&name=delayed')
                assert server.entered.wait(5)
                ec2.delete_route(**route);server.gate.set()
                assert pending.result(timeout=15)['remote']=='external-host'
            server.gate=None
            check(False)
            ec2.create_route(**route,NatGatewayId=nat);check(True)
            # An in-flight response cannot switch to another gateway after its NAT is deleted.
            server.gate=threading.Event();server.entered.clear()
            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                pending=pool.submit(private,tcp+'&name=deleted-nat')
                assert server.entered.wait(5)
                ec2.delete_nat_gateway(NatGatewayId=nat);server.gate.set()
                assert 'error' in pending.result(timeout=15)
            server.gate=None
            check(False)
            nat=ec2.create_nat_gateway(SubnetId=subnets[0],AllocationId=allocation)['NatGateway']['NatGatewayId']
            ec2.replace_route(**route,NatGatewayId=nat);check(True)
            process.kill();process.wait(timeout=15);start(emulator,vm_tools)
            wait_application(guests[0]['PublicIpAddress'],ec2,guests[0]['InstanceId'])
            deadline=time.monotonic()+150
            while True:
                try:assert private('/')['identity']==identity;break
                except AssertionError:
                    assert time.monotonic()<deadline
                    time.sleep(1)
            if secondary:private('/addresses?sync=1')
            check(True)
    finally:
        if server.gate:server.gate.set()
        for guest in guests:ec2.terminate_instances(InstanceIds=[guest['InstanceId']],Force=True)
        if nat:ec2.delete_nat_gateway(NatGatewayId=nat)
        if unused:ec2.delete_network_interface(NetworkInterfaceId=unused)
        for association in associations:ec2.disassociate_route_table(AssociationId=association)
        for table in tables:ec2.delete_route_table(RouteTableId=table)
        for subnet in subnets:ec2.delete_subnet(SubnetId=subnet)
        for acl in acls:ec2.delete_network_acl(NetworkAclId=acl)
        ec2.delete_security_group(GroupId=group)
        ec2.delete_security_group(GroupId=control_group)
        ec2.release_address(AllocationId=allocation)
        ec2.detach_internet_gateway(InternetGatewayId=gateway,VpcId=vpc)
        ec2.delete_internet_gateway(InternetGatewayId=gateway)
        ec2.delete_vpc(VpcId=vpc)
    assert not list(database.with_suffix('.ec2').iterdir())
