import json
import os
import socket
import socketserver
import threading
from contextlib import contextmanager
import sqlite3
from pathlib import Path

import pytest
import requests
from botocore.exceptions import ClientError

from test_ec2_acls import client, failure
from test_instances import AMI, vm_tools, wait_application


def test_interface_associations_reassignment_atomicity_scope_and_legacy(emulator):
    binary = os.environ.get('AWS_MOCK_EC2_BINARY')
    process, endpoint, database = emulator(executable=binary)
    ec2 = client(endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.75.0.0/16')['Vpc']['VpcId']
    ec2.modify_vpc_attribute(VpcId=vpc, EnableDnsHostnames={'Value': True})
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock='10.75.0.0/24')['Subnet']['SubnetId']
    interfaces = [ec2.create_network_interface(SubnetId=subnet)['NetworkInterface'] for _ in range(2)]
    addresses = [ec2.allocate_address(Domain='vpc') for _ in range(2)]
    ids = [a['AllocationId'] for a in addresses]
    eni = [i['NetworkInterfaceId'] for i in interfaces]
    def read(i): return ec2.describe_addresses(AllocationIds=[ids[i]])['Addresses'][0]
    def interface(i): return ec2.describe_network_interfaces(NetworkInterfaceIds=[eni[i]])['NetworkInterfaces'][0]
    failure('Gateway.NotAttached', ec2.associate_address, AllocationId=ids[0], NetworkInterfaceId=eni[0])
    igw = ec2.create_internet_gateway()['InternetGateway']['InternetGatewayId']
    ec2.attach_internet_gateway(InternetGatewayId=igw, VpcId=vpc)
    try:
        failure('MissingParameter', ec2.associate_address, AllocationId=ids[0])
        failure('InvalidParameterCombination', ec2.associate_address, AllocationId=ids[0], NetworkInterfaceId=eni[0], InstanceId='i-00000000000000000')
        failure('InvalidParameterValue', ec2.associate_address, AllocationId=ids[0], NetworkInterfaceId=eni[0], PrivateIpAddress='10.75.0.99')
        ec2.assign_private_ip_addresses(NetworkInterfaceId=eni[0], PrivateIpAddresses=['10.75.0.99'])
        secondary = ec2.associate_address(AllocationId=ids[0], NetworkInterfaceId=eni[0], PrivateIpAddress='10.75.0.99')['AssociationId']
        assert 'Association' not in interface(0)
        ec2.disassociate_address(AssociationId=secondary)
        association = ec2.associate_address(AllocationId=ids[0], NetworkInterfaceId=eni[0])['AssociationId']
        assert ec2.associate_address(AllocationId=ids[0], NetworkInterfaceId=eni[0], AllowReassociation=False)['AssociationId'] == association
        assert read(0)['NetworkInterfaceOwnerId'] == '123456789012'
        assert read(0)['PrivateIpAddress'] == interfaces[0]['PrivateIpAddress']
        binding = interface(0)['Association']
        assert binding['AllocationId'] == ids[0] and binding['PublicIp'] == addresses[0]['PublicIp']
        assert binding['PublicDnsName'].startswith('ec2-')
        assert interface(0)['PrivateIpAddresses'][0]['Association'] == binding
        for name, value in [('association-id', association), ('network-interface-id', eni[0]), ('private-ip-address', interfaces[0]['PrivateIpAddress']), ('network-interface-owner-id', '123456789012')]:
            assert [a['AllocationId'] for a in ec2.describe_addresses(Filters=[{'Name': name, 'Values': [value]}])['Addresses']] == [ids[0]]
        failure('DependencyViolation', ec2.detach_internet_gateway, InternetGatewayId=igw, VpcId=vpc)
        failure('Resource.AlreadyAssociated', ec2.associate_address, AllocationId=ids[0], NetworkInterfaceId=eni[1], AllowReassociation=False)
        assert read(0)['AssociationId'] == association
        for other in [client(endpoint, region='us-west-2'), client(endpoint, account='234567890123')]:
            failure('InvalidAllocationID.NotFound', other.associate_address, AllocationId=ids[0], NetworkInterfaceId=eni[0])
            other.disassociate_address(AssociationId=association)
            isolated = other.allocate_address(Domain='vpc')
            assert isolated['PublicIp'] not in [a['PublicIp'] for a in addresses]
            other.release_address(AllocationId=isolated['AllocationId'])
        assert read(0)['AssociationId'] == association
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER fail_eip BEFORE UPDATE ON ec2_resources WHEN NEW.kind='elastic-ip' BEGIN SELECT RAISE(FAIL,'injected EIP checkpoint failure'); END")
        with pytest.raises(ClientError): ec2.associate_address(AllocationId=ids[0], NetworkInterfaceId=eni[1])
        assert read(0)['AssociationId'] == association and 'Association' not in interface(1)
        assert interface(0)['Association']['AssociationId'] == association
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_eip')
        replacement = ec2.associate_address(AllocationId=ids[1], NetworkInterfaceId=eni[0])['AssociationId']
        assert 'AssociationId' not in read(0) and read(1)['AssociationId'] == replacement
        moved = ec2.associate_address(PublicIp=addresses[1]['PublicIp'], NetworkInterfaceId=eni[1])['AssociationId']
        assert moved != replacement and 'Association' not in interface(0)
        process.kill(); process.wait(timeout=15); emulator(executable=binary)
        assert read(1)['AssociationId'] == moved and interface(1)['Association']['AssociationId'] == moved
        ec2.disassociate_address(AssociationId=moved)
        ec2.disassociate_address(AssociationId=moved)
        assert 'AssociationId' not in read(1) and 'Association' not in interface(1)
        ec2.associate_address(AllocationId=ids[1], NetworkInterfaceId=eni[1])
        ec2.delete_network_interface(NetworkInterfaceId=eni[1]); eni.pop()
        assert 'AssociationId' not in read(1)
        # Keep existing documentation-range allocations stable and usable by NAT.
        with sqlite3.connect(database) as db:
            db.execute("UPDATE ec2_resources SET document=json_set(document,'$.publicIp','203.0.113.24') WHERE kind='elastic-ip' AND id=?", (ids[0],))
        failure('NotImplemented', ec2.associate_address, AllocationId=ids[0], NetworkInterfaceId=eni[0])
        assert read(0)['PublicIp'] == '203.0.113.24'
        nat = ec2.create_nat_gateway(SubnetId=subnet, AllocationId=ids[0])['NatGateway']
        assert nat['NatGatewayAddresses'][0]['PublicIp'] == '203.0.113.24'
        failure('OperationNotPermitted', ec2.disassociate_address, AssociationId=nat['NatGatewayAddresses'][0]['AssociationId'])
        ec2.delete_nat_gateway(NatGatewayId=nat['NatGatewayId'])
    finally:
        for a in ec2.describe_addresses()['Addresses']:
            if 'AssociationId' in a: ec2.disassociate_address(AssociationId=a['AssociationId'])
            ec2.release_address(AllocationId=a['AllocationId'])
        for id in eni: ec2.delete_network_interface(NetworkInterfaceId=id)
        ec2.delete_subnet(SubnetId=subnet)
        ec2.detach_internet_gateway(InternetGatewayId=igw, VpcId=vpc)
        ec2.delete_internet_gateway(InternetGatewayId=igw)
        ec2.delete_vpc(VpcId=vpc)


@contextmanager
def intercept_forwarding(database, instance, fault, endpoint):
    with sqlite3.connect(database) as db:
        original, seed = db.execute("SELECT json_extract(attributes,'$.qmpPort'),json_extract(attributes,'$.seedToken') FROM ec2_resources WHERE kind='instance' AND id=?", (instance,)).fetchone()
    injected = threading.Event()
    tokens = []
    class Proxy(socketserver.BaseRequestHandler):
        def handle(self):
            with socket.create_connection(('127.0.0.1', original), timeout=10) as upstream:
                source = upstream.makefile('rwb'); target = self.request.makefile('rwb')
                target.write(source.readline()); target.flush()
                while line := target.readline():
                    command = json.loads(line)
                    source.write(line); source.flush()
                    while reply := source.readline():
                        value = json.loads(reply)
                        operation = 'hostfwd_remove' if fault == 'remove-response' else 'hostfwd_add'
                        if ('return' in value and command.get('arguments', {}).get('command-line', '').startswith(operation) and not injected.is_set()):
                            injected.set()
                            if fault == 'metadata':
                                with requests.Session() as session:
                                    session.trust_env = False
                                    response = session.put(f'{endpoint}/__aws_mock/ec2/{instance}/{seed}/imds/latest/api/token', headers={'X-aws-ec2-metadata-token-ttl-seconds': '21600'}, timeout=5)
                                    response.raise_for_status(); tokens.append(response.text)
                            elif fault == 'checkpoint':
                                with sqlite3.connect(database) as db:
                                    db.execute("CREATE TRIGGER fail_eip_commit BEFORE UPDATE ON ec2_resources WHEN NEW.kind='elastic-ip' BEGIN SELECT RAISE(FAIL,'injected post-forwarding checkpoint failure'); END")
                            else: return
                        target.write(reply); target.flush()
                        if 'return' in value or 'error' in value: break
    with socketserver.ThreadingTCPServer(('127.0.0.1', 0), Proxy) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
        with sqlite3.connect(database) as db:
            db.execute("UPDATE ec2_resources SET attributes=json_set(attributes,'$.qmpPort',?) WHERE kind='instance' AND id=?", (server.server_address[1], instance))
        try: yield injected, tokens
        finally:
            with sqlite3.connect(database) as db:
                db.execute('DROP TRIGGER IF EXISTS fail_eip_commit')
                db.execute("UPDATE ec2_resources SET attributes=json_set(attributes,'$.qmpPort',?) WHERE kind='instance' AND id=?", (original, instance))
            server.shutdown(); thread.join(timeout=10)


def test_guest_elastic_ip_movement_stop_restart_conflict_and_termination(emulator, vm_tools):
    binary = os.environ.get('AWS_MOCK_EC2_BINARY')
    qemu, qemu_img, image = vm_tools
    process, endpoint, database = emulator('--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}', executable=binary)
    ec2 = client(endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.76.0.0/16')['Vpc']['VpcId']
    ec2.modify_vpc_attribute(VpcId=vpc, EnableDnsHostnames={'Value': True})
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock='10.76.0.0/24')['Subnet']['SubnetId']
    ec2.modify_subnet_attribute(SubnetId=subnet, MapPublicIpOnLaunch={'Value': True})
    group = ec2.create_security_group(VpcId=vpc, GroupName='eip', Description='Guest HTTP')['GroupId']
    ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[{'IpProtocol': 'tcp', 'FromPort': 8080, 'ToPort': 8080, 'IpRanges': [{'CidrIp': '127.0.0.0/8'}]}])
    igw = ec2.create_internet_gateway()['InternetGateway']['InternetGatewayId']
    ec2.attach_internet_gateway(InternetGatewayId=igw, VpcId=vpc)
    addresses = [ec2.allocate_address(Domain='vpc') for _ in range(2)]
    eni = ec2.create_network_interface(SubnetId=subnet, Groups=[group])['NetworkInterface']['NetworkInterfaceId']
    guests = []
    def describe(i): return ec2.describe_instances(InstanceIds=[guests[i]])['Reservations'][0]['Instances'][0]
    def identity(i): return json.loads(wait_application(describe(i)['PublicIpAddress'], ec2, guests[i]))['identity']
    sticky = requests.Session()
    sticky.trust_env = False
    def unused(ip):
        with socket.socket() as stream:
            stream.settimeout(1)
            assert stream.connect_ex((ip, 8080)) != 0
    try:
        ec2.associate_address(AllocationId=addresses[1]['AllocationId'], NetworkInterfaceId=eni)
        script = Path('tests/terraform/ec2-network/user-data.sh').read_text().replace('latest/meta-data/instance-id', 'latest/meta-data/public-ipv4')
        launch = dict(ImageId=AMI, InstanceType='t3.micro', MinCount=1, MaxCount=1, UserData=script, MetadataOptions={'HttpTokens': 'optional'})
        guests.append(ec2.run_instances(**launch, SubnetId=subnet, SecurityGroupIds=[group])['Instances'][0]['InstanceId'])
        guests.append(ec2.run_instances(**launch, NetworkInterfaces=[{'NetworkInterfaceId': eni, 'DeviceIndex': 0, 'DeleteOnTermination': False}])['Instances'][0]['InstanceId'])
        before = [identity(i) for i in range(2)]
        auto = describe(0)['PublicIpAddress']
        assert sticky.get(f'http://{auto}:8080/', timeout=5).json()['identity'] == before[0]
        assert describe(1)['PublicIpAddress'] == addresses[1]['PublicIp']
        request = dict(AllocationId=addresses[0]['AllocationId'], InstanceId=guests[0])
        # Force a real host bind conflict after old forwarding has been removed.
        with socket.socket() as blocker:
            blocker.bind((addresses[0]['PublicIp'], 8080)); blocker.listen()
            with pytest.raises(ClientError) as conflict: ec2.associate_address(**request)
            assert 'Could not set up host forwarding rule' in conflict.value.response['Error']['Message']
        assert describe(0)['PublicIpAddress'] == auto and identity(0) == before[0]
        assert 'AssociationId' not in ec2.describe_addresses(AllocationIds=[addresses[0]['AllocationId']])['Addresses'][0]
        # Fail the checkpoint or lose QMP replies after commands take effect.
        for fault in ['checkpoint', 'add-response', 'remove-response']:
            with intercept_forwarding(database, guests[0], fault, endpoint) as (injected, _):
                with pytest.raises(ClientError) as checkpoint: ec2.associate_address(**request)
                assert injected.is_set() and checkpoint.value.response['Error']['Code'] == 'InternalError'
            assert describe(0)['PublicIpAddress'] == auto and identity(0) == before[0]
            assert sticky.get(f'http://{auto}:8080/', timeout=5).json()['identity'] == before[0]
            assert 'AssociationId' not in ec2.describe_addresses(AllocationIds=[addresses[0]['AllocationId']])['Addresses'][0]
        with intercept_forwarding(database, guests[0], 'metadata', endpoint) as (injected, tokens):
            association = ec2.associate_address(**request)['AssociationId']
            assert injected.is_set() and len(tokens) == 1
        with sqlite3.connect(database) as db:
            seed = db.execute("SELECT json_extract(attributes,'$.seedToken') FROM ec2_resources WHERE kind='instance' AND id=?", (guests[0],)).fetchone()[0]
        with requests.Session() as session:
            session.trust_env = False
            response = session.get(f'{endpoint}/__aws_mock/ec2/{guests[0]}/{seed}/imds/latest/meta-data/public-ipv4', headers={'X-aws-ec2-metadata-token': tokens[0]}, timeout=5)
            assert response.status_code == 200 and response.text == addresses[0]['PublicIp']
        assert identity(0) == before[0]
        with pytest.raises(requests.RequestException):
            sticky.get(f'http://{auto}:8080/', timeout=3)
        sticky.close()
        assert sticky.get(f'http://{addresses[0]["PublicIp"]}:8080/', timeout=5).json()['identity'] == before[0]
        unused(auto)
        assert ec2.associate_address(**request)['AssociationId'] == association
        failure('Resource.AlreadyAssociated', ec2.associate_address, AllocationId=addresses[0]['AllocationId'], InstanceId=guests[1], AllowReassociation=False)
        moved = ec2.associate_address(AllocationId=addresses[0]['AllocationId'], InstanceId=guests[1])['AssociationId']
        assert moved != association and [identity(i) for i in range(2)] == before
        assert describe(0)['PublicIpAddress'] != addresses[0]['PublicIp']
        assert describe(1)['PublicIpAddress'] == addresses[0]['PublicIp']
        with pytest.raises(requests.RequestException):
            sticky.get(f'http://{addresses[0]["PublicIp"]}:8080/', timeout=3)
        sticky.close()
        assert sticky.get(f'http://{addresses[0]["PublicIp"]}:8080/', timeout=5).json()['identity'] == before[1]
        unused(addresses[1]['PublicIp'])
        assert 'AssociationId' not in ec2.describe_addresses(AllocationIds=[addresses[1]['AllocationId']])['Addresses'][0]
        with requests.Session() as session:
            session.trust_env = False
            assert session.get(f'http://{addresses[0]["PublicIp"]}:8080/metadata', timeout=10).json()['instance_id'] == addresses[0]['PublicIp']
        ec2.stop_instances(InstanceIds=[guests[1]])
        assert describe(1)['PublicIpAddress'] == addresses[0]['PublicIp']
        ec2.disassociate_address(AssociationId=moved)
        assert 'PublicIpAddress' not in describe(1)
        moved = ec2.associate_address(AllocationId=addresses[0]['AllocationId'], InstanceId=guests[1])['AssociationId']
        ec2.start_instances(InstanceIds=[guests[1]])
        assert identity(1) == before[1]
        process.kill(); process.wait(timeout=15); emulator(executable=binary)
        assert [identity(i) for i in range(2)] == before
        assert ec2.describe_addresses(AllocationIds=[addresses[0]['AllocationId']])['Addresses'][0]['AssociationId'] == moved
        ec2.disassociate_address(AssociationId=moved)
        assert 'PublicIpAddress' not in describe(1)
        unused(addresses[0]['PublicIp'])
        ec2.associate_address(AllocationId=addresses[0]['AllocationId'], NetworkInterfaceId=eni)
        assert identity(1) == before[1]
        ec2.terminate_instances(InstanceIds=[guests[1]])
        retained = ec2.describe_addresses(AllocationIds=[addresses[0]['AllocationId']])['Addresses'][0]
        assert retained['NetworkInterfaceId'] == eni and 'InstanceId' not in retained
        ec2.delete_network_interface(NetworkInterfaceId=eni); eni = None
        assert 'AssociationId' not in ec2.describe_addresses(AllocationIds=[addresses[0]['AllocationId']])['Addresses'][0]
        ec2.associate_address(AllocationId=addresses[0]['AllocationId'], InstanceId=guests[0])
        assert identity(0) == before[0]
        ec2.terminate_instances(InstanceIds=[guests[0]])
        assert 'AssociationId' not in ec2.describe_addresses(AllocationIds=[addresses[0]['AllocationId']])['Addresses'][0]
        assert 'PublicIpAddress' not in describe(0)
    finally:
        sticky.close()
        if guests: ec2.terminate_instances(InstanceIds=guests)
        if eni: ec2.delete_network_interface(NetworkInterfaceId=eni)
        for a in addresses: ec2.release_address(AllocationId=a['AllocationId'])
        ec2.delete_security_group(GroupId=group)
        ec2.delete_subnet(SubnetId=subnet)
        ec2.detach_internet_gateway(InternetGatewayId=igw, VpcId=vpc)
        ec2.delete_internet_gateway(InternetGatewayId=igw)
        ec2.delete_vpc(VpcId=vpc)


@pytest.mark.parametrize('delete', [False, True])
@pytest.mark.parametrize('secondary', [False, True])
def test_failed_launch_releases_elastic_ip_instance_binding(emulator, vm_tools, delete, secondary):
    _, qemu_img, image = vm_tools
    _, endpoint, database = emulator('--qemu', '/usr/bin/false', '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}', executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    ec2 = client(endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.78.0.0/16')['Vpc']['VpcId']
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock='10.78.0.0/24')['Subnet']['SubnetId']
    igw = ec2.create_internet_gateway()['InternetGateway']['InternetGatewayId']
    ec2.attach_internet_gateway(InternetGatewayId=igw, VpcId=vpc)
    interface = ec2.create_network_interface(SubnetId=subnet)['NetworkInterface']['NetworkInterfaceId']
    allocation = ec2.allocate_address()['AllocationId']
    if secondary:
        ec2.assign_private_ip_addresses(NetworkInterfaceId=interface, PrivateIpAddresses=['10.78.0.99'])
    ec2.associate_address(AllocationId=allocation, NetworkInterfaceId=interface, **({'PrivateIpAddress':'10.78.0.99'} if secondary else {}))
    with pytest.raises(ClientError):
        ec2.run_instances(ImageId=AMI, InstanceType='t3.micro', MinCount=1, MaxCount=1, NetworkInterfaces=[{'NetworkInterfaceId': interface, 'DeviceIndex': 0, 'DeleteOnTermination': delete}])
    address = ec2.describe_addresses(AllocationIds=[allocation])['Addresses'][0]
    assert 'InstanceId' not in address
    # A failed launch rolls back the attachment; caller-owned ENIs/EIPs survive
    # independently of the termination setting for a successfully launched guest.
    assert address['NetworkInterfaceId'] == interface
    assert ec2.describe_network_interfaces(NetworkInterfaceIds=[interface])['NetworkInterfaces'][0]['Status'] == 'available'
    ec2.delete_network_interface(NetworkInterfaceId=interface)
    assert not ec2.describe_volumes()['Volumes']
    assert not list(database.with_suffix('.ec2').iterdir())
    ec2.release_address(AllocationId=allocation)
    ec2.delete_subnet(SubnetId=subnet)
    ec2.detach_internet_gateway(InternetGatewayId=igw, VpcId=vpc)
    ec2.delete_internet_gateway(InternetGatewayId=igw)
    ec2.delete_vpc(VpcId=vpc)
