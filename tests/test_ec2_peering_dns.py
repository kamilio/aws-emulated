import json
import os
import sqlite3
from pathlib import Path

import dns.query
import dns.message
import dns.rcode
import pytest
import requests

from test_ec2_acls import client
from test_ec2_cpu_options import instance
from test_ec2_network import request
from test_ec2_peering import create
from test_instances import AMI, vm_tools, wait_application
from test_route53_dns import values


def start(emulator, vm_tools):
    qemu, qemu_img, image = vm_tools
    return emulator('--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}',
                    '--dns-bind', '127.0.0.1:0', executable=os.environ.get('AWS_MOCK_EC2_BINARY'))


def public_name(ip, region):
    suffix = 'compute-1.amazonaws.com' if region == 'us-east-1' else region + '.compute.amazonaws.com'
    return 'ec2-' + ip.replace('.', '-') + '.' + suffix


@pytest.mark.parametrize('account,region', [('123456789012', 'us-east-1'), ('234567890123', 'us-west-2')])
def test_guest_hostnames_directional_peering_scope_flags_and_recovery(emulator, vm_tools, account, region):
    process, endpoint, database = start(emulator, vm_tools)
    clients = [client(endpoint), client(endpoint, account=account, region=region)]
    vpcs = []; subnets = []; groups = []; guests = []; tables = []; urls = []; launches = []
    peer = None; unrelated = None; extra_subnet = None; extra_interface = None
    zones = []; route53 = None
    transit_vpc = None; transit_subnet = None; transit_interface = None; extra_peers = []
    try:
        for i, ec2 in enumerate(clients):
            vpc = ec2.create_vpc(CidrBlock=f'10.{61+i}.0.0/16')['Vpc']['VpcId']; vpcs.append(vpc)
            if i: ec2.modify_vpc_attribute(VpcId=vpc, EnableDnsHostnames={'Value': True})
            subnet = ec2.create_subnet(VpcId=vpc, CidrBlock=f'10.{61+i}.0.0/24')['Subnet']['SubnetId']; subnets.append(subnet)
            ec2.modify_subnet_attribute(SubnetId=subnet, MapPublicIpOnLaunch={'Value': True})
            group = ec2.create_security_group(VpcId=vpc, GroupName='dns-peering', Description='Guest hostname traffic')['GroupId']; groups.append(group)
            ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[{'IpProtocol': 'tcp', 'FromPort': 8080, 'ToPort': 8080, 'IpRanges': [{'CidrIp': '127.0.0.0/8'}]}, {'IpProtocol': '-1', 'IpRanges': [{'CidrIp': f'10.{62-i}.0.0/16'}]}])
            tables.append(ec2.describe_route_tables(Filters=[{'Name': 'vpc-id', 'Values': [vpc]}])['RouteTables'][0]['RouteTableId'])
            args = dict(ImageId=AMI, InstanceType='t3.micro', MinCount=1, MaxCount=1,
                        SubnetId=subnet, SecurityGroupIds=[group], ClientToken='dns-'+str(i),
                        UserData=Path('tests/terraform/ec2-network/user-data.sh').read_text())
            launches.append(args)
            guest = ec2.run_instances(**args)['Instances'][0]; guests.append(guest)
            expected = public_name(guest['PublicIpAddress'], ec2.meta.region_name) if i else ''
            assert guest.get('PublicDnsName', '') == expected
            assert guest['NetworkInterfaces'][0]['Association'].get('PublicDnsName', '') == expected
            ec2.modify_vpc_attribute(VpcId=vpc, EnableDnsHostnames={'Value': True})
            guest['PublicDnsName'] = public_name(guest['PublicIpAddress'], ec2.meta.region_name)
            with sqlite3.connect(database) as db:
                attrs = json.loads(db.execute('SELECT attributes FROM ec2_resources WHERE id=?', (guest['InstanceId'],)).fetchone()[0])
            urls.append(endpoint + '/__aws_mock/ec2/' + guest['InstanceId'] + '/' + attrs['seedToken'])
        def answer(source, name, kind='A'):
            wire = dns.message.make_query(name, kind).to_wire()
            result = requests.post(urls[source]+'/dns', data=wire, timeout=15)
            assert result.status_code == 200, result.text
            return dns.message.from_wire(result.content)
        def outside(name, tcp=False):
            host, port = requests.get(endpoint+'/health', timeout=5).json()['dns_address'].rsplit(':', 1)
            return (dns.query.tcp if tcp else dns.query.udp)(dns.message.make_query(name, 'A'), host, port=int(port), timeout=5)
        def check_names(i, enabled=True):
            ec2, guest = clients[i], guests[i]
            expected = guest['PublicDnsName'] if enabled else ''
            current = instance(ec2, guest['InstanceId'])
            assert current.get('PublicDnsName', '') == expected
            eni = ec2.describe_network_interfaces(NetworkInterfaceIds=[current['NetworkInterfaces'][0]['NetworkInterfaceId']])['NetworkInterfaces'][0]
            assert eni['Association'].get('PublicDnsName', '') == expected
            assert current['NetworkInterfaces'][0]['Association'].get('PublicDnsName', '') == expected
            assert ec2.run_instances(**launches[i])['Instances'][0].get('PublicDnsName', '') == expected
            metadata = requests.get(urls[i]+'/imds/latest/meta-data/public-hostname', timeout=10)
            assert metadata.status_code == (200 if enabled else 404)
            if enabled:
                assert metadata.text == expected
                assert ec2.describe_instances(Filters=[{'Name': 'dns-name', 'Values': [expected]}])['Reservations'][0]['Instances'][0]['InstanceId'] == guest['InstanceId']
                assert ec2.describe_network_interfaces(Filters=[{'Name': 'association.public-dns-name', 'Values': [expected]}])['NetworkInterfaces'][0]['NetworkInterfaceId'] == eni['NetworkInterfaceId']
            assert ec2.describe_instances(Filters=[{'Name': 'private-dns-name', 'Values': [guest['PrivateDnsName']]}])['Reservations']
        for i in range(2):
            check_names(i)
            for tcp in [False, True]:
                assert values(outside(guests[i]['PublicDnsName'], tcp)) == {guests[i]['PublicIpAddress']}
                assert outside(guests[i]['PrivateDnsName'], tcp).rcode() == dns.rcode.NXDOMAIN
            for name in [guests[i]['PublicDnsName'], guests[i]['PrivateDnsName']]:
                assert values(answer(i, name.upper())) == {guests[i]['PrivateIpAddress']}
                empty = answer(i, name, 'AAAA'); assert empty.rcode() == dns.rcode.NOERROR and not empty.answer
            assert values(answer(i, guests[1-i]['PublicDnsName'])) == {guests[1-i]['PublicIpAddress']}
            assert answer(i, guests[1-i]['PrivateDnsName']).rcode() == dns.rcode.NXDOMAIN
        # An unrelated VPC reusing the peer's addresses cannot supply its names.
        unrelated = clients[0].create_vpc(CidrBlock='10.62.0.0/16')['Vpc']['VpcId']
        clients[0].modify_vpc_attribute(VpcId=unrelated, EnableDnsHostnames={'Value': True})
        extra_subnet = clients[0].create_subnet(VpcId=unrelated, CidrBlock='10.62.0.0/24')['Subnet']['SubnetId']
        extra_interface = clients[0].create_network_interface(SubnetId=extra_subnet, PrivateIpAddress=guests[1]['PrivateIpAddress'])['NetworkInterface']['NetworkInterfaceId']
        assert answer(0, guests[1]['PrivateDnsName']).rcode() == dns.rcode.NXDOMAIN
        peer = create(clients[0], vpcs[0], vpcs[1], PeerOwnerId=account, PeerRegion=region)['VpcPeeringConnectionId']
        assert values(answer(0, guests[1]['PublicDnsName'])) == {guests[1]['PublicIpAddress']}
        assert answer(0, guests[1]['PrivateDnsName']).rcode() == dns.rcode.NXDOMAIN
        clients[1].accept_vpc_peering_connection(VpcPeeringConnectionId=peer)
        for i in range(2):
            assert values(answer(i, guests[1-i]['PrivateDnsName'])) == {guests[1-i]['PrivateIpAddress']}
            assert values(answer(i, guests[1-i]['PublicDnsName'])) == {guests[1-i]['PublicIpAddress']}
        clients[0].modify_vpc_peering_connection_options(VpcPeeringConnectionId=peer, RequesterPeeringConnectionOptions={'AllowDnsResolutionFromRemoteVpc': True})
        assert values(answer(1, guests[0]['PublicDnsName'])) == {guests[0]['PrivateIpAddress']}
        assert values(answer(0, guests[1]['PublicDnsName'])) == {guests[1]['PublicIpAddress']}
        clients[1].modify_vpc_peering_connection_options(VpcPeeringConnectionId=peer, AccepterPeeringConnectionOptions={'AllowDnsResolutionFromRemoteVpc': True})
        for i in range(2):
            assert values(answer(i, guests[1-i]['PublicDnsName'])) == {guests[1-i]['PrivateIpAddress']}
            clients[i].create_route(RouteTableId=tables[i], DestinationCidrBlock=f'10.{62-i}.0.0/16', VpcPeeringConnectionId=peer)
            guests[i]['identity'] = json.loads(wait_application(guests[i]['PublicIpAddress'], clients[i], guests[i]['InstanceId']))['identity']
        if 'route53' in requests.get(endpoint+'/health', timeout=5).json()['services']:
            from test_route53 import client as route53_client, change, record
            from test_ec2_route53 import clear_zone
            route53 = route53_client(endpoint, key='123456789012')
            alias_zone = route53.create_hosted_zone(Name='aliases.internal', CallerReference='aliases', VPC={'VPCRegion':'us-east-1', 'VPCId':vpcs[0]})['HostedZone']['Id']; zones.append(alias_zone)
            change(route53, alias_zone, ('CREATE', record('peer.aliases.internal', 'CNAME', (guests[1]['PublicDnsName']+'.',))))
            assert values(answer(0, 'peer.aliases.internal')) == {guests[1]['PublicDnsName']+'.', guests[1]['PrivateIpAddress']}
            override = route53.create_hosted_zone(Name=guests[1]['PublicDnsName'].split('.', 1)[1], CallerReference='override', VPC={'VPCRegion':'us-east-1', 'VPCId':vpcs[0]})['HostedZone']['Id']; zones.append(override)
            assert answer(0, guests[1]['PublicDnsName']).rcode() == dns.rcode.NXDOMAIN
            change(route53, override, ('CREATE', record(guests[1]['PublicDnsName'], values=('203.0.113.17',))))
            assert values(answer(0, guests[1]['PublicDnsName'])) == {'203.0.113.17'}
            clear_zone(route53, override); zones.remove(override)
            assert values(answer(0, guests[1]['PublicDnsName'])) == {guests[1]['PrivateIpAddress']}
        # Direct peers do not confer DNS visibility through a second connection.
        # Non-RFC1918 private names require the destination's DNS option too.
        transit_vpc = clients[0].create_vpc(CidrBlock='100.64.0.0/16')['Vpc']['VpcId']
        clients[0].modify_vpc_attribute(VpcId=transit_vpc, EnableDnsHostnames={'Value': True})
        transit_subnet = clients[0].create_subnet(VpcId=transit_vpc, CidrBlock='100.64.1.0/24')['Subnet']['SubnetId']
        interface = clients[0].create_network_interface(SubnetId=transit_subnet)['NetworkInterface']
        transit_interface = interface['NetworkInterfaceId']
        indirect = create(clients[1], vpcs[1], transit_vpc, PeerOwnerId='123456789012', PeerRegion='us-east-1')['VpcPeeringConnectionId']; extra_peers.append(indirect)
        clients[0].accept_vpc_peering_connection(VpcPeeringConnectionId=indirect)
        assert answer(1, interface['PrivateDnsName']).rcode() == dns.rcode.NXDOMAIN
        clients[0].modify_vpc_peering_connection_options(VpcPeeringConnectionId=indirect, AccepterPeeringConnectionOptions={'AllowDnsResolutionFromRemoteVpc': True})
        assert values(answer(1, interface['PrivateDnsName'])) == {interface['PrivateIpAddress']}
        assert answer(0, interface['PrivateDnsName']).rcode() == dns.rcode.NXDOMAIN
        direct = create(clients[0], vpcs[0], transit_vpc)['VpcPeeringConnectionId']; extra_peers.append(direct)
        clients[0].accept_vpc_peering_connection(VpcPeeringConnectionId=direct)
        assert answer(0, interface['PrivateDnsName']).rcode() == dns.rcode.NXDOMAIN
        clients[0].modify_vpc_peering_connection_options(VpcPeeringConnectionId=direct, AccepterPeeringConnectionOptions={'AllowDnsResolutionFromRemoteVpc': True})
        assert values(answer(0, interface['PrivateDnsName'])) == {interface['PrivateIpAddress']}
        clients[0].modify_vpc_attribute(VpcId=transit_vpc, EnableDnsSupport={'Value': False})
        assert answer(0, interface['PrivateDnsName']).rcode() == dns.rcode.NXDOMAIN
        clients[0].modify_vpc_attribute(VpcId=transit_vpc, EnableDnsSupport={'Value': True})
        assert answer(0, 'absent.ec2.internal').rcode() == dns.rcode.NXDOMAIN
        with requests.Session() as session:
            session.trust_env = False
            def probe(source=0):
                target = guests[1-source]
                for name in [target['PublicDnsName'], target['PrivateDnsName']]:
                    for protocol in ['tcp', 'udp']:
                        found = request(session, guests[source], '/probe?ip='+name+'&transport='+protocol)
                        assert found.get('correct') and found['remote'] == target['identity'] and found['source'] == guests[source]['PrivateIpAddress'], found
            probe(); probe(1)
            # DNS names do not provide a route around the packet policy.
            clients[0].delete_route(RouteTableId=tables[0], DestinationCidrBlock='10.62.0.0/16')
            assert values(answer(0, guests[1]['PublicDnsName'])) == {guests[1]['PrivateIpAddress']}
            assert 'error' in request(session, guests[0], '/probe?ip='+guests[1]['PublicDnsName'])
            clients[0].create_route(RouteTableId=tables[0], DestinationCidrBlock='10.62.0.0/16', VpcPeeringConnectionId=peer)
            for i in range(2):
                clients[i].modify_vpc_attribute(VpcId=vpcs[i], EnableDnsHostnames={'Value': False})
                check_names(i, False)
                assert outside(guests[i]['PublicDnsName']).rcode() == dns.rcode.NXDOMAIN
                assert answer(1-i, guests[i]['PublicDnsName']).rcode() == dns.rcode.NXDOMAIN
                assert answer(1-i, guests[i]['PrivateDnsName']).rcode() == dns.rcode.NXDOMAIN
                assert values(answer(i, guests[1-i]['PublicDnsName'])) == {guests[1-i]['PublicIpAddress']}
                clients[i].modify_vpc_attribute(VpcId=vpcs[i], EnableDnsHostnames={'Value': True})
                check_names(i)
            # Existing databases with numeric aliases use current projections too.
            with sqlite3.connect(database) as db:
                db.execute("UPDATE ec2_resources SET document=json_set(document,'$.dnsName',json_extract(document,'$.ipAddress')) WHERE kind='instance'")
                db.execute("UPDATE ec2_resources SET document=json_set(document,'$.association.publicDnsName',json_extract(document,'$.association.publicIp')) WHERE kind='network-interface' AND json_extract(document,'$.association.publicIp') IS NOT NULL")
            process.kill(); process.wait(timeout=15); start(emulator, vm_tools)
            for i in range(2):
                check_names(i)
                assert json.loads(wait_application(guests[i]['PublicIpAddress'], clients[i], guests[i]['InstanceId']))['identity'] == guests[i]['identity']
            probe(); probe(1)
        clients[1].delete_vpc_peering_connection(VpcPeeringConnectionId=peer)
        for i in range(2):
            assert values(answer(i, guests[1-i]['PublicDnsName'])) == {guests[1-i]['PublicIpAddress']}
            assert answer(i, guests[1-i]['PrivateDnsName']).rcode() == dns.rcode.NXDOMAIN
    finally:
        if route53:
            from test_ec2_route53 import clear_zone
            for zone in reversed(zones): clear_zone(route53, zone)
        for ec2, guest in zip(clients, guests): ec2.terminate_instances(InstanceIds=[guest['InstanceId']], Force=True)
        if peer: clients[0].delete_vpc_peering_connection(VpcPeeringConnectionId=peer)
        for identifier in extra_peers: clients[0].delete_vpc_peering_connection(VpcPeeringConnectionId=identifier)
        if transit_interface: clients[0].delete_network_interface(NetworkInterfaceId=transit_interface)
        if transit_subnet: clients[0].delete_subnet(SubnetId=transit_subnet)
        if transit_vpc: clients[0].delete_vpc(VpcId=transit_vpc)
        if extra_interface: clients[0].delete_network_interface(NetworkInterfaceId=extra_interface)
        if extra_subnet: clients[0].delete_subnet(SubnetId=extra_subnet)
        if unrelated: clients[0].delete_vpc(VpcId=unrelated)
        for ec2, group in zip(clients, groups): ec2.delete_security_group(GroupId=group)
        for ec2, subnet in zip(clients, subnets): ec2.delete_subnet(SubnetId=subnet)
        for ec2, vpc in zip(clients, vpcs): ec2.delete_vpc(VpcId=vpc)
