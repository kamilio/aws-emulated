import json
from pathlib import Path

import requests
from test_ec2_network import check_pair, request, start
from test_ec2_prefix_lists import entries
from test_instances import AMI, ec2_client, vm_tools, wait_application


def test_live_prefix_security_and_route_updates(emulator, vm_tools):
    process, endpoint, database = start(emulator, vm_tools)
    ec2 = ec2_client(endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.84.0.0/16')['Vpc']['VpcId']
    group = ec2.create_security_group(VpcId=vpc, GroupName='prefix-network', Description='Prefix traffic')['GroupId']
    security = ec2.create_managed_prefix_list(PrefixListName='security', AddressFamily='IPv4', MaxEntries=1,
        Entries=[{'Cidr': '10.84.0.0/16'}])['PrefixList']['PrefixListId']
    routing = ec2.create_managed_prefix_list(PrefixListName='routing', AddressFamily='IPv4', MaxEntries=1,
        Entries=[{'Cidr': '10.84.1.0/24'}])['PrefixList']['PrefixListId']
    ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[
        {'IpProtocol': 'tcp', 'FromPort': 8080, 'ToPort': 8080, 'IpRanges': [{'CidrIp': '127.0.0.0/8'}]},
        *[{'IpProtocol': protocol, 'FromPort': port, 'ToPort': port, 'PrefixListIds': [{'PrefixListId': security}]}
          for protocol, port in [('tcp', 8080), ('udp', 8081), ('icmp', -1)]]],
    )
    subnets, guests = [], []
    unused = table = association = None
    try:
        for index in range(2):
            subnet = ec2.create_subnet(VpcId=vpc, CidrBlock=f'10.84.{index}.0/24')['Subnet']['SubnetId']
            subnets.append(subnet)
            ec2.modify_subnet_attribute(SubnetId=subnet, MapPublicIpOnLaunch={'Value': True})
            guests.append(ec2.run_instances(ImageId=AMI, InstanceType='t3.micro', MinCount=1, MaxCount=1,
                SubnetId=subnet, SecurityGroupIds=[group], BlockDeviceMappings=[{'DeviceName': '/dev/sda1', 'Ebs': {'VolumeSize': 25}}],
                UserData=Path('tests/terraform/ec2-network/user-data.sh').read_text())['Instances'][0])
        for guest in guests:
            guest['identity'] = json.loads(wait_application(guest['PublicIpAddress'], ec2, guest['InstanceId']))['identity']
        check_pair(guests)
        unused = ec2.create_network_interface(SubnetId=subnets[0], Groups=[group])['NetworkInterface']['NetworkInterfaceId']
        table = ec2.create_route_table(VpcId=vpc)['RouteTable']['RouteTableId']
        association = ec2.associate_route_table(RouteTableId=table, SubnetId=subnets[0])['AssociationId']
        route = dict(RouteTableId=table, DestinationPrefixListId=routing)
        with requests.Session() as session:
            session.trust_env = False
            def probe(allowed):
                result = request(session, guests[0], '/probe?ip='+guests[1]['PrivateIpAddress'])
                assert ('error' not in result) == allowed, result
                if allowed: assert result['correct'], result
            # A more-specific prefix route to an unavailable ENI drops actual packets.
            ec2.create_route(**route, NetworkInterfaceId=unused)
            probe(False)
            # At equal length, an explicit CIDR route takes precedence over a prefix list.
            explicit = dict(RouteTableId=table, DestinationCidrBlock='10.84.1.0/24')
            ec2.create_route(**explicit, NetworkInterfaceId=guests[1]['NetworkInterfaces'][0]['NetworkInterfaceId'])
            check_pair(guests)
            ec2.delete_route(**explicit)
            probe(False)
            # Removing/restoring entries changes routing immediately without touching the route.
            ec2.modify_managed_prefix_list(PrefixListId=routing, CurrentVersion=1, RemoveEntries=[{'Cidr': '10.84.1.0/24'}])
            check_pair(guests)
            ec2.restore_managed_prefix_list_version(PrefixListId=routing, CurrentVersion=2, PreviousVersion=1)
            probe(False)
            ec2.delete_route(**route)
            check_pair(guests)
            # Fresh TCP connections cannot use a security group's now-empty prefix list.
            ec2.modify_managed_prefix_list(PrefixListId=security, CurrentVersion=1, RemoveEntries=[{'Cidr': '10.84.0.0/16'}])
            probe(False)
            ec2.restore_managed_prefix_list_version(PrefixListId=security, CurrentVersion=2, PreviousVersion=1)
            check_pair(guests)
        process.kill(); process.wait(timeout=15); start(emulator, vm_tools)
        for guest in guests:
            assert json.loads(wait_application(guest['PublicIpAddress'], ec2, guest['InstanceId']))['identity'] == guest['identity']
        assert entries(ec2, security) == [{'Cidr': '10.84.0.0/16'}]
        check_pair(guests)
    finally:
        for guest in guests: ec2.terminate_instances(InstanceIds=[guest['InstanceId']], Force=True)
        if association: ec2.disassociate_route_table(AssociationId=association)
        if table: ec2.delete_route_table(RouteTableId=table)
        if unused: ec2.delete_network_interface(NetworkInterfaceId=unused)
        ec2.delete_security_group(GroupId=group)
        for prefix in [security, routing]: ec2.delete_managed_prefix_list(PrefixListId=prefix)
        for subnet in subnets: ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)
    assert not list(database.with_suffix('.ec2').iterdir())
