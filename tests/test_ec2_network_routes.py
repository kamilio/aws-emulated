import json
from pathlib import Path

import requests
from test_ec2_network import check_pair, request, start
from test_instances import AMI, ec2_client, vm_tools, wait_application


def test_live_private_routes_through_linux_appliance(emulator, vm_tools):
    process, endpoint, database = start(emulator, vm_tools)
    ec2 = ec2_client(endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.96.0.0/16')['Vpc']['VpcId']
    subnets, guests, tables, associations = [], [], [], []
    unused = None
    group = ec2.create_security_group(VpcId=vpc, GroupName='routed-guests', Description='Appliance routing')['GroupId']
    tcp = {'IpProtocol':'tcp','FromPort':8080,'ToPort':8080,'IpRanges':[{'CidrIp':'10.96.0.0/16'}]}
    ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[tcp,
        {'IpProtocol':'tcp','FromPort':8080,'ToPort':8080,'IpRanges':[{'CidrIp':'127.0.0.0/8'}]},
        {'IpProtocol':'udp','FromPort':8081,'ToPort':8081,'IpRanges':[{'CidrIp':'10.96.0.0/16'}]},
        {'IpProtocol':'icmp','FromPort':-1,'ToPort':-1,'IpRanges':[{'CidrIp':'10.96.0.0/16'}]},
    ])
    try:
        for index in range(3):
            subnet = ec2.create_subnet(VpcId=vpc, CidrBlock=f'10.96.{index}.0/24')['Subnet']['SubnetId']
            subnets.append(subnet)
            ec2.modify_subnet_attribute(SubnetId=subnet, MapPublicIpOnLaunch={'Value':True})
            userdata = 'tests/terraform/ec2-routes/appliance-user-data.sh' if index == 2 else 'tests/terraform/ec2-network/user-data.sh'
            guests.append(ec2.run_instances(ImageId=AMI, InstanceType='t3.micro', MinCount=1, MaxCount=1, SubnetId=subnet, SecurityGroupIds=[group], BlockDeviceMappings=[{'DeviceName':'/dev/sda1','Ebs':{'VolumeSize':25}}], UserData=Path(userdata).read_text())['Instances'][0])
        for guest in guests:
            guest['identity'] = json.loads(wait_application(guest['PublicIpAddress'], ec2, guest['InstanceId']))['identity']
        check_pair(guests[:2])
        appliance = guests[2]
        interface = appliance['NetworkInterfaces'][0]['NetworkInterfaceId']
        for index in range(2):
            table = ec2.create_route_table(VpcId=vpc)['RouteTable']['RouteTableId']; tables.append(table)
            associations.append(ec2.associate_route_table(RouteTableId=table, SubnetId=subnets[index])['AssociationId'])
            ec2.create_route(RouteTableId=table, DestinationCidrBlock=f'10.96.{1-index}.0/24', NetworkInterfaceId=interface)
        with requests.Session() as session:
            session.trust_env = False
            def probe(allowed):
                result = request(session, guests[0], '/probe?ip='+guests[1]['PrivateIpAddress'])
                assert ('error' not in result) == allowed, result
                if allowed:assert result['correct'], result
            # The route must select the appliance, whose default source/dest check drops transit traffic.
            probe(False)
            ec2.modify_instance_attribute(InstanceId=appliance['InstanceId'], SourceDestCheck={'Value':False})
            before = request(session, appliance, '/')['forwarded']
            check_pair(guests[:2])
            assert request(session, appliance, '/')['forwarded'] > before
            request(session, appliance, '/forward?enabled=0'); probe(False)
            request(session, appliance, '/forward?enabled=1'); probe(True)
            # An established connection cannot bypass a new route to an unavailable interface.
            stream = '/stream?ip='+guests[1]['PrivateIpAddress']
            assert 'error' not in request(session, guests[0], stream)
            unused = ec2.create_network_interface(SubnetId=subnets[2], Groups=[group])['NetworkInterface']['NetworkInterfaceId']
            route = {'RouteTableId':tables[0], 'DestinationCidrBlock':'10.96.1.0/24'}
            ec2.replace_route(**route, NetworkInterfaceId=unused)
            assert 'error' in request(session, guests[0], stream)
            probe(False)
            ec2.replace_route(**route, NetworkInterfaceId=interface); probe(True)
            # The local override takes over when the more-specific route is removed.
            ec2.replace_route(RouteTableId=tables[0], DestinationCidrBlock='10.96.0.0/16', NetworkInterfaceId=interface)
            ec2.delete_route(**route)
            request(session, appliance, '/forward?enabled=0'); probe(False)
            request(session, appliance, '/forward?enabled=1'); check_pair(guests[:2])
            # Group references do not authorize traffic routed through a middlebox.
            ec2.revoke_security_group_ingress(GroupId=group, IpPermissions=[tcp])
            reference = dict(tcp); reference.pop('IpRanges'); reference['UserIdGroupPairs'] = [{'GroupId':group}]
            ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[reference]); probe(False)
            ec2.revoke_security_group_ingress(GroupId=group, IpPermissions=[reference])
            ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[tcp]); probe(True)
            # Live source/destination checks apply even to existing tracked traffic.
            ec2.modify_network_interface_attribute(NetworkInterfaceId=interface, SourceDestCheck={'Value':True}); probe(False)
            assert ec2.describe_instance_attribute(InstanceId=appliance['InstanceId'], Attribute='sourceDestCheck')['SourceDestCheck']['Value'] is True
            assert ec2.describe_instances(InstanceIds=[appliance['InstanceId']])['Reservations'][0]['Instances'][0]['SourceDestCheck'] is True
            ec2.modify_network_interface_attribute(NetworkInterfaceId=interface, SourceDestCheck={'Value':False}); probe(True)
            ec2.stop_instances(InstanceIds=[appliance['InstanceId']], Force=True); probe(False)
            ec2.start_instances(InstanceIds=[appliance['InstanceId']])
            assert json.loads(wait_application(appliance['PublicIpAddress'], ec2, appliance['InstanceId']))['identity'] == appliance['identity']
            check_pair(guests[:2])
        process.kill(); process.wait(timeout=15); start(emulator, vm_tools)
        for guest in guests:
            assert json.loads(wait_application(guest['PublicIpAddress'], ec2, guest['InstanceId']))['identity'] == guest['identity']
        check_pair(guests[:2])
    finally:
        for guest in guests:ec2.terminate_instances(InstanceIds=[guest['InstanceId']], Force=True)
        if unused:ec2.delete_network_interface(NetworkInterfaceId=unused)
        for association in associations:ec2.disassociate_route_table(AssociationId=association)
        for table in tables:ec2.delete_route_table(RouteTableId=table)
        ec2.delete_security_group(GroupId=group)
        for subnet in subnets:ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)
    assert not list(database.with_suffix('.ec2').iterdir())


def test_instance_source_dest_check_reads_primary_interface_and_survives_restart(emulator, vm_tools):
    process, endpoint, _ = start(emulator, vm_tools)
    ec2 = ec2_client(endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.95.0.0/16')['Vpc']['VpcId']
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock='10.95.0.0/24')['Subnet']['SubnetId']
    interface = ec2.create_network_interface(SubnetId=subnet)['NetworkInterface']['NetworkInterfaceId']
    ec2.modify_network_interface_attribute(NetworkInterfaceId=interface, SourceDestCheck={'Value':False})
    instance = None
    try:
        instance = ec2.run_instances(ImageId=AMI, InstanceType='t3.micro', MinCount=1, MaxCount=1, NetworkInterfaces=[{'DeviceIndex':0,'NetworkInterfaceId':interface,'DeleteOnTermination':False}])['Instances'][0]
        assert instance['SourceDestCheck'] is False
        identifier = instance['InstanceId']
        ec2.stop_instances(InstanceIds=[identifier], Force=True)
        for value in [True, False]:
            ec2.modify_network_interface_attribute(NetworkInterfaceId=interface, SourceDestCheck={'Value':value})
            assert ec2.describe_instance_attribute(InstanceId=identifier, Attribute='sourceDestCheck')['SourceDestCheck']['Value'] is value
            assert ec2.describe_instances(InstanceIds=[identifier])['Reservations'][0]['Instances'][0]['SourceDestCheck'] is value
        ec2.modify_instance_attribute(InstanceId=identifier, SourceDestCheck={'Value':True})
        assert ec2.describe_network_interface_attribute(NetworkInterfaceId=interface, Attribute='sourceDestCheck')['SourceDestCheck']['Value'] is True
        ec2.modify_network_interface_attribute(NetworkInterfaceId=interface, SourceDestCheck={'Value':False})
        process.kill(); process.wait(timeout=15); start(emulator, vm_tools)
        assert ec2.describe_instance_attribute(InstanceId=identifier, Attribute='sourceDestCheck')['SourceDestCheck']['Value'] is False
        assert ec2.describe_instances(InstanceIds=[identifier])['Reservations'][0]['Instances'][0]['SourceDestCheck'] is False
    finally:
        if instance:ec2.terminate_instances(InstanceIds=[instance['InstanceId']], Force=True)
        ec2.delete_network_interface(NetworkInterfaceId=interface)
        ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)
