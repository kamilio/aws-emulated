import json
from itertools import combinations
import sqlite3

import pytest
from botocore.exceptions import ClientError
from test_ec2_acls import client
from test_instances import ec2_client, vm_tools

DEFAULTS = {'TcpEstablishedTimeout':432000, 'UdpTimeout':30, 'UdpStreamTimeout':180}


def test_interface_tracking_defaults_updates_validation_scope_and_restart(emulator):
    process, endpoint, database = emulator()
    ec2 = ec2_client(endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.94.0.0/16')['Vpc']['VpcId']
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock='10.94.0.0/24')['Subnet']['SubnetId']
    interface = ec2.create_network_interface(SubnetId=subnet, ConnectionTrackingSpecification={'TcpEstablishedTimeout':60})['NetworkInterface']
    identifier = interface['NetworkInterfaceId']
    expected = dict(DEFAULTS, TcpEstablishedTimeout=60)
    def read():return ec2.describe_network_interfaces(NetworkInterfaceIds=[identifier])['NetworkInterfaces'][0]
    try:
        assert interface['ConnectionTrackingConfiguration'] == expected
        ec2.modify_network_interface_attribute(NetworkInterfaceId=identifier, ConnectionTrackingSpecification={'UdpTimeout':60,'UdpStreamTimeout':60})
        expected.update(UdpTimeout=60, UdpStreamTimeout=60)
        assert read()['ConnectionTrackingConfiguration'] == expected
        for field, values in [('TcpEstablishedTimeout',[59,432001]),('UdpTimeout',[29,61]),('UdpStreamTimeout',[59,181])]:
            for value in values:
                before = read()
                with pytest.raises(ClientError) as error:
                    ec2.modify_network_interface_attribute(NetworkInterfaceId=identifier, ConnectionTrackingSpecification={**{'TcpEstablishedTimeout':90,'UdpTimeout':45,'UdpStreamTimeout':90},field:value})
                assert error.value.response['Error']['Code'] == 'InvalidParameterValue'
                assert read() == before
                with pytest.raises(ClientError):ec2.create_network_interface(SubnetId=subnet, ConnectionTrackingSpecification={field:value})
                assert len(ec2.describe_network_interfaces()['NetworkInterfaces']) == 1
        attributes = [
            {'Description':{'Value':'must roll back'}},
            {'SourceDestCheck':{'Value':False}},
            {'Groups':[interface['Groups'][0]['GroupId']]},
            {'ConnectionTrackingSpecification':{'TcpEstablishedTimeout':120}},
        ]
        for first, second in combinations(attributes, 2):
            before = read()
            with pytest.raises(ClientError) as error:
                ec2.modify_network_interface_attribute(NetworkInterfaceId=identifier, **first, **second)
            assert error.value.response['Error']['Code'] == 'InvalidParameterCombination'
            assert read() == before
        for foreign in [client(endpoint, region='us-west-2', account='000000000000'),client(endpoint, account='123456789012')]:
            with pytest.raises(ClientError):foreign.modify_network_interface_attribute(NetworkInterfaceId=identifier, ConnectionTrackingSpecification={'UdpTimeout':30})
        process.kill(); process.wait(timeout=15); emulator()
        assert read()['ConnectionTrackingConfiguration'] == expected
        # Older state records acquire the same defaults without a destructive migration.
        with sqlite3.connect(database) as db:
            document = json.loads(db.execute('SELECT document FROM ec2_resources WHERE id=?',(identifier,)).fetchone()[0])
            document.pop('connectionTrackingConfiguration')
            db.execute('UPDATE ec2_resources SET document=? WHERE id=?',(json.dumps(document),identifier))
        assert read()['ConnectionTrackingConfiguration'] == DEFAULTS
        ec2.modify_network_interface_attribute(NetworkInterfaceId=identifier, ConnectionTrackingSpecification={'UdpStreamTimeout':61})
        assert read()['ConnectionTrackingConfiguration'] == dict(DEFAULTS,UdpStreamTimeout=61)
        with sqlite3.connect(database) as db:
            document = json.loads(db.execute('SELECT document FROM ec2_resources WHERE id=?',(identifier,)).fetchone()[0])
            document['requesterManaged'] = True
            db.execute('UPDATE ec2_resources SET document=? WHERE id=?',(json.dumps(document),identifier))
        with pytest.raises(ClientError) as error:ec2.modify_network_interface_attribute(NetworkInterfaceId=identifier, ConnectionTrackingSpecification={'UdpTimeout':45})
        assert error.value.response['Error']['Code'] == 'OperationNotPermitted'
        assert read()['ConnectionTrackingConfiguration'] == dict(DEFAULTS,UdpStreamTimeout=61)
    finally:
        ec2.delete_network_interface(NetworkInterfaceId=identifier)
        ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)


def test_template_tracking_validation_and_partial_version_inheritance(emulator):
    process, endpoint, _ = emulator(); ec2 = ec2_client(endpoint)
    data = {'NetworkInterfaces':[{'DeviceIndex':0,'ConnectionTrackingSpecification':{'TcpEstablishedTimeout':60}}]}
    template = ec2.create_launch_template(LaunchTemplateName='tracking',LaunchTemplateData=data)['LaunchTemplate']['LaunchTemplateId']
    def versions():return ec2.describe_launch_template_versions(LaunchTemplateId=template)['LaunchTemplateVersions']
    try:
        assert versions()[0]['LaunchTemplateData'] == data
        for field, value in [('TcpEstablishedTimeout',59),('UdpTimeout',61),('UdpStreamTimeout',181)]:
            invalid = {'NetworkInterfaces':[{'DeviceIndex':0,'ConnectionTrackingSpecification':{field:value}}]}
            with pytest.raises(ClientError):ec2.create_launch_template(LaunchTemplateName='invalid',LaunchTemplateData=invalid)
            with pytest.raises(ClientError):ec2.create_launch_template_version(LaunchTemplateId=template,SourceVersion='1',LaunchTemplateData=invalid)
            assert len(versions()) == 1
        ec2.create_launch_template_version(LaunchTemplateId=template,SourceVersion='1',LaunchTemplateData={'InstanceType':'t3.micro'})
        latest = next(v for v in versions() if v['VersionNumber'] == 2)
        assert latest['LaunchTemplateData'] == dict(data,InstanceType='t3.micro')
        process.kill(); process.wait(timeout=15); emulator()
        assert len(versions()) == 2
    finally:ec2.delete_launch_template(LaunchTemplateId=template)


def test_live_tcp_tracking_expiry_and_launch_configuration(emulator, vm_tools):
    import time
    import base64
    from pathlib import Path
    import requests
    from test_ec2_network import request, start
    from test_instances import AMI, wait_application
    process, endpoint, _ = start(emulator, vm_tools); ec2 = ec2_client(endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.94.0.0/16')['Vpc']['VpcId']
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock='10.94.0.0/24')['Subnet']['SubnetId']
    group = ec2.create_security_group(VpcId=vpc,GroupName='tracking',Description='Tracking expiry')['GroupId']
    ec2.authorize_security_group_ingress(GroupId=group,IpPermissions=[{'IpProtocol':'tcp','FromPort':8080,'ToPort':8080,'IpRanges':[{'CidrIp':'127.0.0.0/8'}]}])
    private = {'IpProtocol':'tcp','FromPort':8080,'ToPort':8080,'IpRanges':[{'CidrIp':'10.94.0.0/16'}]}
    datagram = dict(private,IpProtocol='udp',FromPort=8081,ToPort=8081)
    ec2.authorize_security_group_ingress(GroupId=group,IpPermissions=[private,datagram])
    interface = ec2.create_network_interface(SubnetId=subnet)['NetworkInterface']['NetworkInterfaceId']
    template, guests = None, []
    args = dict(ImageId=AMI,InstanceType='t3.micro',MinCount=1,MaxCount=1,BlockDeviceMappings=[{'DeviceName':'/dev/sda1','Ebs':{'VolumeSize':25}}],UserData=Path('tests/terraform/ec2-network/user-data.sh').read_text())
    try:
        # Supplying settings for an existing ENI must not silently discard them.
        with pytest.raises(ClientError) as error:
            ec2.run_instances(**args,NetworkInterfaces=[{'DeviceIndex':0,'NetworkInterfaceId':interface,'ConnectionTrackingSpecification':{'TcpEstablishedTimeout':60}}])
        assert error.value.response['Error']['Code'] == 'NotImplemented'
        assert not ec2.describe_volumes()['Volumes']
        assert ec2.describe_network_interfaces(NetworkInterfaceIds=[interface])['NetworkInterfaces'][0]['Status'] == 'available'
        for index in range(2):
            spec = {'DeviceIndex':0,'SubnetId':subnet,'Groups':[group],'AssociatePublicIpAddress':True,'ConnectionTrackingSpecification':{'TcpEstablishedTimeout':432000 if index == 0 else 60}}
            if index == 0:
                guests.append(ec2.run_instances(**args,NetworkInterfaces=[spec])['Instances'][0])
            else:
                data = {k:v for k,v in args.items() if k not in ['MinCount','MaxCount','UserData']}
                data.update(UserData=base64.b64encode(args['UserData'].encode()).decode(),NetworkInterfaces=[spec])
                template = ec2.create_launch_template(LaunchTemplateName='live-tracking',LaunchTemplateData=data)['LaunchTemplate']['LaunchTemplateId']
                guests.append(ec2.run_instances(MinCount=1,MaxCount=1,LaunchTemplate={'LaunchTemplateId':template})['Instances'][0])
            assert guests[-1]['NetworkInterfaces'][0]['ConnectionTrackingConfiguration'] == dict(DEFAULTS,**spec['ConnectionTrackingSpecification'])
        for guest in guests:wait_application(guest['PublicIpAddress'],ec2,guest['InstanceId'])
        target = guests[1]['NetworkInterfaces'][0]['NetworkInterfaceId']
        ec2.modify_network_interface_attribute(NetworkInterfaceId=target,ConnectionTrackingSpecification={'TcpEstablishedTimeout':90})
        def read():return ec2.describe_instances(InstanceIds=[guests[1]['InstanceId']])['Reservations'][0]['Instances'][0]['NetworkInterfaces'][0]['ConnectionTrackingConfiguration']
        assert read()['TcpEstablishedTimeout'] == 90
        process.kill();process.wait(timeout=15);start(emulator,vm_tools)
        assert read()['TcpEstablishedTimeout'] == 90
        for guest in guests:wait_application(guest['PublicIpAddress'],ec2,guest['InstanceId'])
        with requests.Session() as session:
            session.trust_env = False
            def stream():return request(session,guests[0],'/stream?ip='+guests[1]['PrivateIpAddress'])
            def udp():return request(session,guests[0],'/datagram?ip='+guests[1]['PrivateIpAddress'])
            first = stream(); assert 'error' not in first, first
            first_udp = udp();assert first_udp['correct'],first_udp
            ec2.modify_network_interface_attribute(NetworkInterfaceId=target,ConnectionTrackingSpecification={'TcpEstablishedTimeout':60,'UdpStreamTimeout':60})
            assert stream() == first  # Refresh the same live flow with the updated setting.
            assert udp() == first_udp  # Two exchanges select the UDP stream timeout.
            ec2.revoke_security_group_ingress(GroupId=group,IpPermissions=[private,datagram])
            assert stream() == first
            assert udp() == first_udp
            time.sleep(62)
            assert 'error' in stream()
            assert 'error' in udp()
            ec2.authorize_security_group_ingress(GroupId=group,IpPermissions=[private,datagram])
            assert 'error' not in stream()
            assert udp() == first_udp
    finally:
        for guest in guests:ec2.terminate_instances(InstanceIds=[guest['InstanceId']],Force=True)
        if template:ec2.delete_launch_template(LaunchTemplateId=template)
        ec2.delete_network_interface(NetworkInterfaceId=interface)
        ec2.delete_security_group(GroupId=group)
        ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)
