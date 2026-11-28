import json
from itertools import count
from pathlib import Path

import pytest
import requests
from test_ec2_acls import client, failure
from test_ec2_peering import create
from test_ec2_peering_groups import permission
from test_ec2_network import request, start
from test_instances import AMI, vm_tools, wait_application


@pytest.mark.parametrize('account',['123456789012','234567890123'])
def test_live_peer_group_ingress_egress_membership_recreation_and_recovery(emulator,vm_tools,account):
    process,endpoint,_=start(emulator,vm_tools)
    a=client(endpoint);b=client(endpoint,account=account);clients=[a,b]
    vpcs=[];subnets=[];groups=[];alternates=[];guests=[];tables=[];identifier=None
    try:
        for i,ec2 in enumerate(clients):
            vpc=ec2.create_vpc(CidrBlock=f'10.{61+i}.0.0/16')['Vpc']['VpcId'];vpcs.append(vpc)
            subnet=ec2.create_subnet(VpcId=vpc,CidrBlock=f'10.{61+i}.0.0/24')['Subnet']['SubnetId'];subnets.append(subnet)
            ec2.modify_subnet_attribute(SubnetId=subnet,MapPublicIpOnLaunch={'Value':True})
            for collection,name in [(groups,'peered'),(alternates,'alternate')]:
                group=ec2.create_security_group(VpcId=vpc,GroupName=name,Description='Peer group traffic')['GroupId'];collection.append(group)
                ec2.authorize_security_group_ingress(GroupId=group,IpPermissions=[{'IpProtocol':'tcp','FromPort':8080,'ToPort':8080,'IpRanges':[{'CidrIp':'127.0.0.0/8'}]}])
            tables.append(ec2.describe_route_tables(Filters=[{'Name':'vpc-id','Values':[vpc]}])['RouteTables'][0]['RouteTableId'])
        identifier=create(a,vpcs[0],vpcs[1],PeerOwnerId=account)['VpcPeeringConnectionId'];b.accept_vpc_peering_connection(VpcPeeringConnectionId=identifier)
        inbound=[permission(groups[0],'123456789012'),dict(permission(groups[0],'123456789012',8081),IpProtocol='udp'),dict(permission(groups[0],'123456789012'),IpProtocol='icmp',FromPort=8,ToPort=-1)]
        rules=b.authorize_security_group_ingress(GroupId=groups[1],IpPermissions=inbound)['SecurityGroupRules']
        b.authorize_security_group_ingress(GroupId=alternates[1],IpPermissions=inbound)
        a.revoke_security_group_egress(GroupId=groups[0],IpPermissions=[{'IpProtocol':'-1','IpRanges':[{'CidrIp':'0.0.0.0/0'}]}])
        a.authorize_security_group_egress(GroupId=groups[0],IpPermissions=[{'IpProtocol':'-1','UserIdGroupPairs':[{'GroupId':groups[1],'UserId':account}]}])
        routes=[dict(RouteTableId=table,DestinationCidrBlock=f'10.{62-i}.0.0/16') for i,table in enumerate(tables)]
        for ec2,args in zip(clients,routes):ec2.create_route(**args,VpcPeeringConnectionId=identifier)
        for i,ec2 in enumerate(clients):
            guests.append(ec2.run_instances(ImageId=AMI,InstanceType='t3.micro',MinCount=1,MaxCount=1,SubnetId=subnets[i],SecurityGroupIds=[groups[i]],BlockDeviceMappings=[{'DeviceName':'/dev/sda1','Ebs':{'VolumeSize':25}}],UserData=Path('tests/terraform/ec2-network/user-data.sh').read_text())['Instances'][0])
        for ec2,guest in zip(clients,guests):guest['identity']=json.loads(wait_application(guest['PublicIpAddress'],ec2,guest['InstanceId']))['identity']
        failure('DependencyViolation',a.delete_security_group,GroupId=groups[0])
        with requests.Session() as session:
            session.trust_env=False
            identifiers=count(2000)
            def probe(allowed,protocol='tcp'):
                reply=request(session,guests[0],'/probe?ip='+guests[1]['PrivateIpAddress']+'&transport='+protocol+'&icmp_id='+str(next(identifiers)))
                assert ('error' not in reply)==allowed,reply
                if allowed:
                    assert reply['correct'],reply
                    if protocol!='icmp':assert reply['source']==guests[0]['PrivateIpAddress'] and reply['remote']==guests[1]['identity'],reply
            def stream():return request(session,guests[0],'/stream?ip='+guests[1]['PrivateIpAddress'])
            for protocol in ['tcp','udp','icmp']:probe(True,protocol)
            tracked=stream();assert tracked['remote']==guests[1]['identity'],tracked
            for i,ec2 in enumerate(clients):
                interface=guests[i]['NetworkInterfaces'][0]['NetworkInterfaceId']
                ec2.modify_network_interface_attribute(NetworkInterfaceId=interface,Groups=[alternates[i]])
                assert stream()==tracked
                for protocol in ['tcp','udp','icmp']:probe(False,protocol)
                ec2.modify_network_interface_attribute(NetworkInterfaceId=interface,Groups=[groups[i]])
                for protocol in ['tcp','udp','icmp']:probe(True,protocol)
            tcp=next(rule for rule in rules if rule['IpProtocol']=='tcp' or rule['IpProtocol']=='6')
            def update(group):b.modify_security_group_rules(GroupId=groups[1],SecurityGroupRules=[{'SecurityGroupRuleId':tcp['SecurityGroupRuleId'],'SecurityGroupRule':{'IpProtocol':'tcp','FromPort':8080,'ToPort':8080,'ReferencedGroupId':'123456789012/'+group}}])
            update(alternates[0]);probe(False);assert stream()==tracked
            update(groups[0]);probe(True)
            b.revoke_security_group_ingress(GroupId=groups[1],SecurityGroupRuleIds=[tcp['SecurityGroupRuleId']])
            probe(False);assert stream()==tracked
            b.authorize_security_group_ingress(GroupId=groups[1],IpPermissions=[inbound[0]])
            a.delete_vpc_peering_connection(VpcPeeringConnectionId=identifier);probe(False)
            assert a.describe_stale_security_groups(VpcId=vpcs[0])['StaleSecurityGroupSet']
            identifier=create(a,vpcs[0],vpcs[1],PeerOwnerId=account)['VpcPeeringConnectionId'];b.accept_vpc_peering_connection(VpcPeeringConnectionId=identifier)
            for ec2,args in zip(clients,routes):ec2.replace_route(**args,VpcPeeringConnectionId=identifier)
            for ec2,vpc in zip(clients,vpcs):assert not ec2.describe_stale_security_groups(VpcId=vpc)['StaleSecurityGroupSet']
            for protocol in ['tcp','udp','icmp']:probe(True,protocol)
            process.kill();process.wait(timeout=15);start(emulator,vm_tools)
            for ec2,guest in zip(clients,guests):assert json.loads(wait_application(guest['PublicIpAddress'],ec2,guest['InstanceId']))['identity']==guest['identity']
            for protocol in ['tcp','udp','icmp']:probe(True,protocol)
    finally:
        for ec2,guest in zip(clients,guests):ec2.terminate_instances(InstanceIds=[guest['InstanceId']],Force=True)
        if identifier:a.delete_vpc_peering_connection(VpcPeeringConnectionId=identifier)
        for collection in [groups,alternates]:
            for ec2,group in zip(clients,collection):ec2.delete_security_group(GroupId=group)
        for ec2,subnet in zip(clients,subnets):ec2.delete_subnet(SubnetId=subnet)
        for ec2,vpc in zip(clients,vpcs):ec2.delete_vpc(VpcId=vpc)
