import json
from pathlib import Path

import pytest
import requests
from test_ec2_network import request, start
from test_instances import AMI, ec2_client, vm_tools, wait_application


@pytest.mark.parametrize('same_subnet', [False, True], ids=['cross-subnet', 'same-subnet'])
def test_live_groups_tracking_acls_and_restart(emulator, vm_tools, same_subnet):
    process, endpoint, database = start(emulator, vm_tools)
    ec2 = ec2_client(endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.96.0.0/16')['Vpc']['VpcId']
    groups, subnets, guests, acls = [], [], [], []
    try:
        for i in range(2):
            groups.append(ec2.create_security_group(VpcId=vpc, GroupName=f'policy-{i}', Description='Live guest policy')['GroupId'])
            ec2.authorize_security_group_ingress(GroupId=groups[-1], IpPermissions=[{'IpProtocol':'tcp', 'FromPort':8080, 'ToPort':8080, 'IpRanges':[{'CidrIp':'127.0.0.0/8'}]}])
        # No reverse-direction permission: replies must use connection tracking.
        ec2.revoke_security_group_egress(GroupId=groups[1], IpPermissions=[{'IpProtocol':'-1', 'IpRanges':[{'CidrIp':'0.0.0.0/0'}]}])
        private = {'IpProtocol':'tcp', 'FromPort':8080, 'ToPort':8080, 'UserIdGroupPairs':[{'GroupId':groups[0]}]}
        ingress = ec2.authorize_security_group_ingress(GroupId=groups[1], IpPermissions=[private])['SecurityGroupRules'][0]['SecurityGroupRuleId']
        for i in range(1 if same_subnet else 2):
            subnet = ec2.create_subnet(VpcId=vpc, CidrBlock=f'10.96.{i}.0/24')['Subnet']['SubnetId']
            subnets.append(subnet)
            ec2.modify_subnet_attribute(SubnetId=subnet, MapPublicIpOnLaunch={'Value':True})
        for i in range(2):
            guests.append(ec2.run_instances(ImageId=AMI, InstanceType='t3.micro', MinCount=1, MaxCount=1, SubnetId=subnets[0 if same_subnet else i], SecurityGroupIds=[groups[i]], BlockDeviceMappings=[{'DeviceName':'/dev/sda1','Ebs':{'VolumeSize':25}}], UserData=Path('tests/terraform/ec2-network/user-data.sh').read_text())['Instances'][0])
        for guest in guests:
            guest['identity'] = json.loads(wait_application(guest['PublicIpAddress'], ec2, guest['InstanceId']))['identity']
        with requests.Session() as session:
            session.trust_env = False
            def stream(name='tracked'):
                return request(session, guests[0], '/stream?ip='+guests[1]['PrivateIpAddress']+'&name='+name)
            def probe(allowed, transport='tcp'):
                result = request(session, guests[0], '/probe?ip='+guests[1]['PrivateIpAddress']+'&transport='+transport)
                assert ('error' not in result) == allowed, result
                if allowed: assert result['correct'], result
            first = stream()
            assert first['remote'] == guests[1]['identity'] and first['source'] == guests[0]['PrivateIpAddress'], first
            ec2.revoke_security_group_ingress(GroupId=groups[1], SecurityGroupRuleIds=[ingress])
            assert stream() == first
            probe(False)
            restored = ec2.authorize_security_group_ingress(GroupId=groups[1], IpPermissions=[private])['SecurityGroupRules'][0]['SecurityGroupRuleId']
            probe(True)
            for port, allowed in [(8082, False), (8080, True)]:
                ec2.modify_security_group_rules(GroupId=groups[1], SecurityGroupRules=[{'SecurityGroupRuleId':restored,'SecurityGroupRule':{'IpProtocol':'6','FromPort':port,'ToPort':port,'ReferencedGroupId':groups[0]}}])
                assert stream() == first
                probe(allowed)
            # Changing the source ENI's groups is read live at the destination.
            interface = guests[0]['NetworkInterfaces'][0]['NetworkInterfaceId']
            ec2.modify_network_interface_attribute(NetworkInterfaceId=interface, Groups=[groups[1]])
            assert stream() == first
            probe(False)
            ec2.modify_network_interface_attribute(NetworkInterfaceId=interface, Groups=[groups[0]])
            probe(True)
            # ACLs affect established traffic only when crossing subnet boundaries.
            acl = ec2.create_network_acl(VpcId=vpc)['NetworkAcl']['NetworkAclId']; acls.append(acl)
            for egress in [True, False]:
                ec2.create_network_acl_entry(NetworkAclId=acl, RuleNumber=100, Protocol='-1', RuleAction='allow', Egress=egress, CidrBlock='0.0.0.0/0')
            association = next(a['NetworkAclAssociationId'] for row in ec2.describe_network_acls()['NetworkAcls'] for a in row['Associations'] if a['SubnetId'] == subnets[-1])
            ec2.replace_network_acl_association(NetworkAclId=acl, AssociationId=association)
            assert stream() == first
            ec2.create_network_acl_entry(NetworkAclId=acl, RuleNumber=50, Protocol='6', RuleAction='deny', Egress=False, CidrBlock='10.96.0.0/16', PortRange={'From':8080,'To':8080})
            if same_subnet: assert stream() == first
            else: assert 'error' in stream()
            probe(same_subnet)
            ec2.delete_network_acl_entry(NetworkAclId=acl, RuleNumber=50, Egress=False)
            probe(True)
            # Return packets also need NACL permission, regardless of SG tracking.
            ec2.create_network_acl_entry(NetworkAclId=acl, RuleNumber=50, Protocol='6', RuleAction='deny', Egress=True, CidrBlock='10.96.0.0/16', PortRange={'From':1024,'To':65535})
            probe(same_subnet)
            ec2.delete_network_acl_entry(NetworkAclId=acl, RuleNumber=50, Egress=True)
            probe(True)
            # Fragmented UDP and ICMP both require matching SG and ACL rules.
            rules = ec2.authorize_security_group_ingress(GroupId=groups[1], IpPermissions=[
                {'IpProtocol':'udp','FromPort':8081,'ToPort':8081,'IpRanges':[{'CidrIp':'10.96.0.0/16'}]},
                {'IpProtocol':'icmp','FromPort':8,'ToPort':-1,'IpRanges':[{'CidrIp':'10.96.0.0/16'}]},
            ])['SecurityGroupRules']
            for transport, protocol in [('udp','17'), ('icmp','1')]:
                probe(True, transport)
                ec2.create_network_acl_entry(NetworkAclId=acl, RuleNumber=50, Protocol=protocol, RuleAction='deny', Egress=False, CidrBlock='10.96.0.0/16', **({'PortRange':{'From':8081,'To':8081}} if transport=='udp' else {'IcmpTypeCode':{'Type':8,'Code':-1}}))
                probe(same_subnet, transport)
                ec2.delete_network_acl_entry(NetworkAclId=acl, RuleNumber=50, Egress=False)
                probe(True, transport)
            ec2.revoke_security_group_ingress(GroupId=groups[1], SecurityGroupRuleIds=[rule['SecurityGroupRuleId'] for rule in rules])
            probe(False, 'udp')
            # Wide rules in both directions produce untracked TCP flows.
            ec2.authorize_security_group_egress(GroupId=groups[1], IpPermissions=[{'IpProtocol':'-1','IpRanges':[{'CidrIp':'0.0.0.0/0'}]}])
            world = ec2.authorize_security_group_ingress(GroupId=groups[1], IpPermissions=[{'IpProtocol':'tcp','FromPort':8080,'ToPort':8080,'IpRanges':[{'CidrIp':'0.0.0.0/0'}]}])['SecurityGroupRules'][0]['SecurityGroupRuleId']
            wide = stream('wide'); assert 'error' not in wide, wide
            # Remove the narrow group reference as well, leaving only host ingress.
            ec2.revoke_security_group_ingress(GroupId=groups[1], IpPermissions=[private])
            ec2.revoke_security_group_ingress(GroupId=groups[1], SecurityGroupRuleIds=[world])
            assert 'error' in stream('wide')
            probe(False)
            # A restarted guest cannot inherit an old ENI connection's authorization.
            ec2.stop_instances(InstanceIds=[guests[1]['InstanceId']], Force=True)
            ec2.start_instances(InstanceIds=[guests[1]['InstanceId']])
            assert json.loads(wait_application(guests[1]['PublicIpAddress'], ec2, guests[1]['InstanceId']))['identity'] == guests[1]['identity']
            probe(False)
            ec2.authorize_security_group_ingress(GroupId=groups[1], IpPermissions=[private])
            probe(True)
            process.kill(); process.wait(timeout=15); start(emulator, vm_tools)
            for guest in guests:
                assert json.loads(wait_application(guest['PublicIpAddress'], ec2, guest['InstanceId']))['identity'] == guest['identity']
            probe(True)
    finally:
        for guest in guests: ec2.terminate_instances(InstanceIds=[guest['InstanceId']], Force=True)
        for group in groups:
            rules = ec2.describe_security_group_rules(Filters=[{'Name':'group-id','Values':[group]}])['SecurityGroupRules']
            for egress in [False, True]:
                ids = [rule['SecurityGroupRuleId'] for rule in rules if rule['IsEgress'] == egress]
                if ids:
                    revoke = ec2.revoke_security_group_egress if egress else ec2.revoke_security_group_ingress
                    revoke(GroupId=group, SecurityGroupRuleIds=ids)
        for group in groups: ec2.delete_security_group(GroupId=group)
        for subnet in subnets: ec2.delete_subnet(SubnetId=subnet)
        for acl in acls: ec2.delete_network_acl(NetworkAclId=acl)
        ec2.delete_vpc(VpcId=vpc)
    assert not list(database.with_suffix('.ec2').iterdir())
