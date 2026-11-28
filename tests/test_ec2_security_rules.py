import pytest
from botocore.exceptions import ClientError
from test_instances import ec2_client


@pytest.fixture
def groups(emulator):
    _, endpoint, _ = emulator()
    ec2 = ec2_client(endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.98.0.0/16')['Vpc']['VpcId']
    ids = [ec2.create_security_group(VpcId=vpc, GroupName=f'rules-{i}', Description='Rule updates')['GroupId'] for i in range(3)]
    yield ec2, ids
    for group in ids: ec2.delete_security_group(GroupId=group)
    ec2.delete_vpc(VpcId=vpc)


def test_modify_referenced_group_preserves_rule_identity_and_checks_duplicates(groups):
    ec2, (group, first, second) = groups
    def create(target, port):
        return ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[{'IpProtocol':'tcp','FromPort':port,'ToPort':port,'UserIdGroupPairs':[{'GroupId':target}]}])['SecurityGroupRules'][0]['SecurityGroupRuleId']
    rule = create(first, 8080)
    def change(target, port=8080):
        return ec2.modify_security_group_rules(GroupId=group, SecurityGroupRules=[{'SecurityGroupRuleId':rule,'SecurityGroupRule':{'IpProtocol':'tcp','FromPort':port,'ToPort':port,'ReferencedGroupId':target,'Description':'updated'}}])
    change(second)
    value = ec2.describe_security_group_rules(SecurityGroupRuleIds=[rule])['SecurityGroupRules'][0]
    assert value['ReferencedGroupInfo']['GroupId'] == second
    assert value['Description'] == 'updated' and value['SecurityGroupRuleId'] == rule
    permissions = ec2.describe_security_groups(GroupIds=[group])['SecurityGroups'][0]['IpPermissions']
    assert permissions[0]['UserIdGroupPairs'][0]['GroupId'] == second
    assert permissions[0]['UserIdGroupPairs'][0]['Description'] == 'updated'
    create(first, 8080)
    with pytest.raises(ClientError) as error: change(first)
    assert error.value.response['Error']['Code'] == 'InvalidPermission.Duplicate'
    assert ec2.describe_security_group_rules(SecurityGroupRuleIds=[rule])['SecurityGroupRules'][0] == value
    with pytest.raises(ClientError): change('sg-00000000000000001')
    assert ec2.describe_security_group_rules(SecurityGroupRuleIds=[rule])['SecurityGroupRules'][0] == value


def test_rule_type_changes_multiple_sources_and_batch_failures_are_rejected(groups):
    ec2, (group, first, _) = groups
    ids = [ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[{'IpProtocol':'tcp','FromPort':port,'ToPort':port,'IpRanges':[{'CidrIp':'10.98.0.0/24'}]}])['SecurityGroupRules'][0]['SecurityGroupRuleId'] for port in [8080, 8081]]
    before = ec2.describe_security_group_rules(SecurityGroupRuleIds=ids)['SecurityGroupRules']
    for source in [
        {'ReferencedGroupId':first},
        {'CidrIpv6':'::/0'},
        {'CidrIpv4':'10.98.1.0/24','ReferencedGroupId':first},
    ]:
        with pytest.raises(ClientError):
            ec2.modify_security_group_rules(GroupId=group, SecurityGroupRules=[
                {'SecurityGroupRuleId':ids[0],'SecurityGroupRule':{'IpProtocol':'tcp','FromPort':8080,'ToPort':8080,'CidrIpv4':'10.98.2.0/24'}},
                {'SecurityGroupRuleId':ids[1],'SecurityGroupRule':{'IpProtocol':'tcp','FromPort':8081,'ToPort':8081,**source}},
            ])
        assert ec2.describe_security_group_rules(SecurityGroupRuleIds=ids)['SecurityGroupRules'] == before


def test_canonical_cidrs_protocol_aliases_and_permission_revocation(groups):
    ec2, (group, _, _) = groups
    permission = {'IpProtocol':'6','FromPort':8080,'ToPort':8080,'IpRanges':[{'CidrIp':'10.98.0.123/24'}]}
    rule = ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[permission])['SecurityGroupRules'][0]
    assert rule['CidrIpv4'] == '10.98.0.0/24' and rule['IpProtocol'] == 'tcp', rule
    with pytest.raises(ClientError) as error:
        ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[dict(permission, IpProtocol='tcp')])
    assert error.value.response['Error']['Code'] == 'InvalidPermission.Duplicate'
    ec2.revoke_security_group_ingress(GroupId=group, IpPermissions=[dict(permission, IpProtocol='tcp')])
    assert not ec2.describe_security_groups(GroupIds=[group])['SecurityGroups'][0]['IpPermissions']


@pytest.mark.parametrize('permission', [
    {'IpProtocol':'tcp'},
    {'IpProtocol':'udp','FromPort':1},
    {'IpProtocol':'tcp','FromPort':-1,'ToPort':80},
    {'IpProtocol':'6','FromPort':80,'ToPort':79},
    {'IpProtocol':'17','FromPort':0,'ToPort':65536},
    {'IpProtocol':'icmp','FromPort':-1,'ToPort':0},
    {'IpProtocol':'1','FromPort':256,'ToPort':-1},
    {'IpProtocol':'icmp','FromPort':8,'ToPort':256},
    {'IpProtocol':'icmpv6','FromPort':8},
    {'IpProtocol':'256'},
    {'IpProtocol':'-2'},
    {'IpProtocol':'nonsense'},
])
def test_invalid_protocol_ports_are_atomic(groups, permission):
    ec2, (group, _, _) = groups
    permission = dict(permission, IpRanges=[{'CidrIp':'10.98.0.0/24'}])
    valid = {'IpProtocol':'tcp','FromPort':8080,'ToPort':8080,'IpRanges':[{'CidrIp':'10.98.1.0/24'}]}
    with pytest.raises(ClientError):
        ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[valid, permission])
    assert not ec2.describe_security_groups(GroupIds=[group])['SecurityGroups'][0]['IpPermissions']


def test_revoke_missing_rule_does_not_revoke_other_rules(groups):
    ec2, (group, _, _) = groups
    permission = {'IpProtocol':'tcp','FromPort':8080,'ToPort':8080,'IpRanges':[{'CidrIp':'10.98.0.0/24'}]}
    rule = ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[permission])['SecurityGroupRules'][0]
    for request in [
        {'IpPermissions':[dict(permission, FromPort=9090, ToPort=9090), permission]},
        {'SecurityGroupRuleIds':[rule['SecurityGroupRuleId'],'sgr-00000000000000001']},
        {'IpPermissions':[{'IpProtocol':'tcp','IpRanges':[{'CidrIp':'10.98.0.0/24'}]}]},
    ]:
        with pytest.raises(ClientError): ec2.revoke_security_group_ingress(GroupId=group, **request)
        assert ec2.describe_security_group_rules(SecurityGroupRuleIds=[rule['SecurityGroupRuleId']])['SecurityGroupRules'] == [rule]


def test_ipv6_protocol_changes_and_cidr_validation(groups):
    ec2, (group, _, _) = groups
    permission = {'IpProtocol':'58','Ipv6Ranges':[{'CidrIpv6':'2001:db8:98::123/64'}]}
    rule = ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[permission])['SecurityGroupRules'][0]
    assert rule['IpProtocol'] == 'icmpv6' and rule['FromPort'] == -1 and rule['ToPort'] == -1
    assert rule['CidrIpv6'] == '2001:db8:98::/64'
    def modify(**changes):
        ec2.modify_security_group_rules(GroupId=group, SecurityGroupRules=[{'SecurityGroupRuleId':rule['SecurityGroupRuleId'],'SecurityGroupRule':{'CidrIpv6':'2001:db8:99::42/64',**changes}}])
    modify(IpProtocol='6', FromPort=80, ToPort=443)
    current = ec2.describe_security_group_rules(SecurityGroupRuleIds=[rule['SecurityGroupRuleId']])['SecurityGroupRules'][0]
    assert current['IpProtocol'] == 'tcp' and current['CidrIpv6'] == '2001:db8:99::/64'
    for invalid in [dict(FromPort=443, ToPort=80),dict(IpProtocol='256'),dict(CidrIpv6='10.98.0.0/24')]:
        with pytest.raises(ClientError):modify(**invalid)
        assert ec2.describe_security_group_rules(SecurityGroupRuleIds=[rule['SecurityGroupRuleId']])['SecurityGroupRules'][0] == current
    for protocol in ['47','-1']:
        modify(IpProtocol=protocol, FromPort=80, ToPort=443)
        current = ec2.describe_security_group_rules(SecurityGroupRuleIds=[rule['SecurityGroupRuleId']])['SecurityGroupRules'][0]
        assert current['IpProtocol'] == protocol and 'FromPort' not in current and 'ToPort' not in current
    for field, value in [('IpRanges','2001:db8::/64'),('IpRanges','10.98.0.1/33'),('Ipv6Ranges','10.98.0.0/24'),('Ipv6Ranges','2001:db8::/129')]:
        with pytest.raises(ClientError):
            ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[{'IpProtocol':'-1',field:[{'CidrIp' if field=='IpRanges' else 'CidrIpv6':value}]}])


def test_default_vpc_reports_unknown_permissions_and_flat_query_rules(emulator):
    _, endpoint, _ = emulator()
    ec2 = ec2_client(endpoint)
    group = ec2.create_security_group(GroupName='default-rule-test', Description='Default VPC rules')['GroupId']
    try:
        ec2.authorize_security_group_ingress(GroupId=group, IpProtocol='6', FromPort=8080, ToPort=8080, CidrIp='192.0.2.123/24')
        permission = {'IpProtocol':'tcp','FromPort':8080,'ToPort':8080,'IpRanges':[{'CidrIp':'192.0.2.99/24'}]}
        unknown = dict(permission, FromPort=8081, ToPort=8081)
        result = ec2.revoke_security_group_ingress(GroupId=group, IpPermissions=[permission, unknown])
        assert result['Return'] is True
        assert result['UnknownIpPermissions'][0]['FromPort'] == 8081
        assert result['UnknownIpPermissions'][0]['IpRanges'][0]['CidrIp'] == '192.0.2.0/24'
        assert len(result['RevokedSecurityGroupRules']) == 1
        assert not ec2.describe_security_groups(GroupIds=[group])['SecurityGroups'][0]['IpPermissions']
        ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[permission])
        ec2.revoke_security_group_ingress(GroupId=group, IpProtocol='tcp', FromPort=8080, ToPort=8080, CidrIp='192.0.2.42/24')
    finally: ec2.delete_security_group(GroupId=group)


def test_existing_rules_normalize_without_losing_ids_or_tags(emulator):
    import json
    import sqlite3
    process, endpoint, database = emulator()
    ec2 = ec2_client(endpoint)
    group = ec2.create_security_group(GroupName='legacy-rule', Description='Existing rules')['GroupId']
    permission = {'IpProtocol':'tcp','FromPort':8080,'ToPort':8080,'IpRanges':[{'CidrIp':'192.0.2.0/24','Description':'preserve me'}]}
    rule = ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[permission], TagSpecifications=[{'ResourceType':'security-group-rule','Tags':[{'Key':'Name','Value':'existing'}]}])['SecurityGroupRules'][0]
    process.terminate();process.wait(timeout=30)
    with sqlite3.connect(database) as db:
        raw = json.loads(db.execute("select document from ec2_resources where kind='security-group-rule' and id=?", [rule['SecurityGroupRuleId']]).fetchone()[0])
        raw['ipProtocol'] = '6'; raw['cidrIpv4'] = '192.0.2.123/24'
        db.execute("update ec2_resources set document=? where kind='security-group-rule' and id=?", [json.dumps(raw), rule['SecurityGroupRuleId']])
    emulator()
    try:
        assert ec2.describe_security_group_rules(SecurityGroupRuleIds=[rule['SecurityGroupRuleId']])['SecurityGroupRules'] == [rule]
        assert ec2.describe_security_groups(GroupIds=[group])['SecurityGroups'][0]['IpPermissions'][0] == dict(permission, Ipv6Ranges=[], PrefixListIds=[], UserIdGroupPairs=[])
        with pytest.raises(ClientError) as error:ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[permission])
        assert error.value.response['Error']['Code'] == 'InvalidPermission.Duplicate'
        ec2.revoke_security_group_ingress(GroupId=group, IpPermissions=[dict(permission, IpProtocol='6')])
        assert not ec2.describe_security_groups(GroupIds=[group])['SecurityGroups'][0]['IpPermissions']
    finally: ec2.delete_security_group(GroupId=group)


def test_prefix_list_updates_and_mixed_request_shapes(groups):
    ec2, (group, _, _) = groups
    prefixes = ec2.describe_prefix_lists()['PrefixLists']
    permission = {'IpProtocol':'6','FromPort':443,'ToPort':443,'PrefixListIds':[{'PrefixListId':prefixes[0]['PrefixListId']}]}
    rule = ec2.authorize_security_group_egress(GroupId=group, IpPermissions=[permission])['SecurityGroupRules'][0]
    def modify(prefix):
        ec2.modify_security_group_rules(GroupId=group, SecurityGroupRules=[{'SecurityGroupRuleId':rule['SecurityGroupRuleId'],'SecurityGroupRule':{'IpProtocol':'tcp','FromPort':443,'ToPort':443,'PrefixListId':prefix}}])
    modify(prefixes[1]['PrefixListId'])
    changed = ec2.describe_security_group_rules(SecurityGroupRuleIds=[rule['SecurityGroupRuleId']])['SecurityGroupRules'][0]
    assert changed['PrefixListId'] == prefixes[1]['PrefixListId']
    with pytest.raises(ClientError):modify('pl-00000000000000001')
    assert ec2.describe_security_group_rules(SecurityGroupRuleIds=[rule['SecurityGroupRuleId']])['SecurityGroupRules'][0] == changed
    with pytest.raises(ClientError):ec2.authorize_security_group_egress(GroupId=group, IpPermissions=[dict(permission, PrefixListIds=[{'PrefixListId':'pl-00000000000000001'}])])
    for action in [ec2.authorize_security_group_ingress, ec2.revoke_security_group_ingress]:
        with pytest.raises(ClientError):action(GroupId=group, IpProtocol='tcp', FromPort=443, ToPort=443, CidrIp='192.0.2.0/24', IpPermissions=[permission])
    ec2.revoke_security_group_egress(GroupId=group, IpPermissions=[dict(permission, PrefixListIds=[{'PrefixListId':prefixes[1]['PrefixListId']}])])
