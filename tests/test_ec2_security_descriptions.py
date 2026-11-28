import copy

import pytest
from botocore.exceptions import ClientError
from test_ec2_security_rules import groups
from test_instances import ec2_client


@pytest.mark.parametrize('egress', [False, True], ids=['ingress','egress'])
@pytest.mark.parametrize('target', ['ipv4','ipv6','group','prefix'])
def test_description_updates_by_id_and_permission_preserve_rule(groups, egress, target):
    ec2, (group, source, _) = groups
    field, key, value = {
        'ipv4':('IpRanges','CidrIp','10.98.0.99/24'),
        'ipv6':('Ipv6Ranges','CidrIpv6','2001:db8::99/64'),
        'group':('UserIdGroupPairs','GroupId',source),
        'prefix':('PrefixListIds','PrefixListId',ec2.describe_prefix_lists()['PrefixLists'][0]['PrefixListId']),
    }[target]
    permission = {'IpProtocol':'tcp','FromPort':8080,'ToPort':8080,field:[{key:value,'Description':'initial'}]}
    authorize = ec2.authorize_security_group_egress if egress else ec2.authorize_security_group_ingress
    update = ec2.update_security_group_rule_descriptions_egress if egress else ec2.update_security_group_rule_descriptions_ingress
    rule = authorize(GroupId=group, IpPermissions=[permission], TagSpecifications=[{'ResourceType':'security-group-rule','Tags':[{'Key':'Name','Value':'keep'}]}])['SecurityGroupRules'][0]
    before = {k:v for k,v in rule.items() if k != 'Description'}
    def read():
        result = ec2.describe_security_group_rules(SecurityGroupRuleIds=[rule['SecurityGroupRuleId']])['SecurityGroupRules'][0]
        assert {k:v for k,v in result.items() if k != 'Description'} == before
        return result
    description = 'Changed ._-:/()#,@[]+=;{}!$*'
    assert update(GroupId=group, SecurityGroupRuleDescriptions=[{'SecurityGroupRuleId':rule['SecurityGroupRuleId'],'Description':description}])['Return']
    assert read()['Description'] == description
    changed = copy.deepcopy(permission); changed['IpProtocol'] = '6'; changed[field][0]['Description'] = 'permission update'
    update(GroupId=group, IpPermissions=[changed])
    assert read()['Description'] == 'permission update'
    group_state = ec2.describe_security_groups(GroupIds=[group])['SecurityGroups'][0]
    permissions = group_state['IpPermissionsEgress' if egress else 'IpPermissions']
    assert next(p for p in permissions if p.get('FromPort') == 8080)[field][0]['Description'] == 'permission update'
    del changed[field][0]['Description']
    update(GroupId=group, IpPermissions=[changed]); assert 'Description' not in read()
    update(GroupId=group, SecurityGroupRuleDescriptions=[{'SecurityGroupRuleId':rule['SecurityGroupRuleId'],'Description':''}]); assert read().get('Description','') == ''
    update(GroupId=group, SecurityGroupRuleDescriptions=[{'SecurityGroupRuleId':rule['SecurityGroupRuleId']}]); assert 'Description' not in read()
    update(GroupId=group, SecurityGroupRuleDescriptions=[{'SecurityGroupRuleId':rule['SecurityGroupRuleId'],'Description':'before modify'}])
    selector = {'ipv4':'CidrIpv4','ipv6':'CidrIpv6','group':'ReferencedGroupId','prefix':'PrefixListId'}[target]
    ec2.modify_security_group_rules(GroupId=group, SecurityGroupRules=[{'SecurityGroupRuleId':rule['SecurityGroupRuleId'],'SecurityGroupRule':{'IpProtocol':'tcp','FromPort':8080,'ToPort':8080,selector:value}}])
    assert 'Description' not in read()
    if target in ['group','prefix']:
        with pytest.raises(ClientError):update(GroupId=group, SecurityGroupRuleDescriptions=[{'SecurityGroupRuleId':rule['SecurityGroupRuleId'],'Description':'A&B'}])



def test_description_batches_validate_selectors_scope_and_contents(groups):
    ec2, (group, other, _) = groups
    permission = {'IpProtocol':'tcp','FromPort':8080,'ToPort':8080,'IpRanges':[{'CidrIp':'10.98.0.0/24','Description':'original'}]}
    rule = ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[permission])['SecurityGroupRules'][0]
    update = ec2.update_security_group_rule_descriptions_ingress
    for bad in ['x'*256, 'newline\n', 'tab\t', 'unicode é', 'percent%', 'quote"']:
        with pytest.raises(ClientError):
            update(GroupId=group, SecurityGroupRuleDescriptions=[{'SecurityGroupRuleId':rule['SecurityGroupRuleId'],'Description':bad}])
        assert ec2.describe_security_group_rules(SecurityGroupRuleIds=[rule['SecurityGroupRuleId']])['SecurityGroupRules'] == [rule]
    valid = {'SecurityGroupRuleId':rule['SecurityGroupRuleId'],'Description':'changed'}
    for kwargs in [
        {'SecurityGroupRuleDescriptions':[valid, {'SecurityGroupRuleId':'sgr-00000000000000001','Description':'missing'}]},
        {'SecurityGroupRuleDescriptions':[valid], 'IpPermissions':[permission]},
        {},
        {'IpPermissions':[dict(permission, IpRanges=[{'CidrIp':'10.98.0.0/24','Description':'changed'},{'CidrIp':'10.99.0.0/24','Description':'missing'}])]},
    ]:
        with pytest.raises(ClientError):update(GroupId=group, **kwargs)
        assert ec2.describe_security_group_rules(SecurityGroupRuleIds=[rule['SecurityGroupRuleId']])['SecurityGroupRules'] == [rule]
    with pytest.raises(ClientError):update(GroupId=other, SecurityGroupRuleDescriptions=[valid])
    with pytest.raises(ClientError):ec2.update_security_group_rule_descriptions_egress(GroupId=group, SecurityGroupRuleDescriptions=[valid])
    update(GroupId=group, SecurityGroupRuleDescriptions=[dict(valid, Description='x'*255)])
    assert ec2.describe_security_group_rules(SecurityGroupRuleIds=[rule['SecurityGroupRuleId']])['SecurityGroupRules'][0]['Description'] == 'x'*255


def test_default_group_name_description_updates_survive_restart(emulator):
    process, endpoint, _ = emulator(); ec2 = ec2_client(endpoint)
    group = ec2.create_security_group(GroupName='named-descriptions', Description='Default VPC group')['GroupId']
    permission = {'IpProtocol':'tcp','FromPort':443,'ToPort':443,'IpRanges':[{'CidrIp':'192.0.2.0/24'}]}
    try:
        rule = ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[permission])['SecurityGroupRules'][0]
        out = ec2.describe_security_groups(GroupIds=[group])['SecurityGroups'][0]['IpPermissionsEgress']
        permission['IpRanges'][0]['Description'] = 'A&B'
        ec2.update_security_group_rule_descriptions_ingress(GroupName='named-descriptions', IpPermissions=[permission])
        out[0]['IpRanges'][0]['Description'] = 'outbound'
        ec2.update_security_group_rule_descriptions_egress(GroupName='named-descriptions', IpPermissions=out)
        from test_ec2_acls import client
        for foreign in [client(endpoint, region='us-west-2', account='000000000000'), client(endpoint, account='123456789012')]:
            with pytest.raises(ClientError):foreign.update_security_group_rule_descriptions_ingress(GroupId=group, SecurityGroupRuleDescriptions=[{'SecurityGroupRuleId':rule['SecurityGroupRuleId'],'Description':'foreign'}])
        process.kill();process.wait(timeout=15);emulator()
        assert ec2.describe_security_group_rules(SecurityGroupRuleIds=[rule['SecurityGroupRuleId']])['SecurityGroupRules'][0]['Description'] == 'A&B'
        assert ec2.describe_security_groups(GroupIds=[group])['SecurityGroups'][0]['IpPermissionsEgress'][0]['IpRanges'][0]['Description'] == 'outbound'
    finally:ec2.delete_security_group(GroupId=group)


def test_grouped_permissions_keep_independent_rule_descriptions(groups):
    ec2, (group, source, _) = groups
    prefix = ec2.describe_prefix_lists()['PrefixLists'][0]['PrefixListId']
    permission = {'IpProtocol':'tcp','FromPort':443,'ToPort':443,
        'IpRanges':[{'CidrIp':'10.98.1.0/24','Description':'one'},{'CidrIp':'10.98.2.0/24','Description':'two'}],
        'Ipv6Ranges':[{'CidrIpv6':'2001:db8::/64','Description':'v6'}],
        'UserIdGroupPairs':[{'GroupId':source,'Description':'source'}],
        'PrefixListIds':[{'PrefixListId':prefix,'Description':'prefix'}]}
    created = ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[permission])['SecurityGroupRules']
    assert len(created) == 5
    def permissions():return ec2.describe_security_groups(GroupIds=[group])['SecurityGroups'][0]['IpPermissions']
    described = permissions();assert len(described) == 1
    assert len(described[0]['IpRanges']) == 2
    for field in ['Ipv6Ranges','UserIdGroupPairs','PrefixListIds']:assert len(described[0][field]) == 1
    ec2.update_security_group_rule_descriptions_ingress(GroupId=group, IpPermissions=[{'IpProtocol':'6','FromPort':443,'ToPort':443,'IpRanges':[{'CidrIp':'10.98.1.99/24','Description':'changed'},{'CidrIp':'10.98.2.0/24'}]}])
    current = ec2.describe_security_group_rules(SecurityGroupRuleIds=[r['SecurityGroupRuleId'] for r in created])['SecurityGroupRules']
    for rule in current:
        old = next(r for r in created if r['SecurityGroupRuleId']==rule['SecurityGroupRuleId'])
        assert {k:v for k,v in old.items() if k!='Description'} == {k:v for k,v in rule.items() if k!='Description'}
        if rule.get('CidrIpv4') == '10.98.1.0/24':assert rule['Description']=='changed'
        elif rule.get('CidrIpv4') == '10.98.2.0/24':assert 'Description' not in rule
        else:assert rule==old
    described = permissions();assert len(described)==1
    assert {r['CidrIp']:r.get('Description') for r in described[0]['IpRanges']} == {'10.98.1.0/24':'changed','10.98.2.0/24':None}
