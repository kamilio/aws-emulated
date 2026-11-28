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
