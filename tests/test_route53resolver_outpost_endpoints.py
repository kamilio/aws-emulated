"""First-generation Outpost Resolver endpoints with EC2-owned interfaces."""
import pytest

from test_discovered_logs import services
from test_rds import client, error
from test_route53resolver import create, network, owned
from test_route53resolver_dns import authority, rpc, values


@pytest.mark.parametrize('split', [False, True])
def test_endpoint_placement_forwarding_and_release(emulator, services, authority, split):
    if split:
        _, ec2_endpoint, _ = services('ec2')
        _, endpoint, _ = services('route53resolver')
    else:
        _, endpoint, _ = emulator()
        ec2_endpoint = endpoint
    ec2, vpc, regional, group = network(ec2_endpoint)
    api = client(endpoint, 'route53resolver')
    arn = 'arn:aws:outposts:us-east-1:000000000000:outpost/op-0123456789abcdef0'
    placement = dict(OutpostArn=arn, PreferredInstanceType='m5.large')
    local = [ec2.create_subnet(VpcId=vpc, OutpostArn=arn, AvailabilityZone='us-east-1a',
                               CidrBlock=f'10.86.{i}.0/24')['Subnet']['SubnetId'] for i in range(2, 5)]
    found = ec2.describe_subnets(Filters=[{'Name': 'outpost-arn', 'Values': [arn]}])['Subnets']
    assert {row['SubnetId'] for row in found} == set(local)
    error('InvalidParameterValue', ec2.create_subnet, VpcId=vpc, OutpostArn=arn.replace('east', 'west'),
          CidrBlock='10.86.5.0/24')
    error('InvalidParameterException', create, api=api, subnets=local[:2], group=group, OutpostArn=arn)
    error('InvalidParameterException', create, api=api, subnets=local[:2], group=group,
          OutpostArn=arn, PreferredInstanceType='m5.8xlarge')
    error('ResourceNotFoundException', create, api=api, subnets=local[:2], group=group, **placement)
    resolver = api.create_outpost_resolver(CreatorRequestId='rack', Name='rack', **placement)['OutpostResolver']
    error('InvalidParameterException', create, api=api, subnets=[local[0], regional[0]],
          group=group, CreatorRequestId='mixed', **placement)
    assert owned(ec2) == []
    doc = create(api, local[:2], group, **placement)
    assert doc['Status'] == 'OPERATIONAL'
    assert all(doc[key] == value for key, value in placement.items())
    assert create(api, local[:2], group, **placement) == doc
    error('ConflictException', api.delete_outpost_resolver, Id=resolver['Id'])
    error('InvalidParameterException', api.associate_resolver_endpoint_ip_address,
          ResolverEndpointId=doc['Id'], IpAddress={'SubnetId': regional[0]})
    assert len(owned(ec2)) == 2
    api.associate_resolver_endpoint_ip_address(ResolverEndpointId=doc['Id'], IpAddress={'SubnetId': local[2]})
    interfaces = owned(ec2)
    assert {row['SubnetId'] for row in interfaces} == set(local)
    assert all(row['OutpostArn'] == arn for row in interfaces)

    target = authority()
    rule = api.create_resolver_rule(CreatorRequestId='outpost-forward', RuleType='FORWARD',
        ResolverEndpointId=doc['Id'], DomainName='rack.internal', TargetIps=[target['target']])['ResolverRule']
    association = api.associate_resolver_rule(ResolverRuleId=rule['Id'], VPCId=vpc)['ResolverRuleAssociation']
    assert api.get_resolver_rule(ResolverRuleId=rule['Id'])['ResolverRule'] == rule
    assert api.list_resolver_rules(Filters=[{'Name': 'Type', 'Values': ['FORWARD']}])['ResolverRules'] == [rule]
    assert api.get_resolver_rule_association(
        ResolverRuleAssociationId=association['Id'])['ResolverRuleAssociation'] == association
    assert api.list_resolver_rule_associations(
        Filters=[{'Name': 'VPCId', 'Values': [vpc]}])['ResolverRuleAssociations'] == [association]
    error('ResourceInUseException', api.delete_resolver_rule, ResolverRuleId=rule['Id'])
    response, answer = rpc(endpoint, vpc, 'app.rack.internal')
    assert response.status_code == 200 and values(answer) == {'192.0.2.42'}
    assert target['queries'] == [('app.rack.internal.', False)]
    api.disassociate_resolver_rule(ResolverRuleId=rule['Id'], VPCId=vpc)
    assert api.list_resolver_rule_associations()['ResolverRuleAssociations'] == []
    error('ResourceNotFoundException', api.get_resolver_rule_association, ResolverRuleAssociationId=association['Id'])
    api.delete_resolver_rule(ResolverRuleId=rule['Id'])
    error('ResourceNotFoundException', api.get_resolver_rule, ResolverRuleId=rule['Id'])
    api.delete_resolver_endpoint(ResolverEndpointId=doc['Id'])
    assert owned(ec2) == []
    api.delete_outpost_resolver(Id=resolver['Id'])
    assert not api.list_outpost_resolvers(OutpostArn=arn)['OutpostResolvers']
