"""Resolver automatic reverse configuration follows EC2 VPC ownership."""
import dns.rcode
import pytest

from test_route53resolver import network
from test_route53resolver_dns import authority, rpc, rule
from test_discovered_logs import services
from test_rds import client, error


def test_resolver_config_defaults_update_restart_and_vpc_deletion(emulator):
    process, endpoint, _ = emulator()
    ec2, api = client(endpoint, 'ec2'), client(endpoint, 'route53resolver')
    vpc = ec2.create_vpc(CidrBlock='10.162.0.0/16')['Vpc']['VpcId']
    # Listing must discover untouched VPCs, before Get or Update creates state.
    listed = api.list_resolver_configs()['ResolverConfigs']
    config, = [row for row in listed if row['ResourceId'] == vpc]
    assert config['Id']
    assert config['OwnerId'] == '000000000000'
    assert config['AutodefinedReverse'] == 'ENABLED'
    assert api.get_resolver_config(ResourceId=vpc)['ResolverConfig'] == config
    disabled = dict(config, AutodefinedReverse='DISABLED')
    assert api.update_resolver_config(ResourceId=vpc, AutodefinedReverseFlag='DISABLE')['ResolverConfig'] == disabled
    assert api.update_resolver_config(ResourceId=vpc, AutodefinedReverseFlag='DISABLE')['ResolverConfig'] == disabled
    error('InvalidParameterException', api.update_resolver_config,
          ResourceId=vpc, AutodefinedReverseFlag='INVALID')
    assert api.get_resolver_config(ResourceId=vpc)['ResolverConfig'] == disabled

    process.kill()
    process.wait(timeout=10)
    process, endpoint, _ = emulator()
    ec2, api = client(endpoint, 'ec2'), client(endpoint, 'route53resolver')
    assert api.get_resolver_config(ResourceId=vpc)['ResolverConfig'] == disabled
    assert disabled in api.list_resolver_configs()['ResolverConfigs']
    local = api.update_resolver_config(ResourceId=vpc, AutodefinedReverseFlag='USE_LOCAL_RESOURCE_SETTING')['ResolverConfig']
    assert local == dict(config, AutodefinedReverse='USE_LOCAL_RESOURCE_SETTING')
    assert api.update_resolver_config(ResourceId=vpc, AutodefinedReverseFlag='ENABLE')['ResolverConfig'] == config
    api.update_resolver_config(ResourceId=vpc, AutodefinedReverseFlag='DISABLE')
    ec2.delete_vpc(VpcId=vpc)
    error('ResourceNotFoundException', api.get_resolver_config, ResourceId=vpc)
    error('ResourceNotFoundException', api.update_resolver_config,
          ResourceId=vpc, AutodefinedReverseFlag='ENABLE')
    assert vpc not in {row['ResourceId'] for row in api.list_resolver_configs()['ResolverConfigs']}
    process.kill()
    process.wait(timeout=10)
    _, endpoint, _ = emulator()
    api = client(endpoint, 'route53resolver')
    error('ResourceNotFoundException', api.get_resolver_config, ResourceId=vpc)
    assert vpc not in {row['ResourceId'] for row in api.list_resolver_configs()['ResolverConfigs']}


def test_resolver_config_pagination_scope_and_missing_vpc(emulator):
    process, endpoint, _ = emulator()
    ec2, api = client(endpoint, 'ec2'), client(endpoint, 'route53resolver')
    vpcs = {ec2.create_vpc(CidrBlock=f'10.{163 + i}.0.0/16')['Vpc']['VpcId'] for i in range(6)}
    first = api.list_resolver_configs(MaxResults=5)
    assert len(first['ResolverConfigs']) == 5
    assert first['NextToken']
    for scope in [dict(account='111122223333'), dict(region='eu-west-1')]:
        other = client(endpoint, 'route53resolver', **scope)
        foreign = client(endpoint, 'ec2', **scope).create_vpc(CidrBlock='10.170.0.0/16')['Vpc']['VpcId']
        foreign_config = other.get_resolver_config(ResourceId=foreign)['ResolverConfig']
        assert foreign_config['OwnerId'] == scope.get('account', '000000000000')
        assert foreign_config['AutodefinedReverse'] == 'ENABLED'
        assert foreign in {row['ResourceId'] for row in other.list_resolver_configs()['ResolverConfigs']}
        assert not vpcs.intersection(row['ResourceId'] for row in other.list_resolver_configs()['ResolverConfigs'])
        error('ResourceNotFoundException', other.get_resolver_config, ResourceId=next(iter(vpcs)))
        error('ResourceNotFoundException', api.get_resolver_config, ResourceId=foreign)
        error('ResourceNotFoundException', other.update_resolver_config,
              ResourceId=next(iter(vpcs)), AutodefinedReverseFlag='DISABLE')
        error('InvalidNextTokenException', other.list_resolver_configs, NextToken=first['NextToken'])
    error('ResourceNotFoundException', api.get_resolver_config, ResourceId='vpc-00000000000000000')
    error('ResourceNotFoundException', api.update_resolver_config,
          ResourceId='vpc-00000000000000000', AutodefinedReverseFlag='DISABLE')
    error('InvalidNextTokenException', api.list_resolver_configs, NextToken='invalid')
    process.kill()
    process.wait(timeout=10)
    _, endpoint, _ = emulator()
    api = client(endpoint, 'route53resolver')
    rows = first['ResolverConfigs']
    token = first['NextToken']
    while token:
        page = api.list_resolver_configs(MaxResults=5, NextToken=token)
        rows += page['ResolverConfigs']
        token = page.get('NextToken')
    assert len(rows) == len({row['Id'] for row in rows})
    assert len(rows) == len({row['ResourceId'] for row in rows})
    assert vpcs.issubset(row['ResourceId'] for row in rows)
    assert {row['ResourceId'] for row in rows} == {row['VpcId'] for row in client(endpoint, 'ec2').describe_vpcs()['Vpcs']}
    assert all(row['AutodefinedReverse'] == 'ENABLED' for row in rows)


def test_split_resolver_config_discovers_vpcs_and_persists_updates(services):
    _, ec2_endpoint, _ = services('ec2')
    process, endpoint, _ = services('route53resolver')
    ec2, api = client(ec2_endpoint, 'ec2'), client(endpoint, 'route53resolver')
    vpc = ec2.create_vpc(CidrBlock='10.171.0.0/16')['Vpc']['VpcId']
    config, = [row for row in api.list_resolver_configs()['ResolverConfigs'] if row['ResourceId'] == vpc]
    assert config['AutodefinedReverse'] == 'ENABLED'
    assert api.get_resolver_config(ResourceId=vpc)['ResolverConfig'] == config
    disabled = dict(config, AutodefinedReverse='DISABLED')
    assert api.update_resolver_config(ResourceId=vpc, AutodefinedReverseFlag='DISABLE')['ResolverConfig'] == disabled
    process.kill()
    process.wait(timeout=10)
    process, endpoint, _ = services('route53resolver')
    api = client(endpoint, 'route53resolver')
    assert api.get_resolver_config(ResourceId=vpc)['ResolverConfig'] == disabled
    assert disabled in api.list_resolver_configs()['ResolverConfigs']
    ec2.delete_vpc(VpcId=vpc)
    error('ResourceNotFoundException', api.get_resolver_config, ResourceId=vpc)
    error('ResourceNotFoundException', api.update_resolver_config,
          ResourceId=vpc, AutodefinedReverseFlag='ENABLE')
    assert vpc not in {row['ResourceId'] for row in api.list_resolver_configs()['ResolverConfigs']}
    process.kill()
    process.wait(timeout=10)
    _, endpoint, _ = services('route53resolver')
    api = client(endpoint, 'route53resolver')
    error('ResourceNotFoundException', api.get_resolver_config, ResourceId=vpc)
    assert vpc not in {row['ResourceId'] for row in api.list_resolver_configs()['ResolverConfigs']}


@pytest.mark.parametrize('split', [False, True])
def test_reverse_rules_follow_live_vpc_addresses_and_forwarding(emulator, services, authority, split):
    if split:
        _, ec2_endpoint, _ = services('ec2')
        _, endpoint, _ = services('route53resolver')
    else:
        _, endpoint, _ = emulator()
        ec2_endpoint = endpoint
    ec2, vpc, subnets, _ = network(ec2_endpoint)
    api = client(endpoint, 'route53resolver')
    ec2.modify_vpc_attribute(VpcId=vpc, EnableDnsHostnames={'Value': True})
    eni = ec2.create_network_interface(SubnetId=subnets[0], PrivateIpAddress='10.86.0.45')['NetworkInterface']
    name = '45.0.86.10.in-addr.arpa.'

    def lookup(qname=name):
        response, reply = rpc(endpoint, vpc, qname, kind='PTR')
        assert response.status_code == 200, response.text
        return reply

    def check_local():
        reply = lookup()
        assert reply.rcode() == dns.rcode.NOERROR
        assert reply.answer[0][0].target.to_text() == 'ip-10-86-0-45.ec2.internal.'

    check_local()
    broad = authority(mode='negative')
    rule(api, vpc, '10.in-addr.arpa.', [broad['target']])
    check_local()
    assert lookup('46.0.86.10.in-addr.arpa.').rcode() == dns.rcode.NXDOMAIN
    assert not broad['queries']
    api.update_resolver_config(ResourceId=vpc, AutodefinedReverseFlag='DISABLE')
    assert lookup().rcode() == dns.rcode.NXDOMAIN
    assert broad['queries'] == [(name, False)]
    api.update_resolver_config(ResourceId=vpc, AutodefinedReverseFlag='ENABLE')
    check_local()
    ec2.delete_network_interface(NetworkInterfaceId=eni['NetworkInterfaceId'])
    assert lookup().rcode() == dns.rcode.NXDOMAIN
    assert len(broad['queries']) == 1
    specific = authority(mode='negative')
    rule(api, vpc, '0.86.10.in-addr.arpa.', [specific['target']], name='specific')
    assert lookup().rcode() == dns.rcode.NXDOMAIN
    assert specific['queries'] == [(name, False)]


def test_reverse_secondary_address_stays_inside_overlapping_vpc(emulator):
    _, endpoint, _ = emulator()
    ec2 = client(endpoint, 'ec2')
    first, second = [ec2.create_vpc(CidrBlock='10.82.16.0/20')['Vpc']['VpcId'] for _ in range(2)]
    for vpc in (first, second):
        ec2.modify_vpc_attribute(VpcId=vpc, EnableDnsHostnames={'Value': True})
    subnet = ec2.create_subnet(VpcId=first, CidrBlock='10.82.31.0/24')['Subnet']['SubnetId']
    eni = ec2.create_network_interface(SubnetId=subnet)['NetworkInterface']['NetworkInterfaceId']
    secondary = dict(NetworkInterfaceId=eni, PrivateIpAddresses=['10.82.31.100'])
    ec2.assign_private_ip_addresses(**secondary)

    def lookup(vpc):
        response, reply = rpc(endpoint, vpc, '100.31.82.10.in-addr.arpa.', kind='PTR')
        assert response.status_code == 200, response.text
        return reply

    assert lookup(first).answer[0][0].target.to_text() == 'ip-10-82-31-100.ec2.internal.'
    assert lookup(second).rcode() == dns.rcode.NXDOMAIN
    ec2.unassign_private_ip_addresses(**secondary)
    assert lookup(first).rcode() == dns.rcode.NXDOMAIN
