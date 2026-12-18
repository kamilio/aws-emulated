import ipaddress
import socket

import dns.rcode
import dns.rdatatype
import pytest
import requests
from botocore.exceptions import ClientError

from test_autoscaling import wait_for
from test_discovered_logs import services, until
from test_elbv2 import backend, client, free_port
from test_elbv2_network import echo, exact
from test_instances import ec2_client
from test_route53 import change, client as route53
from test_route53_dns import query, values


def network(ec2):
    vpc = ec2.create_vpc(CidrBlock='10.97.0.0/16', AmazonProvidedIpv6CidrBlock=True)['Vpc']
    cidrs = ipaddress.ip_network(vpc['Ipv6CidrBlockAssociationSet'][0]['Ipv6CidrBlock']).subnets(new_prefix=64)
    subnets = [ec2.create_subnet(VpcId=vpc['VpcId'], CidrBlock=f'10.97.{index}.0/24',
        Ipv6CidrBlock=str(next(cidrs)), AvailabilityZone=f'us-east-1{zone}')['Subnet']['SubnetId']
        for index, zone in enumerate(['a', 'b'])]
    return vpc['VpcId'], subnets


def traffic(kind, host, port):
    if kind == 'application':
        with requests.Session() as session:
            session.trust_env = False
            address = f'[{host}]' if ':' in host else host
            response = session.get(f'http://{address}:{port}/dualstack', timeout=5)
            assert response.status_code == 200
            assert response.json()['backend'] == 'dualstack'
    else:
        with socket.create_connection((host, port), timeout=5) as stream:
            assert exact(stream, 1) == b'A'
            payload = bytes(range(256)) * 32
            stream.sendall(payload)
            assert exact(stream, len(payload)) == payload


@pytest.mark.parametrize('kind', ['application', 'network'])
def test_dualstack_frontends_transition_restart_and_delete(emulator, kind):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    vpc, subnets = network(ec2_client(endpoint))
    lb = api.create_load_balancer(Name='dualstack', Type=kind, Subnets=subnets,
                                  IpAddressType='dualstack')['LoadBalancers'][0]
    arn = lb['LoadBalancerArn']
    assert lb['IpAddressType'] == 'dualstack'
    with (backend('dualstack') if kind == 'application' else echo()) as (backend_port, _):
        protocol = 'HTTP' if kind == 'application' else 'TCP'
        group = api.create_target_group(Name='dualstack', Protocol=protocol, Port=backend_port,
            VpcId=vpc, TargetType='ip', HealthCheckIntervalSeconds=5,
            HealthyThresholdCount=2, UnhealthyThresholdCount=2)['TargetGroups'][0]['TargetGroupArn']
        api.register_targets(TargetGroupArn=group, Targets=[{'Id': '127.0.0.1'}])
        port = free_port()
        api.create_listener(LoadBalancerArn=arn, Protocol=protocol, Port=port,
                            DefaultActions=[{'Type': 'forward', 'TargetGroupArn': group}])
        wait_for(lambda: api.describe_target_health(TargetGroupArn=group)['TargetHealthDescriptions'],
                 lambda rows: len(rows) == 1 and rows[0]['TargetHealth']['State'] == 'healthy')
        for host in [lb['DNSName'], '::1']:
            traffic(kind, host, port)
        process.kill(); process.wait(timeout=15)
        emulator()
        restored = api.describe_load_balancers(LoadBalancerArns=[arn])['LoadBalancers'][0]
        assert restored['IpAddressType'] == 'dualstack' and restored['DNSName'] == lb['DNSName']
        for host in [lb['DNSName'], '::1']:
            traffic(kind, host, port)
        assert api.set_ip_address_type(LoadBalancerArn=arn, IpAddressType='ipv4')['IpAddressType'] == 'ipv4'
        traffic(kind, lb['DNSName'], port)
        with pytest.raises(OSError):
            socket.create_connection(('::1', port), timeout=2)
        assert api.set_ip_address_type(LoadBalancerArn=arn, IpAddressType='dualstack')['IpAddressType'] == 'dualstack'
        for host in [lb['DNSName'], '::1']:
            traffic(kind, host, port)
        api.delete_load_balancer(LoadBalancerArn=arn)
        for host in [lb['DNSName'], '::1']:
            with pytest.raises(OSError):
                socket.create_connection((host, port), timeout=2)
        api.delete_target_group(TargetGroupArn=group)


@pytest.mark.parametrize('kind', ['application', 'network'])
def test_dualstack_occupied_ipv6_port_rolls_back_listeners_and_address_type(emulator, kind):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    vpc, subnets = network(ec2_client(endpoint))
    lb = api.create_load_balancer(Name='rollback', Type=kind, Subnets=subnets)['LoadBalancers'][0]
    arn = lb['LoadBalancerArn']
    protocol = 'HTTP' if kind == 'application' else 'TCP'
    with (backend('dualstack') if kind == 'application' else echo()) as (backend_port, _):
        group = api.create_target_group(Name='rollback', Protocol=protocol, Port=backend_port,
                                        VpcId=vpc, TargetType='ip')['TargetGroups'][0]['TargetGroupArn']
        api.register_targets(TargetGroupArn=group, Targets=[{'Id': '127.0.0.1'}])
        actions = [{'Type': 'forward', 'TargetGroupArn': group}]
        first = api.create_listener(LoadBalancerArn=arn, Protocol=protocol, Port=free_port(),
                                    DefaultActions=actions)['Listeners'][0]
        with socket.socket(socket.AF_INET6) as occupied:
            occupied.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
            occupied.bind(('::1', 0)); occupied.listen()
            port = occupied.getsockname()[1]
            second = api.create_listener(LoadBalancerArn=arn, Protocol=protocol, Port=port,
                                         DefaultActions=actions)['Listeners'][0]
            before = api.describe_listeners(LoadBalancerArn=arn)['Listeners']
            with pytest.raises(ClientError):
                api.set_ip_address_type(LoadBalancerArn=arn, IpAddressType='dualstack')
            assert api.describe_load_balancers(LoadBalancerArns=[arn])['LoadBalancers'][0]['IpAddressType'] == 'ipv4'
            assert api.describe_listeners(LoadBalancerArn=arn)['Listeners'] == before
            for entry in [first, second]:
                traffic(kind, lb['DNSName'], entry['Port'])
            with socket.socket(socket.AF_INET6) as available:
                available.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
                available.bind(('::1', first['Port']))
        api.set_ip_address_type(LoadBalancerArn=arn, IpAddressType='dualstack')
        for entry in [first, second]:
            traffic(kind, '::1', entry['Port'])
        with socket.socket(socket.AF_INET6) as occupied:
            occupied.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
            occupied.bind(('::1', 0)); occupied.listen()
            port = occupied.getsockname()[1]
            with pytest.raises(ClientError):
                api.create_listener(LoadBalancerArn=arn, Protocol=protocol, Port=port, DefaultActions=actions)
            with pytest.raises(ClientError):
                api.modify_listener(ListenerArn=first['ListenerArn'], Port=port)
            assert api.describe_listeners(LoadBalancerArn=arn)['Listeners'] == before
            with socket.socket() as available:
                available.bind((lb['DNSName'], port))
            for address in [lb['DNSName'], '::1']:
                traffic(kind, address, first['Port'])
        api.delete_load_balancer(LoadBalancerArn=arn)
        api.delete_target_group(TargetGroupArn=group)


@pytest.mark.parametrize('independent', [False, True], ids=['combined', 'independent'])
@pytest.mark.parametrize('kind', ['application', 'network'])
def test_dualstack_route53_alias_aaaa_tracks_address_type(emulator, services, independent, kind):
    if independent:
        _, ec2_endpoint, _ = services('ec2')
        _, elb_endpoint, _ = services('elasticloadbalancing')
        _, dns_endpoint, _ = services('route53', '--dns-bind', '127.0.0.1:0')
    else:
        _, endpoint, _ = emulator('--dns-bind', '127.0.0.1:0')
        ec2_endpoint = elb_endpoint = dns_endpoint = endpoint
    _, subnets = network(ec2_client(ec2_endpoint))
    api, r53 = client(elb_endpoint), route53(dns_endpoint)
    host, port = requests.get(dns_endpoint + '/health', timeout=5).json()['dns_address'].rsplit(':', 1)
    port = int(port)
    lb = api.create_load_balancer(Name='dns-dualstack', Type=kind, Subnets=subnets,
                                  IpAddressType='dualstack')['LoadBalancers'][0]
    zone = r53.create_hosted_zone(Name='dualstack.test', CallerReference='dualstack')['HostedZone']['Id']
    identifier = lb['LoadBalancerArn'].rsplit('/', 1)[-1]
    suffix = 'elb.us-east-1.amazonaws.com' if kind == 'network' else 'us-east-1.elb.amazonaws.com'
    advertised = f'dns-dualstack-{identifier}.{suffix}'
    rows = [{'Name': f'alias-{index}.dualstack.test', 'Type': record_type, 'AliasTarget': {
        'DNSName': name, 'HostedZoneId': lb['CanonicalHostedZoneId'], 'EvaluateTargetHealth': False}}
        for index, name in enumerate([lb['DNSName'], advertised, 'dualstack.' + advertised])
        for record_type in ['A', 'AAAA']]
    change(r53, zone, *[('CREATE', row) for row in rows])
    modes = ['dualstack', 'ipv4', 'dualstack']
    if kind == 'application':
        modes.insert(1, 'dualstack-without-public-ipv4')
    else:
        with pytest.raises(ClientError) as error:
            api.set_ip_address_type(LoadBalancerArn=lb['LoadBalancerArn'], IpAddressType='dualstack-without-public-ipv4')
        assert error.value.response['Error']['Code'] == 'InvalidConfigurationRequest'
    for address_type in modes:
        api.set_ip_address_type(LoadBalancerArn=lb['LoadBalancerArn'], IpAddressType=address_type)
        for tcp in [False, True]:
            for row in rows:
                if row['Type'] == 'A':
                    expected = set() if address_type == 'dualstack-without-public-ipv4' else {lb['DNSName']}
                else:
                    expected = set() if address_type == 'ipv4' else {'::1'}
                until(lambda: values(query(host, port, row['Name'], row['Type'], tcp=tcp)) == expected)
                answer = query(host, port, row['Name'], row['Type'], tcp=tcp)
                assert answer.rcode() == dns.rcode.NOERROR
                if not expected:
                    assert answer.authority[0].rdtype == dns.rdatatype.SOA
    api.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])
    for row in rows:
        until(lambda: query(host, port, row['Name'], row['Type']).rcode() == dns.rcode.SERVFAIL)
    change(r53, zone, *[('DELETE', row) for row in rows])
    r53.delete_hosted_zone(Id=zone)


@pytest.mark.parametrize('independent', [False, True], ids=['combined', 'independent'])
def test_dualstack_requires_ipv6_on_every_subnet(emulator, services, independent):
    if independent:
        _, ec2_endpoint, _ = services('ec2')
        _, elb_endpoint, _ = services('elasticloadbalancing')
    else:
        _, elb_endpoint, _ = emulator()
        ec2_endpoint = elb_endpoint
    ec2, api = ec2_client(ec2_endpoint), client(elb_endpoint)
    vpc, subnets = network(ec2)
    ipv4 = ec2.create_subnet(VpcId=vpc, CidrBlock='10.97.2.0/24', AvailabilityZone='us-east-1c')['Subnet']
    mixed = [subnets[0], ipv4['SubnetId']]
    lb = api.create_load_balancer(Name='mixed', Subnets=mixed)['LoadBalancers'][0]
    arn = lb['LoadBalancerArn']
    with pytest.raises(ClientError) as error:
        api.set_ip_address_type(LoadBalancerArn=arn, IpAddressType='dualstack')
    assert error.value.response['Error']['Code'] == 'InvalidSubnet'
    assert api.describe_load_balancers(LoadBalancerArns=[arn])['LoadBalancers'] == [lb]
    api.set_subnets(LoadBalancerArn=arn, Subnets=subnets)
    api.set_ip_address_type(LoadBalancerArn=arn, IpAddressType='dualstack')
    with pytest.raises(ClientError) as error:
        api.set_subnets(LoadBalancerArn=arn, Subnets=mixed)
    assert error.value.response['Error']['Code'] == 'InvalidSubnet'
    current = api.describe_load_balancers(LoadBalancerArns=[arn])['LoadBalancers'][0]
    assert {zone['SubnetId'] for zone in current['AvailabilityZones']} == set(subnets)
    assert current['IpAddressType'] == 'dualstack'
    api.delete_load_balancer(LoadBalancerArn=arn)
