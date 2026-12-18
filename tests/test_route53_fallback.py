import dns.message
import dns.rcode
import dns.rdatatype
import pytest
from test_ecs_discovered_dns import rpc
from test_launch_templates import error

from test_instances import ec2_client
from test_route53 import change, client, record
from test_route53_dns import values


def resolve(endpoint, vpc, name, kind='A'):
    response = rpc(endpoint, 'ResolveVpcDns', vpc['VPCId'], name, kind)
    response.raise_for_status()
    return dns.message.from_wire(bytes(response.json()['Packet']))


@pytest.fixture
def fallback(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    vpc = {'VPCId': ec2_client(endpoint).create_vpc(CidrBlock='10.93.0.0/16')['Vpc']['VpcId'],
           'VPCRegion': 'us-east-1'}
    private = api.create_hosted_zone(Name='fallback.test', CallerReference='private', VPC=vpc,
        HostedZoneConfig={'HostedZoneTier': 'ADVANCED'})['HostedZone']['Id']
    public = api.create_hosted_zone(Name='fallback.test', CallerReference='public')['HostedZone']['Id']
    return process, endpoint, api, vpc, private, public


def test_fallback_opt_in_restart_disable_and_account_scope(fallback, emulator):
    process, endpoint, api, vpc, private, public = fallback
    change(api, public, ('CREATE', record('www.fallback.test', values=('192.0.2.50',))))
    assert resolve(endpoint, vpc, 'www.fallback.test').rcode() == dns.rcode.NXDOMAIN
    api.update_hosted_zone_features(HostedZoneId=private, EnablePublicDNSFallback=True)
    assert values(resolve(endpoint, vpc, 'www.fallback.test')) == {'192.0.2.50'}
    foreign = client(endpoint, key='111111111111')
    foreign_zone = foreign.create_hosted_zone(Name='foreign.fallback.test', CallerReference='foreign')['HostedZone']['Id']
    change(foreign, foreign_zone, ('CREATE', record('secret.foreign.fallback.test')))
    # Foreign public zones and nonexistent public records must not supply answers.
    for name in ['secret.foreign.fallback.test', 'missing.fallback.test']:
        answer = resolve(endpoint, vpc, name)
        assert answer.rcode() == dns.rcode.NXDOMAIN and not answer.answer
    process.terminate()
    process.wait(timeout=10)
    emulator()
    assert api.get_hosted_zone(Id=private)['HostedZone']['Features']['PublicDNSFallbackStatus'] == 'ENABLED'
    assert values(resolve(endpoint, vpc, 'www.fallback.test')) == {'192.0.2.50'}
    api.update_hosted_zone_features(HostedZoneId=private, EnablePublicDNSFallback=False)
    assert resolve(endpoint, vpc, 'www.fallback.test').rcode() == dns.rcode.NXDOMAIN


def test_fallback_preserves_private_positive_nodata_apex_wildcard_and_delegation(fallback):
    _, endpoint, api, vpc, private, public = fallback
    api.update_hosted_zone_features(HostedZoneId=private, EnablePublicDNSFallback=True)
    rows = [record('app.fallback.test', values=('10.93.0.10',)),
            record('*.wild.fallback.test', values=('10.93.0.11',)),
            record('leaf.branch.fallback.test', values=('10.93.0.12',)),
            record('delegated.fallback.test', 'NS', ('ns.delegated.fallback.test.',))]
    change(api, private, *[('CREATE', row) for row in rows])
    names = ['app.fallback.test', 'fallback.test', 'name.wild.fallback.test',
             'branch.fallback.test', 'host.delegated.fallback.test']
    change(api, public, *[('CREATE', record(name, values=('192.0.2.99',))) for name in names],
           ('CREATE', record('app.fallback.test', 'AAAA', ('2001:db8::99',))),
           ('CREATE', record('name.wild.fallback.test', 'AAAA', ('2001:db8::99',))))
    assert values(resolve(endpoint, vpc, 'app.fallback.test')) == {'10.93.0.10'}
    assert values(resolve(endpoint, vpc, 'name.wild.fallback.test')) == {'10.93.0.11'}
    for name, kind in [('app.fallback.test', 'AAAA'), ('name.wild.fallback.test', 'AAAA'),
                       ('fallback.test', 'A'), ('branch.fallback.test', 'A')]:
        answer = resolve(endpoint, vpc, name, kind)
        assert answer.rcode() == dns.rcode.NOERROR and not answer.answer
        assert any(rrset.rdtype == dns.rdatatype.SOA for rrset in answer.authority)
    answer = resolve(endpoint, vpc, 'host.delegated.fallback.test')
    assert answer.rcode() == dns.rcode.NOERROR and not answer.answer
    assert any(rrset.rdtype == dns.rdatatype.NS and str(rrset.name) == 'delegated.fallback.test.'
               for rrset in answer.authority)


def test_fallback_uses_most_specific_private_zone_and_local_public_zone(fallback):
    _, endpoint, api, vpc, private, public = fallback
    child = api.create_hosted_zone(Name='child.fallback.test', CallerReference='child', VPC=vpc,
        HostedZoneConfig={'HostedZoneTier': 'ADVANCED'})['HostedZone']['Id']
    public_child = api.create_hosted_zone(Name='child.fallback.test', CallerReference='public-child')['HostedZone']['Id']
    change(api, public, ('CREATE', record('www.child.fallback.test', values=('192.0.2.51',))))
    change(api, public_child, ('CREATE', record('www.child.fallback.test', values=('192.0.2.52',))))
    api.update_hosted_zone_features(HostedZoneId=private, EnablePublicDNSFallback=True)
    assert resolve(endpoint, vpc, 'www.child.fallback.test').rcode() == dns.rcode.NXDOMAIN
    api.update_hosted_zone_features(HostedZoneId=private, EnablePublicDNSFallback=False)
    api.update_hosted_zone_features(HostedZoneId=child, EnablePublicDNSFallback=True)
    assert values(resolve(endpoint, vpc, 'www.child.fallback.test')) == {'192.0.2.52'}
    api.update_hosted_zone_features(HostedZoneId=child, EnablePublicDNSFallback=False)
    assert resolve(endpoint, vpc, 'www.child.fallback.test').rcode() == dns.rcode.NXDOMAIN


def test_fallback_cname_target_obeys_its_private_zone_setting(fallback):
    _, endpoint, api, vpc, private, public = fallback
    target_zone = api.create_hosted_zone(Name='target.test', CallerReference='target', VPC=vpc,
        HostedZoneConfig={'HostedZoneTier': 'ADVANCED'})['HostedZone']['Id']
    target_public = api.create_hosted_zone(Name='target.test', CallerReference='target-public')['HostedZone']['Id']
    change(api, private, ('CREATE', record('alias.fallback.test', 'CNAME', ('www.target.test.',))))
    change(api, public, ('CREATE', record('alias.fallback.test', values=('192.0.2.99',))))
    change(api, target_public, ('CREATE', record('www.target.test', values=('192.0.2.60',))))
    api.update_hosted_zone_features(HostedZoneId=private, EnablePublicDNSFallback=True)
    answer = resolve(endpoint, vpc, 'alias.fallback.test')
    assert answer.rcode() == dns.rcode.NXDOMAIN
    assert values(answer) == {'www.target.test.'}
    api.update_hosted_zone_features(HostedZoneId=private, EnablePublicDNSFallback=False)
    api.update_hosted_zone_features(HostedZoneId=target_zone, EnablePublicDNSFallback=True)
    answer = resolve(endpoint, vpc, 'alias.fallback.test')
    assert answer.rcode() == dns.rcode.NOERROR
    assert values(answer) == {'www.target.test.', '192.0.2.60'}
    # Querying the alias itself must not chase the target or use its public A record.
    assert values(resolve(endpoint, vpc, 'alias.fallback.test', 'CNAME')) == {'www.target.test.'}


def test_fallback_tier_validation_and_atomic_feature_updates(fallback):
    _, endpoint, api, vpc, private, public = fallback
    assert api.get_hosted_zone(Id=private)['HostedZone']['Features']['PublicDNSFallbackStatus'] == 'DISABLED'
    error('InvalidInput', api.create_hosted_zone, Name='invalid.test', CallerReference='invalid',
          EnablePublicDNSFallback=True, HostedZoneConfig={'HostedZoneTier': 'ADVANCED'})
    error('InvalidInput', api.create_hosted_zone, Name='invalid.test', CallerReference='invalid',
          EnablePublicDNSFallback=True, VPC=vpc)
    error('InvalidInput', api.update_hosted_zone_features, HostedZoneId=public,
          EnableAcceleratedRecovery=True, EnablePublicDNSFallback=True)
    assert api.get_hosted_zone(Id=public)['HostedZone']['Features'].get('AcceleratedRecoveryStatus') != 'ENABLED'
    api.update_hosted_zone_features(HostedZoneId=private, EnablePublicDNSFallback=True)
    error('InvalidInput', api.update_hosted_zone_tier, HostedZoneId=private, HostedZoneTier='STANDARD')
    assert api.get_hosted_zone(Id=private)['HostedZone']['Config']['HostedZoneTier'] == 'ADVANCED'
    api.update_hosted_zone_features(HostedZoneId=private, EnablePublicDNSFallback=False)
    api.update_hosted_zone_tier(HostedZoneId=private, HostedZoneTier='STANDARD')
    error('InvalidInput', api.update_hosted_zone_features, HostedZoneId=private, EnablePublicDNSFallback=True)
    assert api.get_hosted_zone(Id=private)['HostedZone']['Features']['PublicDNSFallbackStatus'] == 'DISABLED'
