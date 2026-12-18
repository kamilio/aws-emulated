import boto3
import pytest
from botocore.config import Config

from test_launch_templates import error
from test_route53 import client


@pytest.fixture
def shared_vpc(emulator):
    process, endpoint, _ = emulator()
    accounts = ['111111111111', '222222222222']
    apis = [client(endpoint, key=account) for account in accounts]
    networks = []
    for index, account in enumerate(accounts):
        ec2 = boto3.client('ec2', endpoint_url=endpoint, region_name='us-east-1',
            aws_access_key_id=account, aws_secret_access_key='test',
            config=Config(retries={'max_attempts': 0}))
        networks.append({'VPCId': ec2.create_vpc(CidrBlock=f'10.{110 + index}.0.0/16')['Vpc']['VpcId'],
            'VPCRegion': 'us-east-1'})
    zone = apis[0].create_hosted_zone(Name='shared.internal', CallerReference='shared',
        VPC=networks[0])['HostedZone']['Id']
    return process, apis[0], apis[1], zone, networks[0], networks[1]


def test_shared_vpc_authorization_association_restart_and_revocation(shared_vpc, emulator):
    process, owner, guest, zone, home, remote = shared_vpc
    assert owner.list_vpc_association_authorizations(HostedZoneId=zone)['VPCs'] == []
    with pytest.raises(guest.exceptions.NotAuthorizedException) as caught:
        guest.associate_vpc_with_hosted_zone(HostedZoneId=zone, VPC=remote)
    assert caught.value.response['ResponseMetadata']['HTTPStatusCode'] == 401
    grant = owner.create_vpc_association_authorization(HostedZoneId=zone, VPC=remote)
    assert grant['HostedZoneId'].split('/')[-1] == zone.split('/')[-1]
    assert grant['VPC'] == remote
    assert owner.list_vpc_association_authorizations(HostedZoneId=zone)['VPCs'] == [remote]
    process.terminate()
    process.wait(timeout=10)
    process, _, _ = emulator()
    assert owner.list_vpc_association_authorizations(HostedZoneId=zone)['VPCs'] == [remote]
    association = guest.associate_vpc_with_hosted_zone(HostedZoneId=zone, VPC=remote,
        Comment='Cross-account association')
    assert association['ChangeInfo']['Id']
    assert association['ChangeInfo']['Status'] in ['PENDING', 'INSYNC']
    assert len(owner.get_hosted_zone(Id=zone)['VPCs']) == 2
    expected = [{'HostedZoneId': zone.split('/')[-1], 'Name': 'shared.internal.',
        'Owner': {'OwningAccount': '111111111111'}}]
    assert guest.list_hosted_zones_by_vpc(**remote)['HostedZoneSummaries'] == expected
    assert guest.list_hosted_zones()['HostedZones'] == []
    error('NoSuchHostedZone', guest.get_hosted_zone, Id=zone)
    owner.delete_vpc_association_authorization(HostedZoneId=zone, VPC=remote)
    assert owner.list_vpc_association_authorizations(HostedZoneId=zone)['VPCs'] == []
    assert guest.list_hosted_zones_by_vpc(**remote)['HostedZoneSummaries'] == expected
    process.terminate()
    process.wait(timeout=10)
    emulator()
    assert guest.list_hosted_zones_by_vpc(**remote)['HostedZoneSummaries'] == expected
    assert owner.list_vpc_association_authorizations(HostedZoneId=zone)['VPCs'] == []
    guest.disassociate_vpc_from_hosted_zone(HostedZoneId=zone, VPC=remote)
    assert owner.get_hosted_zone(Id=zone)['VPCs'] == [home]
    assert guest.list_hosted_zones_by_vpc(**remote)['HostedZoneSummaries'] == []
    error('NotAuthorizedException', guest.associate_vpc_with_hosted_zone, HostedZoneId=zone, VPC=remote)
    owner.create_vpc_association_authorization(HostedZoneId=zone, VPC=remote)
    guest.associate_vpc_with_hosted_zone(HostedZoneId=zone, VPC=remote)
    owner.disassociate_vpc_from_hosted_zone(HostedZoneId=zone, VPC=remote)
    assert owner.get_hosted_zone(Id=zone)['VPCs'] == [home]
    assert guest.list_hosted_zones_by_vpc(**remote)['HostedZoneSummaries'] == []


def test_shared_vpc_conflicts_and_last_association(shared_vpc):
    _, owner, guest, zone, home, remote = shared_vpc
    conflict = guest.create_hosted_zone(Name='shared.internal', CallerReference='conflict',
        VPC=remote)['HostedZone']['Id']
    owner.create_vpc_association_authorization(HostedZoneId=zone, VPC=remote)
    error('ConflictingDomainExists', guest.associate_vpc_with_hosted_zone, HostedZoneId=zone, VPC=remote)
    assert owner.get_hosted_zone(Id=zone)['VPCs'] == [home]
    assert [row['HostedZoneId'] for row in guest.list_hosted_zones_by_vpc(**remote)['HostedZoneSummaries']] == [conflict.split('/')[-1]]
    guest.delete_hosted_zone(Id=conflict)
    guest.associate_vpc_with_hosted_zone(HostedZoneId=zone, VPC=remote)
    error('ConflictingDomainExists', guest.create_hosted_zone, Name='shared.internal',
        CallerReference='conflict-after-association', VPC=remote)
    owner.disassociate_vpc_from_hosted_zone(HostedZoneId=zone, VPC=home)
    for api in [owner, guest]:
        error('LastVPCAssociation', api.disassociate_vpc_from_hosted_zone, HostedZoneId=zone, VPC=remote)
    assert owner.get_hosted_zone(Id=zone)['VPCs'] == [remote]


def test_shared_vpc_authorizations_and_zone_pagination(shared_vpc):
    _, owner, guest, zone, home, remote = shared_vpc
    # Each grant belongs to a hosted zone; each list-by-VPC entry names its actual owner.
    zones = [zone]
    for index in range(2):
        zones.append(owner.create_hosted_zone(Name=f'shared-{index}.internal',
            CallerReference=f'shared-{index}', VPC=home)['HostedZone']['Id'])
    local = guest.create_hosted_zone(Name='guest.internal', CallerReference='guest',
        VPC=remote)['HostedZone']['Id']
    for identifier in zones:
        owner.create_vpc_association_authorization(HostedZoneId=identifier, VPC=remote)
        guest.associate_vpc_with_hosted_zone(HostedZoneId=identifier, VPC=remote)
    rows = []
    request = dict(remote, MaxItems='1')
    for _ in range(4):
        page = guest.list_hosted_zones_by_vpc(**request)
        assert page['MaxItems'] == '1'
        assert len(page['HostedZoneSummaries']) == 1
        rows.extend(page['HostedZoneSummaries'])
        if 'NextToken' not in page:
            break
        request['NextToken'] = page['NextToken']
    assert 'NextToken' not in page
    assert {row['HostedZoneId']: row['Owner']['OwningAccount'] for row in rows} == {
        **{identifier.split('/')[-1]: '111111111111' for identifier in zones},
        local.split('/')[-1]: '222222222222'}
    ec2 = boto3.client('ec2', endpoint_url=guest.meta.endpoint_url, region_name='us-east-1',
        aws_access_key_id='222222222222', aws_secret_access_key='test',
        config=Config(retries={'max_attempts': 0}))
    targets = [remote] + [{'VPCId': ec2.create_vpc(CidrBlock=f'10.{120 + index}.0.0/16')['Vpc']['VpcId'],
        'VPCRegion': 'us-east-1'} for index in range(2)]
    for target in targets[1:]:
        owner.create_vpc_association_authorization(HostedZoneId=zone, VPC=target)
    grants = []
    request = {'HostedZoneId': zone, 'MaxResults': '1'}
    for _ in range(3):
        page = owner.list_vpc_association_authorizations(**request)
        assert page['HostedZoneId'].split('/')[-1] == zone.split('/')[-1]
        assert len(page['VPCs']) == 1
        grants.extend(page['VPCs'])
        if 'NextToken' not in page:
            break
        request['NextToken'] = page['NextToken']
    assert 'NextToken' not in page
    assert sorted(grants, key=lambda row: row['VPCId']) == sorted(targets, key=lambda row: row['VPCId'])
    error('InvalidPaginationToken', owner.list_vpc_association_authorizations, HostedZoneId=zone, NextToken='invalid')
    error('InvalidInput', owner.list_vpc_association_authorizations, HostedZoneId=zone, MaxResults='0')


def test_shared_vpc_authorization_modeled_errors_and_owner_scope(shared_vpc):
    _, owner, guest, zone, _, remote = shared_vpc
    with pytest.raises(owner.exceptions.VPCAssociationAuthorizationNotFound) as caught:
        owner.delete_vpc_association_authorization(HostedZoneId=zone, VPC=remote)
    assert caught.value.response['ResponseMetadata']['HTTPStatusCode'] == 404
    for method in [guest.create_vpc_association_authorization, guest.delete_vpc_association_authorization]:
        error('NoSuchHostedZone', method, HostedZoneId=zone, VPC=remote)
    error('NoSuchHostedZone', guest.list_vpc_association_authorizations, HostedZoneId=zone)
    for method in [owner.create_vpc_association_authorization, owner.delete_vpc_association_authorization]:
        error('NoSuchHostedZone', method, HostedZoneId='ZMISSING', VPC=remote)
        error('InvalidVPCId', method, HostedZoneId=zone,
            VPC={'VPCId': 'invalid', 'VPCRegion': 'us-east-1'})
    error('NoSuchHostedZone', owner.list_vpc_association_authorizations, HostedZoneId='ZMISSING')
    owner.create_vpc_association_authorization(HostedZoneId=zone, VPC=remote)
    error('InvalidVPCId', guest.associate_vpc_with_hosted_zone, HostedZoneId=zone,
        VPC={**remote, 'VPCRegion': 'eu-west-1'})
    assert owner.list_vpc_association_authorizations(HostedZoneId=zone)['VPCs'] == [remote]
    owner.delete_vpc_association_authorization(HostedZoneId=zone, VPC=remote)
    error('VPCAssociationAuthorizationNotFound', owner.delete_vpc_association_authorization,
        HostedZoneId=zone, VPC=remote)


def test_pending_authorization_quota_and_cursor_after_deletion(shared_vpc):
    _, owner, _, zone, home, _ = shared_vpc
    other = owner.create_hosted_zone(Name='other.internal', CallerReference='other', VPC=home)['HostedZone']['Id']

    def target(i):
        return {'VPCId': f'vpc-{i:017x}', 'VPCRegion': 'us-west-2'}

    for i in range(1000):
        owner.create_vpc_association_authorization(HostedZoneId=zone, VPC=target(i))
    error('TooManyVPCAssociationAuthorizations', owner.create_vpc_association_authorization,
          HostedZoneId=zone, VPC=target(1000))
    first = owner.list_vpc_association_authorizations(HostedZoneId=zone)
    assert first['VPCs'] == [target(i) for i in range(50)]
    error('InvalidPaginationToken', owner.list_vpc_association_authorizations,
          HostedZoneId=other, NextToken=first['NextToken'])
    owner.delete_vpc_association_authorization(HostedZoneId=zone, VPC=target(49))
    second = owner.list_vpc_association_authorizations(HostedZoneId=zone, NextToken=first['NextToken'])
    assert second['VPCs'] == [target(i) for i in range(50, 100)]
    owner.create_vpc_association_authorization(HostedZoneId=zone, VPC=target(1000))
    assert owner.list_vpc_association_authorizations(HostedZoneId=other)['VPCs'] == []


def test_shared_private_zone_fallback_uses_vpc_accounts_public_catalog(shared_vpc):
    import dns.message
    from test_ecs_discovered_dns import rpc
    from test_route53 import change, record
    from test_route53_dns import values

    _, owner, guest, zone, home, remote = shared_vpc
    owner.update_hosted_zone_tier(HostedZoneId=zone, HostedZoneTier='ADVANCED')
    owner.update_hosted_zone_features(HostedZoneId=zone, EnablePublicDNSFallback=True)
    owner.create_vpc_association_authorization(HostedZoneId=zone, VPC=remote)
    guest.associate_vpc_with_hosted_zone(HostedZoneId=zone, VPC=remote)
    for api, network, account, address in [(owner, home, '111111111111', '192.0.2.1'),
                                           (guest, remote, '222222222222', '192.0.2.2')]:
        public = api.create_hosted_zone(Name='shared.internal', CallerReference='public')['HostedZone']['Id']
        change(api, public, ('CREATE', record('www.shared.internal', values=(address,))))
        result = rpc(api.meta.endpoint_url, 'ResolveVpcDns', network['VPCId'], 'www.shared.internal',
                     account=account).json()
        assert result['Zone']['PrivateZone']
        assert values(dns.message.from_wire(bytes(result['Packet']))) == {address}
