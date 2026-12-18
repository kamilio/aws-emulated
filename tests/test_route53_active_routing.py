"""Active record guardrails follow each routing member's fallback coverage."""

import dns.edns
import dns.message
import dns.query
import pytest
from botocore.exceptions import ClientError

from test_route53 import change, client, record
from test_route53_cidr import edit
from test_route53_dns import query, start, values


def test_active_geolocation_requires_a_covering_fallback(emulator):
    _, endpoint, _, host, port = start(emulator)
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='active-geo.test', CallerReference='active-geo')['HostedZone']['Id']
    api.update_hosted_zone_tier(HostedZoneId=zone, HostedZoneTier='ADVANCED')
    api.update_hosted_zone_features(HostedZoneId=zone,
        ChangeGuardrails=[{'Name': 'ACTIVE_RECORD_CHECK', 'Status': 'ENABLED'}])
    name = 'app.active-geo.test'
    locations = [{'CountryCode': 'US', 'SubdivisionCode': 'VA'}, {'CountryCode': 'US'},
                 {'ContinentCode': 'NA'}, {'CountryCode': '*'}, {'ContinentCode': 'EU'}]
    rows = [dict(record(name, values=(f'192.0.2.{i}',)), SetIdentifier=str(i), GeoLocation=location)
            for i, location in enumerate(locations, 1)]
    state, country, continent, default, europe = rows
    change(api, zone, ('CREATE', state), ('CREATE', europe))
    assert values(query(host, port, name)) == {'192.0.2.1'}
    with pytest.raises(ClientError, match='ACTIVE_RECORD_CHECK'):
        change(api, zone, ('DELETE', state))
    # A replacement country in the same batch covers the removed state's clients.
    change(api, zone, ('DELETE', state), ('CREATE', country))
    assert values(query(host, port, name)) == {'192.0.2.2'}
    with pytest.raises(ClientError, match='ACTIVE_RECORD_CHECK'):
        change(api, zone, ('DELETE', country))
    change(api, zone, ('DELETE', country), ('CREATE', continent))
    assert values(query(host, port, name)) == {'192.0.2.3'}
    change(api, zone, ('DELETE', continent), ('CREATE', default))
    assert values(query(host, port, name)) == {'192.0.2.4'}
    with pytest.raises(ClientError, match='ACTIVE_RECORD_CHECK'):
        change(api, zone, ('DELETE', default), ('CREATE', country))
    # Europe has never answered a query and can be removed independently.
    change(api, zone, ('DELETE', europe))


def test_active_cidr_requires_default_and_protects_the_queried_default(emulator):
    _, endpoint, _, host, port = start(emulator)
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='active-cidr.test', CallerReference='active-cidr')['HostedZone']['Id']
    api.update_hosted_zone_tier(HostedZoneId=zone, HostedZoneTier='ADVANCED')
    api.update_hosted_zone_features(HostedZoneId=zone,
        ChangeGuardrails=[{'Name': 'ACTIVE_RECORD_CHECK', 'Status': 'ENABLED'}])
    collection = api.create_cidr_collection(Name='active-sites', CallerReference='active-sites')['Collection']['Id']
    api.change_cidr_collection(Id=collection, Changes=[edit('office', '192.0.2.0/24'), edit('other', '198.51.100.0/24')])
    name = 'app.active-cidr.test'
    office, other, default = [dict(record(name, values=(f'192.0.2.{i}',)), SetIdentifier=str(i),
        CidrRoutingConfig={'CollectionId': collection, 'LocationName': location})
        for i, location in enumerate(['office', 'other', '*'], 1)]
    change(api, zone, ('CREATE', office), ('CREATE', other))
    request = dns.message.make_query(name, 'A', use_edns=True,
        options=[dns.edns.ECSOption('192.0.2.10', 24)])
    assert values(dns.query.udp(request, host, port=port, timeout=5)) == {'192.0.2.1'}
    with pytest.raises(ClientError, match='ACTIVE_RECORD_CHECK'):
        change(api, zone, ('DELETE', office))
    change(api, zone, ('DELETE', office), ('CREATE', default))
    assert values(query(host, port, name)) == {'192.0.2.3'}
    with pytest.raises(ClientError, match='ACTIVE_RECORD_CHECK'):
        change(api, zone, ('DELETE', default), ('CREATE', office))
    change(api, zone, ('DELETE', other))
