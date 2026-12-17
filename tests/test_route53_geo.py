import pytest

from test_route53 import client
from test_launch_templates import error


def test_geo_lookup_and_catalog(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    assert api.get_geo_location(ContinentCode='EU')['GeoLocationDetails'] == {
        'ContinentCode': 'EU', 'ContinentName': 'Europe'}
    assert api.get_geo_location(CountryCode='US')['GeoLocationDetails'] == {
        'CountryCode': 'US', 'CountryName': 'USA'}
    assert api.get_geo_location(CountryCode='US', SubdivisionCode='OR')['GeoLocationDetails'] == {
        'CountryCode': 'US', 'CountryName': 'USA',
        'SubdivisionCode': 'OR', 'SubdivisionName': 'Oregon'}
    for code, name in [('UA', 'Ukraine'), ('PL', 'Poland'), ('JP', 'Japan'), ('BR', 'Brazil')]:
        assert api.get_geo_location(CountryCode=code)['GeoLocationDetails']['CountryName'] == name
    rows = []
    cursor = {}
    while True:
        page = api.list_geo_locations(MaxItems='17', **cursor)
        rows.extend(page['GeoLocationDetailsList'])
        if not page['IsTruncated']:
            break
        cursor = {f'Start{key}': page[f'Next{key}']
                  for key in ('ContinentCode', 'CountryCode', 'SubdivisionCode')
                  if f'Next{key}' in page}
    assert len(rows) == 249 + 51 + 7
    assert len({tuple(sorted(row.items())) for row in rows}) == len(rows)
    assert {row['ContinentCode'] for row in rows[-7:]} == {'AF', 'AN', 'AS', 'EU', 'NA', 'OC', 'SA'}
    us = next(i for i, row in enumerate(rows) if row.get('CountryCode') == 'US')
    states = rows[us + 1:us + 52]
    assert all(row['CountryCode'] == 'US' for row in states)
    assert [row['SubdivisionName'] for row in states] == sorted(row['SubdivisionName'] for row in states)
    assert rows[us + 52]['CountryCode'] == 'UY'
    for row in rows:
        codes = {key: value for key, value in row.items() if key.endswith('Code')}
        assert api.get_geo_location(**codes)['GeoLocationDetails'] == row


def test_geo_pagination_boundaries(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    page = api.list_geo_locations(StartCountryCode='US', MaxItems='1')
    assert page['NextCountryCode'] == 'US'
    assert page['NextSubdivisionCode'] == 'AL'
    assert 'NextContinentCode' not in page
    assert page['MaxItems'] == '1'
    page = api.list_geo_locations(StartCountryCode='US', StartSubdivisionCode='OR', MaxItems='2')
    assert [row['SubdivisionCode'] for row in page['GeoLocationDetailsList']] == ['OR', 'PA']
    assert page['NextSubdivisionCode'] == 'RI'
    page = api.list_geo_locations(StartCountryCode='ZW', MaxItems='1')
    assert page['NextContinentCode'] == 'AF'
    assert 'NextCountryCode' not in page
    page = api.list_geo_locations(StartContinentCode='SA', MaxItems='1')
    assert page['IsTruncated'] is False
    assert not any(key.startswith('Next') for key in page)
    assert api.list_geo_locations()['MaxItems'] == '100'
    assert len(api.list_geo_locations(MaxItems='300')['GeoLocationDetailsList']) == 300


@pytest.mark.parametrize('params', [{}, {'ContinentCode': 'EU', 'CountryCode': 'US'},
    {'SubdivisionCode': 'CA'}, {'CountryCode': 'CA', 'SubdivisionCode': 'ON'},
    {'CountryCode': 'us'}, {'CountryCode': '*'}])
def test_geo_invalid_selectors(emulator, params):
    _, endpoint, _ = emulator()
    error('InvalidInput', client(endpoint).get_geo_location, **params)


def test_geo_unknown_and_invalid_pages(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    for params in [{'CountryCode': 'ZZ'}, {'ContinentCode': 'ZZ'},
                   {'CountryCode': 'US', 'SubdivisionCode': 'ZZ'}]:
        error('NoSuchGeoLocation', api.get_geo_location, **params)
    for params in [{'MaxItems': '0'}, {'MaxItems': '301'}, {'MaxItems': 'abc'},
                   {'StartCountryCode': 'ZZ'}, {'StartSubdivisionCode': 'CA'},
                   {'StartContinentCode': 'EU', 'StartCountryCode': 'US'}]:
        error('InvalidInput', api.list_geo_locations, **params)
