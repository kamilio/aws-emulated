"""Decode actual API responses with Amazon's Ion library, not a local decoder."""
import decimal
import json

from amazon.ion import simpleion
from amazon.ion.core import IonType
from amazon.ion.symbols import SymbolTableCatalog, shared_symbol_table
import pytest
import requests

from test_appconfig import resources, deploy
from test_appconfigdata import configuration, services, start, poll


ACCEPT = 'application/ion; type=AWS.AppConfig.FeatureFlags'
AUTH = 'AWS4-HMAC-SHA256 Credential=test/20261203/us-east-1/appconfig/aws4_request, SignedHeaders=host, Signature=local'


def decoded(content):
    catalog = SymbolTableCatalog()
    catalog.register(shared_symbol_table('ops', 1, ['eq' if i == 4 else f'ops{i}' for i in range(1, 24)]))
    catalog.register(shared_symbol_table('anns', 1, [f'anns{i}' for i in range(1, 13)]))
    assert content.startswith(b'\xe0\x01\x00\xea')
    return {value.ion_annotations[0].text: value for value in simpleion.loads(content, catalog=catalog, single_value=False)}


def installed(api, raw):
    ids = resources(api, kind='AWS.AppConfig.FeatureFlags')
    api.create_hosted_configuration_version(ApplicationId=ids[0], ConfigurationProfileId=ids[2],
                                             Content=raw, ContentType='application/json')
    deploy(api, *ids, 1)
    return ids


def latest(data, ids, accept):
    token = start(data, ids)
    headers = {'Authorization': AUTH}
    if accept is not None: headers['Accept'] = accept
    response = requests.get(data.meta.endpoint_url + '/configuration', params={'configuration_token': token}, headers=headers, timeout=10)
    assert response.status_code == 200, response.text
    return response


def test_variant_ion_rules_shared_symbols_and_numeric_precision(configuration):
    api, data, _, _, restart = configuration
    number = 10 ** 60 + 123
    doc = {'version': '1', 'values': {
        'promo': {'_variants': [
            {'name': 'uk', 'enabled': True, 'rule': '(eq $storeId "雪\\\"uk")', 'attributeValues': {'number': number, 'message': '雪'}},
            {'name': 'off', 'enabled': False, 'rule': '(eq $storeId "off")', 'attributeValues': {'hidden': 'secret'}},
            {'name': 'fallback', 'enabled': False, 'attributeValues': {'hidden': 'secret'}}]},
        'basic': {'enabled': True, 'number': number, '_createdAt': 'internal'},
        'disabled': {'enabled': False, 'hidden': 'secret'},
    }}
    # Exercise multi-byte symbol IDs and lengths with a real consumer.
    for index in range(140): doc['values'][f'flag{index}'] = {'enabled': True, 'name': 'x' * 150}
    raw = json.dumps(doc, ensure_ascii=False, indent=2).encode()
    ids = installed(api, raw)
    for iteration in range(2):
        if iteration: restart()
        response = latest(data, ids, ACCEPT)
        assert response.headers['content-type'] == ACCEPT
        values = decoded(response.content)
        assert len(values) == 143
        assert json.loads(values['basic']) == {'enabled': True, 'number': number}
        assert json.loads(values['disabled']) == {'enabled': False}
        assert json.loads(values['flag139'])['name'] == 'x' * 150
        promo = values['promo']
        assert promo.ion_type == IonType.LIST
        assert promo[0].ion_annotations[0].text == 'uk'
        rule = promo[0][0]
        assert rule.ion_type == IonType.SEXP
        assert rule[0].text == 'eq' and rule[1].text == '$storeId' and rule[2] == '雪"uk'
        assert json.loads(promo[0][1]) == {'_variant': 'uk', 'enabled': True, 'number': number, 'message': '雪'}
        assert json.loads(promo[1][1]) == {'_variant': 'off', 'enabled': False}
        assert json.loads(promo[2]) == {'_variant': 'fallback', 'enabled': False}
        assert poll(data, response.headers['next-poll-configuration-token'])[1] == b''
    legacy = requests.get(f'{api.meta.endpoint_url}/applications/{ids[0]}/environments/{ids[1]}/configurations/{ids[2]}',
                          params={'client_id': 'agent'}, headers={'Authorization': AUTH, 'Accept': ACCEPT}, timeout=10)
    assert legacy.status_code == 200 and legacy.headers['content-type'] == ACCEPT
    assert json.loads(decoded(legacy.content)['promo'][0][1])['number'] == number
    cached = requests.get(legacy.url, params={'client_configuration_version': '1'}, headers={'Authorization': AUTH, 'Accept': ACCEPT}, timeout=10)
    assert cached.status_code == 204 and 'content-type' not in cached.headers
    original = api.get_hosted_configuration_version(ApplicationId=ids[0], ConfigurationProfileId=ids[2], VersionNumber=1)
    assert original['Content'].read() == raw


@pytest.mark.parametrize('accept,ion', [
    (ACCEPT, True),
    ('text/plain, APPLICATION/ION; TYPE="AWS.AppConfig.FeatureFlags"; q=0.5', True),
    ('application/ion;type="AWS\\.AppConfig.FeatureFlags"', True),
    ('application/ion;type=AWS.AppConfig.FeatureFlags;q=0', False),
    ('application/ion;type=AWS.AppConfig.FeatureFlags;q=0.000', False),
    ('application/ion;type="AWS.AppConfig.FeatureFlags"trailing', False),
    ('application/ion', False),
    (None, False),
])
def test_ion_accept_negotiation_preserves_raw_fallback(configuration, accept, ion):
    api, data, _, _, _ = configuration
    raw = b'{ "values": {"promo":{"_variants":[{"enabled":false}]}}}'
    ids = installed(api, raw)
    response = latest(data, ids, accept)
    if ion:
        assert response.headers['content-type'] == ACCEPT
        assert json.loads(decoded(response.content)['promo'][0]) == {'_variant': 'default', 'enabled': False}
    else:
        assert response.headers['content-type'] == 'application/json' and response.content == raw


@pytest.mark.parametrize('variants', [
    [{'enabled': True, 'name': 'rule', 'rule': '(exists $user)'}, {'enabled': False}],
    [{'enabled': True, 'name': 'rule', 'rule': '(eq $user "yes")'}],
    [{'enabled': 'invalid'}],
])
def test_unsupported_variant_documents_are_not_partially_rewritten(configuration, variants):
    api, data, _, _, _ = configuration
    raw = json.dumps({'values': {'basic': {'enabled': False, 'hidden': 'original'}, 'variant': {'_variants': variants}}}, indent=2).encode()
    response = latest(data, installed(api, raw), ACCEPT)
    assert response.headers['content-type'] == 'application/json' and response.content == raw


def test_basic_flags_remain_json_and_keep_exact_decimal_attributes(configuration):
    api, data, _, _, _ = configuration
    raw = b'{"values":{"enabled":{"enabled":true,"decimal":0.12345678901234567890123456789,"_updatedAt":"internal"},"disabled":{"enabled":false,"hidden":true}}}'
    response = latest(data, installed(api, raw), ACCEPT)
    assert response.headers['content-type'] == 'application/json'
    assert json.loads(response.content, parse_float=decimal.Decimal) == {
        'enabled': {'enabled': True, 'decimal': decimal.Decimal('0.12345678901234567890123456789')}, 'disabled': {'enabled': False}}
