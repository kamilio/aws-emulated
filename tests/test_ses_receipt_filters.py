"""SES receipt filter configuration is scoped to an account and region."""
from test_ses import client, error


def test_receipt_filters_persist_and_are_isolated(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    other = client(endpoint, region='eu-west-1')
    account = client(endpoint, account='123456789012')
    allow = {'Name': 'allow-one', 'IpFilter': {'Policy': 'Allow', 'Cidr': '192.0.2.1'}}
    block = {'Name': 'block-range', 'IpFilter': {'Policy': 'Block', 'Cidr': '198.51.100.1/24'}}
    assert api.list_receipt_filters()['Filters'] == []
    api.create_receipt_filter(Filter=block)
    api.create_receipt_filter(Filter=allow)
    error('AlreadyExists', api.create_receipt_filter, Filter=dict(block, Name='allow-one'))
    for scoped in (other, account):
        assert scoped.list_receipt_filters()['Filters'] == []
        scoped.create_receipt_filter(Filter=allow)
    process.terminate()
    process.wait(timeout=30)
    emulator()
    assert sorted(api.list_receipt_filters()['Filters'], key=lambda f: f['Name']) == [allow, block]
    api.delete_receipt_filter(FilterName='allow-one')
    api.delete_receipt_filter(FilterName='allow-one')
    assert api.list_receipt_filters()['Filters'] == [block]
    assert other.list_receipt_filters()['Filters'] == account.list_receipt_filters()['Filters'] == [allow]


def test_receipt_filter_validation_and_quota(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    ip = {'Policy': 'Block', 'Cidr': '203.0.113.0/24'}
    for name in ['invalid.name', '-leading', 'trailing_', 'x' * 65]:
        error('InvalidParameterValue', api.create_receipt_filter, Filter={'Name': name, 'IpFilter': ip})
    for bad in [dict(ip, Cidr='invalid'), dict(ip, Cidr='192.0.2.1/33'), dict(ip, Policy='Other')]:
        error('InvalidParameterValue', api.create_receipt_filter, Filter={'Name': 'invalid', 'IpFilter': bad})
    for i in range(100):
        api.create_receipt_filter(Filter={'Name': f'filter-{i}', 'IpFilter': ip})
    extra = {'Name': 'extra', 'IpFilter': ip}
    error('LimitExceeded', api.create_receipt_filter, Filter=extra)
    api.delete_receipt_filter(FilterName='filter-0')
    api.create_receipt_filter(Filter=extra)
    filters = api.list_receipt_filters()['Filters']
    assert len(filters) == 100 and extra in filters
