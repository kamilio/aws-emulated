import pytest
from botocore.exceptions import ClientError
from test_ecs import client, start


def test_account_settings_defaults_overrides_restart(emulator):
    process, endpoint, _ = start(emulator)
    api = client(endpoint)
    role = 'arn:aws:iam::000000000000:role/developer'
    assert api.list_account_settings()['settings'] == []
    assert api.list_account_settings(effectiveSettings=True)['settings'][0]['value'] == 'disabled'
    api.put_account_setting_default(name='containerInsights', value='enhanced')
    assert api.list_account_settings(principalArn=role, effectiveSettings=True)['settings'][0]['value'] == 'enhanced'
    api.put_account_setting(name='containerInsights', value='disabled', principalArn=role)
    assert api.list_account_settings(principalArn=role, effectiveSettings=True)['settings'][0]['value'] == 'disabled'
    assert api.list_account_settings(principalArn=role, value='enabled')['settings'] == []
    assert api.create_cluster(clusterName='inherited')['cluster']['settings'] == [{'name': 'containerInsights', 'value': 'enhanced'}]
    assert api.create_cluster(clusterName='explicit', settings=[{'name': 'containerInsights', 'value': 'disabled'}])['cluster']['settings'][0]['value'] == 'disabled'
    api.put_account_setting_default(name='containerInsights', value='enabled')
    assert api.create_cluster(clusterName='inherited')['cluster']['settings'][0]['value'] == 'enhanced'
    assert api.create_cluster(clusterName='new')['cluster']['settings'][0]['value'] == 'enabled'
    assert api.delete_account_setting(name='containerInsights', principalArn=role)['setting']['value'] == 'enabled'
    assert api.list_account_settings(principalArn=role)['settings'] == []
    for other in [client(endpoint, account='111111111111'), client(endpoint, region='eu-west-1')]:
        assert other.list_account_settings(effectiveSettings=True)['settings'][0]['value'] == 'disabled'
    process.kill(); process.wait(timeout=15); start(emulator)
    assert api.list_account_settings(effectiveSettings=True, maxResults=1)['settings'][0]['value'] == 'enabled'
    api.delete_account_setting(name='containerInsights')
    assert api.create_cluster(clusterName='reset')['cluster']['settings'][0]['value'] == 'disabled'


def test_invalid_account_settings_are_atomic(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    api.put_account_setting_default(name='containerInsights', value='enabled')
    for kwargs in [dict(name='containerInsights', value='bad'), dict(name='containerInsights', value='disabled', principalArn='arn:aws:iam::111111111111:root'), dict(name='containerInsights', value='disabled', principalArn='bad'), dict(name='awsvpcTrunking', value='enabled')]:
        with pytest.raises(ClientError): api.put_account_setting(**kwargs)
    for kwargs in [dict(nextToken='garbage'), dict(maxResults=101)]:
        with pytest.raises(ClientError): api.list_account_settings(**kwargs)
    assert api.list_account_settings(effectiveSettings=True)['settings'][0]['value'] == 'enabled'
