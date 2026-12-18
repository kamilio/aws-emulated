"""Event bus logging configuration uses the same control plane for every bus kind."""
import json

import pytest
import requests
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
from botocore.exceptions import ClientError
from test_eventbridge import client


def raw(endpoint, action, body):
    request = AWSRequest(method='POST', url=endpoint, data=json.dumps(body), headers={
        'X-Amz-Target': f'AWSEvents.{action}', 'Content-Type': 'application/x-amz-json-1.1'})
    SigV4Auth(Credentials('test', 'test'), 'events', 'us-east-1').add_auth(request)
    return requests.post(endpoint, data=request.data, headers=dict(request.headers), timeout=10)


@pytest.mark.parametrize('kind', ['default', 'custom', 'partner'])
def test_log_config_updates_preserve_members_and_survive_restart(emulator, kind):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    config = {'Level': 'TRACE', 'IncludeDetail': 'FULL'}
    if kind == 'default':
        name = 'default'
        assert api.describe_event_bus()['LogConfig'] == {'Level': 'OFF', 'IncludeDetail': 'NONE'}
        assert api.update_event_bus(LogConfig=config)['LogConfig'] == config
    else:
        name = 'aws.partner/example.com/logged' if kind == 'partner' else 'logged'
        options = {}
        if kind == 'partner':
            client(endpoint, '111111111111').create_partner_event_source(Name=name, Account='000000000000')
            options['EventSourceName'] = name
        assert api.create_event_bus(Name=name, LogConfig=config, **options)['LogConfig'] == config
    arn = api.describe_event_bus(Name=name)['Arn']
    assert api.update_event_bus(Name=arn, Description='retained')['LogConfig'] == config
    assert api.update_event_bus(Name=arn, LogConfig={})['LogConfig'] == config
    config['Level'] = 'ERROR'
    assert api.update_event_bus(Name=arn, LogConfig={'Level': 'ERROR'})['LogConfig'] == config
    config['IncludeDetail'] = 'NONE'
    assert api.update_event_bus(Name=name, LogConfig={'IncludeDetail': 'NONE'})['LogConfig'] == config
    config['Level'] = 'OFF'
    assert api.update_event_bus(Name=name, LogConfig={'Level': 'OFF'})['LogConfig'] == config
    process.kill(); process.wait(timeout=10); emulator()
    result = api.describe_event_bus(Name=arn)
    assert result['LogConfig'] == config and result['Description'] == 'retained'
    listing = raw(endpoint, 'ListEventBuses', {'NamePrefix': name}).json()['EventBuses']
    assert len(listing) == 1 and 'LogConfig' not in listing[0]
    response = raw(endpoint, 'UpdateEventBus', {'Name': name}).json()
    assert set(response) == {'Arn', 'Name', 'Description', 'LogConfig'}


@pytest.mark.parametrize('config', [None, [], 'TRACE', {'Level': 'DEBUG'}, {'Level': 1},
                                      {'Level': None}, {'IncludeDetail': 'true'}, {'IncludeDetail': False}])
def test_log_config_validation_rolls_back_create_and_update(emulator, config):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    original = {'Level': 'INFO', 'IncludeDetail': 'FULL'}
    api.create_event_bus(Name='logged', LogConfig=original)
    for action, name in [('CreateEventBus', 'invalid'), ('UpdateEventBus', 'logged')]:
        response = raw(endpoint, action, {'Name': name, 'Description': 'must roll back', 'LogConfig': config})
        assert response.status_code == 400, response.text
        assert response.json()['__type'].endswith('ValidationException')
    result = api.describe_event_bus(Name='logged')
    assert result['LogConfig'] == original and 'Description' not in result
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        api.describe_event_bus(Name='invalid')


def test_log_config_create_defaults_and_scope(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    assert api.create_event_bus(Name='plain')['LogConfig'] == {'Level': 'OFF', 'IncludeDetail': 'NONE'}
    assert api.create_event_bus(Name='partial', LogConfig={'Level': 'INFO'})['LogConfig'] == {'Level': 'INFO', 'IncludeDetail': 'NONE'}
    api.update_event_bus(LogConfig={'Level': 'TRACE', 'IncludeDetail': 'FULL'})
    for other in [client(endpoint, '123456789012'), client(endpoint, region='eu-west-1')]:
        assert other.describe_event_bus()['LogConfig'] == {'Level': 'OFF', 'IncludeDetail': 'NONE'}


def test_invalid_partner_log_config_does_not_activate_source(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    name = 'aws.partner/example.com/invalid-logging'
    client(endpoint, '111111111111').create_partner_event_source(Name=name, Account='000000000000')
    with pytest.raises(ClientError, match='ValidationException'):
        api.create_event_bus(Name=name, EventSourceName=name, LogConfig={'Level': 'DEBUG'})
    assert api.describe_event_source(Name=name)['State'] == 'PENDING'
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        api.describe_event_bus(Name=name)
