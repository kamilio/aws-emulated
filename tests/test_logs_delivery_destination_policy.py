import json

import pytest
from botocore.exceptions import ClientError

from test_logs import client


def test_destination_policy_lifecycle_restart_and_cleanup(emulator, name):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    destination = api.put_delivery_destination(
        name=name, deliveryDestinationConfiguration={
            'destinationResourceArn': f'arn:aws:s3:::{name}'})['deliveryDestination']
    arguments = {'deliveryDestinationName': name}
    document = json.dumps({'Version': '2012-10-17', 'Statement': [{
        'Effect': 'Allow', 'Principal': {'AWS': 'arn:aws:iam::111122223333:root'},
        'Action': 'logs:CreateDelivery', 'Resource': destination['arn'],
    }]})
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        api.get_delivery_destination_policy(**arguments)
    saved = api.put_delivery_destination_policy(
        **arguments, deliveryDestinationPolicy=document)['policy']
    assert json.loads(saved['deliveryDestinationPolicy']) == json.loads(document)
    assert api.get_delivery_destination_policy(**arguments)['policy'] == saved
    statement = json.loads(document)['Statement'][0]
    malformed = [json.dumps({'Statement': dict(statement, **fields)}) for fields in [
        {'Action': []}, {'Principal': {}}, {'Resource': 1}, {'Effect': 'Maybe'}, {'NotAction': '*'}]]
    for invalid in ['not-json', '[]', 'null', '{"Statement":[]}', *malformed]:
        with pytest.raises(ClientError, match='ValidationException'):
            api.put_delivery_destination_policy(**arguments, deliveryDestinationPolicy=invalid)
        assert api.get_delivery_destination_policy(**arguments)['policy'] == saved
    for other in [client(endpoint, account='111122223333'), client(endpoint, region='us-west-2')]:
        with pytest.raises(ClientError, match='ResourceNotFoundException'):
            other.get_delivery_destination_policy(**arguments)
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert api.get_delivery_destination_policy(**arguments)['policy'] == saved
    api.delete_delivery_destination_policy(**arguments)
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        api.get_delivery_destination_policy(**arguments)
    api.put_delivery_destination_policy(**arguments, deliveryDestinationPolicy=document)
    api.delete_delivery_destination(name=name)
    api.put_delivery_destination(name=name, deliveryDestinationConfiguration={
        'destinationResourceArn': f'arn:aws:s3:::{name}'})
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        api.get_delivery_destination_policy(**arguments)
    api.delete_delivery_destination(name=name)


def test_cross_account_delivery_requires_destination_policy(emulator, name):
    _, endpoint, _ = emulator()
    source = client(endpoint, account='111122223333')
    owner = client(endpoint, account='444455556666')
    source.put_delivery_source(
        name=name, resourceArn=f'arn:aws:events:us-east-1:111122223333:event-bus/{name}',
        logType='ERROR_LOGS')
    destination = owner.put_delivery_destination(
        name=name, deliveryDestinationConfiguration={
            'destinationResourceArn': f'arn:aws:s3:::{name}'})['deliveryDestination']
    request = {'deliverySourceName': name, 'deliveryDestinationArn': destination['arn']}
    with pytest.raises(ClientError, match='AccessDeniedException'):
        source.create_delivery(**request)
    owner.put_delivery_destination_policy(
        deliveryDestinationName=name,
        deliveryDestinationPolicy=json.dumps({'Version': '2012-10-17', 'Statement': [{
            'Effect': 'Allow', 'Principal': {'AWS': 'arn:aws:iam::111122223333:root'},
            'Action': 'logs:CreateDelivery', 'Resource': destination['arn'],
        }]}))
    arguments = {'deliveryDestinationName': name}
    saved = owner.get_delivery_destination_policy(**arguments)['policy']['deliveryDestinationPolicy']
    policy = json.loads(saved)
    policy['Statement'].append(dict(policy['Statement'][0], Effect='Deny'))
    owner.put_delivery_destination_policy(**arguments, deliveryDestinationPolicy=json.dumps(policy))
    with pytest.raises(ClientError, match='AccessDeniedException'):
        source.create_delivery(**request)
    owner.put_delivery_destination_policy(**arguments, deliveryDestinationPolicy=saved)
    delivery = source.create_delivery(**request)['delivery']
    assert delivery['deliveryDestinationArn'] == destination['arn']
    assert source.get_delivery(id=delivery['id'])['delivery'] == delivery
    with pytest.raises(ClientError, match='ConflictException'):
        owner.delete_delivery_destination(name=name)
    source.delete_delivery(id=delivery['id'])
    owner.delete_delivery_destination_policy(deliveryDestinationName=name)
    with pytest.raises(ClientError, match='AccessDeniedException'):
        source.create_delivery(**request)
    owner.delete_delivery_destination(name=name)
    source.delete_delivery_source(name=name)
