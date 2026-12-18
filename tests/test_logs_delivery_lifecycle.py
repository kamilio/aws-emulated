import pytest
from botocore.exceptions import ClientError

from test_logs import client


def test_delivery_lifecycle_tags_conflicts_and_restart(emulator, name):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    resource = f'arn:aws:events:us-east-1:000000000000:event-bus/{name}'
    source = api.put_delivery_source(
        name=name, resourceArn=resource, logType='ERROR_LOGS',
        tags={'owner': 'source'},
    )['deliverySource']
    destination = api.put_delivery_destination(
        name=name, outputFormat='json', tags={'owner': 'destination'},
        deliveryDestinationConfiguration={
            'destinationResourceArn': f'arn:aws:logs:us-east-1:000000000000:log-group:{name}'},
    )['deliveryDestination']
    request = {'deliverySourceName': name, 'deliveryDestinationArn': destination['arn']}
    delivery = api.create_delivery(**request, tags={'owner': 'delivery'})['delivery']
    assert len(delivery['id']) == 16 and delivery['id'].isalnum()
    assert delivery['deliveryDestinationType'] == 'CWL'
    assert delivery['recordFields'] == [
        'resource_arn', 'message_timestamp_ms', 'event_bus_name', 'request_id',
        'event_id', 'invocation_id', 'message_type', 'log_level', 'details', 'error',
    ]
    assert delivery['s3DeliveryConfiguration'] == {
        'enableHiveCompatiblePath': False, 'suffixPath': '{region}/{yyyy}/{MM}/{dd}/{HH}/'}
    for resource, owner in [(source, 'source'), (destination, 'destination'), (delivery, 'delivery')]:
        assert 'tags' not in resource
        assert api.list_tags_for_resource(resourceArn=resource['arn'])['tags'] == {'owner': owner}
        api.tag_resource(resourceArn=resource['arn'], tags={'extra': 'yes'})
        api.untag_resource(resourceArn=resource['arn'], tagKeys=['owner', 'missing'])
    with pytest.raises(ClientError, match='ConflictException'):
        api.create_delivery(**request)
    for delete in [api.delete_delivery_source, api.delete_delivery_destination]:
        with pytest.raises(ClientError, match='ConflictException'):
            delete(name=name)
    assert api.get_delivery_source(name=name)['deliverySource'] == source
    assert api.get_delivery_destination(name=name)['deliveryDestination'] == destination
    api.update_delivery_configuration(
        id=delivery['id'], recordFields=['message'], fieldDelimiter='|',
        s3DeliveryConfiguration={'enableHiveCompatiblePath': True},
    )
    updated = api.get_delivery(id=delivery['id'])['delivery']
    assert updated == {
        **delivery, 'recordFields': ['message'], 'fieldDelimiter': '|',
        's3DeliveryConfiguration': {
            **delivery['s3DeliveryConfiguration'], 'enableHiveCompatiblePath': True},
    }
    # Describe deliberately returns only the five identity and routing fields.
    summary = {key: delivery[key] for key in [
        'id', 'arn', 'deliverySourceName', 'deliveryDestinationArn', 'deliveryDestinationType']}
    assert api.describe_deliveries()['deliveries'] == [summary]
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert api.get_delivery_source(name=name)['deliverySource'] == source
    assert api.get_delivery_destination(name=name)['deliveryDestination'] == destination
    assert api.get_delivery(id=delivery['id'])['delivery'] == updated
    assert api.describe_deliveries()['deliveries'] == [summary]
    for resource in [source, destination, delivery]:
        assert api.list_tags_for_resource(resourceArn=resource['arn'])['tags'] == {'extra': 'yes'}
    api.delete_delivery(id=delivery['id'])
    api.delete_delivery_source(name=name)
    api.delete_delivery_destination(name=name)
    for method, arguments in [
        (api.get_delivery, {'id': delivery['id']}),
        (api.delete_delivery, {'id': delivery['id']}),
        (api.get_delivery_source, {'name': name}),
        (api.delete_delivery_source, {'name': name}),
        (api.get_delivery_destination, {'name': name}),
        (api.delete_delivery_destination, {'name': name}),
    ]:
        with pytest.raises(ClientError, match='ResourceNotFoundException'):
            method(**arguments)
    for resource in [source, destination, delivery]:
        with pytest.raises(ClientError, match='ResourceNotFoundException'):
            api.list_tags_for_resource(resourceArn=resource['arn'])
    assert api.describe_delivery_sources()['deliverySources'] == []
    assert api.describe_delivery_destinations()['deliveryDestinations'] == []
    assert api.describe_deliveries()['deliveries'] == []
    # Reusing the names must not resurrect tags belonging to deleted resources.
    source = api.put_delivery_source(
        name=name, resourceArn=f'arn:aws:s3:::{name}', logType='ACCESS_LOGS')['deliverySource']
    destination = api.put_delivery_destination(
        name=name, deliveryDestinationConfiguration={
            'destinationResourceArn': f'arn:aws:s3:::{name}'})['deliveryDestination']
    for resource in [source, destination]:
        assert api.list_tags_for_resource(resourceArn=resource['arn'])['tags'] == {}
    api.delete_delivery_source(name=name)
    api.delete_delivery_destination(name=name)


@pytest.mark.parametrize('method,member,filter_name,other_method', [
    ('describe_delivery_sources', 'deliverySources', 'resourceArns', 'describe_delivery_destinations'),
    ('describe_delivery_destinations', 'deliveryDestinations', 'names', 'describe_deliveries'),
    ('describe_deliveries', 'deliveries', 'deliverySourceNames', 'describe_delivery_sources'),
])
def test_delivery_filters_pagination_restart_and_scopes(
        emulator, name, method, member, filter_name, other_method):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    names = [f'{name}-{suffix}' for suffix in ['a', 'b', 'c']]
    resources = [f'arn:aws:events:us-east-1:000000000000:event-bus/{value}' for value in names]
    deliveries = []
    for source_name, resource in zip(names, resources):
        api.put_delivery_source(name=source_name, resourceArn=resource, logType='ERROR_LOGS')
        destination = api.put_delivery_destination(
            name=source_name, deliveryDestinationConfiguration={
                'destinationResourceArn': f'arn:aws:s3:::{source_name}'})['deliveryDestination']
        deliveries.append(api.create_delivery(
            deliverySourceName=source_name, deliveryDestinationArn=destination['arn'])['delivery'])
    describe = getattr(api, method)
    values = resources if filter_name == 'resourceArns' else names
    filters = {filter_name: values}
    expected = describe(**filters)[member]
    assert len(expected) == 3
    selected = describe(**{filter_name: [values[1], values[1] + '-missing']})[member]
    assert len(selected) == 1
    assert selected[0]['deliverySourceName' if member == 'deliveries' else 'name'] == names[1]
    assert describe(**{filter_name: [values[1] + '-missing']})[member] == []
    first = describe(limit=1, **filters)
    assert first[member] == expected[:1]
    token = first['nextToken']
    process.kill()
    process.wait(timeout=10)
    emulator()
    rest = describe(limit=2, nextToken=token, **filters)
    assert rest[member] == expected[1:]
    assert 'nextToken' not in rest
    for changed in [{}, {filter_name: values[:1]}]:
        with pytest.raises(ClientError, match='ValidationException'):
            describe(nextToken=token, **changed)
    with pytest.raises(ClientError, match='ValidationException'):
        getattr(api, other_method)(nextToken=token)
    for other in [client(endpoint, account='111122223333'), client(endpoint, region='us-west-2')]:
        assert other.describe_delivery_sources()['deliverySources'] == []
        assert other.describe_delivery_destinations()['deliveryDestinations'] == []
        assert other.describe_deliveries()['deliveries'] == []
        with pytest.raises(ClientError, match='ValidationException'):
            getattr(other, method)(nextToken=token, **filters)
        for operation, arguments in [
            (other.get_delivery_source, {'name': names[0]}),
            (other.delete_delivery_source, {'name': names[0]}),
            (other.get_delivery_destination, {'name': names[0]}),
            (other.delete_delivery_destination, {'name': names[0]}),
            (other.get_delivery, {'id': deliveries[0]['id']}),
            (other.delete_delivery, {'id': deliveries[0]['id']}),
        ]:
            with pytest.raises(ClientError, match='ResourceNotFoundException'):
                operation(**arguments)
    assert describe(**filters)[member] == expected
    for delivery in deliveries:
        api.delete_delivery(id=delivery['id'])
    for source_name in names:
        api.delete_delivery_source(name=source_name)
        api.delete_delivery_destination(name=source_name)
    assert api.describe_delivery_sources()['deliverySources'] == []
    assert api.describe_delivery_destinations()['deliveryDestinations'] == []
    assert api.describe_deliveries()['deliveries'] == []
