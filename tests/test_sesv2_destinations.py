"""Native SDK coverage using synthetic event destination metadata only."""
import os

import pytest

from test_rds import error
from test_ses_tenants import client, start


def sns(enabled=True):
    return {'Enabled': enabled, 'MatchingEventTypes': ['SEND', 'BOUNCE'],
            'SnsDestination': {'TopicArn': 'arn:aws:sns:us-east-1:000000000000:local'}}


def destinations(api, name='local'):
    return api.get_configuration_set_event_destinations(ConfigurationSetName=name)['EventDestinations']


def test_event_destination_lifecycle_restart_and_scope(emulator):
    process, endpoint, _, api = start(emulator)
    args = {'ConfigurationSetName': 'local', 'EventDestinationName': 'events'}
    error('NotFoundException', api.create_configuration_set_event_destination, **args, EventDestination=sns())
    api.create_configuration_set(ConfigurationSetName='local')
    assert destinations(api) == []
    api.create_configuration_set_event_destination(**args, EventDestination=sns())
    assert destinations(api) == [dict(Name='events', **sns())]
    error('AlreadyExistsException', api.create_configuration_set_event_destination, **args, EventDestination=sns())
    api.update_configuration_set_event_destination(**args, EventDestination=sns(False))
    for other in [client(endpoint, region='eu-west-1'), client(endpoint, account='222222222222')]:
        error('NotFoundException', other.get_configuration_set_event_destinations, ConfigurationSetName='local')
        other.create_configuration_set(ConfigurationSetName='local')
        assert destinations(other) == []
    process.kill()
    process.wait(timeout=10)
    emulator(executable=os.environ.get('AWS_MOCK_SES_BINARY'))
    assert destinations(api) == [dict(Name='events', **sns(False))]
    api.delete_configuration_set_event_destination(**args)
    assert destinations(api) == []
    error('NotFoundException', api.delete_configuration_set_event_destination, **args)
    error('NotFoundException', api.update_configuration_set_event_destination, **args, EventDestination=sns())
    api.create_configuration_set_event_destination(**args, EventDestination=sns())
    api.delete_configuration_set(ConfigurationSetName='local')
    api.create_configuration_set(ConfigurationSetName='local')
    assert destinations(api) == []


@pytest.mark.parametrize('destination', [
    {'SnsDestination': {'TopicArn': 'arn:aws:sns:us-east-1:000000000000:local'}},
    {'EventBridgeDestination': {'EventBusArn': 'arn:aws:events:us-east-1:000000000000:event-bus/local'}},
    {'PinpointDestination': {'ApplicationArn': 'arn:aws:mobiletargeting:us-east-1:000000000000:apps/local'}},
    {'KinesisFirehoseDestination': {'IamRoleArn': 'arn:aws:iam::000000000000:role/local', 'DeliveryStreamArn': 'arn:aws:firehose:us-east-1:000000000000:deliverystream/local'}},
    {'CloudWatchDestination': {'DimensionConfigurations': [{'DimensionName': 'campaign', 'DimensionValueSource': 'MESSAGE_TAG', 'DefaultDimensionValue': 'local@example.test'}]}},
])
def test_destination_types(emulator, destination):
    _, _, _, api = start(emulator)
    api.create_configuration_set(ConfigurationSetName='local')
    value = dict(Enabled=False, MatchingEventTypes=['DELIVERY_DELAY', 'SUBSCRIPTION'], **destination)
    api.create_configuration_set_event_destination(ConfigurationSetName='local', EventDestinationName='events', EventDestination=value)
    assert destinations(api) == [dict(Name='events', **value)]


def test_invalid_destination_update_is_atomic(emulator):
    _, _, _, api = start(emulator)
    api.create_configuration_set(ConfigurationSetName='local')
    args = {'ConfigurationSetName': 'local', 'EventDestinationName': 'events'}
    api.create_configuration_set_event_destination(**args, EventDestination=sns())
    for value in [
        {}, dict(sns(), MatchingEventTypes=[]), dict(sns(), MatchingEventTypes=['INVALID']),
        dict(sns(), SnsDestination={'TopicArn': 'invalid'}),
        dict(sns(), EventBridgeDestination={'EventBusArn': 'arn:aws:events:us-east-1:000000000000:event-bus/local'}),
        {'MatchingEventTypes': ['SEND'], 'CloudWatchDestination': {'DimensionConfigurations': [
            {'DimensionName': 'invalid space', 'DimensionValueSource': 'MESSAGE_TAG', 'DefaultDimensionValue': 'local'}]}},
    ]:
        error('BadRequestException', api.update_configuration_set_event_destination, **args, EventDestination=value)
        assert destinations(api) == [dict(Name='events', **sns())]


def test_configuration_updates_preserve_unrelated_metadata(emulator):
    _, _, _, api = start(emulator)
    args = {'ConfigurationSetName': 'local'}
    error('NotFoundException', api.update_configuration_set, **args)
    api.create_configuration_set(**args, Tags=[{'Key': 'owner', 'Value': 'local'}])
    api.create_configuration_set_event_destination(**args, EventDestinationName='events', EventDestination=sns())
    api.create_dedicated_ip_pool(PoolName='local-pool')
    delivery = {'TlsPolicy': 'REQUIRE', 'SendingPoolName': 'local-pool', 'MaxDeliverySeconds': 600}
    tracking = {'CustomRedirectDomain': 'tracking.example.test', 'HttpsPolicy': 'REQUIRE_OPEN_ONLY'}
    api.put_configuration_set_delivery_options(**args, **delivery)
    api.put_configuration_set_tracking_options(**args, **tracking)
    api.put_configuration_set_sending_options(**args, SendingEnabled=False)
    api.put_configuration_set_reputation_options(**args, ReputationMetricsEnabled=True)
    before = api.get_configuration_set(**args)
    api.update_configuration_set(**args)
    after = api.get_configuration_set(**args)
    for key in ['DeliveryOptions', 'TrackingOptions', 'SendingOptions', 'ReputationOptions', 'Tags']:
        assert after[key] == before[key]
    assert after['DeliveryOptions'] == delivery
    assert after['TrackingOptions'] == tracking
    assert after['SendingOptions'] == {'SendingEnabled': False}
    assert after['ReputationOptions']['ReputationMetricsEnabled']
    error('BadRequestException', api.put_configuration_set_delivery_options, **args, MaxDeliverySeconds=50401)
    error('BadRequestException', api.put_configuration_set_tracking_options, **args, **dict(tracking, HttpsPolicy='INVALID'))
    assert api.get_configuration_set(**args)['DeliveryOptions'] == delivery
    assert destinations(api) == [dict(Name='events', **sns())]
    api.put_configuration_set_delivery_options(**args)
    api.put_configuration_set_tracking_options(**args)
    after = api.get_configuration_set(**args)
    assert 'DeliveryOptions' not in after and 'TrackingOptions' not in after
