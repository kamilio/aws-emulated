"""Classic SES destinations share state and local publishing with SESv2."""
import datetime as dt
import os

from test_rds import error
from test_ses_tenants import client, send, start


def classic_destination(enabled=True):
    return dict(Name='events', Enabled=enabled, MatchingEventTypes=['send', 'renderingFailure'],
                SNSDestination={'TopicARN': 'arn:aws:sns:us-east-1:000000000000:local'})


def describe(api):
    return api.describe_configuration_set(ConfigurationSetName='local',
        ConfigurationSetAttributeNames=['eventDestinations'])['EventDestinations']


def test_classic_v2_interchange_restart_and_scope(emulator):
    process, endpoint, _, v2 = start(emulator)
    api = client(endpoint, 'ses')
    args = dict(ConfigurationSetName='local')
    error('ConfigurationSetDoesNotExist', api.create_configuration_set_event_destination,
          **args, EventDestination=classic_destination())
    api.create_configuration_set(ConfigurationSet={'Name': 'local'})
    api.create_configuration_set_event_destination(**args, EventDestination=classic_destination())
    assert describe(api) == [classic_destination()]
    assert 'EventDestinations' not in api.describe_configuration_set(**args)
    value = dict(Enabled=True, MatchingEventTypes=['SEND', 'RENDERING_FAILURE'],
                 SnsDestination={'TopicArn':classic_destination()['SNSDestination']['TopicARN']})
    assert v2.get_configuration_set_event_destinations(**args)['EventDestinations'] == [dict(Name='events', **value)]
    error('EventDestinationAlreadyExists', api.create_configuration_set_event_destination,
          **args, EventDestination=classic_destination())
    v2.update_configuration_set_event_destination(**args, EventDestinationName='events',
                                                 EventDestination=dict(value, Enabled=False))
    assert describe(api) == [classic_destination(False)]
    api.update_configuration_set_event_destination(**args, EventDestination=classic_destination())
    assert v2.get_configuration_set_event_destinations(**args)['EventDestinations'][0]['Enabled']
    for other in [client(endpoint, 'ses', region='eu-west-1'),
                  client(endpoint, 'ses', account='222222222222')]:
        error('ConfigurationSetDoesNotExist', other.describe_configuration_set, **args)
    process.kill()
    process.wait(timeout=10)
    emulator(executable=os.environ.get('AWS_MOCK_SES_BINARY'))
    assert describe(api) == [classic_destination()]
    api.delete_configuration_set_event_destination(**args, EventDestinationName='events')
    assert v2.get_configuration_set_event_destinations(**args)['EventDestinations'] == []
    error('EventDestinationDoesNotExist', api.delete_configuration_set_event_destination,
          **args, EventDestinationName='events')
    error('EventDestinationDoesNotExist', api.update_configuration_set_event_destination,
          **args, EventDestination=classic_destination())
    v2.create_configuration_set_event_destination(**args, EventDestinationName='events', EventDestination=value)
    assert describe(api) == [classic_destination()]
    v2.delete_configuration_set_event_destination(**args, EventDestinationName='events')
    assert describe(api) == []


def test_invalid_classic_update_preserves_destination(emulator):
    _, endpoint, _, v2 = start(emulator)
    api = client(endpoint, 'ses')
    v2.create_configuration_set(ConfigurationSetName='local')
    args = dict(ConfigurationSetName='local')
    api.create_configuration_set_event_destination(**args, EventDestination=classic_destination())
    for value in [dict(classic_destination(), MatchingEventTypes=['INVALID']),
                  dict(classic_destination(), MatchingEventTypes=['SEND'])]:
        error('InvalidParameterValue', api.update_configuration_set_event_destination,
              **args, EventDestination=value)
        assert describe(api) == [classic_destination()]


def test_classic_cloudwatch_publication_and_v2_disable(emulator):
    _, endpoint, _, v2 = start(emulator)
    api, cw = client(endpoint, 'ses'), client(endpoint, 'cloudwatch')
    v2.create_configuration_set(ConfigurationSetName='local')
    v2.create_email_identity(EmailIdentity='example.test')
    destination = dict(Name='metrics', Enabled=True, MatchingEventTypes=['send'],
        CloudWatchDestination={'DimensionConfigurations': [dict(DimensionName='stage',
            DimensionValueSource='messageTag', DefaultDimensionValue='unknown')]})
    api.create_configuration_set_event_destination(ConfigurationSetName='local', EventDestination=destination)
    assert describe(api) == [destination]
    api.send_email(Source='sender@example.test', Destination={'ToAddresses': ['reader@example.test']},
        Message={'Subject': {'Data': 'local'}, 'Body': {'Text': {'Data': 'local'}}},
        ConfigurationSetName='local', Tags=[{'Name': 'stage', 'Value': 'classic'}])
    send(v2, ConfigurationSetName='local')
    saved = v2.get_configuration_set_event_destinations(ConfigurationSetName='local')['EventDestinations'][0]
    assert saved['CloudWatchDestination']['DimensionConfigurations'][0]['DimensionValueSource'] == 'MESSAGE_TAG'
    saved.pop('Name')
    v2.update_configuration_set_event_destination(ConfigurationSetName='local', EventDestinationName='metrics',
                                                 EventDestination=dict(saved, Enabled=False))
    send(v2, ConfigurationSetName='local')
    now = dt.datetime.now(dt.timezone.utc)
    for value in ['classic', 'unknown']:
        data = cw.get_metric_statistics(Namespace='AWS/SES', MetricName='Send',
            Dimensions=[dict(Name='stage', Value=value)], StartTime=now-dt.timedelta(minutes=2),
            EndTime=now+dt.timedelta(minutes=1), Period=60, Statistics=['Sum'])
        assert sum(point['Sum'] for point in data['Datapoints']) == 1


def test_firehose_destination_uses_version_specific_arn_fields(emulator):
    _, endpoint, _, v2 = start(emulator)
    api = client(endpoint, 'ses')
    args = dict(ConfigurationSetName='local')
    v2.create_configuration_set(**args)
    role = 'arn:aws:iam::000000000000:role/local'
    stream = 'arn:aws:firehose:us-east-1:000000000000:deliverystream/events'
    dest = dict(Name='events', Enabled=True, MatchingEventTypes=['send'],
                KinesisFirehoseDestination=dict(IAMRoleARN=role, DeliveryStreamARN=stream))
    api.create_configuration_set_event_destination(**args, EventDestination=dest)
    assert describe(api) == [dest]
    stored = v2.get_configuration_set_event_destinations(**args)['EventDestinations'][0]
    assert stored['KinesisFirehoseDestination'] == dict(IamRoleArn=role, DeliveryStreamArn=stream)
