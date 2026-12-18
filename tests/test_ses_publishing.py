"""Local SES outcomes through EventBridge, Firehose and CloudWatch."""
import datetime as dt
import json

from test_eventbridge import rule
from test_firehose import create, objects, ROLE
from test_ses_tenants import client, send, start
from test_sns import messages, queue


def configure(api, name, events, **target):
    api.create_configuration_set_event_destination(ConfigurationSetName='local',
        EventDestinationName=name, EventDestination=dict(Enabled=True, MatchingEventTypes=events, **target))


def setup_mail(emulator):
    process, endpoint, _, api = start(emulator)
    api.create_configuration_set(ConfigurationSetName='local')
    api.create_email_identity(EmailIdentity='example.test', ConfigurationSetName='local')
    return process, endpoint, api


def test_suppressed_recipient_and_send_to_eventbridge(emulator):
    process, endpoint, api = setup_mail(emulator)
    events, sqs = client(endpoint, 'events'), client(endpoint, 'sqs')
    url, arn = queue(sqs, 'mail')
    rule(events, pattern={'source': ['aws.ses']})
    assert events.put_targets(Rule='orders', Targets=[{'Id':'mail','Arn':arn}])['FailedEntryCount'] == 0
    configure(api, 'bus', ['SEND','BOUNCE','DELIVERY'], EventBridgeDestination={
        'EventBusArn':'arn:aws:events:us-east-1:000000000000:event-bus/default'})
    api.put_account_suppression_attributes(SuppressedReasons=['BOUNCE'])
    api.put_suppressed_destination(EmailAddress='blocked@example.test', Reason='BOUNCE')
    process.terminate()
    process.wait(timeout=10)
    start(emulator)
    result = send(api, Destination={'ToAddresses':['ok@example.test', 'blocked@example.test']},
                  EmailTags=[{'Name':'stage','Value':'local'}])
    received = [json.loads(row['Body']) for row in messages(sqs, url, count=2)]
    assert sorted(row['detail-type'] for row in received) == ['Email Bounced','Email Sent']
    for row in received:
        mail = row['detail']['mail']
        assert mail['messageId'] == result['MessageId']
        assert mail['tags'] == {'stage':['local'],'ses:configuration-set':['local']}
        assert mail['destination'] == ['ok@example.test','blocked@example.test']
        assert 'captured only' not in json.dumps(row)
    bounce = next(row['detail']['bounce'] for row in received if row['detail-type']=='Email Bounced')
    assert bounce['bounceSubType']=='OnAccountSuppressionList'
    assert [r['emailAddress'] for r in bounce['bouncedRecipients']] == ['blocked@example.test']


def test_firehose_s3_and_destination_failure_isolation(emulator):
    _, endpoint, api = setup_mail(emulator)
    s3, hose = client(endpoint, 's3'), client(endpoint, 'firehose')
    bucket = 'mail-event-archive'
    s3.create_bucket(Bucket=bucket)
    stream = create(hose, bucket)['DeliveryStreamARN']
    for name, arn in [('missing',stream+'-missing'),('actual',stream)]:
        configure(api, name, ['SEND'], KinesisFirehoseDestination={'DeliveryStreamArn':arn,'IamRoleArn':ROLE})
    message = send(api, ConfigurationSetName='local')['MessageId']
    files = objects(s3,bucket)
    assert len(files)==1
    event = json.loads(s3.get_object(Bucket=bucket,Key=files[0]['Key'])['Body'].read())
    assert event['eventType']=='Send' and event['send']=={}
    assert event['mail']['messageId']==message


def test_cloudwatch_dimensions_filters_and_disable(emulator):
    _, endpoint, api = setup_mail(emulator)
    cw = client(endpoint, 'cloudwatch')
    target = {'DimensionConfigurations':[dict(DimensionName='stage',DimensionValueSource='MESSAGE_TAG',
                                               DefaultDimensionValue='unknown')]}
    configure(api, 'metrics', ['SEND'], CloudWatchDestination=target)
    configure(api, 'other', ['BOUNCE'], CloudWatchDestination=target)
    send(api, EmailTags=[{'Name':'stage','Value':'dev'}])
    send(api)
    api.update_configuration_set_event_destination(ConfigurationSetName='local',EventDestinationName='metrics',
        EventDestination=dict(Enabled=False,MatchingEventTypes=['SEND'],CloudWatchDestination=target))
    send(api)
    now = dt.datetime.now(dt.timezone.utc)
    for value in ['unknown','dev']:
        data = cw.get_metric_statistics(Namespace='AWS/SES',MetricName='Send',
            Dimensions=[dict(Name='stage',Value=value)], StartTime=now-dt.timedelta(minutes=2),
            EndTime=now+dt.timedelta(minutes=1),Period=60,Statistics=['Sum'])
        assert sum(point['Sum'] for point in data['Datapoints']) == 1
    assert not cw.list_metrics(Namespace='AWS/SES',MetricName='Bounce')['Metrics']


def test_bulk_publishes_only_accepted_entries_with_per_message_tags(emulator):
    _, endpoint, api = setup_mail(emulator)
    events, sqs = client(endpoint, 'events'), client(endpoint, 'sqs')
    url, arn = queue(sqs, 'bulk')
    rule(events, pattern={'source':['aws.ses'],'detail-type':['Email Sent']})
    events.put_targets(Rule='orders', Targets=[{'Id':'mail','Arn':arn}])
    configure(api, 'bus', ['SEND'], EventBridgeDestination={
        'EventBusArn':'arn:aws:events:us-east-1:000000000000:event-bus/default'})
    api.create_email_template(TemplateName='bulk', TemplateContent={'Subject':'Hi','Text':'Hello {{name}}'})
    result = api.send_bulk_email(FromEmailAddress='sender@example.test', ConfigurationSetName='local',
        DefaultEmailTags=[{'Name':'stage','Value':'first'}],
        DefaultContent={'Template':{'TemplateName':'bulk','TemplateData':'{"name":"Reader"}'}},
        BulkEmailEntries=[
            {'Destination':{'ToAddresses':['one@example.test']}},
            {'Destination':{'ToAddresses':['invalid']}},
            {'Destination':{'ToAddresses':['two@example.test']},'ReplacementTags':[{'Name':'stage','Value':'second'}]},
        ])['BulkEmailEntryResults']
    assert [row['Status'] for row in result] == ['SUCCESS','INVALID_PARAMETER_VALUE','SUCCESS']
    received = [json.loads(row['Body'])['detail']['mail'] for row in messages(sqs,url,count=2)]
    assert {row['messageId']:row['tags']['stage'] for row in received} == {
        result[0]['MessageId']:['first'], result[2]['MessageId']:['second']}
    assert not sqs.receive_message(QueueUrl=url, WaitTimeSeconds=1).get('Messages')


def test_custom_verification_send_publishes_configured_event(emulator):
    from test_ses_verification import template

    _, endpoint, api = setup_mail(emulator)
    events, sqs = client(endpoint, 'events'), client(endpoint, 'sqs')
    url, arn = queue(sqs, 'verification')
    rule(events, pattern={'source': ['aws.ses']})
    assert events.put_targets(Rule='orders', Targets=[{'Id': 'mail', 'Arn': arn}])['FailedEntryCount'] == 0
    configure(api, 'bus', ['SEND'], EventBridgeDestination={
        'EventBusArn': 'arn:aws:events:us-east-1:000000000000:event-bus/default'})
    data = template('welcome')
    api.create_custom_verification_email_template(**data)
    sent = client(endpoint, 'ses').send_custom_verification_email(
        EmailAddress='new@example.org', TemplateName='welcome', ConfigurationSetName='local')
    event = json.loads(messages(sqs, url, count=1)[0]['Body'])
    assert event['detail-type'] == 'Email Sent'
    mail = event['detail']['mail']
    assert mail['messageId'] == sent['MessageId']
    assert mail['destination'] == ['new@example.org']
    assert mail['tags']['ses:configuration-set'] == ['local']
    assert data['TemplateContent'] not in str(event)


def test_managed_pool_address_in_send_event(emulator):
    process, endpoint, api = setup_mail(emulator)
    api.create_dedicated_ip_pool(PoolName='managed', ScalingMode='MANAGED')
    api.put_configuration_set_delivery_options(ConfigurationSetName='local', SendingPoolName='managed')
    api.put_account_suppression_attributes(SuppressedReasons=['BOUNCE'])
    api.put_suppressed_destination(EmailAddress='blocked@example.test', Reason='BOUNCE')
    send(api, Destination={'ToAddresses': ['blocked@example.test']})
    assert api.get_dedicated_ips(PoolName='managed')['DedicatedIps'] == []
    events, sqs = client(endpoint, 'events'), client(endpoint, 'sqs')
    url, arn = queue(sqs, 'pool')
    rule(events, pattern={'source': ['aws.ses']})
    events.put_targets(Rule='orders', Targets=[{'Id': 'mail', 'Arn': arn}])
    configure(api, 'bus', ['SEND'], EventBridgeDestination={
        'EventBusArn': 'arn:aws:events:us-east-1:000000000000:event-bus/default'})
    send(api)
    address, = api.get_dedicated_ips(PoolName='managed')['DedicatedIps']
    assert address['Ip'].startswith('192.0.2.')
    event = json.loads(messages(sqs, url, count=1)[0]['Body'])
    assert event['detail']['mail']['tags']['ses:outgoing-ip'] == [address['Ip']]
    process.terminate()
    process.wait(timeout=10)
    start(emulator)
    send(api)
    assert api.get_dedicated_ips(PoolName='managed')['DedicatedIps'] == [address]
    api.put_configuration_set_delivery_options(ConfigurationSetName='local')
    api.delete_dedicated_ip_pool(PoolName='managed')
    assert api.get_dedicated_ips()['DedicatedIps'] == []
