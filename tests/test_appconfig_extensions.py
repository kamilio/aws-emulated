"""AppConfig custom extension lifecycle and native deployment notifications."""
import json
import os
import sqlite3
import time

import boto3
import pytest
from botocore.config import Config

from test_appconfig import client, resources, upload, deploy, error


@pytest.fixture
def stack(emulator):
    process, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_APPCONFIG_BINARY'))
    api = client(endpoint)
    def service(name):
        return boto3.client(name, endpoint_url=endpoint, aws_access_key_id='test',
                            aws_secret_access_key='test', region_name='us-east-1',
                            config=Config(retries={'max_attempts': 0}))
    return process, api, service, database


def actions(target, *points):
    return {p: [{'Name': 'notify', 'Uri': target}] for p in points or ['ON_DEPLOYMENT_COMPLETE']}


def app_arn(app):
    return f'arn:aws:appconfig:us-east-1:000000000000:application/{app}'


def test_extensions_versions_associations_tags_and_restart(stack, emulator):
    process, api, _, _ = stack
    app, env, profile, strategy = resources(api)
    target = 'arn:aws:sqs:us-east-1:000000000000:notifications'
    first = api.create_extension(Name='notify', Actions=actions(target),
        Parameters={'channel': {'Required': True}}, Tags={'version': 'one'})
    assert first['VersionNumber'] == 1
    second = api.create_extension(Name='notify', LatestVersionNumber=1, Actions=actions(target))
    assert second['Id'] == first['Id'] and second['VersionNumber'] == 2
    assert api.get_extension(ExtensionIdentifier='notify')['VersionNumber'] == 2
    assert api.get_extension(ExtensionIdentifier=first['Arn'])['VersionNumber'] == 1
    error('ConflictException', api.create_extension, Name='notify', LatestVersionNumber=1, Actions=actions(target))
    error('BadRequestException', api.create_extension_association, ExtensionIdentifier=first['Arn'], ResourceIdentifier=app_arn(app))
    association = api.create_extension_association(ExtensionIdentifier=first['Id'], ExtensionVersionNumber=1,
        ResourceIdentifier=app_arn(app), Parameters={'channel': 'one'}, Tags={'owner': 'local'})
    assert association['ExtensionVersionNumber'] == 1
    api.update_extension_association(ExtensionAssociationId=association['Id'], Parameters={'channel': 'two'})
    assert api.get_extension_association(ExtensionAssociationId=association['Id'])['Parameters'] == {'channel': 'two'}
    error('ConflictException', api.delete_extension, ExtensionIdentifier=first['Id'], VersionNumber=1)
    api.update_extension(ExtensionIdentifier=first['Id'], VersionNumber=1, Description='updated')
    assert api.get_extension(ExtensionIdentifier=first['Arn'])['Description'] == 'updated'
    assert api.list_extensions(Name='notify')['Items'][0]['VersionNumber'] == 2
    assert len(api.list_extension_associations(ExtensionIdentifier=first['Id'], ExtensionVersionNumber=1)['Items']) == 1
    assert api.list_extension_associations(ExtensionIdentifier=first['Id'], ExtensionVersionNumber=2)['Items'] == []
    api.tag_resource(ResourceArn=first['Arn'], Tags={'extra': 'tag'})
    api.untag_resource(ResourceArn=first['Arn'], TagKeys=['version'])
    assert api.list_tags_for_resource(ResourceArn=first['Arn'])['Tags'] == {'extra': 'tag'}
    assert api.list_tags_for_resource(ResourceArn=second['Arn'])['Tags'] == {}
    assert api.list_tags_for_resource(ResourceArn=association['Arn'])['Tags'] == {'owner': 'local'}
    process.terminate(); process.wait(timeout=10)
    emulator()
    assert api.get_extension_association(ExtensionAssociationId=association['Id'])['ExtensionVersionNumber'] == 1
    api.delete_extension_association(ExtensionAssociationId=association['Id'])
    api.delete_extension(ExtensionIdentifier=second['Arn'])
    third = api.create_extension(Name='notify', LatestVersionNumber=1, Actions=actions(target))
    assert third['VersionNumber'] == 3
    api.delete_extension(ExtensionIdentifier=first['Arn'])
    api.delete_extension(ExtensionIdentifier=third['Arn'])
    assert api.list_extensions()['Items'] == []


@pytest.mark.parametrize('destination', ['sqs', 'sns', 'events'])
def test_deployment_notifications_reach_queue(stack, destination):
    _, api, service, _ = stack
    app, env, profile, strategy = resources(api)
    upload(api, app, profile)
    sqs = service('sqs')
    url = sqs.create_queue(QueueName='notifications')['QueueUrl']
    queue = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    target = queue
    if destination == 'sns':
        sns = service('sns')
        target = sns.create_topic(Name='notifications')['TopicArn']
        sns.subscribe(TopicArn=target, Protocol='sqs', Endpoint=queue)
    elif destination == 'events':
        events = service('events')
        events.put_rule(Name='appconfig', EventPattern=json.dumps({'source': ['aws.appconfig']}))
        events.put_targets(Rule='appconfig', Targets=[{'Id': 'queue', 'Arn': queue}])
        target = 'arn:aws:events:us-east-1:000000000000:event-bus/default'
    ext = api.create_extension(Name='notify', Actions=actions(target, 'ON_DEPLOYMENT_START', 'ON_DEPLOYMENT_STEP', 'ON_DEPLOYMENT_COMPLETE', 'ON_DEPLOYMENT_ROLLED_BACK'))
    association = api.create_extension_association(ExtensionIdentifier=ext['Id'], ResourceIdentifier=app_arn(app))
    deployment = deploy(api, app, env, profile, strategy, 1)
    api.stop_deployment(ApplicationId=app, EnvironmentId=env, DeploymentNumber=deployment['DeploymentNumber'], AllowRevert=True)
    messages = []
    deadline = time.monotonic() + 10
    while len(messages) < 4 and time.monotonic() < deadline:
        messages.extend(sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10, WaitTimeSeconds=1).get('Messages', []))
    assert len(messages) == 4
    details = []
    for message in messages:
        body = json.loads(message['Body'])
        if destination == 'sns': body = json.loads(body['Message'])
        if destination == 'events':
            assert body['source'] == 'aws.appconfig'
            assert body['resources'] == [association['Arn']]
            body = body['detail']
        assert body['Application']['Id'] == app
        assert body['ConfigurationProfile']['Id'] == profile
        assert 'Content' not in body
        details.append(body['Type'])
    assert sorted(details) == sorted(['OnDeploymentStart', 'OnDeploymentStep', 'OnDeploymentComplete', 'OnDeploymentRolledBack'])


def test_baking_completion_delivered_once(stack):
    _, api, service, database = stack
    app, env, profile, strategy = resources(api, bake=1)
    upload(api, app, profile)
    sqs = service('sqs'); url = sqs.create_queue(QueueName='baking')['QueueUrl']
    target = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    extension = api.create_extension(Name='baking', Actions=actions(target, 'ON_DEPLOYMENT_BAKING', 'ON_DEPLOYMENT_COMPLETE'))
    api.create_extension_association(ExtensionIdentifier=extension['Id'], ResourceIdentifier=app_arn(app))
    assert deploy(api, app, env, profile, strategy, 1)['State'] == 'BAKING'
    with sqlite3.connect(database) as db:
        db.execute("UPDATE appconfig_deployments SET document=json_set(document,'$.StartedAt','2020-01-01T00:00:00Z')")
    messages = []
    deadline = time.monotonic() + 10
    while len(messages) < 2 and time.monotonic() < deadline:
        messages.extend(sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10, WaitTimeSeconds=1).get('Messages', []))
    for _ in range(2):
        assert api.list_deployments(ApplicationId=app, EnvironmentId=env)['Items'][0]['State'] == 'COMPLETE'
    assert sqs.receive_message(QueueUrl=url).get('Messages', []) == []
    assert sorted(json.loads(m['Body'])['Type'] for m in messages) == ['OnDeploymentBaking', 'OnDeploymentComplete']


@pytest.mark.parametrize('point,target,hosted', [
    ('PRE_CREATE_HOSTED_CONFIGURATION_VERSION', 'lambda:function:transform', True),
    ('PRE_START_DEPLOYMENT', 'lambda:function:validate', False),
    ('AT_DEPLOYMENT_TICK', 'lambda:function:tick', False),
    ('ON_DEPLOYMENT_COMPLETE', 'lambda:function:notify', False),
    ('ON_DEPLOYMENT_COMPLETE', 'events:event-bus/custom', False),
])
def test_unsupported_execution_is_explicit_and_atomic(stack, point, target, hosted):
    _, api, _, _ = stack
    app, env, profile, strategy = resources(api)
    upload(api, app, profile)
    service, resource = target.split(':', 1)
    ext = api.create_extension(Name='unsupported', Actions=actions(f'arn:aws:{service}:us-east-1:000000000000:{resource}', point))
    api.create_extension_association(ExtensionIdentifier=ext['Id'], ResourceIdentifier=app_arn(app))
    call = (lambda: upload(api, app, profile)) if hosted else (lambda: deploy(api, app, env, profile, strategy, 1))
    error('NotImplemented', call)
    assert len(api.list_hosted_configuration_versions(ApplicationId=app, ConfigurationProfileId=profile)['Items']) == 1
    assert api.list_deployments(ApplicationId=app, EnvironmentId=env)['Items'] == []


def test_missing_async_target_does_not_fail_deployment(stack):
    _, api, _, _ = stack
    app, env, profile, strategy = resources(api)
    upload(api, app, profile)
    ext = api.create_extension(Name='missing', Actions=actions('arn:aws:sqs:us-east-1:000000000000:missing'))
    api.create_extension_association(ExtensionIdentifier=ext['Id'], ResourceIdentifier=app_arn(app))
    assert deploy(api, app, env, profile, strategy, 1)['State'] == 'COMPLETE'


def test_validation_scope_pagination_and_target_cascade(stack):
    _, api, _, _ = stack
    app, env, profile, strategy = resources(api)
    target = 'arn:aws:sqs:us-east-1:000000000000:queue'
    for name, changes in [
        ('bad/name', {}),
        ('invalid-point', {'Actions': actions(target, 'INVALID')}),
        ('invalid-uri', {'Actions': actions('https://example.invalid/')}),
        ('dynamic-required', {'Parameters': {'value': {'Dynamic': True, 'Required': True}}}),
    ]:
        request = {'Name': name, 'Actions': actions(target), **changes}
        error('BadRequestException', api.create_extension, **request)
    first = api.create_extension(Name='first', Actions=actions(target), Parameters={'value': {'Required': True}, 'dynamic': {'Dynamic': True}})
    second = api.create_extension(Name='second', Actions=actions(target))
    page = api.list_extensions(MaxResults=1)
    following = api.list_extensions(MaxResults=1, NextToken=page['NextToken'])
    assert {page['Items'][0]['Id'], following['Items'][0]['Id']} == {first['Id'], second['Id']}
    error('BadRequestException', api.list_extensions, Name='first', NextToken=page['NextToken'])
    other = client(api.meta.endpoint_url, account='111111111111')
    assert other.list_extensions()['Items'] == []
    error('ResourceNotFoundException', other.get_extension, ExtensionIdentifier=first['Arn'])
    for parameters in [{}, {'other': 'unknown'}, {'value': 'present', 'dynamic': 'wrong'}]:
        error('BadRequestException', api.create_extension_association, ExtensionIdentifier=first['Id'], ResourceIdentifier=app_arn(app), Parameters=parameters)
    error('ResourceNotFoundException', api.create_extension_association, ExtensionIdentifier=first['Id'], ResourceIdentifier=app_arn('missing'), Parameters={'value': 'valid'})
    association = api.create_extension_association(ExtensionIdentifier=first['Id'], ResourceIdentifier=app_arn(app) + f'/configurationprofile/{profile}', Parameters={'value': 'valid'})
    error('BadRequestException', api.update_extension, ExtensionIdentifier=first['Id'], Parameters={'other': {'Required': True}})
    assert api.get_extension(ExtensionIdentifier=first['Id'])['Parameters']['value']['Required']
    api.delete_configuration_profile(ApplicationId=app, ConfigurationProfileId=profile)
    assert api.list_extension_associations()['Items'] == []
    api.delete_extension(ExtensionIdentifier=first['Id'])
