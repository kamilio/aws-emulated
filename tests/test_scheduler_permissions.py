"""Execution-role permissions apply to Scheduler targets and dead-letter queues."""
import json
from datetime import datetime, timedelta, timezone

import pytest

from test_discovered_credentials import api, ACCOUNT
from test_discovered_logs import services, until
from test_scheduler import execute, records
from test_scheduler_role_trust import stack
from test_sns import messages, queue


def policy(s, statements):
    s['iam'].put_role_policy(RoleName='scheduler', PolicyName='targets', PolicyDocument=json.dumps({'Version': '2012-10-17', 'Statement': statements}))


@pytest.fixture(params=['sqs', 'sns'])
def target(stack, request):
    s = stack
    arn = s['schedule']['Target']['Arn']
    if request.param == 'sns':
        sns = api('sns', s['endpoints']['sns'])
        arn = sns.create_topic(Name='scheduled')['TopicArn']
        sns.subscribe(TopicArn=arn, Protocol='sqs', Endpoint=s['schedule']['Target']['Arn'])
        s['schedule']['Target']['Arn'] = arn
        sns.set_topic_attributes(TopicArn=arn, AttributeName='Policy', AttributeValue=json.dumps({'Version': '2012-10-17', 'Statement': []}))
    s.update(arn=arn, kind=request.param, action='sqs:SendMessage' if request.param == 'sqs' else 'sns:Publish')
    return s


def resource_policy(s, statements):
    raw = json.dumps({'Version': '2012-10-17', 'Statement': statements})
    if s['kind'] == 'sqs': s['sqs'].set_queue_attributes(QueueUrl=s['url'], Attributes={'Policy': raw})
    else: api('sns', s['endpoints']['sns']).set_topic_attributes(TopicArn=s['arn'], AttributeName='Policy', AttributeValue=raw)


def pending(s):
    s['scheduler'].create_schedule(**dict(s['schedule'], StartDate=datetime.now(timezone.utc) + timedelta(hours=1)))


def denied(s, error=None):
    execute(s['database'], 'UPDATE scheduler_schedules SET due=0')
    rows = until(lambda: records(s['database'], "SELECT last_error FROM scheduler_deliveries WHERE attempts>0 AND (last_error LIKE '%AccessDenied%' OR last_error LIKE '%AuthorizationError%')"))
    if error: assert error in rows[0][0]
    assert messages(s['sqs'], s['url'], wait=1) == []


def recover(s):
    execute(s['database'], 'UPDATE scheduler_deliveries SET available=0')
    assert len(messages(s['sqs'], s['url'], wait=3)) == 1


@pytest.mark.parametrize('change', ['deny', 'missing', 'wrong_resource'])
def test_target_requires_current_execution_role_permission(target, change):
    s = target
    pending(s)
    if change == 'missing': s['iam'].delete_role_policy(RoleName='scheduler', PolicyName='targets')
    else: policy(s, [{'Effect': 'Deny' if change == 'deny' else 'Allow', 'Action': s['action'], 'Resource': s['arn'] if change == 'deny' else s['arn'] + '-other'}])
    denied(s)
    policy(s, [{'Effect': 'Allow', 'Action': s['action'], 'Resource': s['arn']}])
    recover(s)


def test_current_boundary_default_version_controls_delivery(target):
    s = target
    policy(s, [{'Effect': 'Allow', 'Action': s['action'], 'Resource': s['arn']}])
    boundary = s['iam'].create_policy(PolicyName='boundary', PolicyDocument=json.dumps({'Version': '2012-10-17', 'Statement': [{'Effect': 'Deny', 'Action': s['action'], 'Resource': '*'}]}))['Policy']['Arn']
    s['iam'].put_role_permissions_boundary(RoleName='scheduler', PermissionsBoundary=boundary)
    pending(s)
    denied(s)
    s['iam'].create_policy_version(PolicyArn=boundary, SetAsDefault=True, PolicyDocument=json.dumps({'Version': '2012-10-17', 'Statement': [{'Effect': 'Allow', 'Action': s['action'], 'Resource': s['arn']}]}))
    recover(s)


def test_resource_policy_uses_role_principal_and_current_tags(target):
    s = target
    role = s['schedule']['Target']['RoleArn']
    policy(s, [{'Effect': 'Allow', 'Action': s['action'], 'Resource': s['arn']}])
    resource_policy(s, [{'Effect': 'Deny', 'Principal': {'AWS': role}, 'Action': s['action'], 'Resource': s['arn']}])
    pending(s)
    denied(s)
    s['iam'].delete_role_policy(RoleName='scheduler', PolicyName='targets')
    resource_policy(s, [{'Effect': 'Allow', 'Principal': {'AWS': role}, 'Action': s['action'], 'Resource': s['arn'], 'Condition': {'StringEquals': {'aws:PrincipalTag/team': 'backend'}}}])
    s['iam'].tag_role(RoleName='scheduler', Tags=[{'Key': 'team', 'Value': 'backend'}])
    recover(s)
    s['schedule']['Name'] = 'without-tag'
    pending(s)
    s['iam'].untag_role(RoleName='scheduler', TagKeys=['team'])
    denied(s)


def test_dead_letter_requires_its_own_permission_and_does_not_reinvoke_target(target):
    s = target
    dead, arn = queue(s['sqs'], 'dead')
    s['schedule']['Target'].update(DeadLetterConfig={'Arn': arn}, RetryPolicy={'MaximumRetryAttempts': 0})
    policy(s, [{'Effect': 'Allow', 'Action': s['action'], 'Resource': s['arn']}])
    resource_policy(s, [{'Effect': 'Deny', 'Principal': '*', 'Action': s['action'], 'Resource': s['arn']}])
    pending(s)
    execute(s['database'], 'UPDATE scheduler_schedules SET due=0')
    until(lambda: records(s['database'], "SELECT terminal FROM scheduler_deliveries WHERE terminal IS NOT NULL AND last_error LIKE '%AccessDenied%';"))
    assert messages(s['sqs'], dead, wait=1) == []
    policy(s, [{'Effect': 'Allow', 'Action': 'sqs:SendMessage', 'Resource': arn}])
    execute(s['database'], 'UPDATE scheduler_deliveries SET available=0')
    message = messages(s['sqs'], dead, wait=3)[0]
    assert message['MessageAttributes']['ERROR_CODE']['StringValue'] in ['AccessDenied', 'AuthorizationError']
    assert messages(s['sqs'], s['url'], wait=1) == []
    assert records(s['database'], 'SELECT id FROM scheduler_deliveries') == []


def test_encrypted_queue_uses_execution_role_kms_permissions_and_cache(stack):
    s = stack
    kms = api('kms', s['endpoints']['kms'])
    key = kms.create_key()['KeyMetadata']['Arn']
    s['sqs'].set_queue_attributes(QueueUrl=s['url'], Attributes={'KmsMasterKeyId': key})
    send = {'Effect': 'Allow', 'Action': 'sqs:SendMessage', 'Resource': s['schedule']['Target']['Arn']}
    policy(s, [send])
    pending(s)
    denied(s, 'KmsAccessDenied')
    policy(s, [send, {'Effect': 'Allow', 'Action': ['kms:GenerateDataKey', 'kms:Decrypt'], 'Resource': key}])
    recover(s)
    # A warm producer can reuse its data key, but never a revoked SQS grant.
    policy(s, [send])
    s['scheduler'].create_schedule(**dict(s['schedule'], Name='cached'))
    assert len(messages(s['sqs'], s['url'], wait=3)) == 1
    s['schedule']['Name'] = 'revoked'
    pending(s)
    policy(s, [{'Effect': 'Deny', 'Action': 'sqs:SendMessage', 'Resource': '*'}])
    denied(s, 'AccessDenied')


@pytest.mark.parametrize('caller', ['user', 'root_session'])
def test_issued_credentials_cannot_impersonate_scheduler(target, caller):
    import requests
    from botocore.auth import SigV4Auth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials
    s = target
    if caller == 'user':
        s['iam'].create_user(UserName='caller')
        key = s['iam'].create_access_key(UserName='caller')['AccessKey']
    else: key = api('sts', s['endpoints']['sts']).get_session_token()['Credentials']
    input = {'RoleArn': s['schedule']['Target']['RoleArn'], 'Service': 'scheduler', 'SourceArn': s['trust']['Statement'][0]['Condition']['ArnEquals']['aws:SourceArn']}
    if s['kind'] == 'sqs':
        input.update(QueueArn=s['arn'], MessageBody='forged')
        action = 'AwsEmulatedSqs.SendServiceMessage'
    else:
        input.update(TopicArn=s['arn'], Message='forged', ChainDepth=0)
        action = 'AwsEmulatedSns.PublishServiceEvent'
    request = AWSRequest(method='POST', url=s['endpoints'][s['kind']], data=json.dumps(input), headers={'X-Amz-Target': action, 'Content-Type': 'application/x-amz-json-1.0'})
    SigV4Auth(Credentials(key['AccessKeyId'], key['SecretAccessKey'], key.get('SessionToken')), s['kind'], 'us-east-1').add_auth(request)
    response = requests.post(request.url, data=request.data, headers=dict(request.headers), timeout=10)
    assert response.status_code == 403, response.text
    assert messages(s['sqs'], s['url'], wait=1) == []


@pytest.mark.parametrize('kind', ['sqs', 'sns'])
def test_destination_does_not_bypass_malformed_sts_discovery(emulator, tmp_path, kind):
    import requests
    from test_scheduler import execution_role
    discovery = tmp_path / 'endpoints.json'
    discovery.write_text(json.dumps({'services': {'sts': 'http://127.0.0.1:1/invalid-path'}}))
    _, endpoint, _ = emulator('--service-endpoints', str(discovery))
    role = execution_role(endpoint, account=ACCOUNT)
    sqs = api('sqs', endpoint)
    url, arn = queue(sqs, 'blocked')
    input = {'RoleArn': role, 'Service': 'scheduler', 'SourceArn': f'arn:aws:scheduler:us-east-1:{ACCOUNT}:schedule-group/default'}
    if kind == 'sns':
        sns = api('sns', endpoint)
        topic = sns.create_topic(Name='blocked')['TopicArn']
        sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=arn)
        input.update(TopicArn=topic, Message='message', ChainDepth=0)
        action = 'AwsEmulatedSns.PublishServiceEvent'
    else:
        input.update(QueueArn=arn, MessageBody='message')
        action = 'AwsEmulatedSqs.SendServiceMessage'
    headers = {'X-Amz-Target': action, 'Authorization': f'AWS4-HMAC-SHA256 Credential={ACCOUNT}/19700101/us-east-1/{kind}/aws4_request, SignedHeaders=host, Signature=local'}
    response = requests.post(endpoint, json=input, headers=headers, timeout=10)
    assert response.status_code == 500 and 'loopback HTTP origin' in response.text, response.text
    assert messages(sqs, url, wait=1) == []
    discovery.write_text(json.dumps({'services': {'sts': endpoint}}))
    response = requests.post(endpoint, json=input, headers=headers, timeout=10)
    assert response.status_code == 200, response.text
    assert len(messages(sqs, url, wait=3)) == 1
