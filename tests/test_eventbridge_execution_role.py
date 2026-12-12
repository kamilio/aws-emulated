"""EventBridge SNS targets support execution roles as well as resource policies.

https://docs.aws.amazon.com/eventbridge/latest/userguide/eb-events-iam-roles.html
"""
import json
import copy
import sqlite3
import time

import pytest

from test_discovered_credentials import api, ACCOUNT
from test_discovered_logs import services, until
from test_sns import queue, messages
from test_sns_service_authorization import policy, grant
from test_service_discovery import publish


@pytest.fixture(params=['combined', 'combined_discovery', 'independent'])
def stack(request, emulator, services, tmp_path):
    kinds = ['iam', 'sts', 'sns', 'sqs', 'events']
    if request.param != 'independent':
        args = ['--service-endpoints', str(tmp_path / 'endpoints.json')] if request.param == 'combined_discovery' else []
        process, endpoint, database = emulator(*args)
        endpoints = dict.fromkeys(kinds, endpoint)
        owners = dict.fromkeys(kinds, (process, endpoint, database))
        if args: publish(tmp_path, endpoints)
    else:
        owners = {kind: services(kind) for kind in kinds}
        endpoints = {kind: owner[1] for kind, owner in owners.items()}
    clients = {kind: api(kind, endpoint) for kind, endpoint in endpoints.items()}
    sns, sqs, events, iam = [clients[kind] for kind in ['sns', 'sqs', 'events', 'iam']]
    topic = sns.create_topic(Name='role-target')['TopicArn']
    url, arn = queue(sqs, 'role-target')
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=arn, Attributes={'RawMessageDelivery': 'true'})
    rule = events.put_rule(Name='source', EventPattern='{"source":["application"]}')['RuleArn']
    trust = {'Version': '2012-10-17', 'Statement': [{'Effect': 'Allow', 'Principal': {'Service': 'events.amazonaws.com'}, 'Action': 'sts:AssumeRole', 'Condition': {'ArnEquals': {'aws:SourceArn': rule}, 'StringEquals': {'aws:SourceAccount': ACCOUNT}}}]}
    role = iam.create_role(RoleName='publisher', AssumeRolePolicyDocument=json.dumps(trust))['Role']['Arn']
    assert events.put_targets(Rule='source', Targets=[{'Id': 'topic', 'Arn': topic, 'RoleArn': role, 'RetryPolicy': {'MaximumRetryAttempts': 0}}])['FailedEntryCount'] == 0
    return dict(**clients, topic=topic, url=url, role=role, rule=rule, trust=trust, owners=owners, mode=request.param)


def permission(s, effect='Allow', resource=None):
    s['iam'].put_role_policy(RoleName='publisher', PolicyName='publish', PolicyDocument=json.dumps({'Version': '2012-10-17', 'Statement': [{'Effect': effect, 'Action': 'sns:Publish', 'Resource': resource or s['topic']}]}))


def send(s):
    assert s['events'].put_events(Entries=[{'Source': 'application', 'DetailType': 'test', 'Detail': '{}'}])['FailedEntryCount'] == 0


def test_role_grant_delivers_without_service_principal_grant(stack):
    s = stack
    permission(s)
    policy(s['sns'], s['topic'])
    send(s)
    assert len(messages(s['sqs'], s['url'], wait=3)) == 1


def test_role_deny_cannot_fall_back_to_service_principal(stack):
    s = stack
    permission(s, 'Deny')
    policy(s['sns'], s['topic'], grant(s['topic'], 'events', s['rule']))
    send(s)
    assert messages(s['sqs'], s['url'], wait=1) == []


@pytest.mark.parametrize('change', ['missing_permission', 'wrong_resource', 'wrong_service', 'wrong_source', 'wrong_account', 'trust_deny', 'deleted_role', 'topic_deny', 'boundary'])
def test_current_trust_and_permissions_control_each_delivery(stack, change):
    s = stack
    permission(s)
    policy(s['sns'], s['topic'])
    send(s)
    assert len(messages(s['sqs'], s['url'], wait=3)) == 1
    if change == 'missing_permission':
        s['iam'].delete_role_policy(RoleName='publisher', PolicyName='publish')
    elif change == 'wrong_resource':
        permission(s, resource=s['topic'] + '-other')
    elif change == 'deleted_role':
        s['iam'].delete_role_policy(RoleName='publisher', PolicyName='publish')
        s['iam'].delete_role(RoleName='publisher')
    elif change == 'topic_deny':
        policy(s['sns'], s['topic'], {'Effect': 'Deny', 'Principal': '*', 'Action': 'sns:Publish', 'Resource': s['topic']})
    elif change == 'boundary':
        boundary = s['iam'].create_policy(PolicyName='boundary', PolicyDocument=json.dumps({'Version': '2012-10-17', 'Statement': [{'Effect': 'Allow', 'Action': 'sns:GetTopicAttributes', 'Resource': '*'}]}))['Policy']['Arn']
        s['iam'].put_role_permissions_boundary(RoleName='publisher', PermissionsBoundary=boundary)
    else:
        trust = copy.deepcopy(s['trust'])
        statement = trust['Statement'][0]
        if change == 'wrong_service': statement['Principal']['Service'] = 'lambda.amazonaws.com'
        if change == 'wrong_source': statement['Condition']['ArnEquals']['aws:SourceArn'] += '-other'
        if change == 'wrong_account': statement['Condition']['StringEquals']['aws:SourceAccount'] = '999900001111'
        if change == 'trust_deny': statement['Effect'] = 'Deny'
        s['iam'].update_assume_role_policy(RoleName='publisher', PolicyDocument=json.dumps(trust))
    url, arn = queue(s['sqs'], 'failed-delivery')
    s['events'].put_targets(Rule='source', Targets=[{'Id': 'topic', 'Arn': s['topic'], 'RoleArn': s['role'], 'DeadLetterConfig': {'Arn': arn}}])
    send(s)
    failed = messages(s['sqs'], url, wait=3)
    assert len(failed) == 1
    attributes = {key: value['StringValue'] for key, value in failed[0]['MessageAttributes'].items()}
    assert attributes['ERROR_CODE'] == ('FAILED_TO_ASSUME_ROLE' if change in ['wrong_service', 'wrong_source', 'wrong_account', 'trust_deny', 'deleted_role'] else 'NO_PERMISSIONS')
    assert attributes['RETRY_ATTEMPTS'] == '0'
    assert messages(s['sqs'], s['url'], wait=1) == []


def test_role_principal_resource_grant_and_tag_conditions(stack):
    s = stack
    s['iam'].tag_role(RoleName='publisher', Tags=[{'Key': 'team', 'Value': 'backend'}])
    policy(s['sns'], s['topic'], {'Effect': 'Allow', 'Principal': {'AWS': s['role']}, 'Action': 'sns:Publish', 'Resource': s['topic'], 'Condition': {'StringEquals': {'aws:PrincipalTag/team': 'backend'}, 'Bool': {'aws:PrincipalIsAWSService': 'false'}}})
    send(s)
    assert len(messages(s['sqs'], s['url'], wait=3)) == 1
    s['iam'].untag_role(RoleName='publisher', TagKeys=['team'])
    send(s)
    assert messages(s['sqs'], s['url'], wait=1) == []


def test_issued_user_cannot_impersonate_the_service(stack):
    from test_dynamodb_authorization import signed
    s = stack
    permission(s)
    s['iam'].create_user(UserName='caller')
    key = s['iam'].create_access_key(UserName='caller')['AccessKey']
    input = {'RoleArn': s['role'], 'Service': 'events', 'SourceArn': s['rule'], 'TopicArn': s['topic'], 'Message': 'forged', 'ChainDepth': 0}
    for service, action in [('sts', 'AwsEmulatedSts.ResolveServiceRole'), ('sns', 'AwsEmulatedSns.PublishServiceEvent')]:
        response = signed({'endpoint': s[service].meta.endpoint_url, 'key': key}, action, input, service)
        assert response.status_code == 403, response.text
    assert messages(s['sqs'], s['url'], wait=1) == []


def test_issued_root_session_cannot_impersonate_the_service(stack):
    import requests
    from botocore.auth import SigV4Auth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials
    s = stack
    permission(s)
    key = s['sts'].get_session_token()['Credentials']
    credentials = Credentials(key['AccessKeyId'], key['SecretAccessKey'], key['SessionToken'])
    input = {'RoleArn': s['role'], 'Service': 'events', 'SourceArn': s['rule'], 'TopicArn': s['topic'], 'Message': 'forged', 'ChainDepth': 0}
    for service, action, body in [('sts', 'AwsEmulatedSts.ResolveServiceRole', input), ('sns', 'AwsEmulatedSns.PublishServiceEvent', input), ('sns', 'AwsEmulatedSns.PublishServiceEvent', {'TopicArn': s['topic'], 'Message': 'forged', 'ChainDepth': 0})]:
        request = AWSRequest(method='POST', url=s[service].meta.endpoint_url, data=json.dumps(body), headers={'X-Amz-Target': action, 'Content-Type': 'application/x-amz-json-1.0'})
        SigV4Auth(credentials, service, 'us-east-1').add_auth(request)
        response = requests.post(request.url, data=request.data, headers=dict(request.headers), timeout=10)
        assert response.status_code == 403, response.text
    assert messages(s['sqs'], s['url'], wait=1) == []


def test_pending_delivery_keeps_role_and_source_after_target_change_and_restart(stack, emulator, services):
    s = stack
    permission(s)
    policy(s['sns'], s['topic'])
    s['events'].put_targets(Rule='source', Targets=[{'Id': 'topic', 'Arn': s['topic'], 'RoleArn': s['role']}])
    events_db, sns_db = [s['owners'][kind][2] for kind in ['events', 'sns']]
    with sqlite3.connect(sns_db) as db:
        db.execute("CREATE TRIGGER fail_publication BEFORE INSERT ON sns_deliveries BEGIN SELECT RAISE(ABORT,'temporary SNS failure'); END")
    send(s)
    def pending():
        with sqlite3.connect(events_db) as db:
            return db.execute('SELECT id FROM eventbridge_deliveries WHERE attempts > 0').fetchone()
    until(pending)
    with sqlite3.connect(events_db) as db:
        db.execute('UPDATE eventbridge_deliveries SET available=?', (time.time() + 60,))
    replacement = s['iam'].create_role(RoleName='replacement', AssumeRolePolicyDocument=json.dumps(s['trust']))['Role']['Arn']
    s['events'].put_targets(Rule='source', Targets=[{'Id': 'topic', 'Arn': s['topic'], 'RoleArn': replacement}])
    s['events'].remove_targets(Rule='source', Ids=['topic'])
    s['events'].delete_rule(Name='source')
    kinds = ['events', 'sns', 'sts', 'iam'] if s['mode'] == 'independent' else ['events']
    for kind in kinds:
        process = s['owners'][kind][0]
        process.kill()
        process.wait(timeout=10)
    with sqlite3.connect(sns_db) as db: db.execute('DROP TRIGGER fail_publication')
    if s['mode'] == 'independent':
        for kind in reversed(kinds): services(kind)
    else: emulator()
    with sqlite3.connect(events_db) as db: db.execute('UPDATE eventbridge_deliveries SET available=0')
    assert len(messages(s['sqs'], s['url'], wait=5)) == 1
    assert messages(s['sqs'], s['url'], wait=1) == []
