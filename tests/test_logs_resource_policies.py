"""Persistent AWS Logs resource policies, including optimistic concurrency."""
import concurrent.futures
import json
import sqlite3
import time

import pytest
import requests
from botocore.exceptions import ClientError

from test_logs import client
from test_logs_cli import cli


def policy(sid='Delivery'):
    return json.dumps({'Version': '2012-10-17', 'Statement': [{
        'Sid': sid, 'Effect': 'Allow', 'Principal': {'Service': 'route53.amazonaws.com'},
        'Action': ['logs:CreateLogStream', 'logs:PutLogEvents'],
        'Resource': 'arn:aws:logs:us-east-1:000000000000:log-group:/local/*:*',
        'Condition': {'StringEquals': {'aws:SourceAccount': '000000000000'}}}]}, indent=2)


def group(api, name='app'):
    api.create_log_group(logGroupName=name)
    return api.describe_log_groups(logGroupNamePrefix=name)['logGroups'][0]['logGroupArn']


def test_account_lifecycle_scopes_cli_and_restart(emulator):
    process, endpoint, _ = emulator(); api = client(endpoint)
    before = int(time.time()*1000)
    result = json.loads(cli(endpoint, 'logs', 'put-resource-policy', '--policy-name', 'delivery', '--policy-document', policy()))
    saved = result['resourcePolicy']
    assert saved['policyDocument'] == policy() and saved['policyName'] == 'delivery'
    assert saved['policyScope'] == 'ACCOUNT' and before <= saved['lastUpdatedTime'] <= int(time.time()*1000)
    assert 'revisionId' not in saved and 'resourceArn' not in saved and 'revisionId' not in result
    for other in [client(endpoint, account='111111111111'), client(endpoint, region='eu-west-1')]:
        assert other.describe_resource_policies()['resourcePolicies'] == []
        with pytest.raises(ClientError, match='ResourceNotFoundException'):
            other.delete_resource_policy(policyName='delivery')
        other.put_resource_policy(policyName='delivery', policyDocument=policy('Other'))
    updated = api.put_resource_policy(policyName='delivery', policyDocument=policy('Updated'))['resourcePolicy']
    assert updated['policyDocument'] == policy('Updated')
    assert api.describe_resource_policies(policyScope='RESOURCE')['resourcePolicies'] == []
    process.kill(); process.wait(timeout=10); emulator()
    assert api.describe_resource_policies()['resourcePolicies'] == [updated]
    cli(endpoint, 'logs', 'delete-resource-policy', '--policy-name', 'delivery')
    assert json.loads(cli(endpoint, 'logs', 'describe-resource-policies'))['resourcePolicies'] == []
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        api.delete_resource_policy(policyName='delivery')


def test_resource_revisions_group_lifecycle_and_restart(emulator):
    process, endpoint, _ = emulator(); api = client(endpoint); arn = group(api)
    first = api.put_resource_policy(resourceArn=arn+':*', policyName='one', policyDocument=policy())
    doc = first['resourcePolicy']; revision = first['revisionId']
    assert doc['resourceArn'] == arn and doc['policyScope'] == 'RESOURCE' and doc['revisionId'] == revision
    assert api.describe_resource_policies()['resourcePolicies'] == []
    assert api.describe_resource_policies(resourceArn=arn)['resourcePolicies'] == []
    assert api.describe_resource_policies(policyScope='RESOURCE', resourceArn=arn+':*')['resourcePolicies'] == [doc]
    assert api.describe_resource_policies(policyScope='RESOURCE', resourceArn=arn+'missing')['resourcePolicies'] == []
    for operation in [lambda: api.put_resource_policy(resourceArn=arn, policyDocument=policy()),
                      lambda: api.delete_resource_policy(resourceArn=arn)]:
        with pytest.raises(ClientError, match='InvalidParameterException'): operation()
    for unknown in ['not-issued', revision.rsplit('/',1)[0]+'/999999', revision.rsplit('/',1)[0]+'/01']:
        for operation in [lambda: api.put_resource_policy(resourceArn=arn, policyDocument=policy(), expectedRevisionId=unknown),
                          lambda: api.delete_resource_policy(resourceArn=arn, expectedRevisionId=unknown)]:
            with pytest.raises(ClientError, match='InvalidParameterException'): operation()
    second = api.put_resource_policy(resourceArn=arn, policyName='two', policyDocument=policy('New'), expectedRevisionId=revision)
    assert second['revisionId'] != revision
    for operation in [lambda: api.put_resource_policy(resourceArn=arn, policyDocument=policy(), expectedRevisionId=revision),
                      lambda: api.delete_resource_policy(resourceArn=arn, expectedRevisionId=revision)]:
        with pytest.raises(ClientError, match='OperationAbortedException'): operation()
    process.kill(); process.wait(timeout=10); emulator()
    assert api.describe_resource_policies(policyScope='RESOURCE')['resourcePolicies'] == [second['resourcePolicy']]
    with pytest.raises(ClientError, match='OperationAbortedException'):
        api.delete_resource_policy(resourceArn=arn, expectedRevisionId=revision)
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        api.delete_resource_policy(resourceArn=arn, policyName='one', expectedRevisionId=second['revisionId'])
    api.delete_resource_policy(resourceArn=arn, policyName='two', expectedRevisionId=second['revisionId'])
    recreated = api.put_resource_policy(resourceArn=arn, policyDocument=policy())
    assert 'policyName' not in recreated['resourcePolicy'] and recreated['revisionId'] != second['revisionId']
    with pytest.raises(ClientError, match='OperationAbortedException'):
        api.delete_resource_policy(resourceArn=arn, expectedRevisionId=second['revisionId'])
    api.put_resource_policy(policyName='app', policyDocument=policy())
    api.delete_log_group(logGroupName='app')
    assert api.describe_resource_policies(policyScope='RESOURCE')['resourcePolicies'] == []
    assert len(api.describe_resource_policies()['resourcePolicies']) == 1
    group(api)
    with pytest.raises(ClientError, match='InvalidParameterException'):
        api.put_resource_policy(resourceArn=arn, policyDocument=policy(), expectedRevisionId=recreated['revisionId'])
    assert api.put_resource_policy(resourceArn=arn, policyDocument=policy())['revisionId'] != recreated['revisionId']


def test_resource_scope_isolation_and_arn_validation(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint); arn = group(api)
    for other in [client(endpoint, account='111111111111'), client(endpoint, region='eu-west-1'),
                  client(endpoint, region='cn-north-1'), client(endpoint, region='us-gov-west-1')]:
        other_arn = group(other)
        other.put_resource_policy(resourceArn=other_arn, policyDocument=policy())
        assert other.describe_resource_policies(policyScope='RESOURCE', resourceArn=arn)['resourcePolicies'] == []
        for operation in [lambda: other.put_resource_policy(resourceArn=arn, policyDocument=policy()),
                          lambda: other.delete_resource_policy(resourceArn=arn, expectedRevisionId='x')]:
            with pytest.raises(ClientError, match='ResourceNotFoundException'): operation()
    for value in ['app', '', arn+':stream', arn.replace(':logs:', ':s3:'), arn.replace(':log-group:', ':log-stream:')]:
        for operation in [lambda: api.put_resource_policy(resourceArn=value, policyDocument=policy()),
                          lambda: api.delete_resource_policy(resourceArn=value, expectedRevisionId='x'),
                          lambda: api.describe_resource_policies(resourceArn=value)]:
            with pytest.raises(ClientError, match='InvalidParameterException'): operation()
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        api.put_resource_policy(resourceArn=arn+'missing', policyDocument=policy())


def test_limits_account_overwrite_and_stable_pages(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    for i in range(10): api.put_resource_policy(policyName=f'policy-{i}', policyDocument=policy())
    with pytest.raises(ClientError, match='LimitExceededException'):
        api.put_resource_policy(policyName='overflow', policyDocument=policy())
    api.put_resource_policy(policyName='policy-0', policyDocument=policy('Updated'))
    arn = group(api)
    api.put_resource_policy(resourceArn=arn, policyDocument=policy())
    first = api.describe_resource_policies(limit=2); token = first['nextToken']
    assert [p['policyName'] for p in first['resourcePolicies']] == ['policy-0', 'policy-1']
    api.delete_resource_policy(policyName='policy-0'); api.delete_resource_policy(policyName='policy-1')
    api.put_resource_policy(policyName='before', policyDocument=policy())
    rest = api.describe_resource_policies(nextToken=token, limit=50)
    assert [p['policyName'] for p in rest['resourcePolicies']] == [f'policy-{i}' for i in range(2,10)]
    assert 'nextToken' not in rest
    for other in [client(endpoint, account='111111111111'), client(endpoint, region='eu-west-1')]:
        with pytest.raises(ClientError, match='InvalidParameterException'):
            other.describe_resource_policies(nextToken=token)
    for options in [{'policyScope':'RESOURCE'}, {'resourceArn':arn}, {'policyScope':'bad'}, {'limit':0}, {'limit':51}]:
        with pytest.raises(ClientError, match='InvalidParameterException'):
            api.describe_resource_policies(nextToken=token, **options)


@pytest.mark.parametrize('document', ['', 'no json', 'null', '[]', '"text"', '{"Sid":"'+'x'*51200+'"}'])
def test_invalid_documents_preserve_previous_policy(emulator, document):
    _, endpoint, _ = emulator(); api = client(endpoint)
    saved = api.put_resource_policy(policyName='app', policyDocument=policy())['resourcePolicy']
    with pytest.raises(ClientError, match='InvalidParameterException'):
        api.put_resource_policy(policyName='app', policyDocument=document)
    assert api.describe_resource_policies()['resourcePolicies'] == [saved]


def test_json_nulls_lengths_and_invalid_fields(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint); arn = group(api)
    def raw(action, body):
        return requests.post(endpoint, headers={'x-amz-target':'Logs_20140328.'+action}, json=body, timeout=10)
    assert raw('PutResourcePolicy', {'resourceArn':arn, 'expectedRevisionId':None, 'policyName':None, 'policyDocument':'{}'}).status_code == 200
    document = '{"Sid":"'+'界'*(51200-10)+'"}'
    assert len(document) == 51200
    assert api.put_resource_policy(policyName='boundary', policyDocument=document)['resourcePolicy']['policyDocument'] == document
    for fields in [{}, {'policyName':None}, {'policyName':''}, {'policyName':' '}, {'policyName':4},
                   {'policyName':'app', 'expectedRevisionId':'x'}, {'policyName':'app','resourceArn':3}]:
        response = raw('PutResourcePolicy', {'policyDocument':policy(), **fields})
        assert response.status_code == 400 and 'InvalidParameterException' in response.text, response.text
    for fields in [{'policyName':'app', 'policyDocument':None}, {'policyName':'app', 'policyDocument':{}},
                   {'resourceArn':arn, 'policyDocument':'{}', 'expectedRevisionId':''}]:
        response = raw('PutResourcePolicy', fields)
        assert response.status_code == 400 and 'InvalidParameterException' in response.text, response.text


def test_concurrent_revisions_and_account_quota(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint); arn = group(api)
    revision = api.put_resource_policy(resourceArn=arn, policyDocument=policy())['revisionId']
    def update(index):
        try:
            return api.put_resource_policy(resourceArn=arn, expectedRevisionId=revision, policyDocument=policy(str(index)))['revisionId']
        except ClientError as error: return error.response['Error']['Code']
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool: results = list(pool.map(update, range(8)))
    assert results.count('OperationAbortedException') == 7
    assert api.describe_resource_policies(policyScope='RESOURCE')['resourcePolicies'][0]['revisionId'] in results
    for i in range(9): api.put_resource_policy(policyName=str(i), policyDocument=policy())
    def create(index):
        try:
            api.put_resource_policy(policyName='new-'+str(index), policyDocument=policy())
            return 'created'
        except ClientError as error: return error.response['Error']['Code']
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool: results = list(pool.map(create, range(8)))
    assert results.count('created') == 1 and results.count('LimitExceededException') == 7


def test_write_failure_preserves_revision_and_delete_failure_preserves_policy(emulator):
    _, endpoint, database = emulator(); api = client(endpoint); arn = group(api)
    saved = api.put_resource_policy(resourceArn=arn, policyDocument=policy())
    with sqlite3.connect(database) as db:
        issued = db.execute('SELECT * FROM logs_resource_policy_revisions').fetchall()
    for operation, call in [('UPDATE', lambda: api.put_resource_policy(resourceArn=arn, expectedRevisionId=saved['revisionId'], policyDocument=policy('Updated'))),
                            ('DELETE', lambda: api.delete_resource_policy(resourceArn=arn, expectedRevisionId=saved['revisionId']))]:
        with sqlite3.connect(database) as db:
            db.execute(f"CREATE TRIGGER reject_policy BEFORE {operation} ON logs_resource_policies BEGIN SELECT RAISE(ABORT,'injected policy failure'); END")
        with pytest.raises(ClientError): call()
        assert api.describe_resource_policies(policyScope='RESOURCE')['resourcePolicies'] == [saved['resourcePolicy']]
        with sqlite3.connect(database) as db:
            assert db.execute('SELECT * FROM logs_resource_policy_revisions').fetchall() == issued
            db.execute('DROP TRIGGER reject_policy')
    api.delete_resource_policy(resourceArn=arn, expectedRevisionId=saved['revisionId'])


def test_resource_pagination_and_expired_tokens(emulator):
    import base64
    _, endpoint, _ = emulator(); api = client(endpoint)
    for name in ['a', 'b', 'c']:
        api.put_resource_policy(resourceArn=group(api, name), policyDocument=policy())
    first = api.describe_resource_policies(policyScope='RESOURCE', limit=1)
    token = first['nextToken']
    api.delete_log_group(logGroupName='a')
    rest = api.describe_resource_policies(policyScope='RESOURCE', nextToken=token, limit=2)
    assert [p['resourceArn'].rsplit(':',1)[-1] for p in rest['resourcePolicies']] == ['b','c']
    decoded = json.loads(base64.urlsafe_b64decode(token+'='*(-len(token)%4)))
    decoded['expires'] = 0
    expired = base64.urlsafe_b64encode(json.dumps(decoded).encode()).decode().rstrip('=')
    for invalid in [expired, 'not-a-token']:
        with pytest.raises(ClientError, match='InvalidParameterException'):
            api.describe_resource_policies(policyScope='RESOURCE', nextToken=invalid)


def test_upgrade_and_service_removal_preserve_groups_events_and_policies(emulator):
    import os
    legacy = os.environ.get('AWS_MOCK_LEGACY_LOGS_BINARY')
    without = os.environ.get('AWS_MOCK_WITHOUT_LOGS_BINARY')
    if not legacy or not without:
        pytest.skip('Requires a pre-policy Logs executable and a build without Logs')
    process, endpoint, _ = emulator(executable=legacy); api = client(endpoint)
    group(api)
    api.create_log_stream(logGroupName='app', logStreamName='app')
    api.put_log_events(logGroupName='app', logStreamName='app', logEvents=[{'timestamp':int(time.time()*1000), 'message':'before upgrade'}])
    process.kill(); process.wait(timeout=10); process, _, _ = emulator()
    assert api.describe_resource_policies()['resourcePolicies'] == []
    arn = api.describe_log_groups()['logGroups'][0]['logGroupArn']
    resource = api.put_resource_policy(resourceArn=arn, policyDocument=policy())['resourcePolicy']
    account = api.put_resource_policy(policyName='delivery', policyDocument=policy())['resourcePolicy']
    process.kill(); process.wait(timeout=10); process, _, _ = emulator(executable=without)
    assert 'logs' not in requests.get(endpoint+'/health', timeout=5).json()['services']
    process.kill(); process.wait(timeout=10); emulator()
    assert api.describe_resource_policies()['resourcePolicies'] == [account]
    assert api.describe_resource_policies(policyScope='RESOURCE')['resourcePolicies'] == [resource]
    assert api.get_log_events(logGroupName='app',logStreamName='app')['events'][0]['message'] == 'before upgrade'
    api.delete_resource_policy(resourceArn=arn, expectedRevisionId=resource['revisionId'])
