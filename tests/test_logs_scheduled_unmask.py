"""Scheduled queries use the execution role's current trust and scoped grants."""
import sqlite3
import time

import pytest

from test_discovered_logs import services, until
from test_iam_authorization import grant, policy
from test_logs import messages, setup
from test_logs_authorization import arn, owners
from test_logs_insights import put, rows
from test_logs_masking import policy as masking_policy
from test_logs_scheduled_delivery import trigger


ACTIONS = ['logs:StartQuery', 'logs:GetQueryResults', 'logs:Unmask']


def trust(service='logs.amazonaws.com'):
    return policy({'Effect': 'Allow', 'Principal': {'Service': service},
                   'Action': 'sts:AssumeRole'})


def prepare(owners, name, prefix=False, unmask=True):
    logs = owners['logs']
    setup(logs, name)
    logs.put_data_protection_policy(logGroupIdentifier=name, policyDocument=masking_policy())
    put(logs, name, ['order ORD-123456'])
    role = owners['iam'].create_role(RoleName=name, AssumeRolePolicyDocument=trust())['Role']['Arn']
    owners['iam'].put_role_policy(RoleName=name, PolicyName='query',
        PolicyDocument=policy(grant(ACTIONS if unmask else ACTIONS[:2], arn(name) + ':*')))
    source = f"source logGroups(namePrefix: ['{name}']) | " if prefix else ''
    return logs.create_scheduled_query(name=name, queryLanguage='CWLI',
        queryString=source + 'fields @message' + (' | unmask' if unmask else ''),
        **({} if prefix else {'logGroupIdentifiers': [name]}),
        scheduleExpression='cron(0 0 1 1 ? 2199)', startTimeOffset=3600,
        executionRoleArn=role)['scheduledQueryArn']


def run(owners, identifier):
    logs = owners['logs']

    def history():
        return logs.get_scheduled_query_history(identifier=identifier, startTime=0,
            endTime=int(time.time() * 1000) + 60000)['triggerHistory']

    previous = {item['queryId'] for item in history()}
    trigger(owners['ldb'])

    def completed():
        return next((item for item in history() if item['queryId'] not in previous
                     and item['executionStatus'] != 'Running'), None)

    return until(completed)


def assert_failed(owners, identifier, result):
    assert result['executionStatus'] == 'Failed', result
    assert result['errorMessage'], result
    with sqlite3.connect(owners['ldb']) as db:
        assert not db.execute('SELECT id FROM logs_queries WHERE id=? OR id NOT IN (SELECT id FROM logs_scheduled_query_history)', (result['queryId'],)).fetchall()
    assert 'ORD-123456' not in result['errorMessage']
    assert owners['logs'].get_scheduled_query(identifier=identifier)['lastExecutionStatus'] == 'Failed'


@pytest.mark.parametrize('missing', ACTIONS + ['trust', 'scope', 'role'])
def test_scheduled_unmask_requires_execution_role_authorization(owners, name, missing):
    identifier = prepare(owners, name)
    iam = owners['iam']
    if missing == 'trust':
        iam.update_assume_role_policy(RoleName=name, PolicyDocument=trust('lambda.amazonaws.com'))
    elif missing == 'role':
        iam.delete_role_policy(RoleName=name, PolicyName='query')
        iam.delete_role(RoleName=name)
    else:
        actions = [action for action in ACTIONS if action != missing]
        resource = arn(name + '-other' if missing == 'scope' else name) + ':*'
        iam.put_role_policy(RoleName=name, PolicyName='query',
                            PolicyDocument=policy(grant(actions, resource)))
    assert_failed(owners, identifier, run(owners, identifier))
    assert messages(owners['logs'].filter_log_events(logGroupName=name)) == ['order **********']


@pytest.mark.parametrize('change', ['grant', 'trust'])
def test_scheduled_unmask_rechecks_execution_role_on_next_trigger(owners, name, change):
    identifier = prepare(owners, name)
    logs, iam = owners['logs'], owners['iam']
    first = run(owners, identifier)
    assert first['executionStatus'] == 'Complete', first
    assert [row['@message'] for row in rows(logs.get_query_results(queryId=first['queryId']))] == ['order ORD-123456']
    assert messages(logs.filter_log_events(logGroupName=name)) == ['order **********']

    if change == 'grant':
        iam.put_role_policy(RoleName=name, PolicyName='query',
            PolicyDocument=policy(grant(ACTIONS[:2], arn(name) + ':*')))
    else:
        iam.update_assume_role_policy(RoleName=name, PolicyDocument=trust('lambda.amazonaws.com'))
    denied = run(owners, identifier)
    assert_failed(owners, identifier, denied)
    assert denied['queryId'] != first['queryId']

    iam.put_role_policy(RoleName=name, PolicyName='query',
        PolicyDocument=policy(grant(ACTIONS, arn(name) + ':*')))
    iam.update_assume_role_policy(RoleName=name, PolicyDocument=trust())
    restored = run(owners, identifier)
    assert restored['executionStatus'] == 'Complete', restored
    assert restored['queryId'] not in [first['queryId'], denied['queryId']]
    assert [row['@message'] for row in rows(logs.get_query_results(queryId=restored['queryId']))] == ['order ORD-123456']


def test_prefix_discovery_requires_describe_and_rechecks_new_groups(owners, name):
    identifier = prepare(owners, name, prefix=True)
    assert_failed(owners, identifier, run(owners, identifier))
    owners['iam'].put_role_policy(RoleName=name, PolicyName='discover',
        PolicyDocument=policy(grant('logs:DescribeLogGroups', '*')))
    assert run(owners, identifier)['executionStatus'] == 'Complete'
    setup(owners['logs'], name + '-new')
    assert_failed(owners, identifier, run(owners, identifier))


@pytest.mark.parametrize('missing', ACTIONS[:2] + ['trust', 'role'])
def test_ordinary_scheduled_query_rechecks_execution_role(owners, name, missing):
    identifier = prepare(owners, name, unmask=False)
    logs, iam = owners['logs'], owners['iam']
    first = run(owners, identifier)
    assert first['executionStatus'] == 'Complete', first
    assert [row['@message'] for row in rows(logs.get_query_results(queryId=first['queryId']))] == ['order **********']
    assert messages(logs.filter_log_events(logGroupName=name)) == ['order **********']

    if missing == 'trust':
        iam.update_assume_role_policy(RoleName=name, PolicyDocument=trust('lambda.amazonaws.com'))
    elif missing == 'role':
        iam.delete_role_policy(RoleName=name, PolicyName='query')
        iam.delete_role(RoleName=name)
    else:
        iam.put_role_policy(RoleName=name, PolicyName='query',
            PolicyDocument=policy(grant([action for action in ACTIONS[:2] if action != missing], arn(name) + ':*')))
    denied = run(owners, identifier)
    assert_failed(owners, identifier, denied)
    assert denied['queryId'] != first['queryId']


def test_ordinary_schedule_keeps_role_requirement_after_module_removal(emulator, name):
    import os
    from test_discovered_credentials import api

    binary = os.environ.get('AWS_MOCK_LOGS_BINARY')
    if not binary:
        pytest.skip('Set AWS_MOCK_LOGS_BINARY to a Logs-only executable')
    process, endpoint, database = emulator()
    local = dict(iam=api('iam', endpoint), logs=api('logs', endpoint), ldb=database)
    identifier = prepare(local, name, unmask=False)
    assert run(local, identifier)['executionStatus'] == 'Complete'
    process.terminate()
    process.wait(timeout=10)
    process, _, _ = emulator(executable=binary)
    assert_failed(local, identifier, run(local, identifier))
    process.terminate()
    process.wait(timeout=10)
    emulator()
    assert run(local, identifier)['executionStatus'] == 'Complete'
