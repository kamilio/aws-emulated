import sqlite3

import pytest

from test_discovered_logs import services
from test_scheduler import boot, config, execution_role, records, wait
from test_scheduler_dlq_metrics import metric_total
from test_sns import client, messages, queue


@pytest.mark.parametrize('split', [False, True])
def test_invocation_quota_delays_without_consuming_target_attempt(emulator, services, split):
    if split:
        _, iam, _ = services('iam')
        services('sts')
        execution_role(iam)
        sqs = client(services('sqs')[1], 'sqs')
        cw = client(services('cloudwatch')[1], 'cloudwatch')
        process, endpoint, database = services('scheduler')
    else:
        process, endpoint, database = boot(emulator)
        sqs = client(endpoint, 'sqs')
        cw = client(endpoint, 'cloudwatch')
    api = client(endpoint, 'scheduler')
    url, arn = queue(sqs, 'scheduled')
    api.create_schedule_group(Name='jobs')
    request = config(target=arn, GroupName='jobs')
    request['ScheduleExpression'] = 'at(2099-01-01T00:00:00)'
    request['Target'].update(Input='attempt=<aws.scheduler.attempt-number>',
                             RetryPolicy={'MaximumRetryAttempts': 0})
    api.create_schedule(**request)
    # Align the occurrence and exhausted quota to the same future UTC second.
    with sqlite3.connect(database) as db:
        db.execute('UPDATE scheduler_schedules SET due=unixepoch()+2')
        db.execute('''INSERT INTO scheduler_invocation_usage(account,region,second,used)
                      SELECT account,region,CAST(due AS INTEGER),1000 FROM scheduler_schedules''')
    deferred = wait(lambda: records(database, 'SELECT scheduled,available,attempts FROM scheduler_deliveries'))
    scheduled, available, attempts = deferred[0]
    assert available == scheduled + 1
    assert attempts == 0
    if split:
        process.kill()
        process.wait(timeout=15)
        services('scheduler')
    assert messages(sqs, url, wait=5)[0]['Body'] == 'attempt=1'
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
    for dimensions in [[], [{'Name': 'ScheduleGroup', 'Value': 'jobs'}]]:
        wait(lambda: metric_total(cw, 'InvocationThrottleCount', dimensions) == 1)
        wait(lambda: metric_total(cw, 'InvocationAttemptCount', dimensions) == 1)
        assert metric_total(cw, 'TargetErrorCount', dimensions) == 0
        assert metric_total(cw, 'TargetErrorThrottledCount', dimensions) == 0
        assert metric_total(cw, 'InvocationDroppedCount', dimensions) == 0


def test_quota_boundary_is_scoped_to_account_and_region(emulator):
    _, endpoint, database = boot(emulator)
    destinations = []
    for account, region in [('test', 'us-west-1'), ('123456789012', 'us-west-1'), ('test', 'us-east-1')]:
        role = execution_role(endpoint, account, region)
        api = client(endpoint, 'scheduler', account, region)
        sqs = client(endpoint, 'sqs', account, region)
        url, arn = queue(sqs, 'scheduled')
        for name in ['first', 'second']:
            request = config(name, target=arn)
            request['ScheduleExpression'] = 'at(2099-01-01T00:00:00)'
            request['Target'].update(RoleArn=role, Input=name + '-<aws.scheduler.attempt-number>')
            api.create_schedule(**request)
        destinations.append((sqs, url, client(endpoint, 'cloudwatch', account, region)))
    # https://docs.aws.amazon.com/general/latest/gr/eventbridgescheduler.html
    # Only the first account in us-west-1 has one slot left in the current second.
    with sqlite3.connect(database) as db:
        db.execute('UPDATE scheduler_schedules SET due=unixepoch()+2')
        db.execute("""INSERT INTO scheduler_invocation_usage(account,region,second,used)
                      SELECT account,region,CAST(due AS INTEGER),499 FROM scheduler_schedules
                      WHERE name='first' AND account='000000000000'""")
    for index, (sqs, url, cw) in enumerate(destinations):
        received = messages(sqs, url, count=2, wait=5)
        assert sorted(item['Body'] for item in received) == ['first-1', 'second-1']
        wait(lambda: metric_total(cw, 'InvocationAttemptCount', []) == 2)
        assert metric_total(cw, 'InvocationThrottleCount', []) == int(index == 0)
