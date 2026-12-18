import json
import time
from datetime import datetime, timezone

import pytest
import requests

from test_lambda_capacity import binding, create_function, provider
from test_lambda_native import native
from test_lambda_runtime import invoke
from test_scheduler import ROLE, config, describe, error, execute, execution_role, records, wait
from test_sns import client, messages, queue

TARGET = 'arn:aws:scheduler:::aws-sdk:lambda:putFunctionScalingConfig'


@pytest.fixture
def scheduler(native):
    _, api, _ = native
    endpoint = api.meta.endpoint_url
    if 'iam' in requests.get(endpoint + '/health', timeout=5).json()['services']:
        execution_role(endpoint)
        client(endpoint, 'iam').put_role_policy(
            RoleName='scheduler', PolicyName='scaling',
            PolicyDocument=json.dumps({'Version': '2012-10-17', 'Statement': [{
                'Effect': 'Allow', 'Action': 'lambda:PutFunctionScalingConfig',
                'Resource': '*'}]}))
    return client(endpoint, 'scheduler')


def test_scheduler_lambda_scaling_delivery_versions_restart_and_deadletter(native, emulator, scheduler, name):
    process, api, _ = native
    arn = provider(api, name)['CapacityProviderArn']
    create_function(api, name, CapacityProviderConfig=binding(arn), Publish=True)
    api.publish_version(FunctionName=name, PublishTo='LATEST_PUBLISHED')
    numeric = api.get_function_scaling_config(FunctionName=name, Qualifier='1')['AppliedFunctionScalingConfig']
    payload = {'scheduled': True}
    assert invoke(api, name, payload, Qualifier='$LATEST.PUBLISHED')[1] == payload
    zero = {'MinExecutionEnvironments': 0, 'MaxExecutionEnvironments': 0}
    active = {'MinExecutionEnvironments': 1, 'MaxExecutionEnvironments': 4}
    request = config(name + '-stop', target=TARGET, ActionAfterCompletion='DELETE')
    request['ScheduleExpression'] = datetime.fromtimestamp(int(time.time()) + 2, timezone.utc).strftime('at(%Y-%m-%dT%H:%M:%S)')
    request['Target']['Input'] = json.dumps({'FunctionName': name, 'Qualifier': '$LATEST.PUBLISHED',
                                          'FunctionScalingConfig': zero})
    scheduler.create_schedule(**request)
    wait(lambda: api.get_function_configuration(FunctionName=name, Qualifier='$LATEST.PUBLISHED')['State'] == 'Deactivated')
    wait(lambda: not scheduler.list_schedules()['Schedules'])
    assert api.get_function_scaling_config(FunctionName=name, Qualifier='$LATEST.PUBLISHED')['AppliedFunctionScalingConfig'] == zero
    error('ResourceConflictException', api.invoke, FunctionName=name, Qualifier='$LATEST.PUBLISHED')
    assert invoke(api, name, payload, Qualifier='1')[1] == payload
    assert api.get_function_scaling_config(FunctionName=name, Qualifier='1')['AppliedFunctionScalingConfig'] == numeric

    request = config(name + '-start', target=TARGET, State='DISABLED', ActionAfterCompletion='DELETE')
    request['Target']['Input'] = json.dumps({'FunctionName': name, 'Qualifier': '$LATEST.PUBLISHED',
                                          'FunctionScalingConfig': active})
    scheduler.create_schedule(**request)
    saved = describe(scheduler, Name=request['Name'])
    process.terminate()
    process.wait(timeout=20)
    emulator('--docker', '/nonexistent/docker')
    assert describe(scheduler, Name=request['Name']) == saved
    assert api.get_function_scaling_config(FunctionName=name, Qualifier='$LATEST.PUBLISHED')['AppliedFunctionScalingConfig'] == zero
    error('ResourceConflictException', api.invoke, FunctionName=name, Qualifier='$LATEST.PUBLISHED')
    request['State'] = 'ENABLED'
    request['ScheduleExpression'] = datetime.fromtimestamp(int(time.time()) + 2, timezone.utc).strftime('at(%Y-%m-%dT%H:%M:%S)')
    scheduler.update_schedule(**request)
    wait(lambda: api.get_function_configuration(FunctionName=name, Qualifier='$LATEST.PUBLISHED')['State'] == 'Active')
    wait(lambda: not scheduler.list_schedules()['Schedules'])
    assert api.get_function_scaling_config(FunctionName=name, Qualifier='$LATEST.PUBLISHED')['AppliedFunctionScalingConfig'] == active
    assert invoke(api, name, payload, Qualifier='$LATEST.PUBLISHED')[1] == payload
    assert invoke(api, name, payload, Qualifier='1')[1] == payload
    assert api.get_function_scaling_config(FunctionName=name, Qualifier='1')['AppliedFunctionScalingConfig'] == numeric

    sqs = client(api.meta.endpoint_url, 'sqs')
    dead, dead_arn = queue(sqs, name + '-dead')
    missing = {'FunctionName': name, 'Qualifier': '99', 'FunctionScalingConfig': zero}
    request = config(name + '-missing', target=TARGET)
    request['Target'].update(Input=json.dumps(missing), DeadLetterConfig={'Arn': dead_arn},
                             RetryPolicy={'MaximumRetryAttempts': 0})
    schedule_arn = scheduler.create_schedule(**request)['ScheduleArn']
    result = messages(sqs, dead, wait=5)[0]
    assert json.loads(result['Body']) == missing
    attrs = {key: value['StringValue'] for key, value in result['MessageAttributes'].items()}
    assert attrs['ERROR_CODE'] == 'ResourceNotFoundException'
    assert attrs['RETRY_ATTEMPTS'] == '0'
    assert attrs['SCHEDULE_ARN'] == schedule_arn
    assert api.get_function_scaling_config(FunctionName=name, Qualifier='$LATEST.PUBLISHED')['AppliedFunctionScalingConfig'] == active
    assert api.get_function_scaling_config(FunctionName=name, Qualifier='1')['AppliedFunctionScalingConfig'] == numeric


def test_scheduler_lambda_scaling_invalid_input_preserves_schedule(scheduler, name):
    valid = {'FunctionName': name, 'Qualifier': '$LATEST.PUBLISHED',
             'FunctionScalingConfig': {'MinExecutionEnvironments': 0, 'MaxExecutionEnvironments': 0}}
    request = config(name, target=TARGET, State='DISABLED')
    request['Target']['Input'] = json.dumps(valid)
    scheduler.create_schedule(**request)
    original = describe(scheduler, Name=name)
    invalid = ['not JSON', '[]', 'null', json.dumps({}),
               json.dumps(dict(valid, Qualifier='$LATEST')),
               json.dumps(dict(valid, Qualifier='live')),
               json.dumps(dict(valid, FunctionName="arn:aws:lambda:eu-west-1:000000000000:function:other")),
               json.dumps(dict(valid, FunctionName="arn:aws:lambda:us-east-1:111122223333:function:other")),
               json.dumps(dict(valid, FunctionName=name + ":1")),
               json.dumps(dict(valid, FunctionScalingConfig={'MinExecutionEnvironments': 2, 'MaxExecutionEnvironments': 1})),
               json.dumps(dict(valid, FunctionScalingConfig={'MaxExecutionEnvironments': 15001})),
               json.dumps(dict(valid, FunctionScalingConfig={'MaxExecutionEnvironments': -1})),
               json.dumps(dict(valid, Unexpected=True))]
    for value in invalid:
        bad = dict(request, Target={'Arn': TARGET, 'RoleArn': ROLE, 'Input': value})
        error('ValidationException', scheduler.update_schedule, **bad)
        assert describe(scheduler, Name=name) == original
        error('ValidationException', scheduler.create_schedule, **dict(bad, Name=name + '-invalid'))
    assert [item['Name'] for item in scheduler.list_schedules()['Schedules']] == [name]


def test_scaling_and_acknowledgement_commit_together(native, emulator, scheduler, name):
    process, api, database = native
    arn = provider(api, name)['CapacityProviderArn']
    created = create_function(api, name, CapacityProviderConfig=binding(arn), Publish=True)
    request = config(name, target=TARGET)
    zero = {'MinExecutionEnvironments': 0, 'MaxExecutionEnvironments': 0}
    request['Target']['Input'] = json.dumps({
        'FunctionName': created['FunctionArn'].removesuffix(':1'),
        'Qualifier': '1', 'FunctionScalingConfig': zero})
    execute(database, """CREATE TRIGGER reject_scaling_ack BEFORE DELETE ON scheduler_deliveries
                         BEGIN SELECT RAISE(FAIL, 'scaling ack interrupted'); END""")
    scheduler.create_schedule(**request)
    wait(lambda: 'scaling ack interrupted' in (database.parent / 'server.log').read_text())
    assert api.get_function_configuration(FunctionName=name, Qualifier='1')['State'] == 'Active'
    assert api.get_function_scaling_config(FunctionName=name, Qualifier='1')['AppliedFunctionScalingConfig'] == {
        'MinExecutionEnvironments': 3}
    process.kill()
    process.wait(timeout=15)
    execute(database, 'DROP TRIGGER reject_scaling_ack')
    emulator('--docker', '/nonexistent/docker')
    wait(lambda: api.get_function_configuration(FunctionName=name, Qualifier='1')['State'] == 'Deactivated')
    assert api.get_function_scaling_config(FunctionName=name, Qualifier='1')['AppliedFunctionScalingConfig'] == zero
    assert not records(database, 'SELECT id FROM scheduler_deliveries')
