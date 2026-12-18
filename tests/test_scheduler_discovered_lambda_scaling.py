"""Scheduler changes Lambda scaling through discovered independent processes."""
import json
import time

from test_discovered_logs import services
from test_lambda_capacity import binding, create_function, provider
from test_scheduler import config, execute, execution_role, records, wait
from test_sns import client


TARGET = 'arn:aws:scheduler:::aws-sdk:lambda:putFunctionScalingConfig'


def test_discovered_lambda_scaling_outage_recovery_and_restart(services, monkeypatch):
    monkeypatch.setenv('AWS_MOCK_LAMBDA_DOCKER', 'false')
    _, iam_endpoint, _ = services('iam')
    services('sts')
    execution_role(iam_endpoint)
    client(iam_endpoint, 'iam').put_role_policy(
        RoleName='scheduler', PolicyName='scaling',
        PolicyDocument=json.dumps({'Version': '2012-10-17', 'Statement': [{
            'Effect': 'Allow', 'Action': 'lambda:PutFunctionScalingConfig', 'Resource': '*'}]}))
    target, endpoint, lambda_database = services('lambda', '--docker', '/nonexistent/docker')
    api = client(endpoint, 'lambda')
    capacity = provider(api, 'scheduled')['CapacityProviderArn']
    created = create_function(api, 'scheduled', CapacityProviderConfig=binding(capacity), Publish=True)
    version = created['Version']
    source, endpoint, database = services('scheduler')
    scheduler = client(endpoint, 'scheduler')
    initial = {'MinExecutionEnvironments': 2, 'MaxExecutionEnvironments': 8}
    request = config('scale', target=TARGET)
    request['Target']['Input'] = json.dumps({
        'FunctionName': 'scheduled', 'Qualifier': version, 'FunctionScalingConfig': initial})
    scheduler.create_schedule(**request)

    def scaling():
        return api.get_function_scaling_config(FunctionName='scheduled', Qualifier=version)

    wait(lambda: scaling()['AppliedFunctionScalingConfig'] == initial)
    assert scaling()['RequestedFunctionScalingConfig'] == initial
    assert api.get_function_configuration(FunctionName='scheduled', Qualifier=version)['State'] == 'Active'
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
    assert scheduler.get_schedule(Name='scale')['Target']['Input'] == request['Target']['Input']
    assert not records(database, "SELECT name FROM sqlite_master WHERE name='lambda_functions'")
    assert not records(lambda_database, "SELECT name FROM sqlite_master WHERE name='scheduler_schedules'")

    target.terminate()
    assert target.wait(timeout=20) == 0
    stopped = {'MinExecutionEnvironments': 0, 'MaxExecutionEnvironments': 0}
    request = config('stop', target=TARGET)
    request['Target']['Input'] = json.dumps({
        'FunctionName': 'scheduled', 'Qualifier': version, 'FunctionScalingConfig': stopped})
    scheduler.create_schedule(**request)
    wait(lambda: records(database, 'SELECT id FROM scheduler_deliveries WHERE last_error IS NOT NULL'))
    # Keep the queued request pending while both independent processes restart.
    source.terminate()
    assert source.wait(timeout=20) == 0
    execute(database, 'UPDATE scheduler_deliveries SET available=?', (time.time() + 3600,))
    target, endpoint, _ = services('lambda', '--docker', '/nonexistent/docker')
    api = client(endpoint, 'lambda')
    assert scaling()['AppliedFunctionScalingConfig'] == initial
    source, endpoint, _ = services('scheduler')
    scheduler = client(endpoint, 'scheduler')
    assert scheduler.get_schedule(Name='stop')['Target']['Input'] == request['Target']['Input']
    assert records(database, 'SELECT id FROM scheduler_deliveries')
    execute(database, 'UPDATE scheduler_deliveries SET available=?', (time.time() - 1,))
    wait(lambda: scaling()['AppliedFunctionScalingConfig'] == stopped)
    assert scaling()['RequestedFunctionScalingConfig'] == stopped
    assert api.get_function_configuration(FunctionName='scheduled', Qualifier=version)['State'] == 'Deactivated'
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))

    target.terminate()
    assert target.wait(timeout=20) == 0
    _, endpoint, _ = services('lambda', '--docker', '/nonexistent/docker')
    api = client(endpoint, 'lambda')
    assert scaling()['AppliedFunctionScalingConfig'] == stopped
    assert api.get_function_configuration(FunctionName='scheduled', Qualifier=version)['State'] == 'Deactivated'

    # A full ARN and the rolling qualifier must survive path and query encoding.
    api.publish_version(FunctionName='scheduled', PublishTo='LATEST_PUBLISHED')
    rolling = {'MinExecutionEnvironments': 1, 'MaxExecutionEnvironments': 4}
    request = config('rolling', target=TARGET)
    request['Target']['Input'] = json.dumps({
        'FunctionName': created['FunctionArn'].removesuffix(':' + version),
        'Qualifier': '$LATEST.PUBLISHED', 'FunctionScalingConfig': rolling})
    scheduler.create_schedule(**request)
    wait(lambda: api.get_function_scaling_config(
        FunctionName='scheduled', Qualifier='$LATEST.PUBLISHED')['AppliedFunctionScalingConfig'] == rolling)
    assert scaling()['AppliedFunctionScalingConfig'] == stopped
    wait(lambda: not records(database, 'SELECT id FROM scheduler_deliveries'))
