import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_ecs import client, start
from test_ecs_runtime import runtime, docker, empty
from test_ecs_services import settled

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Set AWS_MOCK_TEST_ECS=1 with a reachable Docker daemon')


@pytest.mark.parametrize("fixture,network_balancer", [pytest.param(name, False, id=name) for name in ["ecs-service", "ecs-dependencies", "ecs-fargate", "ecs-balancer", "ecs-capacity", "ecs-role", "ecs-role-bridge", "ecs-secrets"]] + [pytest.param("ecs-balancer", True, id="ecs-network-balancer")])
def test_terraform_ecs_service_steady_state_update_import_restart_and_destroy(runtime, emulator, tmp_path, fixture, network_balancer):
    process, endpoint, database, owner = runtime
    if fixture in ('ecs-role', 'ecs-role-bridge'):
        if not os.environ.get('AWS_MOCK_TEST_ECS_HOST'):
            pytest.skip('Set AWS_MOCK_TEST_ECS_HOST to the emulator address reachable from Docker')
        process.kill(); process.wait(timeout=15)
        process, _, _ = emulator('--endpoint', endpoint.replace('127.0.0.1', os.environ['AWS_MOCK_TEST_ECS_HOST']))
    api = client(endpoint)
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/' + fixture, work)
    if fixture == 'ecs-balancer':
        # Independent-service tests use the original CIDR on the same native daemon.
        config = work / 'main.tf'
        config.write_text(config.read_text().replace('10.242.', '10.245.'))
    def run(*args):
        # Unmonitored 50/100 rollouts need two 40-second readiness windows,
        # container startup, and the default 30-second stop grace.
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *args[1:]], cwd=work, capture_output=True, text=True, timeout=300, env=dict(os.environ, AWS_ENDPOINT_URL=endpoint))
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout
    def outputs():
        return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    def tasks():
        arns = api.list_tasks(cluster='local-service', serviceName='app')['taskArns']
        return api.describe_tasks(cluster='local-service', tasks=arns, include=['TAGS'])['tasks']
    variables = ['-var=endpoint=' + endpoint]
    if network_balancer:
        variables.append('-var=network_balancer=true')
    run('init', '-lockfile=readonly')
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    before = outputs()
    if fixture == 'ecs-balancer':
        import requests
        from test_elbv2 import client as elb_client
        http = requests.Session(); http.trust_env = False
        elb = elb_client(endpoint)
        assert http.get(before['url'], timeout=15).text == 'development'
        assert http.get(before['gateway_url'], timeout=15).text == 'development'
    original = tasks()
    assert len(original) == 1
    if fixture in ('ecs-service', 'ecs-dependencies', 'ecs-fargate', 'ecs-balancer'):
        assert original[0]['healthStatus'] == 'HEALTHY'
        assert api.describe_services(cluster='local-service', services=['app'])['services'][0]['healthCheckGracePeriodSeconds'] == 15
    response = docker('exec', original[0]['containers'][0]['runtimeId'], 'python3', '-c', "import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8080').status)")
    assert response.strip() == '200'
    # This count change lets the 50/100 rolling limits retain one healthy task.
    variables += ['-var=environment=staging', '-var=desired_count=2']
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    after = outputs()
    assert before['service_arn'] == after['service_arn']
    assert after['definition_arn'].endswith(':2')
    deployed = tasks(); assert len(deployed) == 2
    if fixture == 'ecs-balancer':
        assert http.get(after['url'], timeout=15).text == 'staging'
        assert http.get(after['gateway_url'], timeout=15).text == 'staging'
        targets = elb.describe_target_health(TargetGroupArn=after['target_group_arn'])['TargetHealthDescriptions']
        assert len(targets) == 2 and all(t['TargetHealth']['State'] == 'healthy' and t['Target']['Port'] == 8080 for t in targets)
        assert {t['Target']['Id'] for t in targets} == {t['containers'][0]['networkInterfaces'][0]['privateIpv4Address'] for t in deployed}
    if fixture in ('ecs-service', 'ecs-dependencies', 'ecs-fargate', 'ecs-balancer'):
        assert all(v['healthStatus'] == 'HEALTHY' for v in deployed)
        assert api.describe_services(cluster='local-service', services=['app'])['services'][0]['healthCheckGracePeriodSeconds'] == 5
    if fixture in ('ecs-fargate', 'ecs-balancer', 'ecs-capacity', 'ecs-role'):
        from test_ecs_network import ec2_client
        ec2 = ec2_client(endpoint)
        assert len(ec2.describe_network_interfaces()['NetworkInterfaces']) == 2
        assert all(v['launchType'] == 'FARGATE' and v['attachments'][0]['status'] == 'ATTACHED' for v in deployed)
    for task in deployed:
        assert task['taskDefinitionArn'] == after['definition_arn']
        assert {t['key']: t['value'] for t in task['tags']} == {'ManagedBy': 'Terraform', 'Environment': 'staging'}
        assert docker('exec', task['containers'][0]['runtimeId'], 'printenv', 'ENVIRONMENT').strip() == 'staging'
    if fixture in ('ecs-dependencies', 'ecs-fargate', 'ecs-balancer'):
        from test_ecs_volumes import volumes
        assert len(volumes(owner)) == 2
    if fixture == 'ecs-dependencies':
        for task in deployed:
            assert docker('exec', task['containers'][0]['runtimeId'], 'cat', '/data/index.html') == 'staging'
            init = task['containers'][1]
            assert init['name'] == 'initialize' and init['lastStatus'] == 'STOPPED' and init['exitCode'] == 0
            source = json.loads(docker('inspect', init['runtimeId']))[0]['State']
            target = json.loads(docker('inspect', task['containers'][0]['runtimeId']))[0]['State']
            assert source['FinishedAt'] <= target['StartedAt']
    if fixture == 'ecs-capacity':
        assert {v['capacityProviderName'] for v in deployed} == {'FARGATE', 'FARGATE_SPOT'}
        original_tasks = {v['taskArn'] for v in deployed}
        # Provider 6.70 requires force_new_deployment for strategy updates.
        # Direct API updates without a forced rollout are tested separately.
        variables += ['-var=spot_only=true', '-var=force_deployment=true']
        run('apply', '-auto-approve', *variables)
        deployed = tasks()
        assert {v['taskArn'] for v in deployed}.isdisjoint(original_tasks)
        assert all(v['capacityProviderName'] == 'FARGATE_SPOT' for v in deployed)
        assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
        variables[-1] = '-var=force_deployment=false'
        run('apply', '-auto-approve', *variables)
        assert {v['taskArn'] for v in tasks()} == {v['taskArn'] for v in deployed}
    if fixture in ('ecs-role', 'ecs-role-bridge'):
        from test_ecs_credentials import sdk
        for task in deployed:
            assert sdk(task['containers'][0]['runtimeId'])['Arn'] == 'arn:aws:sts::000000000000:assumed-role/local-ecs-task/' + task['taskArn'].rsplit('/', 1)[1]
    if fixture in ('ecs-service', 'ecs-dependencies', 'ecs-fargate', 'ecs-balancer', 'ecs-secrets'):
        from test_ecs_logs import events, until
        from test_logs import client as logs_client
        logs = logs_client(endpoint)
        group = '/ecs/local-service'
        until(lambda: sum(v['message'].strip() == 'staging' for v in events(logs, group)) == 2)
        records = events(logs, group)
        assert sum(v['message'].strip() == 'development' for v in records) == 1
        for task in deployed:
            assert any(v['message'].strip() == 'staging' and v['logStreamName'] == 'service/app/' + task['taskArn'].rsplit('/', 1)[1] for v in records)
        assert logs.describe_log_groups(logGroupNamePrefix=group)['logGroups'][0]['retentionInDays'] == 7
        assert logs.list_tags_log_group(logGroupName=group)['tags'] == {'ManagedBy': 'Terraform', 'Environment': 'staging'}
    if fixture == 'ecs-dependencies':
        automatic_group = '/aws/ecs/local-service'
        automatic = events(logs, automatic_group)
        assert sorted(v['message'] for v in automatic) == ['initialize development', 'initialize staging', 'initialize staging']
        for task in deployed:
            assert any(v['logStreamName'] == 'ecs/initialize/' + task['taskArn'].rsplit('/', 1)[1] for v in automatic)
    if fixture == 'ecs-secrets':
        from test_ecs_secrets import environment
        for task in deployed:
            assert environment(task, ['DB_PASSWORD', 'CONFIG_VALUE']) == {'DB_PASSWORD': 'staging-secret', 'CONFIG_VALUE': 'staging-parameter'}
    if fixture in ('ecs-fargate', 'ecs-balancer'):
        for task in deployed:
            docker('exec', task['containers'][0]['runtimeId'], 'sh', '-c', 'echo persisted > /scratch/value')
    before_restart = {v['taskArn']: v['containers'][0]['runtimeId'] for v in deployed}
    process.kill(); process.wait(timeout=15); start(emulator)
    settled(api, 'app', cluster='local-service')
    assert {v['taskArn']: v['containers'][0]['runtimeId'] for v in tasks()} == before_restart
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    subprocess.run([terraform, 'state', 'rm', 'aws_ecs_service.app'], cwd=work, check=True, capture_output=True)
    run('import', *variables, 'aws_ecs_service.app', 'local-service/app')
    if fixture == 'ecs-balancer':
        for address,value in [('aws_apigatewayv2_vpc_link.app',after['vpc_link_id']),('aws_apigatewayv2_integration.app',after['api_id']+'/'+after['integration_id'])]:
            subprocess.run([terraform,'state','rm',address],cwd=work,check=True,capture_output=True)
            run('import',*variables,address,value)
    # Provider-only wait/timeouts and ARN spelling are not restored by AWS import.
    run('apply', '-auto-approve', *variables)
    assert {v['taskArn']: v['containers'][0]['runtimeId'] for v in tasks()} == before_restart
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    if fixture in ('ecs-service', 'ecs-dependencies', 'ecs-fargate', 'ecs-balancer', 'ecs-secrets'):
        restored = events(logs, group)
        assert {v['eventId'] for v in records} <= {v['eventId'] for v in restored}
        for label in ['development', 'staging']:
            assert sum(v['message'].strip() == label for v in restored) == sum(v['message'].strip() == label for v in records)
    if fixture == 'ecs-dependencies':
        assert events(logs, automatic_group) == automatic
    if fixture == 'ecs-secrets':
        for task in tasks():
            assert environment(task, ['DB_PASSWORD', 'CONFIG_VALUE']) == {'DB_PASSWORD': 'staging-secret', 'CONFIG_VALUE': 'staging-parameter'}
    if fixture in ('ecs-dependencies', 'ecs-fargate', 'ecs-balancer'):
        for task in tasks():
            path, value = ('/data/index.html', 'staging') if fixture == 'ecs-dependencies' else ('/scratch/value', 'persisted')
            assert docker('exec', task['containers'][0]['runtimeId'], 'cat', path).strip() == value
    if fixture == 'ecs-balancer':
        assert http.get(after['url'], timeout=15).text == 'staging'
        assert http.get(after['gateway_url'], timeout=15).text == 'staging'
    run('destroy', '-auto-approve', *variables)
    if fixture == 'ecs-dependencies':
        assert events(logs, automatic_group) == automatic
    if fixture in ('ecs-service', 'ecs-dependencies', 'ecs-fargate', 'ecs-balancer', 'ecs-secrets'):
        assert logs.describe_log_groups(logGroupNamePrefix=group)['logGroups'] == []
    if fixture == 'ecs-balancer':
        assert elb.describe_target_groups()['TargetGroups'] == [] and elb.describe_load_balancers()['LoadBalancers'] == []
        from test_sns import client as aws_client
        gateway=aws_client(endpoint,'apigatewayv2')
        assert gateway.get_apis()['Items']==[] and gateway.get_vpc_links()['Items']==[]
        http.close()
    assert api.list_clusters()['clusterArns'] == []
    empty(owner)
    if fixture in ('ecs-dependencies', 'ecs-fargate', 'ecs-balancer'):
        until(lambda: not volumes(owner))
    if fixture == 'ecs-role-bridge':
        from test_ecs_credentials import released_bridge
        released_bridge(database,owner)
    if fixture in ('ecs-fargate', 'ecs-balancer', 'ecs-capacity', 'ecs-role'):
        assert ec2.describe_network_interfaces()['NetworkInterfaces'] == []
        assert ec2.describe_vpcs(Filters=[{'Name':'is-default','Values':['false']}])['Vpcs'] == []
        assert docker('network', 'ls', '-q', '--filter', 'label=aws-emulated.ecs.owner=' + owner).strip() == ''
