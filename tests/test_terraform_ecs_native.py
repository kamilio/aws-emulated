"""The existing Fargate configuration runs through independent services without Docker."""
import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
import requests

from test_discovered_logs import services, events
from test_ecs_native import native, client, until
from test_ecs_native_network import podman
from test_ecs_services import settled

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS_NATIVE') != '1', reason='Requires the native ECS VM runtime')


@pytest.mark.parametrize('version', ['5.100.0', '6.74.0'])
def test_native_fargate_apply_import_rollout_restart_destroy(native, services, tmp_path, monkeypatch, version):
    process, endpoint, logs_endpoint, root, start = native
    peers = {name: services(name) for name in ['ec2', 'iam', 'sts']}
    ecs, ec2, logs = client(endpoint, 'ecs'), client(peers['ec2'][1], 'ec2'), client(logs_endpoint, 'logs')
    work = tmp_path / 'terraform'
    work.mkdir()
    temporary = tmp_path.parent / 'terraform-tmp'
    temporary.mkdir(exist_ok=True)
    monkeypatch.setenv('TMPDIR', str(temporary))
    # A cold software-emulated VM installs its container runtime before starting tasks.
    configuration = Path('tests/terraform/ecs-fargate/main.tf').read_text()
    configuration = configuration.replace('= 6.70.0', '= ' + version).replace('create = "2m"', 'create = "15m"')
    (work / 'main.tf').write_text(configuration)
    shutil.copyfile(f'tests/terraform/provider-compatibility/{version}.lock.hcl', work / '.terraform.lock.hcl')
    terraform = str(Path('.tools/terraform').resolve())
    variables = ['-var=endpoint=' + endpoint, '-var=service_endpoints=' + json.dumps(services.endpoints)]
    http = requests.Session()
    http.trust_env = False

    def run(*args):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *args[1:]], cwd=work, capture_output=True, text=True, timeout=1000)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    def outputs():
        return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}

    def verify(expected, environment):
        settled(ecs, 'app', cluster='local-service')
        arns = ecs.list_tasks(cluster='local-service', serviceName='app')['taskArns']
        tasks = ecs.describe_tasks(cluster='local-service', tasks=arns)['tasks']
        interfaces = ec2.describe_network_interfaces()['NetworkInterfaces']
        assert len(tasks) == len(interfaces) == expected
        for task in tasks:
            assert task['launchType'] == 'FARGATE' and task['healthStatus'] == 'HEALTHY'
            cid = task['containers'][0]['runtimeId']
            assert podman(root, 'exec', cid, 'printenv', 'ENVIRONMENT').strip() == environment
            details = {v['name']: v['value'] for v in task['attachments'][0]['details']}
            interface = next(v for v in interfaces if v['NetworkInterfaceId'] == details['networkInterfaceId'])
            assert interface['PrivateIpAddress'] == details['privateIPv4Address']
            response = http.get('http://' + interface['Association']['PublicIp'] + ':8080', timeout=30)
            assert response.status_code == 200
        return {v['taskArn']: v['containers'][0]['runtimeId'] for v in tasks}

    run('init', '-lockfile=readonly')
    run('apply', '-auto-approve', *variables)
    before, original = verify(1, 'development'), outputs()
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    for address, identifier in [('aws_ecs_cluster.app', 'local-service'), ('aws_ecs_task_definition.app', original['definition_arn']), ('aws_ecs_service.app', 'local-service/app')]:
        subprocess.run([terraform, 'state', 'rm', address], cwd=work, capture_output=True, check=True)
        run('import', *variables, address, identifier)
    run('apply', '-auto-approve', *variables)
    assert verify(1, 'development') == before
    variables += ['-var=environment=staging', '-var=desired_count=2']
    run('apply', '-auto-approve', *variables)
    before = verify(2, 'staging')
    assert outputs()['definition_arn'] != original['definition_arn']
    until(lambda: any('GET / HTTP/1.1' in e['message'] for e in events(logs, '/ecs/local-service')))
    process.kill()
    process.wait(timeout=15)
    _, restored = start()
    assert restored == endpoint
    for name in ['ec2', 'iam', 'sts']:
        peers[name][0].kill()
        peers[name][0].wait(timeout=15)
        services(name)
    assert verify(2, 'staging') == before
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    run('destroy', '-auto-approve', *variables)
    until(lambda: not ec2.describe_network_interfaces()['NetworkInterfaces'])
    assert not ec2.describe_vpcs(Filters=[{'Name': 'cidr-block', 'Values': ['10.244.0.0/16']}])['Vpcs']
    assert not logs.describe_log_groups(logGroupNamePrefix='/ecs/local-service')['logGroups']
    ports = root / 'ports.json'
    until(lambda: ports.exists() and json.loads(ports.read_text()) == {})
