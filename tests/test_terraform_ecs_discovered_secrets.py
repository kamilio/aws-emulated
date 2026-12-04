"""Terraform provisions encrypted ECS startup secrets through independent APIs."""
import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest

from test_ecs_discovered_secrets import independent, services
from test_ecs_secrets import environment
from test_ecs_runtime import empty
from test_ecs_native import native
from test_ecs_native_network import podman
from test_service_discovery import publish
import test_ecs_secrets as secret_tests
from test_ecs_services import settled
from test_discovered_logs import events, until
from test_sns import client

@pytest.mark.parametrize('native_mode', [False, True], ids=['docker', 'native'])
@pytest.mark.parametrize('version', ['5.100.0', '6.74.0'])
def test_independent_encrypted_secrets_import_update_restart_and_destroy(request, services, tmp_path, monkeypatch, version, native_mode):
    flag = 'AWS_MOCK_TEST_ECS_NATIVE' if native_mode else 'AWS_MOCK_TEST_ECS'
    if os.environ.get(flag) != '1': pytest.skip('Requires the selected ECS runtime')
    logs_process, logs_endpoint, _ = services('logs')
    if native_mode:
        process, endpoint, _, root, start = request.getfixturevalue('native')
        api, database = client(endpoint, 'ecs'), root.with_suffix('')
        peers = {name: services(name) for name in ['kms', 'secretsmanager', 'ssm']}
        services.endpoints['ecs'] = endpoint; publish(tmp_path, services.endpoints)
        monkeypatch.setattr(secret_tests, 'docker', lambda *args: podman(root, *args))
    else:
        s = request.getfixturevalue('independent')
        endpoint, api, peers, database = s.endpoint, s.api, s.peers, s.database
    services('sts')
    logs = client(logs_endpoint, 'logs')
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    temporary = tmp_path.parent/'terraform-tmp'; temporary.mkdir(exist_ok=True); monkeypatch.setenv('TMPDIR',str(temporary))
    work = tmp_path/'terraform'
    shutil.copytree('tests/terraform/ecs-secrets', work, ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    config = work/'main.tf'
    configuration = config.read_text().replace('= 6.70.0','= '+version)
    if native_mode: configuration = configuration.replace('= "2m"', '= "15m"').replace('= "4m"', '= "15m"')
    config.write_text(configuration)
    shutil.copyfile(f'tests/terraform/provider-compatibility/{version}.lock.hcl',work/'.terraform.lock.hcl')
    variables = ['-var=endpoint='+endpoint,'-var=service_endpoints='+json.dumps(services.endpoints)]
    def run(*arguments):
        result = subprocess.run([terraform,arguments[0],'-input=false','-no-color',*arguments[1:]],cwd=work,capture_output=True,text=True,timeout=1000 if native_mode else 300)
        assert result.returncode == 0, result.stdout+result.stderr
        return result.stdout
    def tasks():
        arns = api.list_tasks(cluster='local-service',serviceName='app')['taskArns']
        return api.describe_tasks(cluster='local-service',tasks=arns)['tasks']
    run('init','-lockfile=readonly')
    run('apply','-auto-approve',*variables)
    original = tasks(); assert len(original)==1
    assert environment(original[0],['DB_PASSWORD','CONFIG_VALUE']) == {'DB_PASSWORD':'development-secret','CONFIG_VALUE':'development-parameter'}
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    subprocess.run([terraform,'state','rm','aws_ecs_service.app'],cwd=work,check=True,capture_output=True)
    run('import',*variables,'aws_ecs_service.app','local-service/app')
    # Restore the provider-only wait/timeouts settings without replacing tasks.
    run('apply','-auto-approve',*variables)
    assert tasks()[0]['taskArn']==original[0]['taskArn']
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables += ['-var=environment=staging','-var=desired_count=2']
    run('apply','-auto-approve',*variables)
    deployed = tasks(); assert len(deployed)==2
    for task in deployed:
        assert environment(task,['DB_PASSWORD','CONFIG_VALUE']) == {'DB_PASSWORD':'staging-secret','CONFIG_VALUE':'staging-parameter'}
    ids = {task['taskArn']:task['containers'][0]['runtimeId'] for task in deployed}
    if native_mode:
        process.kill(); process.wait(timeout=15); start()
    else: s.restart()
    for name in ['secretsmanager','ssm','kms']:
        process=peers[name][0];process.kill();process.wait(timeout=10);services(name)
    logs_process.kill();logs_process.wait(timeout=10);services('logs')
    settled(api,'app',cluster='local-service')
    assert {task['taskArn']:task['containers'][0]['runtimeId'] for task in tasks()}==ids
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    until(lambda: any(e['message'].strip()=='staging' for e in events(logs,'/ecs/local-service')))
    for path in [database, database.with_name(database.name+'-wal'), database.with_name('server.log')]:
        if path.exists():
            content=path.read_bytes()
            for value in ['development-secret','development-parameter','staging-secret','staging-parameter']:
                assert value.encode() not in content, path
    run('destroy','-auto-approve',*variables)
    if native_mode: until(lambda: (root/'stopping').exists(), timeout=180)
    else: empty(s.owner)
    assert logs.describe_log_groups(logGroupNamePrefix='/ecs/local-service')['logGroups']==[]
