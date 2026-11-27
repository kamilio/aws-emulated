import json
import shutil
import subprocess
import threading
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
import requests
from test_elbv2 import backend, client, free_port
from test_autoscaling import wait_for


@pytest.mark.parametrize('provider_version', ['6.74.0', '5.100.0'])
def test_terraform_target_algorithms_traffic_import_update_restart_destroy(emulator, tmp_path, provider_version):
    terraform = str(Path('.tools/terraform').resolve()); process, endpoint, _ = emulator(); api = client(endpoint)
    work = tmp_path / 'terraform'; shutil.copytree('tests/terraform/elbv2-algorithms', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if provider_version != '6.74.0':
        config = work / 'main.tf'; config.write_text(config.read_text().replace('= 6.74.0', '= ' + provider_version)); (work / '.terraform.lock.hcl').unlink()
    with backend('blue') as (blue, state), backend('green') as (green, _):
        variables = ['-var=endpoint=' + endpoint, '-var=listener_port=' + str(free_port()), '-var=backend_ports=' + json.dumps([blue, green])]
        def run(*args, variables_enabled=True):
            result = subprocess.run([terraform, *args, '-input=false', '-no-color', *(variables if variables_enabled else [])], cwd=work, text=True, capture_output=True, timeout=180)
            assert result.returncode == 0, result.stdout + result.stderr
            return result.stdout + result.stderr
        def outputs(): return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
        run('init', *(['-lockfile=readonly'] if provider_version == '6.74.0' else []), variables_enabled=False); run('apply', '-auto-approve'); first = outputs()
        wait_for(lambda: api.describe_target_health(TargetGroupArn=first['group'])['TargetHealthDescriptions'], lambda rows: len(rows) == 2 and all(r['TargetHealth']['State'] == 'healthy' for r in rows))
        def call(path='', cookie=None):
            with requests.Session() as session:
                session.trust_env = False
                response = session.get(first['endpoint'] + path, headers={'Cookie': cookie} if cookie else {}, timeout=15)
                assert response.status_code == 200, response.text
                return response
        state['entered'] = threading.Event(); state['release'] = threading.Event()
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(call, '/slow')
            try:
                # Terraform attachment creation order is concurrent, so either target may be first.
                if not state['entered'].wait(.2):
                    assert pending.result(timeout=2).json()['backend'] == 'green'
                    pending = pool.submit(call, '/slow')
                assert state['entered'].wait(5)
                assert {call().json()['backend'] for _ in range(6)} == {'green'}
            finally: state['release'].set()
            assert pending.result(timeout=5).json()['backend'] == 'blue'
        assert 'No changes' in run('plan', '-detailed-exitcode')
        variables += ['-var=enabled=true']; run('apply', '-auto-approve'); response = call(); cookie = 'AWSALB=' + response.cookies['AWSALB']
        assert {call(cookie=cookie).json()['backend'] for _ in range(3)} == {response.json()['backend']}
        variables[-1] = '-var=enabled=false'; variables += ['-var=algorithm=weighted_random']; run('apply', '-auto-approve'); assert outputs() == first
        assert 'AWSALB' not in call(cookie=cookie).cookies
        for resource, key in [('aws_lb.app', 'balancer'), ('aws_lb_listener.app', 'listener'), ('aws_lb_target_group.app', 'group')]:
            subprocess.run([terraform, 'state', 'rm', resource], cwd=work, check=True, capture_output=True)
            imported = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, resource, first[key]], cwd=work, text=True, capture_output=True, timeout=120)
            assert imported.returncode == 0, imported.stdout + imported.stderr
        assert 'No changes' in run('plan', '-detailed-exitcode')
        process.kill(); process.wait(timeout=10); emulator()
        choices = [call().json()['backend'] for _ in range(100)]; counts = Counter(choices)
        assert 20 < counts['blue'] < 80, counts
        assert any(a == b for a, b in zip(choices, choices[1:]))
        assert 'No changes' in run('plan', '-detailed-exitcode')
        variables[-1] = '-var=algorithm=round_robin'; run('apply', '-auto-approve')
        choices = [call().json()['backend'] for _ in range(8)]
        assert Counter(choices) == {'blue': 4, 'green': 4} and all(a != b for a, b in zip(choices, choices[1:]))
        assert 'No changes' in run('plan', '-detailed-exitcode')
        run('destroy', '-auto-approve'); assert not api.describe_target_groups()['TargetGroups'] and not api.describe_load_balancers()['LoadBalancers']
