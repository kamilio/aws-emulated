import json
import shutil
import subprocess
import time
from pathlib import Path

import pytest
import requests
from test_elbv2 import backend, client, free_port
from test_autoscaling import wait_for


@pytest.mark.parametrize('provider_version', ['6.74.0', '5.100.0'])
def test_terraform_target_cookie_types_import_update_restart_destroy(emulator, tmp_path, provider_version):
    terraform = str(Path('.tools/terraform').resolve()); process, endpoint, _ = emulator(); api = client(endpoint)
    work = tmp_path / 'terraform'; shutil.copytree('tests/terraform/elbv2-stickiness', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if provider_version != '6.74.0':
        config = work / 'main.tf'; config.write_text(config.read_text().replace('= 6.74.0', '= ' + provider_version)); (work / '.terraform.lock.hcl').unlink()
    with backend('blue') as (blue, _), backend('green') as (green, _):
        variables = ['-var=endpoint=' + endpoint, '-var=listener_port=' + str(free_port()), '-var=backend_ports=' + json.dumps([blue, green])]
        def run(*args, variables_enabled=True):
            result = subprocess.run([terraform, *args, '-input=false', '-no-color', *(variables if variables_enabled else [])], cwd=work, text=True, capture_output=True, timeout=180)
            assert result.returncode == 0, result.stdout + result.stderr
            return result.stdout + result.stderr
        def outputs(): return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
        run('init', *(['-lockfile=readonly'] if provider_version == '6.74.0' else []), variables_enabled=False); run('apply', '-auto-approve'); first = outputs()
        wait_for(lambda: api.describe_target_health(TargetGroupArn=first['group'])['TargetHealthDescriptions'], lambda rows: len(rows) == 2 and all(r['TargetHealth']['State'] == 'healthy' for r in rows))
        session = requests.Session(); session.trust_env = False
        def call(cookie=None):
            session.cookies.clear(); response = session.get(first['endpoint'], headers={'Cookie': cookie} if cookie else {}, timeout=5)
            assert response.status_code == 200, response.text
            return response
        response = call(); selected = response.json()['backend']; cookie = 'AWSALB=' + response.cookies['AWSALB']
        for _ in range(3): assert call(cookie).json()['backend'] == selected
        assert call().json()['backend'] != selected
        assert 'No changes' in run('plan', '-detailed-exitcode')
        for resource, key in [('aws_lb.app', 'balancer'), ('aws_lb_listener.app', 'listener'), ('aws_lb_target_group.app', 'group')]:
            subprocess.run([terraform, 'state', 'rm', resource], cwd=work, check=True, capture_output=True)
            imported = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, resource, first[key]], cwd=work, text=True, capture_output=True, timeout=120)
            assert imported.returncode == 0, imported.stdout + imported.stderr
        assert 'No changes' in run('plan', '-detailed-exitcode')
        variables += ['-var=mode=app_cookie', '-var=duration=300']; run('apply', '-auto-approve'); assert outputs() == first
        response = call(cookie); assert 'AWSALB' not in response.cookies
        cookie = 'a=one; AWSALBAPP-0=' + response.cookies['AWSALBAPP-0']; selected = response.json()['backend']
        assert call(cookie).json()['backend'] == selected
        process.kill(); process.wait(timeout=10); emulator()
        assert call(cookie).json()['backend'] == selected
        assert 'No changes' in run('plan', '-detailed-exitcode')
        variables[-1] = '-var=duration=1'; run('apply', '-auto-approve')
        response = call(); cookie = 'a=one; AWSALBAPP-0=' + response.cookies['AWSALBAPP-0']; selected = response.json()['backend']
        time.sleep(1.1); assert call(cookie).json()['backend'] != selected
        variables[-2] = '-var=mode=lb_cookie'; run('apply', '-auto-approve')
        response = call(cookie); assert 'AWSALBAPP-0' not in response.cookies and 'AWSALB' in response.cookies
        cookie = 'AWSALB=' + response.cookies['AWSALB']
        assert 'No changes' in run('plan', '-detailed-exitcode')
        variables += ['-var=enabled=false']; run('apply', '-auto-approve')
        assert call(cookie).raw.headers.getlist('Set-Cookie') == ['a=one', 'b=two']
        assert 'No changes' in run('plan', '-detailed-exitcode')
        run('destroy', '-auto-approve'); assert not api.describe_target_groups()['TargetGroups'] and not api.describe_load_balancers()['LoadBalancers']
        session.close()
