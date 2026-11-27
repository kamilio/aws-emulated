import json
import shutil
import subprocess
from pathlib import Path

import pytest
from websockets.exceptions import ConnectionClosed

from test_elbv2 import client, free_port
from test_elbv2_websocket import backend, ws
from test_autoscaling import wait_for


@pytest.mark.parametrize('provider_version', ['6.74.0', '5.100.0'])
def test_terraform_websocket_traffic_import_update_restart_destroy(emulator, tmp_path, provider_version):
    terraform = str(Path('.tools/terraform').resolve()); process, endpoint, _ = emulator(); api = client(endpoint)
    # WebSockets require only normal ALB resources; reuse the target-group fixture.
    work = tmp_path / 'terraform'; shutil.copytree('tests/terraform/elbv2-algorithms', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if provider_version != '6.74.0':
        config = work / 'main.tf'; config.write_text(config.read_text().replace('= 6.74.0', '= ' + provider_version)); (work / '.terraform.lock.hcl').unlink()
    with backend('blue') as (blue, _), backend('green') as (green, _):
        variables = ['-var=endpoint=' + endpoint, '-var=listener_port=' + str(free_port()), '-var=backend_ports=' + json.dumps([blue, green]), '-var=enabled=true']
        def run(*args, variables_enabled=True):
            result = subprocess.run([terraform, *args, '-input=false', '-no-color', *(variables if variables_enabled else [])], cwd=work, text=True, capture_output=True, timeout=180)
            assert result.returncode == 0, result.stdout + result.stderr
            return result.stdout + result.stderr
        run('init', *(['-lockfile=readonly'] if provider_version == '6.74.0' else []), variables_enabled=False); run('apply', '-auto-approve')
        outputs = {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
        wait_for(lambda: api.describe_target_health(TargetGroupArn=outputs['group'])['TargetHealthDescriptions'], lambda rows: len(rows) == 2 and all(r['TargetHealth']['State'] == 'healthy' for r in rows))
        with ws(outputs['endpoint']) as held:
            label = json.loads(held.recv(timeout=5))['backend']
            cookie = next(c.split(';')[0] for c in held.response.headers.get_all('Set-Cookie') if c.startswith('AWSALB='))
            with ws(outputs['endpoint']) as other:
                assert json.loads(other.recv(timeout=5))['backend'] != label
            assert 'No changes' in run('plan', '-detailed-exitcode')
            variables += ['-var=algorithm=round_robin']; run('apply', '-auto-approve')
            held.send('still alive after Terraform apply'); assert held.recv(timeout=5) == 'still alive after Terraform apply'
            for resource, key in [('aws_lb.app', 'balancer'), ('aws_lb_listener.app', 'listener'), ('aws_lb_target_group.app', 'group')]:
                subprocess.run([terraform, 'state', 'rm', resource], cwd=work, check=True, capture_output=True)
                imported = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, resource, outputs[key]], cwd=work, text=True, capture_output=True, timeout=120)
                assert imported.returncode == 0, imported.stdout + imported.stderr
            assert 'No changes' in run('plan', '-detailed-exitcode')
            process.kill(); process.wait(timeout=10)
            with pytest.raises(ConnectionClosed): held.recv(timeout=4)
        emulator()
        with ws(outputs['endpoint'], additional_headers={'Cookie': cookie}) as connection:
            assert json.loads(connection.recv(timeout=5))['backend'] == label
            connection.send(b'restored'); assert connection.recv(timeout=5) == b'restored'
            assert 'No changes' in run('plan', '-detailed-exitcode')
            run('destroy', '-auto-approve')
            with pytest.raises(ConnectionClosed): connection.recv(timeout=4)
        assert not api.describe_target_groups()['TargetGroups'] and not api.describe_load_balancers()['LoadBalancers']
