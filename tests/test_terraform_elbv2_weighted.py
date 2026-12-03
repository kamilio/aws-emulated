import json
import shutil
import subprocess
from pathlib import Path

import pytest
import requests

from test_elbv2 import backend, client, free_port
from test_autoscaling import wait_for
from test_discovered_logs import services, until
from test_elbv2_discovered_role import ROLE, usage
from test_iam_service_linked import delete
from test_rds_discovered_network import count
from test_sns import client as aws_client


@pytest.mark.parametrize('provider_version', ['6.74.0', '5.100.0'])
@pytest.mark.parametrize('independent',[False,True])
def test_terraform_weighted_sticky_import_update_restart_destroy(emulator, tmp_path, provider_version, services, independent):
    terraform = str(Path('.tools/terraform').resolve())
    if independent:
        ep,_,_=services('ec2');ip,ie,_=services('iam');services('sts')
        process,endpoint,database=services('elasticloadbalancing');iam=aws_client(ie,'iam')
        def restart():
            for proc,name in [(process,'elasticloadbalancing'),(ep,'ec2'),(ip,'iam')]:
                proc.kill();proc.wait(timeout=15);services(name)
    else:
        process,endpoint,database=emulator()
        def restart():
            process.kill();process.wait(timeout=15);emulator()
    api=client(endpoint)
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/elbv2-weighted', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if provider_version != '6.74.0':
        config = work / 'main.tf'; config.write_text(config.read_text().replace('= 6.74.0', '= ' + provider_version)); shutil.copyfile('tests/terraform/provider-compatibility/'+provider_version+'.lock.hcl',work/'.terraform.lock.hcl')
    with backend('blue') as (blue, _), backend('green') as (green, _):
        variables = ['-var=endpoint=' + endpoint, '-var=listener_port=' + str(free_port()), '-var=backend_ports=' + json.dumps([blue, green])]
        if independent:variables += ['-var=service_endpoints='+json.dumps(services.endpoints)]
        def run(*args, variables_enabled=True):
            result = subprocess.run([terraform, *args, '-input=false', '-no-color', *(variables if variables_enabled else [])], cwd=work, text=True, capture_output=True, timeout=180)
            assert result.returncode == 0, result.stdout + result.stderr
            return result.stdout + result.stderr
        def outputs(): return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
        run('init', '-lockfile=readonly', variables_enabled=False)
        run('apply', '-auto-approve'); first = outputs(); url = first['endpoint']
        if independent:
            identity=iam.get_role(RoleName=ROLE)['Role']['RoleId']
            assert first['service_role_arn']==iam.get_role(RoleName=ROLE)['Role']['Arn']
            usage(iam,[first['balancer']])
        session = requests.Session(); session.trust_env = False
        def call(cookie=None, path=''):
            session.cookies.clear()
            response = session.get(url + path, headers={'Cookie': 'AWSALBTG=' + cookie} if cookie else {}, timeout=5)
            assert response.status_code == 200, response.text
            return response
        response = call(); assert response.json()['backend'] == 'blue'; blue_cookie = response.cookies['AWSALBTG']
        assert call(path='/green').json()['backend'] == 'green'
        assert call(blue_cookie, '/green').json()['backend'] == 'blue'
        for group in first['groups']:
            wait_for(lambda: api.describe_target_health(TargetGroupArn=group)['TargetHealthDescriptions'], lambda rows: rows[0]['TargetHealth']['State'] == 'healthy')
        assert 'No changes' in run('plan', '-detailed-exitcode')
        for resource, arn in [('aws_lb.app', first['balancer']), ('aws_lb_listener.app', first['listener']), ('aws_lb_listener_rule.green', first['rule']), *[(f'aws_lb_target_group.app[{i}]', arn) for i, arn in enumerate(first['groups'])]]:
            subprocess.run([terraform, 'state', 'rm', resource], cwd=work, check=True, capture_output=True)
            imported = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, resource, arn], cwd=work, text=True, capture_output=True, timeout=120)
            assert imported.returncode == 0, imported.stdout + imported.stderr
        assert 'No changes' in run('plan', '-detailed-exitcode')
        variables += ['-var=blue_weight=0', '-var=green_weight=3', '-var=duration=600']
        run('apply', '-auto-approve'); assert outputs() == first
        assert call().json()['backend'] == 'green' and call(blue_cookie).json()['backend'] == 'blue'
        restart()
        if independent:
            assert iam.get_role(RoleName=ROLE)['Role']['RoleId']==identity
            usage(iam,[first['balancer']])
        assert call(blue_cookie).json()['backend'] == 'blue' and call().json()['backend'] == 'green'
        assert 'No changes' in run('plan', '-detailed-exitcode')
        variables += ['-var=sticky=false']; run('apply', '-auto-approve')
        response = call(blue_cookie); assert response.json()['backend'] == 'green' and 'AWSALBTG' not in response.cookies
        assert 'No changes' in run('plan', '-detailed-exitcode')
        run('destroy', '-auto-approve')
        assert not api.describe_load_balancers()['LoadBalancers'] and not api.describe_target_groups()['TargetGroups']
        if independent:
            until(lambda:count(database,'elbv2_roles')==0 and count(database,'elbv2_networks')==0)
            assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'
        session.close()
