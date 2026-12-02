import base64
import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
import requests

from test_elbv2 import backend, free_port
from test_sns import client
from test_gateway_discovered_elb import services, private_gateway


@pytest.mark.parametrize('version', ['5.100.0', '6.70.0', '6.74.0'])
@pytest.mark.parametrize('network_balancer', [False, True])
def test_terraform_private_tls_traffic_update_import_clear_restart_destroy(emulator, tmp_path, version, network_balancer, private_gateway):
    binary = private_gateway.binary
    process, endpoint, _ = private_gateway.source
    env = dict(os.environ, TMPDIR=str(tmp_path.parent.resolve()))
    api = client(endpoint, 'apigatewayv2')
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/apigatewayv2-tls', work)
    if version != '6.70.0':
        main = work / 'main.tf'; main.write_text(main.read_text().replace('= 6.70.0', '= ' + version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility') / (version + '.lock.hcl'), work / '.terraform.lock.hcl')
    with backend('terraform-tls') as (port, _):
        variables = ['-var=endpoint=' + endpoint, f'-var=backend_port={port}', f'-var=tls_port={free_port()}', f'-var=plain_port={free_port()}', '-var=network_balancer=' + str(network_balancer).lower()]
        if private_gateway.independent:
            endpoints = dict(private_gateway.endpoints, elbv2=private_gateway.endpoints['elasticloadbalancing'])
            variables += ['-var=service_endpoints=' + json.dumps(endpoints)]
        def run(*args, configured=True):
            result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *args[1:], *(variables if configured else [])], cwd=work, env=env, text=True, capture_output=True, timeout=240)
            assert result.returncode == 0, (result.stdout + result.stderr)[-9000:]
            return result.stdout
        def outputs():
            return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
        def check():
            payload = b'\x00Terraform HTTPS\xff'
            response = requests.post(saved['endpoint'] + '/echo?key=1&key=2', data=payload, timeout=5)
            assert response.status_code == 200, response.text
            data = response.json()
            assert data['path'] == '/echo?key=1&key=2' and base64.b64decode(data['body']) == payload
        run('init', '-lockfile=readonly', configured=False)
        run('apply', '-auto-approve'); saved = outputs(); check()
        assert 'No changes' in run('plan', '-detailed-exitcode')
        for address, value in [('aws_apigatewayv2_vpc_link.app', saved['link']), ('aws_apigatewayv2_integration.app', saved['api'] + '/' + saved['integration'])]:
            subprocess.run([terraform, 'state', 'rm', address], cwd=work, check=True, capture_output=True)
            result = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, address, value], cwd=work, env=env, text=True, capture_output=True, timeout=180)
            assert result.returncode == 0, (result.stdout + result.stderr)[-6000:]
        assert 'No changes' in run('plan', '-detailed-exitcode')
        variables += ['-var=domain=replacement.example.com']; run('apply', '-auto-approve'); check()
        assert outputs() == saved
        assert api.get_integration(ApiId=saved['api'], IntegrationId=saved['integration'])['TlsConfig'] == {'ServerNameToVerify':'replacement.example.com'}
        assert 'No changes' in run('plan', '-detailed-exitcode')
        process.kill(); process.wait(timeout=15); emulator(executable=binary)
        check(); assert 'No changes' in run('plan', '-detailed-exitcode')
        if private_gateway.independent:
            remote, _, _ = private_gateway.destination
            remote.kill(); remote.wait(timeout=15); private_gateway.start_destination()
            check(); assert 'No changes' in run('plan', '-detailed-exitcode')
            if private_gateway.ec2:
                remote, _, _ = private_gateway.ec2
                remote.kill(); remote.wait(timeout=15); private_gateway.start_ec2()
                check(); assert 'No changes' in run('plan', '-detailed-exitcode')
        if private_gateway.acm:
            remote, _, _ = private_gateway.acm
            remote.kill(); remote.wait(timeout=15); private_gateway.start_acm()
            check(); assert 'No changes' in run('plan', '-detailed-exitcode')
        variables += ['-var=tls_enabled=false']; run('apply', '-auto-approve'); check()
        assert 'TlsConfig' not in api.get_integration(ApiId=saved['api'], IntegrationId=saved['integration'])
        assert 'No changes' in run('plan', '-detailed-exitcode')
        variables[-1] = '-var=tls_enabled=true'; run('apply', '-auto-approve'); check()
        assert 'No changes' in run('plan', '-detailed-exitcode')
        run('destroy', '-auto-approve')
        assert api.get_apis()['Items'] == [] and api.get_vpc_links()['Items'] == []
