"""Existing CloudFront Terraform resources drive native WS/WSS applications."""
import asyncio
import json
import shutil
import ssl
import subprocess
from pathlib import Path

import pytest
import requests
from websockets.asyncio.client import connect

from test_cloudfront import client
from test_cloudfront_https import details
from test_discovered_logs import services
from test_elbv2_websocket import backend, ws


@pytest.mark.parametrize('version', ['5.100.0', '6.74.0'])
def test_terraform_websocket_import_update_restart_destroy(services, tmp_path, version):
    process, endpoint, _ = services('cloudfront')
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/cloudfront', work)
    config = work / 'main.tf'; config.write_text(config.read_text().replace('= 6.74.0', '= ' + version))
    shutil.copyfile('tests/terraform/provider-compatibility/' + version + '.lock.hcl', work / '.terraform.lock.hcl')
    terraform = str(Path('.tools/terraform').resolve())
    with backend('original') as (port, _), backend('updated') as (other, _):
        variables = ['-var=endpoint=' + endpoint, '-var=origin_port=' + str(port)]
        def run(*args):
            result = subprocess.run([terraform, args[0], '-input=false', '-no-color',
                *(variables if args[0] != 'init' else []), *args[1:]], cwd=work,
                text=True, capture_output=True, timeout=240)
            assert result.returncode == 0, (result.stdout + result.stderr)[-20000:]
            return result.stdout
        def outputs():
            return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
        run('init', '-lockfile=readonly'); run('apply', '-auto-approve')
        initial = outputs(); identifier = initial['distribution_id']
        url = endpoint + '/_cloudfront/' + identifier
        tls_port, ca = details(endpoint); name = identifier.lower() + '.cloudfront.localhost'
        def traffic(label):
            assert requests.get(url + '/plain', timeout=5).json() == {'backend': label}
            with ws(url, '/socket?keep=1&keep=2') as connection:
                seen = json.loads(connection.recv(timeout=5))
                assert seen['backend'] == label and seen['path'] == '/socket?keep=1&keep=2'
                connection.send(b'\x00\xffTerraform'); assert connection.recv(timeout=5) == b'\x00\xffTerraform'
            async def encrypted():
                async with connect(f'wss://{name}:{tls_port}/socket?keep=1&keep=2',
                        host='127.0.0.1', server_hostname=name, ssl=ssl.create_default_context(cadata=ca),
                        proxy=None, open_timeout=5, close_timeout=1) as connection:
                    seen = json.loads(await asyncio.wait_for(connection.recv(), 5))
                    assert seen['backend'] == label and seen['path'] == '/socket?keep=1&keep=2'
                    await connection.send(b'\x00\xffTerraform')
                    assert await asyncio.wait_for(connection.recv(), 5) == b'\x00\xffTerraform'
            asyncio.run(encrypted())
        traffic('original')
        assert 'No changes' in run('plan', '-detailed-exitcode')
        for resource, key in [('aws_cloudfront_distribution.app', 'distribution_id'), ('aws_cloudfront_cache_policy.app', 'cache_id'),
                              ('aws_cloudfront_origin_request_policy.app', 'origin_id'), ('aws_cloudfront_response_headers_policy.app', 'response_id')]:
            subprocess.check_call([terraform, 'state', 'rm', resource], cwd=work, stdout=subprocess.DEVNULL)
            run('import', resource, initial[key])
        assert 'No changes' in run('plan', '-detailed-exitcode')
        with ws(url) as established:
            assert json.loads(established.recv(timeout=5))['backend'] == 'original'
            variables += ['-var=origin_port=' + str(other), '-var=revision=two', '-var=managed=true']
            run('apply', '-auto-approve')
            established.send('retained'); assert established.recv(timeout=5) == 'retained'
            traffic('updated')
        assert outputs() == initial
        process.kill(); process.wait(timeout=10); services('cloudfront')
        assert details(endpoint) == (tls_port, ca)
        traffic('updated'); assert 'No changes' in run('plan', '-detailed-exitcode')
        run('destroy', '-auto-approve')
        assert client(endpoint).list_distributions()['DistributionList']['Quantity'] == 0
        assert requests.get(url + '/plain', timeout=5).status_code == 404
