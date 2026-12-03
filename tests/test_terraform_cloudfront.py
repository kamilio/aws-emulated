import json
import shutil
import subprocess
from pathlib import Path

import pytest
import requests

from test_cloudfront import client, origin


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
def test_terraform_cloudfront_origin_import_update_restart_destroy(emulator, tmp_path, origin, version):
    port, seen = origin
    process, endpoint, _ = emulator(); api = client(endpoint)
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/cloudfront', work)
    config = work / 'main.tf'; config.write_text(config.read_text().replace('= 6.74.0', '= ' + version))
    shutil.copyfile('tests/terraform/provider-compatibility/' + version + '.lock.hcl', work / '.terraform.lock.hcl')
    terraform = str(Path('.tools/terraform').resolve())
    variables = ['-var=endpoint=' + endpoint, '-var=origin_port=' + str(port)]
    def run(*args):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *(variables if args[0] != 'init' else []), *args[1:]], cwd=work, text=True, capture_output=True, timeout=240)
        assert result.returncode == 0, (result.stdout + result.stderr)[-20000:]
        return result.stdout
    def outputs():
        return {k: v['value'] for k,v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    run('init', '-lockfile=readonly'); run('apply', '-auto-approve')
    initial = outputs(); identifier = initial['distribution_id']
    assert initial['selected_cache_arn'].endswith('/' + initial['cache_id'])
    def traffic(revision, managed=False):
        result = requests.post(endpoint + '/_cloudfront/' + identifier + '/upload?keep=1&keep=2', data=b'\x00\xffterraform', headers={'X-Application': 'forwarded', 'Cookie': 'session=local'}, timeout=10)
        assert result.content == b'origin\x00\xff/upload?keep=1&keep=2\x00\xffterraform'
        if managed:
            assert 'X-Revision' not in result.headers
            assert result.headers['X-Frame-Options']=='SAMEORIGIN'
            assert result.headers['X-XSS-Protection']=='1; mode=block'
        else:assert result.headers['X-Revision'] == revision
        assert result.headers['X-Content-Type-Options'] == 'nosniff'
        headers = {k.lower(): v for k,v in seen[-1][2].items()}
        assert headers['x-application'] == 'forwarded' and headers['cookie'] == 'session=local'
    traffic('one')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    for resource, key in [('aws_cloudfront_distribution.app', 'distribution_id'), ('aws_cloudfront_cache_policy.app', 'cache_id'), ('aws_cloudfront_origin_request_policy.app', 'origin_id'), ('aws_cloudfront_response_headers_policy.app', 'response_id')]:
        subprocess.check_call([terraform, 'state', 'rm', resource], cwd=work, stdout=subprocess.DEVNULL)
        run('import', resource, initial[key])
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables.append('-var=revision=two'); run('apply', '-auto-approve')
    assert outputs() == initial; traffic('two')
    variables.append('-var=managed=true');run('apply','-auto-approve')
    assert outputs()==initial;traffic('two',managed=True)
    behavior=api.get_distribution(Id=identifier)['Distribution']['DistributionConfig']['DefaultCacheBehavior']
    assert behavior['CachePolicyId']=='658327ea-f89d-4fab-a63d-7e88639e58f6'
    assert behavior['OriginRequestPolicyId']=='b689b0a8-53d0-40ab-baf2-68738e2966ac'
    assert behavior['ResponseHeadersPolicyId']=='67f7725c-6f97-4210-82d7-5512b31e9d03'
    process.kill(); process.wait(timeout=10); emulator()
    assert 'No changes' in run('plan', '-detailed-exitcode'); traffic('two',managed=True)
    run('destroy', '-auto-approve')
    assert api.list_distributions()['DistributionList']['Quantity'] == 0
    for method, key in [('list_cache_policies','CachePolicyList'), ('list_origin_request_policies','OriginRequestPolicyList'), ('list_response_headers_policies','ResponseHeadersPolicyList')]:
        assert getattr(api,method)(Type='custom')[key]['Quantity'] == 0
