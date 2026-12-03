import json
import shutil
import subprocess
from pathlib import Path

import pytest

from test_cloudfront import client, origin
from test_cloudfront_signed import private_key, public_pem, signed, fetch


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
def test_signed_content_terraform_lifecycle(emulator, origin, tmp_path, version):
    process, endpoint, _ = emulator(); api = client(endpoint); port, seen = origin
    primary, replacement = private_key(), private_key('ec')
    work = tmp_path / 'terraform'; shutil.copytree('tests/terraform/cloudfront-signed', work)
    config = work / 'main.tf'; config.write_text(config.read_text().replace('= 6.74.0', '= ' + version))
    shutil.copyfile('tests/terraform/provider-compatibility/' + version + '.lock.hcl', work / '.terraform.lock.hcl')
    variables = {'endpoint': endpoint, 'origin_port': port, 'public_key': public_pem(primary), 'replacement_key': public_pem(replacement)}
    values = work / 'terraform.tfvars.json'; values.write_text(json.dumps(variables))
    terraform = str(Path('.tools/terraform').resolve())
    def run(*args):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *args[1:]], cwd=work, capture_output=True, text=True, timeout=240)
        assert result.returncode == 0, (result.stdout + result.stderr)[-18000:]
        return result.stdout
    def outputs():
        return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    run('init', '-lockfile=readonly'); run('apply', '-auto-approve'); initial = outputs()
    path = '/private/terraform?version=one'
    old = signed(primary, initial['key'], endpoint + path)
    def request(signature): return fetch(endpoint, initial['distribution'], path, values=signature)[0]
    assert request(old) == 200
    assert fetch(endpoint,initial['distribution'],path)[0] == 403
    assert 'No changes' in run('plan', '-detailed-exitcode')
    for resource, identifier in [('aws_cloudfront_public_key.primary', initial['key']), ('aws_cloudfront_public_key.replacement', initial['replacement']), ('aws_cloudfront_key_group.application', initial['group']), ('aws_cloudfront_distribution.application', initial['distribution'])]:
        subprocess.check_call([terraform, 'state', 'rm', resource], cwd=work, stdout=subprocess.DEVNULL)
        run('import', resource, identifier)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables.update(revision='two', rotate=True); values.write_text(json.dumps(variables)); run('apply', '-auto-approve')
    assert outputs() == initial
    current = signed(replacement, initial['replacement'], endpoint + path, algorithm='SHA256')
    assert request(old) == 403 and request(current) == 200
    process.kill(); process.wait(timeout=10); emulator()
    assert request(current) == 200 and 'No changes' in run('plan', '-detailed-exitcode')
    group = api.get_key_group(Id=initial['group'])
    api.update_key_group(Id=initial['group'], IfMatch=group['ETag'], KeyGroupConfig={'Name': 'drift', 'Items': [initial['key']], 'Comment': 'drift'})
    assert request(old) == 200 and request(current) == 403
    run('apply', '-auto-approve'); assert request(old) == 403 and request(current) == 200
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert api.list_public_keys()['PublicKeyList']['Quantity'] == api.list_key_groups()['KeyGroupList']['Quantity'] == api.list_distributions()['DistributionList']['Quantity'] == 0
