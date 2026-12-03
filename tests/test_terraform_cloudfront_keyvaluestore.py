import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

from test_cloudfront import client as cloudfront
from test_cloudfront_keyvaluestore import client
from test_discovered_logs import services


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
@pytest.mark.parametrize('independent', [True, False])
def test_keyvaluestore_terraform_lifecycle(emulator, services, tmp_path, version, independent):
    if independent:
        owner, data_endpoint, _ = services('cloudfront-keyvaluestore')
        front, endpoint, _ = services('cloudfront')
    else:
        binary = os.environ.get('AWS_MOCK_KVS_FULL_BINARY')
        if not binary: pytest.skip('Set AWS_MOCK_KVS_FULL_BINARY')
        front, endpoint, _ = emulator(executable=binary); owner = None; data_endpoint = endpoint
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/cloudfront-keyvaluestore', work)
    config = work / 'main.tf'
    configuration = config.read_text().replace('= 6.74.0', '= ' + version)
    # Provider 5 exposes the store but predates its resource tags argument.
    if version.startswith('5.'):
        configuration = configuration.replace('  tags    = { Revision = var.revision }\n', '')
    config.write_text(configuration)
    shutil.copyfile('tests/terraform/provider-compatibility/' + version + '.lock.hcl', work / '.terraform.lock.hcl')
    terraform = str(Path('.tools/terraform').resolve())
    variables = ['-var=cloudfront_endpoint=' + endpoint, '-var=data_endpoint=' + data_endpoint]
    def run(*args):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *(variables if args[0] != 'init' else []), *args[1:]],
                                cwd=work, capture_output=True, text=True, timeout=240)
        assert result.returncode == 0, (result.stdout + result.stderr)[-20000:]
        return result.stdout
    def outputs():
        return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    run('init', '-lockfile=readonly'); run('apply', '-auto-approve')
    saved = outputs()
    data = client(data_endpoint); cf = cloudfront(endpoint)
    def pairs():
        rows = [row for page in data.get_paginator('list_keys').paginate(KvsARN=saved['exclusive']) for row in page['Items']]
        return {row['Key']: row['Value'] for row in rows}
    def contents(revision):
        assert data.get_key(KvsARN=saved['individual'], Key='routes/index.html')['Value'] == revision
        assert pairs() == {f'route/{i:03}': f'{revision}-{i}' for i in range(41 if revision == 'one' else 31)}
    contents('one'); assert 'No changes' in run('plan', '-detailed-exitcode')
    for resource, identifier in [('aws_cloudfront_key_value_store.individual', 'individual'), ('aws_cloudfront_key_value_store.exclusive', 'exclusive'),
                                 ('aws_cloudfrontkeyvaluestore_key.route', saved['key_id']), ('aws_cloudfrontkeyvaluestore_keys_exclusive.routes', saved['exclusive'])]:
        subprocess.check_call([terraform, 'state', 'rm', resource], cwd=work, stdout=subprocess.DEVNULL)
        run('import', resource, identifier)
    # max_batch_size is a provider-only option; import restores its default of 50.
    imported = json.loads(subprocess.check_output([terraform, 'show', '-json'], cwd=work))
    exclusive = next(r for r in imported['values']['root_module']['resources'] if r['address'] == 'aws_cloudfrontkeyvaluestore_keys_exclusive.routes')
    assert exclusive['values']['max_batch_size'] in (None, 50)
    run('apply', '-auto-approve'); contents('one'); assert 'No changes' in run('plan', '-detailed-exitcode')
    variables.append('-var=revision=two'); run('apply', '-auto-approve')
    if version.startswith('5.'):
        # Provider 5 compares complete pairs, puts changed values, then deletes
        # the old keys in separate API calls. Verify that upstream bug explicitly.
        assert pairs() == {}
        run('apply', '-auto-approve')
    contents('two')
    assert outputs() == saved
    # The exclusive resource removes out-of-band keys and restores changed values.
    current = data.describe_key_value_store(KvsARN=saved['exclusive'])['ETag']
    data.update_keys(KvsARN=saved['exclusive'], IfMatch=current, Puts=[{'Key': 'unexpected', 'Value': 'drift'}, {'Key': 'route/000', 'Value': 'drift'}])
    run('apply', '-auto-approve')
    if version.startswith('5.'):
        assert pairs() == {f'route/{i:03}': f'two-{i}' for i in range(1, 31)}
        run('apply', '-auto-approve')
    contents('two')
    front.kill(); front.wait(timeout=10)
    if independent:
        assert data.get_key(KvsARN=saved['individual'], Key='routes/index.html')['Value'] == 'two'
        owner.kill(); owner.wait(timeout=10); services('cloudfront-keyvaluestore'); services('cloudfront')
    else: emulator(executable=binary)
    contents('two'); assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert cf.list_key_value_stores()['KeyValueStoreList']['Quantity'] == 0
