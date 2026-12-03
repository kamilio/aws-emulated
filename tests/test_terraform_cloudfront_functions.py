import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

from test_cloudfront import client as cloudfront
from test_cloudfront_functions import code
from test_cloudfront_keyvaluestore import failure
from test_discovered_logs import services


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
@pytest.mark.parametrize('independent', [True, False])
def test_function_terraform_lifecycle(emulator, services, tmp_path, version, independent):
    if independent:
        owner, _, _ = services('cloudfront-keyvaluestore')
        front, endpoint, _ = services('cloudfront')
    else:
        binary = os.environ.get('AWS_MOCK_KVS_FULL_BINARY')
        if not binary: pytest.skip('Set AWS_MOCK_KVS_FULL_BINARY')
        front, endpoint, _ = emulator(executable=binary); owner = None
    work = tmp_path / 'terraform'; shutil.copytree('tests/terraform/cloudfront-functions', work)
    config = work / 'main.tf'; source = config.read_text().replace('= 6.74.0', '= ' + version)
    if version.startswith('5.'):
        source = '\n'.join(line for line in source.splitlines() if not line.strip().startswith('tags ')) + '\n'
    config.write_text(source)
    shutil.copyfile('tests/terraform/provider-compatibility/' + version + '.lock.hcl', work / '.terraform.lock.hcl')
    terraform = str(Path('.tools/terraform').resolve()); variables = ['-var=endpoint=' + endpoint]
    def run(*args):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *(variables if args[0] != 'init' else []), *args[1:]], cwd=work, capture_output=True, text=True, timeout=240)
        assert result.returncode == 0, (result.stdout + result.stderr)[-20000:]
        return result.stdout
    def outputs():
        return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    run('init', '-lockfile=readonly'); run('apply', '-auto-approve')
    cf = cloudfront(endpoint); saved = outputs()
    assert code(cf) == code(cf, stage='LIVE') == saved['code'].encode()
    def association(stage):
        return cf.describe_function(Name='application', Stage=stage)['FunctionSummary']['FunctionConfig'].get('KeyValueStoreAssociations', {}).get('Items', [])
    assert association('LIVE') == [{'KeyValueStoreARN': saved['primary']}]
    assert 'No changes' in run('plan', '-detailed-exitcode')
    for resource, name in [('aws_cloudfront_function.application', 'application'), ('aws_cloudfront_key_value_store.primary', 'primary'), ('aws_cloudfront_key_value_store.replacement', 'replacement')]:
        subprocess.check_call([terraform, 'state', 'rm', resource], cwd=work, stdout=subprocess.DEVNULL)
        run('import', resource, name)
    run('apply', '-auto-approve'); assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=revision=two', '-var=publish=false']; run('apply', '-auto-approve')
    assert code(cf) == outputs()['code'].encode() and code(cf, stage='LIVE') == saved['code'].encode()
    assert association('DEVELOPMENT') == [{'KeyValueStoreARN': saved['replacement']}]
    assert association('LIVE') == [{'KeyValueStoreARN': saved['primary']}]
    primary = cf.describe_key_value_store(Name='primary')
    failure('CannotDeleteEntityWhileInUse', cf.delete_key_value_store, Name='primary', IfMatch=primary['ETag'])
    # A changed development version does not publish itself, including through restart.
    front.kill(); front.wait(timeout=10)
    if independent:
        owner.kill(); owner.wait(timeout=10); services('cloudfront-keyvaluestore'); services('cloudfront')
    else: emulator(executable=binary)
    assert code(cf, stage='LIVE') == saved['code'].encode()
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables[-1] = '-var=publish=true'; run('apply', '-auto-approve')
    assert code(cf) == code(cf, stage='LIVE') == outputs()['code'].encode()
    assert association('LIVE') == [{'KeyValueStoreARN': saved['replacement']}]
    # External changes to DEVELOPMENT are repaired and published by the resource.
    etag = cf.describe_function(Name='application')['ETag']
    cf.update_function(Name='application', IfMatch=etag, FunctionCode=b'drift', FunctionConfig={'Comment': 'drift', 'Runtime': 'cloudfront-js-2.0'})
    run('apply', '-auto-approve')
    assert code(cf) == code(cf, stage='LIVE') == outputs()['code'].encode()
    variables.append('-var=attach=false'); run('apply', '-auto-approve')
    assert association('LIVE') == association('DEVELOPMENT') == []
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert cf.list_functions()['FunctionList']['Quantity'] == 0
    assert cf.list_key_value_stores()['KeyValueStoreList']['Quantity'] == 0
