import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
from test_kms_mac import client


@pytest.mark.parametrize('version', ['5.100.0', '6.74.0'])
def test_terraform_mac_import_updates_replacement_restart_and_destroy(emulator, tmp_path, version):
    terraform = str(Path('.tools/terraform').resolve())
    binary = os.environ.get('AWS_MOCK_KMS_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint)
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/kms-mac', work)
    main = work / 'main.tf'; main.write_text(main.read_text().replace('= 6.74.0', '= ' + version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility') / (version + '.lock.hcl'), work / '.terraform.lock.hcl')
    variables = ['-var=endpoint=' + endpoint]
    def run(*args):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color',
            *(variables if args[0] != 'init' else []), *args[1:]], cwd=work,
            capture_output=True, text=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout
    def outputs():
        return {key: value['value'] for key, value in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    def authenticated(output):
        assert output['key_usage'] == 'GENERATE_VERIFY_MAC'
        algorithm = output['key_spec'].replace('HMAC_', 'HMAC_SHA_')
        args = dict(Message=b'Terraform MAC', MacAlgorithm=algorithm)
        response = api.generate_mac(KeyId='alias/terraform-mac', **args)
        assert response['KeyId'] == output['key_arn']
        assert api.verify_mac(KeyId=output['key_id'], Mac=response['Mac'], **args)['MacValid']
        return response['Mac']
    run('init', '-lockfile=readonly'); run('apply', '-auto-approve')
    first = outputs(); mac = authenticated(first)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    for resource, identifier in [('aws_kms_key.mac', first['key_id']), ('aws_kms_alias.mac', 'alias/terraform-mac')]:
        subprocess.run([terraform, 'state', 'rm', resource], cwd=work, check=True, capture_output=True)
        run('import', resource, identifier)
    # Restore Terraform-only deletion-window and policy-safety options after import.
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=label=updated']; run('apply', '-auto-approve')
    assert outputs() == first and authenticated(first) == mac
    assert api.describe_key(KeyId=first['key_id'])['KeyMetadata']['Description'] == 'Local MAC updated'
    assert {tag['TagKey']: tag['TagValue'] for tag in api.list_resource_tags(KeyId=first['key_id'])['Tags']} == {'Environment': 'local', 'Stage': 'updated'}
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert authenticated(first) == mac
    variables += ['-var=key_spec=HMAC_512']; run('apply', '-auto-approve')
    second = outputs()
    assert second['key_id'] != first['key_id'] and len(authenticated(second)) == 64
    assert api.describe_key(KeyId=first['key_id'])['KeyMetadata']['KeyState'] == 'PendingDeletion'
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert all(alias['AliasName'].startswith('alias/aws/') for alias in api.list_aliases()['Aliases'])
    assert api.describe_key(KeyId=second['key_id'])['KeyMetadata']['KeyState'] == 'PendingDeletion'
