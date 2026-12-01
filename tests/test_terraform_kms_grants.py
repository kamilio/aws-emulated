import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
from test_kms_mac import client


@pytest.mark.parametrize('version', ['5.100.0', '6.74.0'])
def test_terraform_grants_import_replacement_restart_and_destroy(emulator, tmp_path, version):
    terraform = str(Path('.tools/terraform').resolve())
    binary = os.environ.get('AWS_MOCK_KMS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint)
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/kms-grants', work)
    main = work / 'main.tf'
    main.write_text(main.read_text().replace('= 6.74.0', '= ' + version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility') / (version + '.lock.hcl'), work / '.terraform.lock.hcl')
    variables = ['-var=endpoint=' + endpoint]
    def run(*args):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color',
            *(variables if args[0] != 'init' else []), *args[1:]], cwd=work,
            capture_output=True, text=True, timeout=420)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout
    def outputs():
        return {key: value['value'] for key, value in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    def grants(output, tenant):
        grants = {grant['GrantId']: grant for grant in api.list_grants(KeyId=output['key_arn'])['Grants']}
        assert set(grants) == {output['revoke_id'], output['retire_id']}
        assert grants[output['revoke_id']]['Constraints'] == {'EncryptionContextSubset': {'tenant': tenant}}
        assert grants[output['retire_id']]['Constraints'] == {'EncryptionContextEquals': {'tenant': tenant}}
        assert len(api.list_retirable_grants(RetiringPrincipal='arn:aws:iam::000000000000:role/operator')['Grants']) == 2
    run('init', '-lockfile=readonly'); run('apply', '-auto-approve')
    first = outputs(); grants(first, 'initial')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    for resource, identifier in [('revoke', first['key_id']), ('retire', first['key_arn'])]:
        address = 'aws_kms_grant.' + resource
        subprocess.run([terraform, 'state', 'rm', address], cwd=work, check=True, capture_output=True)
        run('import', address, identifier + ':' + first[resource + '_id'])
    # Restore Terraform's retire_on_delete option, which is not grant metadata.
    run('apply', '-auto-approve')
    assert outputs() == first and 'No changes' in run('plan', '-detailed-exitcode')
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    grants(first, 'initial')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=tenant=updated']; run('apply', '-auto-approve')
    second = outputs(); grants(second, 'updated')
    assert first['key_id'] == second['key_id']
    assert first['revoke_id'] != second['revoke_id'] and first['retire_id'] != second['retire_id']
    assert 'No changes' in run('plan', '-detailed-exitcode')
    # The provider retries a missing grant for three minutes before reporting drift.
    # Exercise that real waiter instead of changing ListGrants semantics to bypass it.
    api.revoke_grant(KeyId=second['key_arn'], GrantId=second['revoke_id'])
    run('apply', '-auto-approve'); grants(outputs(), 'updated')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert api.list_grants(KeyId=second['key_id'])['Grants'] == []
    assert api.describe_key(KeyId=second['key_id'])['KeyMetadata']['KeyState'] == 'PendingDeletion'
    import sqlite3
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM kms_grant_tokens').fetchone()[0] == 0
