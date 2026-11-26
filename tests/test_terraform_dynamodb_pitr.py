import json
from pathlib import Path
import shutil
import subprocess

import pytest
from test_dynamodb_pitr import client, items, put, recovery


@pytest.mark.parametrize('version', ['5.100.0', '6.70.0'])
def test_terraform_pitr_restores_import_retention_disable_restart_destroy(emulator, tmp_path, version):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    process, endpoint, _ = emulator(); ddb = client(endpoint)
    work = tmp_path / 'terraform'; shutil.copytree('tests/terraform/dynamodb-pitr', work)
    if version != '6.70.0':
        main = work / 'main.tf'; main.write_text(main.read_text().replace('6.70.0', version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility') / (version + '.lock.hcl'), work / '.terraform.lock.hcl')
    variables = ['-var=endpoint=' + endpoint]
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color', *(variables if args[0] != 'init' else [])], cwd=work, capture_output=True, text=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    def outputs():
        return {key: value['value'] for key, value in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    run('init', '-lockfile=readonly'); run('apply', '-auto-approve')
    first = outputs(); source = first['table']
    assert first['recovery'] == [{'enabled': True, 'recovery_period_in_days': 7}]
    assert 'No changes' in run('plan', '-detailed-exitcode')
    put(ddb, 'configuration', 'original', name=source)
    at = recovery(ddb, source)['LatestRestorableDateTime'].isoformat()
    put(ddb, 'configuration', 'changed', name=source)
    variables += ['-var=restore=true', '-var=restore_time=' + at]
    run('apply', '-auto-approve')
    restored = outputs()['restored']
    assert items(ddb, restored['historic'])['configuration']['value'] == {'S': 'original'}
    assert items(ddb, restored['latest'])['configuration']['value'] == {'S': 'changed'}
    # Restore APIs omit tags; these provider versions apply configured tags on the next apply.
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    subprocess.run([terraform, 'state', 'rm', 'aws_dynamodb_table.source'], cwd=work, check=True, capture_output=True)
    imported = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, 'aws_dynamodb_table.source', source], cwd=work, capture_output=True, text=True, timeout=120)
    assert imported.returncode == 0, imported.stdout + imported.stderr
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=days=2']; run('apply', '-auto-approve')
    assert outputs()['recovery'] == [{'enabled': True, 'recovery_period_in_days': 2}]
    process.kill(); process.wait(timeout=15); emulator()
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert items(ddb, restored['historic'])['configuration']['value'] == {'S': 'original'}
    variables += ['-var=enabled=false']; run('apply', '-auto-approve')
    assert recovery(ddb, source) == {'PointInTimeRecoveryStatus': 'DISABLED'}
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=enabled=true', '-var=days=14']; run('apply', '-auto-approve')
    assert outputs()['recovery'] == [{'enabled': True, 'recovery_period_in_days': 14}]
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert ddb.list_tables()['TableNames'] == []
