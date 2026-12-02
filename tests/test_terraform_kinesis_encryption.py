import json
import shutil
import sqlite3
import subprocess
from pathlib import Path

import pytest
from test_kinesis_encryption import start, put
from test_kinesis import iterator
from test_sns import client
from test_discovered_logs import services


@pytest.mark.parametrize('independent',[False,True])
@pytest.mark.parametrize('version', ['5.100.0', '6.74.0'])
def test_terraform_encryption_import_key_changes_restart_and_destroy(emulator, services, tmp_path, version, independent):
    if independent:
        key_process,key_endpoint,_=services('kms')
        process,endpoint,database=services('kinesis')
    else:
        process,endpoint,database=start(emulator)
        key_endpoint=endpoint
    api,kms=client(endpoint,'kinesis'),client(key_endpoint,'kms')
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/kinesis-encryption', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    main = work / 'main.tf'
    main.write_text(main.read_text().replace('= 6.74.0', '= ' + version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility') / (version + '.lock.hcl'), work / '.terraform.lock.hcl')
    terraform = str(Path('.tools/terraform').resolve())
    base_variables = ['-var=endpoint=' + endpoint, '-var=service_endpoints=' + json.dumps({'kinesis':endpoint,'kms':key_endpoint})]
    variables = base_variables.copy()

    def run(*args):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *(variables if args[0] != 'init' else []), *args[1:]], cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    def output():
        return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}

    run('init', '-lockfile=readonly')
    run('apply', '-auto-approve')
    values = output()
    name = values['name']
    written = put(api, b'alias', name=name)
    saved = iterator(api, written['ShardId'], name=name)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    subprocess.check_call([terraform, 'state', 'rm', 'aws_kinesis_stream.events'], cwd=work, stdout=subprocess.DEVNULL)
    run('import', 'aws_kinesis_stream.events', name)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    expected = [b'alias']
    for mode in ['alias_arn', 'key', 'none', 'managed']:
        variables[:] = [*base_variables, '-var=encryption=' + mode]
        run('apply', '-auto-approve')
        assert 'No changes' in run('plan', '-detailed-exitcode')
        key = output().get('key')
        summary = api.describe_stream_summary(StreamName=name)['StreamDescriptionSummary']
        assert summary.get('KeyId') == key
        written = put(api, mode.encode(), name=name)
        assert written['EncryptionType'] == ('NONE' if mode == 'none' else 'KMS')
        with sqlite3.connect(database) as db:
            stored, stored_key = db.execute('SELECT data,kms_key FROM kinesis_records ORDER BY seq DESC LIMIT 1').fetchone()
            if key:
                assert stored_key == kms.describe_key(KeyId=key)['KeyMetadata']['Arn'] and stored != mode.encode()
            else:
                assert stored_key is None and stored == mode.encode()
        expected.append(mode.encode())
        assert [r['Data'] for r in api.get_records(ShardIterator=saved)['Records']] == expected
    process.terminate(); process.wait(timeout=10)
    if independent:
        services('kinesis')
        key_process.terminate();key_process.wait(timeout=10);services('kms')
    else:start(emulator)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert [r['Data'] for r in api.get_records(ShardIterator=saved)['Records']] == expected
    run('destroy', '-auto-approve')
    assert api.list_streams()['StreamNames'] == []
    assert all(alias['AliasName'].startswith('alias/aws/') for alias in kms.list_aliases()['Aliases'])
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM kinesis_records').fetchone()[0] == 0
