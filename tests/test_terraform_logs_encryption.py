import json
import shutil
import sqlite3
import subprocess
import time
from pathlib import Path

import pytest
from test_logs_encryption import start, put, read
from test_logs import client, messages
from test_sns import client as service
from test_discovered_logs import services


@pytest.mark.parametrize('independent', [False, True])
@pytest.mark.parametrize('version', ['5.100.0', '6.74.0'])
def test_terraform_logs_key_import_changes_restart_and_destroy(emulator, services, tmp_path, version, independent):
    if independent:
        key_process, key_endpoint, _ = services('kms')
        process, endpoint, database = services('logs')
    else:
        process, endpoint, database = start(emulator)
        key_endpoint = endpoint
    api, kms = client(endpoint), service(key_endpoint, 'kms')
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/logs-encryption', work)
    main = work / 'main.tf'
    main.write_text(main.read_text().replace('= 6.74.0', '= '+version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility') / (version+'.lock.hcl'), work / '.terraform.lock.hcl')
    terraform = str(Path('.tools/terraform').resolve())
    base_variables = ['-var=endpoint='+endpoint, '-var=service_endpoints='+json.dumps({'logs':endpoint,'kms':key_endpoint})]
    variables = base_variables.copy()

    def run(*args):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *(variables if args[0] != 'init' else []), *args[1:]], cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout+result.stderr
        return result.stdout

    def output():
        return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}

    run('init', '-lockfile=readonly')
    run('apply', '-auto-approve')
    name = output()['name']
    assert 'No changes' in run('plan', '-detailed-exitcode')
    subprocess.check_call([terraform, 'state', 'rm', 'aws_cloudwatch_log_group.app'], cwd=work, stdout=subprocess.DEVNULL)
    run('import', 'aws_cloudwatch_log_group.app', name)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    expected = []
    used_keys = set()
    stamp = int(time.time()*1000)-10000
    for index, mode in enumerate(['first', 'second', 'none', 'first']):
        variables[:] = [*base_variables, '-var=encryption='+mode]
        run('apply', '-auto-approve')
        assert 'No changes' in run('plan', '-detailed-exitcode')
        key = output().get('key')
        if key: used_keys.add(key)
        assert api.describe_log_groups(logGroupNamePrefix=name)['logGroups'][0].get('kmsKeyId') == key
        value = mode+'-'+str(index)
        put(api, name, [value], stamp+index)
        expected.append(value)
        with sqlite3.connect(database) as db:
            stored = db.execute('SELECT message,kms_key,ciphertext FROM logs_events ORDER BY id DESC LIMIT 1').fetchone()
        if key:
            assert stored[0] == '' and stored[1] == key and value.encode() not in stored[2]
        else:
            assert stored == (value, None, None)
    process.kill(); process.wait(timeout=10)
    if independent:
        services('logs')
        key_process.kill(); key_process.wait(timeout=10); services('kms')
    else: start(emulator)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert messages(read(api, name)) == expected
    run('destroy', '-auto-approve')
    assert api.describe_log_groups()['logGroups'] == []
    assert len(used_keys) == 2
    assert all(kms.describe_key(KeyId=key)['KeyMetadata']['KeyState'] == 'PendingDeletion' for key in used_keys)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM logs_events').fetchone()[0] == 0
