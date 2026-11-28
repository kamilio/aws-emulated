import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_elasticache import runtime
from test_elasticache_replication import ready
from test_elasticache_tls import TOKEN, connect, command
from test_elasticache_auth import NEW_TOKEN, check
from test_sns import client


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
def test_terraform_tls_auth_import_rotation_scaling_restart_and_destroy(emulator, tmp_path, version):
    binary = os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process, endpoint, database = emulator('--redis-server', str(runtime()), executable=binary)
    api = client(endpoint, 'elasticache')
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path/'terraform'
    shutil.copytree('tests/terraform/elasticache-tls', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if version != '6.74.0':
        path = work/'main.tf'; path.write_text(path.read_text().replace('= 6.74.0', '= '+version))
        shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl', work/'.terraform.lock.hcl')
    variables = {'auth_token': TOKEN}
    def run(*args, expected=0):
        (work/'settings.auto.tfvars.json').write_text(json.dumps(variables))
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color',
            *(['-var=endpoint='+endpoint] if args[0]!='init' else []), *args[1:]],
            cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == expected, result.stdout+result.stderr
        return result.stdout+result.stderr
    def output(name): return json.loads(subprocess.check_output([terraform, 'output', '-json', name], cwd=work))
    run('init', '-lockfile=readonly'); run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    name = output('id')
    group = ready(api, name)
    ca = database.with_suffix('.elasticache')/'tls'/'ca.crt'
    trust = ca.read_bytes()
    writer = group['NodeGroups'][0]['PrimaryEndpoint']
    with connect(writer, ca) as connection:
        assert command(connection, 'AUTH', TOKEN) == b'+OK'
        assert command(connection, 'SET', 'durable', 'preserved') == b'+OK'
        assert command(connection, 'WAIT', '1', '5000') == b':1'
    subprocess.check_call([terraform, 'state', 'rm', 'aws_elasticache_replication_group.cache'], cwd=work, stdout=subprocess.DEVNULL)
    run('import', 'aws_elasticache_replication_group.cache', name)
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    check(ready(api, name), ca, [TOKEN])
    variables.update(tls_mode='preferred', auth_token=NEW_TOKEN)
    assert 'InvalidParameterValue' in run('apply', '-auto-approve', expected=1)
    assert ready(api, name)['TransitEncryptionMode'] == 'required'
    check(ready(api, name), ca, [TOKEN], [NEW_TOKEN])
    variables.update(tls_mode='required', auth_token=TOKEN)
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables.update(auth_token=NEW_TOKEN)
    run('apply', '-auto-approve')
    check(ready(api, name), ca, [TOKEN, NEW_TOKEN])
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables.update(auth_strategy='SET')
    run('apply', '-auto-approve')
    check(ready(api, name), ca, [NEW_TOKEN], [TOKEN])
    variables.update(nodes=3)
    run('apply', '-auto-approve')
    group = ready(api, name)
    assert len(group['MemberClusters']) == 3
    with connect(writer, ca) as connection:
        assert command(connection, 'AUTH', NEW_TOKEN) == b'+OK'
        assert command(connection, 'SET', 'durable', 'preserved') == b'+OK'
        assert command(connection, 'WAIT', '2', '5000') == b':2'
    check(group, ca, [NEW_TOKEN], [TOKEN])
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    group = ready(api, name)
    assert group['NodeGroups'][0]['PrimaryEndpoint'] == writer and ca.read_bytes() == trust
    check(group, ca, [NEW_TOKEN], [TOKEN])
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert not api.describe_replication_groups()['ReplicationGroups']
    assert not api.describe_cache_clusters()['CacheClusters']
    assert {path.name for path in database.with_suffix('.elasticache').iterdir()} == {'tls'}
