import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_elasticache import runtime
from test_elasticache_auth import NEW_TOKEN, check
from test_elasticache_optional_auth import optional, closed
from test_elasticache_replication import ready
from test_elasticache_rbac import users, login
from test_elasticache_tls import TOKEN, connect, command
from test_sns import client


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
def test_terraform_optional_auth_set_rbac_and_import(emulator, tmp_path, version):
    binary = os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process, endpoint, database = emulator('--redis-server', str(runtime()), executable=binary)
    api = client(endpoint, 'elasticache'); users(api)
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path/'terraform'
    shutil.copytree('tests/terraform/elasticache-tls', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if version != '6.74.0':
        path = work/'main.tf'; path.write_text(path.read_text().replace('= 6.74.0', '= '+version))
        shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl', work/'.terraform.lock.hcl')
    variables = {'auth_token': None, 'auth_strategy': None}
    def run(*args, expected=0):
        (work/'settings.auto.tfvars.json').write_text(json.dumps(variables))
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color',
            *(['-var=endpoint='+endpoint] if args[0]!='init' else []), *args[1:]],
            cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == expected, result.stdout+result.stderr
        return result.stdout+result.stderr
    run('init', '-lockfile=readonly'); run('apply', '-auto-approve')
    name = 'terraform-tls'; group = ready(api, name)
    ca = database.with_suffix('.elasticache')/'tls'/'ca.crt'
    writer = group['NodeGroups'][0]['PrimaryEndpoint']
    with connect(writer, ca) as anonymous:
        assert command(anonymous, 'SET', 'durable', 'preserved') == b'+OK'
        assert command(anonymous, 'SET', 'app:key', 'terraform') == b'+OK'
        assert command(anonymous, 'WAIT', '1', '5000') == b':1'
        variables.update(auth_token=TOKEN, auth_strategy='ROTATE')
        run('apply', '-auto-approve'); optional(ready(api, name), ca, [TOKEN])
        subprocess.check_call([terraform, 'state', 'rm', 'aws_elasticache_replication_group.cache'], cwd=work, stdout=subprocess.DEVNULL)
        run('import', 'aws_elasticache_replication_group.cache', name)
        run('apply', '-auto-approve')
        assert 'No changes' in run('plan', '-detailed-exitcode')
        with connect(writer, ca) as authenticated:
            assert command(authenticated, 'AUTH', TOKEN) == b'+OK'
            variables.update(auth_strategy='SET')
            run('apply', '-auto-approve'); closed(anonymous)
            check(ready(api, name), ca, [TOKEN], [NEW_TOKEN])
            assert command(authenticated, 'GET', 'durable') == b'preserved'
    variables.update(auth_token=None, auth_strategy='DELETE', user_group_ids=['applications'])
    if version == '5.100.0':
        # Provider 5 sends membership and DELETE in separate requests. AWS
        # requires a combined request; provider 6 fixes this. Do not silently
        # remove AUTH when a client omitted DELETE from its membership update.
        assert 'InvalidParameterCombination' in run('apply', '-auto-approve', expected=1)
        group = ready(api, name)
        assert group['AuthTokenEnabled'] and group['UserGroupIds'] == []
        check(group, ca, [TOKEN], [NEW_TOKEN])
        variables.update(auth_token=TOKEN, auth_strategy='SET', user_group_ids=None)
        run('apply', '-auto-approve')
    else:
        run('apply', '-auto-approve'); group = ready(api, name)
        assert not group['AuthTokenEnabled'] and group['UserGroupIds'] == ['applications']
        with login(writer, ca) as app:
            assert command(app, 'GET', 'app:key') == b'terraform'
            assert command(app, 'GET', 'durable').startswith(b'-NOPERM')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables.update(auth_token=NEW_TOKEN, auth_strategy='ROTATE', user_group_ids=None)
    def rotated():
        if version == '5.100.0': check(ready(api, name), ca, [TOKEN, NEW_TOKEN])
        else: optional(ready(api, name), ca, [NEW_TOKEN])
    run('apply', '-auto-approve'); rotated()
    variables.update(nodes=3)
    run('apply', '-auto-approve'); rotated()
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    rotated()
    variables.update(auth_strategy='SET')
    run('apply', '-auto-approve'); check(ready(api, name), ca, [NEW_TOKEN], [TOKEN])
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    api.delete_user_group(UserGroupId='applications'); api.delete_user(UserId='app'); api.delete_user(UserId='disabled')
    assert not api.describe_replication_groups()['ReplicationGroups']
    assert {path.name for path in database.with_suffix('.elasticache').iterdir()} == {'tls'}
