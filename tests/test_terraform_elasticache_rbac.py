import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_elasticache import runtime
from test_elasticache_replication import ready
from test_elasticache_rbac import PASSWORD, NEXT, login
from test_elasticache_tls import connect, command
from test_sns import client


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
def test_terraform_users_group_association_permissions_import_and_restart(emulator,tmp_path,version):
    binary=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process,endpoint,database=emulator('--redis-server',str(runtime()),executable=binary)
    api=client(endpoint,'elasticache')
    terraform=str(Path('.tools/terraform').resolve())
    work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/elasticache-rbac',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if version!='6.74.0':
        path=work/'main.tf';path.write_text(path.read_text().replace('= 6.74.0','= '+version))
        shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl',work/'.terraform.lock.hcl')
    variables={'password':PASSWORD}
    def run(*args):
        (work/'settings.auto.tfvars.json').write_text(json.dumps(variables))
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*(['-var=endpoint='+endpoint] if args[0]!='init' else []),*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    group=ready(api);writer=group['NodeGroups'][0]['PrimaryEndpoint']
    ca=database.with_suffix('.elasticache')/'tls'/'ca.crt'
    with login(writer,ca) as connection:
        assert command(connection,'SET','app:key','terraform')==b'+OK'
        assert command(connection,'WAIT','1','5000')==b':1'
        assert command(connection,'GET','unrelated').startswith(b'-NOPERM')
        for address,id in [('aws_elasticache_user.app','app'),('aws_elasticache_user_group.app','applications'),('aws_elasticache_user_group_association.app','applications,app')]:
            subprocess.check_call([terraform,'state','rm',address],cwd=work,stdout=subprocess.DEVNULL)
            run('import',address,id)
        run('apply','-auto-approve')
        assert 'No changes' in run('plan','-detailed-exitcode')
        variables.update(password=NEXT,access='on ~app:* -@all +get +ping')
        run('apply','-auto-approve')
        assert command(connection,'GET','app:key')==b'terraform'
        assert command(connection,'SET','app:key','denied').startswith(b'-NOPERM')
    with connect(writer,ca) as bad:
        assert command(bad,'AUTH','app',PASSWORD).startswith(b'-WRONGPASS')
    variables.update(nodes=3)
    run('apply','-auto-approve')
    process.kill();process.wait(timeout=15);emulator(executable=binary)
    group=ready(api)
    for member in group['NodeGroups'][0]['NodeGroupMembers']:
        with login(member['ReadEndpoint'],ca,password=NEXT) as connection:
            assert command(connection,'GET','app:key')==b'terraform'
            assert command(connection,'SET','app:key','denied').startswith(b'-NOPERM')
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert not api.describe_replication_groups()['ReplicationGroups']
    assert not api.describe_user_groups()['UserGroups']
    assert [u['UserId'] for u in api.describe_users()['Users']]==['default']
    assert {p.name for p in database.with_suffix('.elasticache').iterdir()}=={'tls'}
