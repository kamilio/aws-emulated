import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_rds import client
from test_rds_instances import postgres, sql
from test_rds_restore import restore
from test_rds_snapshots import start, archive

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Set AWS_MOCK_TEST_RDS=1 for native PostgreSQL integration')


@pytest.mark.parametrize('version', ['6.74.0','5.100.0'])
def test_terraform_destroy_preserves_restorable_final_snapshot(emulator,postgres,tmp_path,version):
    process,endpoint,state=start(emulator,postgres);api=client(endpoint)
    work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/rds-final-snapshot',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if version!='6.74.0':
        path=work/'main.tf';path.write_text(path.read_text().replace('= 6.74.0','= '+version))
        shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl',work/'.terraform.lock.hcl')
    terraform=str(Path('.tools/terraform').resolve());variables=dict(endpoint=endpoint)
    env=dict(os.environ,TMPDIR=str(Path('.work').resolve()))
    def run(*args):
        (work/'settings.auto.tfvars.json').write_text(json.dumps(variables))
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,env=env,text=True,capture_output=True,timeout=300)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    source=api.describe_db_instances(DBInstanceIdentifier='final-source')['DBInstances'][0]
    sql(postgres,source,state,"CREATE TABLE saved(value bytea); INSERT INTO saved VALUES(decode(repeat('00ff',65536),'hex'));",password='terraform-local-password')
    variables['environment']='final-tags';run('apply','-auto-approve')
    process.kill();process.wait(timeout=15);process,_,_=start(emulator,postgres)
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert api.describe_db_instances()['DBInstances']==[]
    snapshot=api.describe_db_snapshots(DBSnapshotIdentifier='terraform-final')['DBSnapshots'][0]
    assert snapshot['Status']=='available' and snapshot['SnapshotType']=='manual'
    assert snapshot['TagList']==[{'Key':'Environment','Value':'final-tags'},{'Key':'ManagedBy','Value':'Terraform'}]
    assert snapshot['DbiResourceId']==source['DbiResourceId']
    backup=archive(state,'terraform-final')
    assert backup.is_dir() and not list(state.with_suffix('.rds').glob('*/pgdata'))
    process.kill();process.wait(timeout=15);process,_,_=start(emulator,postgres)
    restored=restore(api,snapshot='terraform-final')
    assert sql(postgres,restored,state,'SELECT sum(octet_length(value)) FROM saved;',password='terraform-local-password')=='131072'
    api.delete_db_snapshot(DBSnapshotIdentifier='terraform-final')
    api.delete_db_instance(DBInstanceIdentifier='restored',SkipFinalSnapshot=True)
    assert not backup.parent.exists()
    shutil.rmtree(work/'.terraform')
