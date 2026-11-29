import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_rds import client
from test_rds_instances import postgres, create, sql
from test_rds_snapshots import start

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Set AWS_MOCK_TEST_RDS=1 for native PostgreSQL integration')


@pytest.mark.parametrize('version', ['6.74.0','5.100.0'])
def test_terraform_restore_real_sql_password_import_update_restart_and_destroy(emulator,postgres,tmp_path,version):
    process,endpoint,state = start(emulator,postgres);api=client(endpoint)
    source=create(api)
    sql(postgres,source,state,"CREATE TABLE saved (value text); INSERT INTO saved VALUES ('Terraform restored');")
    snapshot=api.create_db_snapshot(DBSnapshotIdentifier='backup',DBInstanceIdentifier='application')['DBSnapshot']
    api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/rds-restore',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if version!='6.74.0':
        path=work/'main.tf';path.write_text(path.read_text().replace('= 6.74.0','= '+version))
        shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl',work/'.terraform.lock.hcl')
    variables=dict(endpoint=endpoint,snapshot_identifier=snapshot['DBSnapshotArn'])
    terraform=str(Path('.tools/terraform').resolve());env=dict(os.environ,TMPDIR=str(Path('.work').resolve()))
    def run(*args):
        (work/'settings.auto.tfvars.json').write_text(json.dumps(variables))
        flags=[] if args[0]=='state' else ['-input=false','-no-color']
        result=subprocess.run([terraform,args[0],*flags,*args[1:]],cwd=work,env=env,text=True,capture_output=True,timeout=240)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    restored=api.describe_db_instances(DBInstanceIdentifier='terraform-restored')['DBInstances'][0]
    assert restored['AllocatedStorage']==30
    assert sql(postgres,restored,state,'SELECT value FROM saved; SHOW max_connections;',password='restored-terraform-password')=='Terraform restored\n80'
    assert 'password authentication failed' in sql(postgres,restored,state,'SELECT 1;',success=False)
    api.delete_db_snapshot(DBSnapshotIdentifier='backup')
    sql(postgres,restored,state,"INSERT INTO saved VALUES ('after restore');",password='restored-terraform-password')
    run('state','rm','aws_db_instance.database')
    variables['snapshot_identifier']=None
    run('import','aws_db_instance.database','terraform-restored')
    # AWS cannot read a caller-managed password; reapply it after import.
    run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables.update(environment='updated',instance_class='db.t3.small')
    run('apply','-auto-approve')
    api.add_tags_to_resource(ResourceName=restored['DBInstanceArn'],Tags=[{'Key':'Environment','Value':'drift'}])
    run('apply','-auto-approve')
    process.kill();process.wait(timeout=15);start(emulator,postgres)
    assert 'No changes' in run('plan','-detailed-exitcode')
    assert sql(postgres,restored,state,'SELECT count(*) FROM saved;',password='restored-terraform-password')=='2'
    run('destroy','-auto-approve')
    assert api.describe_db_instances()['DBInstances']==[] and api.describe_db_snapshots()['DBSnapshots']==[]
    assert not list(state.with_suffix('.rds').glob('*/pgdata'))
    shutil.rmtree(work/'.terraform')
