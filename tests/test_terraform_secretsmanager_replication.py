import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
from botocore.exceptions import ClientError
from test_sns import client


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
@pytest.mark.parametrize('encrypted',[False,True])
def test_terraform_replica_add_remove_import_drift_restart_and_destroy(emulator,tmp_path,version,encrypted):
    binary=os.environ.get('AWS_MOCK_SECRETS_KMS_BINARY' if encrypted else 'AWS_MOCK_SECRETS_BINARY')
    process,endpoint,_=emulator(executable=binary)
    api=client(endpoint,'secretsmanager');replica=client(endpoint,'secretsmanager',region='eu-west-1');other=client(endpoint,'secretsmanager',region='ap-southeast-1')
    terraform=str(Path('.tools/terraform').resolve());work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/secretsmanager-replication',work)
    main=work/'main.tf';main.write_text(main.read_text().replace('= 6.70.0','= '+version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    variables=['-var=endpoint='+endpoint,'-var=enable_kms='+str(encrypted).lower()]
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]],cwd=work,capture_output=True,text=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly');run('apply','-auto-approve');initial=outputs();arn=initial['secret_arn']
    assert all(row['status']=='InSync' for row in initial['replica_status'])
    assert json.loads(replica.get_secret_value(SecretId='rust-terraform-app-secret')['SecretString'])['password']=='local-development-password'
    assert 'No changes' in run('plan','-detailed-exitcode')
    subprocess.run([terraform,'state','rm','aws_secretsmanager_secret.app'],cwd=work,check=True,capture_output=True)
    run('import','aws_secretsmanager_secret.app',arn);run('apply','-auto-approve')
    variables+=['-var=password=updated-password','-var=replica_regions=["eu-west-1","ap-southeast-1"]'];run('apply','-auto-approve')
    for target in [api,replica,other]:assert json.loads(target.get_secret_value(SecretId='rust-terraform-app-secret')['SecretString'])['password']=='updated-password'
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    assert 'No changes' in run('plan','-detailed-exitcode')
    api.remove_regions_from_replication(SecretId=arn,RemoveReplicaRegions=['eu-west-1']);run('apply','-auto-approve')
    assert json.loads(replica.get_secret_value(SecretId='rust-terraform-app-secret')['SecretString'])['password']=='updated-password'
    variables[-1]='-var=replica_regions=["eu-west-1"]';run('apply','-auto-approve')
    with pytest.raises(ClientError,match='ResourceNotFoundException'):other.describe_secret(SecretId='rust-terraform-app-secret')
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    for target in [api,replica,other]:assert target.list_secrets(IncludePlannedDeletion=True)['SecretList']==[]
