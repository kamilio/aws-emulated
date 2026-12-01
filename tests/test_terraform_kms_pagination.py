import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
from test_kms_mac import client


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_terraform_finds_alias_beyond_first_page_and_refreshes_target(emulator,tmp_path,version):
    binary=os.environ.get('AWS_MOCK_KMS_BINARY')
    process,endpoint,_=emulator(executable=binary)
    api=client(endpoint);keys=[api.create_key()['KeyMetadata'] for _ in range(3)]
    names=[f'alias/catalog-{index:03}' for index in range(110)]
    for index,name in enumerate(names):api.create_alias(AliasName=name,TargetKeyId=keys[index%3]['KeyId'])
    terraform=str(Path('.tools/terraform').resolve());work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/kms',work)
    main=work/'main.tf'
    main.write_text(main.read_text().replace('= 6.70.0','= '+version)+'''
data "aws_kms_alias" "catalog" { name = "alias/catalog-109" }
output "catalog_target" { value = data.aws_kms_alias.catalog.target_key_id }
output "catalog_arn" { value = data.aws_kms_alias.catalog.arn }
''')
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    variables=['-var=endpoint='+endpoint]
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]],cwd=work,capture_output=True,text=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    assert outputs()['catalog_target']==keys[109%3]['KeyId']
    assert outputs()['catalog_arn'].endswith(':alias/catalog-109')
    assert 'No changes' in run('plan','-detailed-exitcode')
    api.update_alias(AliasName=names[-1],TargetKeyId=keys[0]['KeyId'])
    run('apply','-auto-approve');assert outputs()['catalog_target']==keys[0]['KeyId']
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    for name in names:api.delete_alias(AliasName=name)
    for key in keys:api.schedule_key_deletion(KeyId=key['KeyId'])
