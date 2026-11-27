import json
import shutil
import subprocess
from pathlib import Path

import pytest

from test_ssm_secrets import start, PREFIX
from test_sns import client


@pytest.mark.parametrize('provider_version',['6.74.0','5.100.0'])
def test_terraform_secret_references_stages_rotation_import_restart_destroy(emulator,tmp_path,provider_version):
    terraform=str(Path('.tools/terraform').resolve());process,endpoint,database=start(emulator)
    ssm=client(endpoint,'ssm');sm=client(endpoint,'secretsmanager')
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/ssm-secrets',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if provider_version!='6.74.0':
        config=work/'main.tf';config.write_text(config.read_text().replace('= 6.74.0','= '+provider_version));(work/'.terraform.lock.hcl').unlink()
    variables=['-var=endpoint='+endpoint]
    def run(*args,variables_enabled=True):
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if variables_enabled else [])],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init',*(['-lockfile=readonly'] if provider_version=='6.74.0' else []),variables_enabled=False)
    run('apply','-auto-approve');first=outputs()
    assert first['values']==['development-password','original-password','original-password']
    assert first['reference_arn']==first['secret'] and first['reference_version']==0
    assert 'No changes' in run('plan','-detailed-exitcode')
    for resource,identifier in [('aws_secretsmanager_secret.app',first['secret']),('aws_secretsmanager_secret_version.current',first['secret']+'|'+first['current_version'])]:
        subprocess.run([terraform,'state','rm',resource],cwd=work,check=True,capture_output=True)
        imported=subprocess.run([terraform,'import','-input=false','-no-color',*variables,resource,identifier],cwd=work,text=True,capture_output=True,timeout=120)
        assert imported.returncode==0,imported.stdout+imported.stderr
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=password=rotated-password'];run('apply','-auto-approve');second=outputs()
    assert second['values']==['rotated-password','original-password','original-password']
    assert second['secret']==first['secret'] and second['current_version']!=first['current_version']
    assert 'No changes' in run('plan','-detailed-exitcode')
    process.kill();process.wait(timeout=10);start(emulator)
    assert 'No changes' in run('plan','-detailed-exitcode')
    assert ssm.get_parameter(Name=PREFIX+'local-ssm-reference',WithDecryption=True)['Parameter']['Value']=='rotated-password'
    assert ssm.describe_parameters()['Parameters']==[]
    run('destroy','-auto-approve')
    assert sm.list_secrets(IncludePlannedDeletion=True)['SecretList']==[]
    assert ssm.get_parameters(Names=[PREFIX+'local-ssm-reference'],WithDecryption=True)['InvalidParameters']==[PREFIX+'local-ssm-reference']
