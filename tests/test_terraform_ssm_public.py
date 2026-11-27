import json
import shutil
import subprocess
from pathlib import Path

import pytest

from test_ssm_public import AMI, DEFAULT, start
from test_ssm import client


@pytest.mark.parametrize('provider_version',['6.74.0','5.100.0'])
def test_terraform_public_parameter_data_sources_restart_destroy(emulator,tmp_path,provider_version):
    process,endpoint,_ = start(emulator)
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path/'terraform'
    shutil.copytree('tests/terraform/ssm-public',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if provider_version != '6.74.0':
        config = work/'main.tf';config.write_text(config.read_text().replace('= 6.74.0','= '+provider_version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/(provider_version+'.lock.hcl'),work/'.terraform.lock.hcl')
    def run(*args):
        variables = [] if args[0]=='init' else ['-var=endpoint='+endpoint]
        result = subprocess.run([terraform,*args,'-input=false','-no-color',*variables],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    run('init','-lockfile=readonly')
    run('apply','-auto-approve')
    values = {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    assert values['current']==values['version']==AMI
    assert values['catalog'][DEFAULT]==AMI and len(values['catalog'])==6
    assert 'No changes' in run('plan','-detailed-exitcode')
    process.kill();process.wait(timeout=10);start(emulator)
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert client(endpoint).get_parameter(Name=DEFAULT)['Parameter']['Value']==AMI
    assert client(endpoint).describe_parameters()['Parameters']==[]
