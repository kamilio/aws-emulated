import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
from test_sns import client


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_terraform_password_data_and_ephemeral_secret_rotation(emulator,tmp_path,version):
    binary=os.environ.get('AWS_MOCK_SECRETS_BINARY')
    process,endpoint,_=emulator(executable=binary)
    api=client(endpoint,'secretsmanager')
    terraform=str(Path('.tools/terraform').resolve());work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/secretsmanager-password',work)
    main=work/'main.tf';main.write_text(main.read_text().replace('= 6.74.0','= '+version))
    if version.startswith('6.'):
        with main.open('a') as output:output.write('''
variable "password_generation" { default = 1 }
ephemeral "aws_secretsmanager_random_password" "session" {
  password_length = 40
  require_each_included_type = true
}
resource "aws_secretsmanager_secret" "generated" {
  name = "terraform-generated-password"
  recovery_window_in_days = 0
}
resource "aws_secretsmanager_secret_version" "generated" {
  secret_id = aws_secretsmanager_secret.generated.id
  secret_string_wo = ephemeral.aws_secretsmanager_random_password.session.random_password
  secret_string_wo_version = var.password_generation
}
''')
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    variables=['-var=endpoint='+endpoint]
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]],cwd=work,capture_output=True,text=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    outputs=json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work))
    assert outputs['password_length']['value']==24 and outputs['has_required_types']['value']
    if version.startswith('6.'):
        first=api.get_secret_value(SecretId='terraform-generated-password')['SecretString']
        assert len(first)==40 and first not in (work/'terraform.tfstate').read_text()
    assert 'No changes' in run('plan','-detailed-exitcode')
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    assert 'No changes' in run('plan','-detailed-exitcode')
    if version.startswith('6.'):
        assert api.get_secret_value(SecretId='terraform-generated-password')['SecretString']==first
        variables+=['-var=password_generation=2'];run('apply','-auto-approve')
        second=api.get_secret_value(SecretId='terraform-generated-password')['SecretString']
        assert len(second)==40 and second!=first and second not in (work/'terraform.tfstate').read_text()
        assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert api.list_secrets()['SecretList']==[]
