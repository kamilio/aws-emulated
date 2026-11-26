import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_lambda_image_runtime import image_environment
from test_lambda_runtime import invoke

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA')!='1',reason='Requires Docker and Lambda images')


def test_terraform_image_versions_import_update_restart_and_destroy(image_environment,emulator,tmp_path):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    api,ecr,uri,repo,push,docker,database,endpoint=image_environment
    first=push(10)
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/lambda-image',work)
    def run(*args):
        result=subprocess.run([terraform,*args,'-input=false','-no-color'],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    run('init','-lockfile=readonly')
    variables=['-var=endpoint='+endpoint,'-var=repository='+repo,'-var=digest='+first]
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    original=json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work))['version']['value']
    assert invoke(api,'terraform-image',Qualifier='live')[1]['build']==10
    for resource,identifier in [('aws_lambda_function.app','terraform-image'),('aws_lambda_alias.live','terraform-image/live')]:
        subprocess.run([terraform,'state','rm',resource],cwd=work,check=True,capture_output=True)
        result=subprocess.run([terraform,'import','-input=false','-no-color',*variables,resource,identifier],cwd=work,text=True,capture_output=True,timeout=120)
        assert result.returncode==0,result.stdout+result.stderr
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    second=push(20)
    variables=['-var=endpoint='+endpoint,'-var=repository='+repo,'-var=digest='+second,'-var=command=app.alternate','-var=environment=staging']
    run('apply','-auto-approve',*variables)
    assert invoke(api,'terraform-image',Qualifier='live')[1]['alternate']==20
    assert invoke(api,'terraform-image',Qualifier=original)[1]['build']==10
    emulator.stop();emulator(executable=os.environ.get('AWS_MOCK_LAMBDA_IMAGE_BINARY'))
    assert invoke(api,'terraform-image',Qualifier='live')[1]['alternate']==20
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    run('destroy','-auto-approve',*variables)
    assert api.list_functions()['Functions']==[]
