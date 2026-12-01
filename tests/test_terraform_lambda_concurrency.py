import json
import os
import shutil
import subprocess
import zipfile
from pathlib import Path

import pytest

from test_lambda_concurrency import ready, until
from test_lambda_native import native, directories, gone
from test_lambda_runtime import invoke


def test_terraform_native_provisioned_and_reserved_concurrency(native,emulator,tmp_path):
    process,api,database=native
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/lambda-concurrency',work)
    with zipfile.ZipFile(work/'function.zip','w') as archive:
        archive.writestr('app.py','import os\ndef handler(event,context):\n return {"pid":os.getpid(),"generation":os.environ["GENERATION"],"kind":os.environ["AWS_LAMBDA_INITIALIZATION_TYPE"],"version":context.function_version}')
    def run(command,*args):
        result=subprocess.run([terraform,command,'-input=false','-no-color',*args],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def outputs():return json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work))
    variables=['-var=endpoint='+api.meta.endpoint_url]
    run('init','-lockfile=readonly')
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    initial=outputs();name=initial['function_name']['value'];version=initial['version']['value']
    assert api.get_function(FunctionName=name)['Concurrency']['ReservedConcurrentExecutions']==3
    ready(api,name,'live')
    _,first=invoke(api,name,Qualifier='live')
    assert first['generation']=='first' and first['kind']=='provisioned-concurrency'
    subprocess.run([terraform,'state','rm','aws_lambda_provisioned_concurrency_config.warm'],cwd=work,check=True,capture_output=True)
    run('import',*variables,'aws_lambda_provisioned_concurrency_config.warm',initial['concurrency_id']['value'])
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables+=['-var=capacity=2','-var=generation=second']
    run('apply','-auto-approve',*variables)
    ready(api,name,'live',2)
    _,second=invoke(api,name,Qualifier='live')
    assert second['generation']=='second' and second['version']!=version
    assert second['kind']=='provisioned-concurrency' and second['pid']!=first['pid']
    gone(first['pid'])
    assert invoke(api,name,Qualifier=version)[1]['generation']=='first'
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    process.kill();process.wait(timeout=10)
    gone(second['pid'])
    emulator(executable=os.environ.get('AWS_MOCK_NATIVE_LAMBDA_BINARY'))
    ready(api,name,'live',2)
    assert invoke(api,name,Qualifier='live')[1]['kind']=='provisioned-concurrency'
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    run('destroy','-auto-approve',*variables)
    assert api.list_functions()['Functions']==[]
    until(lambda:directories(database)==[])
