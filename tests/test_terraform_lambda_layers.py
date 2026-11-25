import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_lambda_layers import archive
from test_lambda_runtime import deployment, invoke
from test_sns import client

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1', reason='Requires official Lambda runtime and Docker')


def test_terraform_layer_versions_function_alias_import_restart_and_destroy(emulator, tmp_path):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    process, endpoint, _ = emulator(); api = client(endpoint,'lambda')
    work = tmp_path/'terraform'; shutil.copytree('tests/terraform/lambda-layers',work)
    (work/'layer.zip').write_bytes(archive({'python/shared.py':'VALUE = "first"'}))
    (work/'function.zip').write_bytes(deployment('import shared\ndef handler(event,context):\n return shared.VALUE\n'))
    def run(*args, codes=(0,)):
        result = subprocess.run([terraform,*args,'-input=false','-no-color'],cwd=work,text=True,capture_output=True,timeout=120)
        assert result.returncode in codes, result.stdout + result.stderr
        return result.stdout + result.stderr
    def output():
        return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    variables=['-var=endpoint='+endpoint]
    run('init','-lockfile=readonly');run('apply','-auto-approve',*variables)
    first=output(); assert first['version']=='1' and first['latest']==first['layer']
    assert invoke(api,'terraform-layer-function',Qualifier='live')[1]=='first'
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    subprocess.run([terraform,'state','rm','aws_lambda_layer_version.dependencies'],cwd=work,check=True,capture_output=True,timeout=30)
    imported=subprocess.run([terraform,'import','-input=false','-no-color',*variables,'aws_lambda_layer_version.dependencies',first['layer']],cwd=work,capture_output=True,text=True,timeout=120)
    assert imported.returncode==0,imported.stdout+imported.stderr
    planned = run('plan','-detailed-exitcode',*variables,codes=(2,))
    assert 'source_code_hash' in planned and '# forces replacement' in planned
    run('apply','-auto-approve',*variables)
    assert output()['version'] == '2'
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    (work/'layer.zip').write_bytes(archive({'python/shared.py':'VALUE = "second"'}))
    run('apply','-auto-approve',*variables)
    second=output(); assert second['version']=='3' and second['latest']==second['layer']
    assert invoke(api,'terraform-layer-function',Qualifier='live')[1]=='second'
    assert invoke(api,'terraform-layer-function',Qualifier=first['function_version'])[1]=='first'
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    process.kill();process.wait(timeout=10);emulator()
    assert invoke(api,'terraform-layer-function',Qualifier='live')[1]=='second'
    assert invoke(api,'terraform-layer-function',Qualifier=first['function_version'])[1]=='first'
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    run('destroy','-auto-approve',*variables)
    assert api.list_layers()['Layers']==[] and api.list_functions()['Functions']==[]
