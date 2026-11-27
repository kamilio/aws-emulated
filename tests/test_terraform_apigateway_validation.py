import json
import shutil
import subprocess
from pathlib import Path

import pytest
import requests
from test_apigateway import start
from test_apigatewayv2_runtime import backend
from test_sns import client


@pytest.mark.parametrize('provider_version',['6.74.0','5.100.0'])
def test_terraform_models_validators_import_update_detach_restart_destroy(emulator,tmp_path,backend,provider_version):
    terraform=str(Path('.tools/terraform').resolve());process,endpoint,_=start(emulator)
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/apigateway-validation',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if provider_version!='6.74.0':
        config=work/'main.tf';config.write_text(config.read_text().replace('= 6.74.0','= '+provider_version));(work/'.terraform.lock.hcl').unlink()
    variables=['-var=endpoint='+endpoint,'-var=backend='+backend]
    def run(*args,variables_enabled=True):
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if variables_enabled else [])],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init',*(['-lockfile=readonly'] if provider_version=='6.74.0' else []),variables_enabled=False);run('apply','-auto-approve');first=outputs();url=first['endpoint']+'/orders'
    def call(body,query='?q=yes',headers=None):return requests.post(url+query,json=body,headers={'X-Required':'yes'} if headers is None else headers,timeout=10)
    assert call({'status':'READY'}).status_code==201
    assert call({'status':'wrong'}).status_code==400
    assert call({'status':'READY'},query='').status_code==400
    assert call({'status':'READY'},headers={}).status_code==400
    assert 'No changes' in run('plan','-detailed-exitcode')
    for resource,identifier in [('aws_api_gateway_model.request',first['api']+'/Request'),('aws_api_gateway_model.status',first['api']+'/Status'),('aws_api_gateway_request_validator.request',first['api']+'/'+first['validator']),('aws_api_gateway_method_response.success',first['api']+'/'+first['resource']+'/ANY/201')]:
        subprocess.run([terraform,'state','rm',resource],cwd=work,check=True,capture_output=True)
        imported=subprocess.run([terraform,'import','-input=false','-no-color',*variables,resource,identifier],cwd=work,text=True,capture_output=True,timeout=120)
        assert imported.returncode==0,imported.stdout+imported.stderr
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=status=DONE','-var=validate_parameters=false'];run('apply','-auto-approve');second=outputs()
    assert all(first[key]==second[key] for key in ['model','status_model','validator']) and first['deployment']!=second['deployment']
    assert call({'status':'DONE'},query='',headers={}).status_code==201 and call({'status':'READY'}).status_code==400
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=attach=false'];run('apply','-auto-approve')
    assert call({},query='',headers={}).status_code==201
    variables[-1]='-var=attach=true';run('apply','-auto-approve')
    process.kill();process.wait(timeout=10);start(emulator)
    assert call({},query='',headers={}).status_code==400 and call({'status':'DONE'},query='',headers={}).status_code==201
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve');assert client(endpoint,'apigateway').get_rest_apis()['items']==[]
