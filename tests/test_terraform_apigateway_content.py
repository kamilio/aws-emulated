import json
import shutil
import subprocess
from pathlib import Path

import pytest
import requests
from test_apigateway import start
from test_apigateway_content import BINARY, ENCODED, binary_backend
from test_sns import client


@pytest.mark.parametrize('provider_version',['6.74.0','5.100.0'])
def test_terraform_http_binary_import_update_clear_restart_destroy(emulator,tmp_path,binary_backend,provider_version):
    terraform=str(Path('.tools/terraform').resolve());process,endpoint,_=start(emulator)
    binary_backend.update(body=BINARY,content_type='image/png')
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/apigateway-content',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if provider_version!='6.74.0':
        config=work/'main.tf';config.write_text(config.read_text().replace('= 6.74.0','= '+provider_version));(work/'.terraform.lock.hcl').unlink()
    variables=['-var=endpoint='+endpoint,'-var=backend='+binary_backend['url']]
    def run(*args,variables_enabled=True):
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if variables_enabled else [])],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init',*(['-lockfile=readonly'] if provider_version=='6.74.0' else []),variables_enabled=False);run('apply','-auto-approve');first=outputs();url=first['endpoint']
    def call():return requests.post(url,data=ENCODED,headers={'Content-Type':'text/plain','Accept':'image/png'},timeout=10)
    response=call();assert response.status_code==200 and response.content==ENCODED and binary_backend['requests'][-1]['body']==BINARY
    assert 'No changes' in run('plan','-detailed-exitcode')
    prefix=first['api']+'/'+first['resource']+'/POST'
    for resource,identifier in [('aws_api_gateway_integration.binary',prefix),('aws_api_gateway_integration_response.binary',prefix+'/200')]:
        subprocess.run([terraform,'state','rm',resource],cwd=work,check=True,capture_output=True)
        imported=subprocess.run([terraform,'import','-input=false','-no-color',*variables,resource,identifier],cwd=work,text=True,capture_output=True,timeout=120)
        assert imported.returncode==0,imported.stdout+imported.stderr
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=request_handling=CONVERT_TO_TEXT','-var=response_handling=CONVERT_TO_BINARY'];run('apply','-auto-approve');second=outputs()
    assert first['api']==second['api'] and first['deployment']!=second['deployment']
    assert call().content==BINARY and binary_backend['requests'][-1]['body']==ENCODED
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables[-2:]=['-var=request_handling=','-var=response_handling='];run('apply','-auto-approve')
    api=client(endpoint,'apigateway');fields=dict(restApiId=first['api'],resourceId=first['resource'],httpMethod='POST')
    assert 'contentHandling' not in api.get_integration(**fields) and 'contentHandling' not in api.get_integration_response(**fields,statusCode='200')
    process.kill();process.wait(timeout=10);start(emulator)
    assert call().status_code==200 and call().content==BINARY and binary_backend['requests'][-1]['body']==ENCODED
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve');assert api.get_rest_apis()['items']==[]
