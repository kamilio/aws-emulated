import json
import shutil
import subprocess
from pathlib import Path

import requests
from test_apigateway import start
from test_apigatewayv2_runtime import backend
from test_sns import client


def test_terraform_rest_openapi_body_overrides_import_update_and_restart(emulator, tmp_path, backend):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    process, endpoint, _ = start(emulator); api=client(endpoint,'apigateway')
    work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/apigateway-openapi',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    variables=['-var=endpoint='+endpoint,'-var=backend='+backend]
    def run(*args,variables_enabled=True):
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if variables_enabled else [])],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly',variables_enabled=False)
    run('apply','-auto-approve');first=outputs();aid=first['api']
    current=api.get_rest_api(restApiId=aid)
    assert current['name']=='configured-name' and current['description']=='Configured development'
    assert current['binaryMediaTypes']==['image/png'] and current['endpointConfiguration']['types']==['REGIONAL']
    assert current['tags']=={'Environment':'development','Project':'rest-openapi'}
    assert requests.post(first['endpoint']+'/orders/a%2Fb?x=1&x=2',timeout=5).json()['path']=='/development/orders/a%2Fb?x=1&x=2'
    assert 'No changes' in run('plan','-detailed-exitcode')
    subprocess.run([terraform,'state','rm','aws_api_gateway_rest_api.application'],cwd=work,check=True,capture_output=True)
    imported=subprocess.run([terraform,'import','-input=false','-no-color',*variables,'aws_api_gateway_rest_api.application',aid],cwd=work,text=True,capture_output=True,timeout=120)
    assert imported.returncode==0,imported.stdout+imported.stderr
    run('apply','-auto-approve')  # Import does not recover configuration-only OpenAPI body.
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=environment=staging']
    run('apply','-auto-approve');second=outputs()
    assert second['api']==aid and second['resource']==first['resource'] and second['deployment']!=first['deployment']
    assert requests.get(second['endpoint']+'/updated',timeout=5).json()['path']=='/staging/updated'
    assert 'No changes' in run('plan','-detailed-exitcode')
    process.kill();process.wait(timeout=10);start(emulator)
    assert 'No changes' in run('plan','-detailed-exitcode')
    assert requests.get(second['endpoint']+'/after-restart',timeout=5).json()['path']=='/staging/after-restart'
    run('destroy','-auto-approve')
    assert api.get_rest_apis()['items']==[]
