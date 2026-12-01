import json
import shutil
import subprocess
from pathlib import Path

import requests
from test_apigateway import start
from test_apigatewayv2_runtime import backend
from test_sns import client


def test_terraform_rest_api_import_update_restart_destroy(emulator, tmp_path, backend):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    process, endpoint, _ = start(emulator)
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/apigateway', work, ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    variables = ['-var=endpoint='+endpoint,'-var=backend='+backend]
    def run(*args, variables_enabled=True):
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if variables_enabled else [])],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly',variables_enabled=False)
    run('apply','-auto-approve')
    first=outputs();assert first['api']==first['discovered_api'] and first['resource']==first['discovered_resource']
    assert requests.post(first['endpoint']+'/orders/a%25b?query=one&query=two',timeout=10).json()['path']=='/development/orders/a%25b?query=one&query=two'
    assert 'No changes' in run('plan','-detailed-exitcode')
    aid,rid=first['api'],first['resource']
    alias=endpoint+f'/execute-api/{aid}/release'
    assert requests.post(alias+'/orders/a%25b?query=one&query=two',timeout=10).json()['path']=='/development/orders/a%25b?query=one&query=two'
    for resource,identifier in [('aws_api_gateway_rest_api.application',aid),('aws_api_gateway_resource.proxy',aid+'/'+rid),('aws_api_gateway_method.proxy',aid+'/'+rid+'/ANY'),('aws_api_gateway_integration.backend',aid+'/'+rid+'/ANY'),('aws_api_gateway_deployment.release',aid+'/'+first['deployment']),('aws_api_gateway_stage.release',aid+'/release')]:
        subprocess.run([terraform,'state','rm',resource],cwd=work,check=True,capture_output=True)
        imported=subprocess.run([terraform,'import','-input=false','-no-color',*variables,resource,identifier],cwd=work,text=True,capture_output=True,timeout=120)
        assert imported.returncode==0,imported.stdout+imported.stderr
    # Terraform cannot recover a deployment's configuration-only triggers on import.
    run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=environment=staging']
    run('apply','-auto-approve');second=outputs();assert second['api']==aid and second['resource']==rid and second['deployment']!=first['deployment']
    assert requests.get(second['endpoint']+'/orders/two',timeout=10).json()['path']=='/staging/orders/two'
    assert 'No changes' in run('plan','-detailed-exitcode')
    process.kill();process.wait(timeout=10);start(emulator)
    assert 'No changes' in run('plan','-detailed-exitcode')
    assert requests.get(second['endpoint']+'/after-restart',timeout=10).json()['path']=='/staging/after-restart'
    assert requests.get(alias+'/after-restart',timeout=10).json()['path']=='/staging/after-restart'
    run('destroy','-auto-approve')
    assert client(endpoint,'apigateway').get_rest_apis()['items']==[]
    assert requests.get(second['endpoint']+'/after-delete',timeout=10).status_code==403
