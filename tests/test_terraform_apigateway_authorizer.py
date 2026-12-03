import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import requests
from test_apigateway import start
from test_discovered_logs import services
from test_apigateway_authorizers import AUTHORIZER
from test_apigatewayv2_runtime import backend
from test_lambda_runtime import deployment
from test_sns import client

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA')!='1',reason='Requires native Lambda runtime')


@pytest.mark.parametrize('independent_gateway',[False,True])
@pytest.mark.parametrize('provider_version',['6.74.0','5.100.0'])
def test_terraform_rest_authorizer_import_type_update_restart_and_destroy(emulator,services,tmp_path,backend,provider_version,independent_gateway):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if independent_gateway:
        processes={service:services(service)[0] for service in ['iam','sts','lambda','apigateway']}
        endpoint=services.endpoints['apigateway'];lambda_endpoint=services.endpoints['lambda']
        def restart():
            for service,child in processes.items():
                child.kill();child.wait(timeout=10);services(service)
    else:
        process,endpoint,_=start(emulator);lambda_endpoint=endpoint
        def restart():process.kill();process.wait(timeout=10);start(emulator)
    work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/apigateway-authorizer',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    (work/'function.zip').write_bytes(deployment(AUTHORIZER))
    if provider_version!='6.74.0':
        config=work/'main.tf';config.write_text(config.read_text().replace('= 6.74.0','= '+provider_version));(work/'.terraform.lock.hcl').unlink()
    variables=['-var=endpoint='+endpoint,'-var=backend='+backend]
    if independent_gateway:variables+=['-var=service_endpoints='+json.dumps(services.endpoints)]
    def run(*args,variables_enabled=True):
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if variables_enabled else [])],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init',*(['-lockfile=readonly'] if provider_version=='6.74.0' else []),variables_enabled=False);run('apply','-auto-approve');first=outputs();url=first['endpoint']+'/orders'
    assert requests.get(url,timeout=5).status_code==401
    assert requests.get(url,headers={'Authorization':'deny'},timeout=40).status_code==403
    response=requests.get(url,headers={'Authorization':'allow'},timeout=40).json()
    assert response['path']=='/development/orders' and response['headers']['x-principal']==['developer'] and response['headers']['x-number']==['7']
    assert 'No changes' in run('plan','-detailed-exitcode')
    subprocess.run([terraform,'state','rm','aws_api_gateway_authorizer.auth'],cwd=work,check=True,capture_output=True)
    imported=subprocess.run([terraform,'import','-input=false','-no-color',*variables,'aws_api_gateway_authorizer.auth',first['api']+'/'+first['authorizer']],cwd=work,capture_output=True,text=True,timeout=120)
    assert imported.returncode==0,imported.stdout+imported.stderr
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=authorizer_type=REQUEST','-var=ttl=0','-var=environment=staging']
    run('apply','-auto-approve');second=outputs()
    assert second['authorizer']==first['authorizer'] and second['deployment']!=first['deployment']
    assert requests.get(url,timeout=40).json()['path']=='/staging/orders'  # REQUEST authorizer decides on missing identity when TTL is zero.
    assert requests.get(url,headers={'Authorization':'deny'},timeout=40).status_code==403
    assert 'No changes' in run('plan','-detailed-exitcode')
    restart()
    assert requests.get(url,headers={'Authorization':'allow'},timeout=40).json()['path']=='/staging/orders'
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert client(endpoint,'apigateway').get_rest_apis()['items']==[]
    assert client(lambda_endpoint,'lambda').list_functions()['Functions']==[]
