import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import requests
from test_apigateway import start
from test_discovered_logs import services
from test_lambda_runtime import deployment
from test_sns import client

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA')!='1',reason='Requires native Lambda runtime')

SOURCE='''import os
def handler(event,context):
 if event.get('fail'): raise ValueError('Declined: '+event['value'])
 return {'event':event,'environment':os.environ['ENVIRONMENT'],'version':context.function_version}
'''


@pytest.mark.parametrize('independent_gateway',[False,True])
@pytest.mark.parametrize('provider_version',['6.74.0','5.100.0'])
def test_terraform_custom_lambda_import_alias_update_restart_destroy(emulator,services,tmp_path,provider_version,independent_gateway):
    terraform=str(Path('.tools/terraform').resolve())
    if independent_gateway:
        processes={service:services(service)[0] for service in ['iam','sts','lambda','apigateway']}
        endpoint=services.endpoints['apigateway'];lambda_endpoint=services.endpoints['lambda']
        def restart():
            for service,child in processes.items():
                child.kill();child.wait(timeout=10);services(service)
    else:
        process,endpoint,_=start(emulator);lambda_endpoint=endpoint
        def restart():process.kill();process.wait(timeout=10);start(emulator)
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/apigateway-lambda-custom',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    (work/'function.zip').write_bytes(deployment(SOURCE))
    if provider_version!='6.74.0':
        config=work/'main.tf';config.write_text(config.read_text().replace('= 6.74.0','= '+provider_version));(work/'.terraform.lock.hcl').unlink()
    variables=['-var=endpoint='+endpoint]
    if independent_gateway:variables+=['-var=service_endpoints='+json.dumps(services.endpoints)]
    def run(*args,variables_enabled=True):
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if variables_enabled else [])],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init',*(['-lockfile=readonly'] if provider_version=='6.74.0' else []),variables_enabled=False);run('apply','-auto-approve');first=outputs();url=first['endpoint']
    def call(environment,version):
        data={'value':'quoted " & ☃','fail':False};response=requests.post(url,json=data,timeout=40)
        assert response.status_code==200,response.text
        assert response.json()=={'event':dict(data,environment=environment),'environment':environment,'version':version}
        assert response.headers['X-Version']==version
        response=requests.post(url,json={'value':'order','fail':True},timeout=10)
        assert response.status_code==422 and response.json()=={'error':'Declined: order'}
    call('development',first['version']);assert 'No changes' in run('plan','-detailed-exitcode')
    prefix=first['api']+'/'+first['resource']+'/POST'
    for resource,identifier in [('aws_api_gateway_integration.invoke',prefix),('aws_api_gateway_integration_response.result["200"]',prefix+'/200'),('aws_api_gateway_integration_response.result["422"]',prefix+'/422')]:
        subprocess.run([terraform,'state','rm',resource],cwd=work,check=True,capture_output=True)
        imported=subprocess.run([terraform,'import','-input=false','-no-color',*variables,resource,identifier],cwd=work,text=True,capture_output=True,timeout=120)
        assert imported.returncode==0,imported.stdout+imported.stderr
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=environment=updated'];run('apply','-auto-approve');second=outputs()
    assert first['alias']==second['alias'] and first['version']!=second['version'] and first['deployment']!=second['deployment']
    call('updated',second['version'])
    restart();call('updated',second['version'])
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert client(endpoint,'apigateway').get_rest_apis()['items']==[] and client(lambda_endpoint,'lambda').list_functions()['Functions']==[]
