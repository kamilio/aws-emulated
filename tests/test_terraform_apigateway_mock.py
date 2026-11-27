import json
import shutil
import subprocess
from pathlib import Path

import pytest
import requests
from test_apigateway import start
from test_apigateway_compression import wire, unpack
from test_sns import client


@pytest.mark.parametrize('provider_version',['6.74.0','5.100.0'])
def test_terraform_mock_cors_compression_import_update_restart_destroy(emulator,tmp_path,provider_version):
    terraform=str(Path('.tools/terraform').resolve());process,endpoint,_=start(emulator)
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/apigateway-mock',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if provider_version!='6.74.0':
        config=work/'main.tf';config.write_text(config.read_text().replace('= 6.74.0','= '+provider_version));(work/'.terraform.lock.hcl').unlink()
    variables=['-var=endpoint='+endpoint]
    def run(*args,variables_enabled=True):
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if variables_enabled else [])],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init',*(['-lockfile=readonly'] if provider_version=='6.74.0' else []),variables_enabled=False);run('apply','-auto-approve');first=outputs();url=first['endpoint']
    def call():return requests.options(url,timeout=10)
    assert call().status_code==200 and call().json()=='first' and call().headers['Access-Control-Allow-Origin']=='*'
    unpack(wire(url,'gzip',method='OPTIONS'),'gzip',b'"first"')
    assert 'No changes' in run('plan','-detailed-exitcode')
    prefix=first['api']+'/'+first['resource']+'/OPTIONS'
    for resource,identifier in [('aws_api_gateway_rest_api.application',first['api']),('aws_api_gateway_integration.cors',prefix),('aws_api_gateway_integration_response.cors',prefix+'/200')]:
        subprocess.run([terraform,'state','rm',resource],cwd=work,check=True,capture_output=True)
        imported=subprocess.run([terraform,'import','-input=false','-no-color',*variables,resource,identifier],cwd=work,text=True,capture_output=True,timeout=120)
        assert imported.returncode==0,imported.stdout+imported.stderr
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=message=updated','-var=origin=https://local.example','-var=pattern=2[0-9]{2}'];run('apply','-auto-approve');second=outputs()
    assert first['api']==second['api'] and first['deployment']!=second['deployment']
    assert call().json()=='updated' and call().headers['Access-Control-Allow-Origin']=='https://local.example'
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables[-1]='-var=pattern=';run('apply','-auto-approve')
    variables+=['-var=convert=false'];run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    for threshold,encoding in [(1024,None),(None,None),(0,'gzip')]:
        old=outputs()['deployment']
        (work/'compression.auto.tfvars.json').write_text(json.dumps({'minimum_compression_size':threshold}))
        run('apply','-auto-approve')
        assert outputs()['deployment']!=old
        unpack(wire(url,'gzip',method='OPTIONS'),encoding,b'"updated"')
        assert 'No changes' in run('plan','-detailed-exitcode')
    process.kill();process.wait(timeout=10);start(emulator)
    assert call().status_code==200 and call().json()=='updated'
    unpack(wire(url,'deflate',method='OPTIONS'),'deflate',b'"updated"')
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve');assert client(endpoint,'apigateway').get_rest_apis()['items']==[]
