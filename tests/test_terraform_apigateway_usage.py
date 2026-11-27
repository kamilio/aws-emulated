import json
import shutil
import subprocess
from pathlib import Path

import pytest
import requests

from test_apigateway import start
from test_apigateway_usage import usage
from test_sns import client


@pytest.mark.parametrize('provider_version',['6.74.0','5.100.0'])
def test_terraform_api_keys_csv_adoption_plans_import_update_disable_restart_destroy(emulator,tmp_path,provider_version):
    terraform=str(Path('.tools/terraform').resolve());process,endpoint,_=start(emulator);api=client(endpoint,'apigateway')
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/apigateway-usage',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if provider_version!='6.74.0':
        config=work/'main.tf';config.write_text(config.read_text().replace('= 6.74.0','= '+provider_version));(work/'.terraform.lock.hcl').unlink()
    variables=['-var=endpoint='+endpoint]
    def run(*args,variables_enabled=True):
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if variables_enabled else [])],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init',*(['-lockfile=readonly'] if provider_version=='6.74.0' else []),variables_enabled=False)
    seeded = api.import_api_keys(body='Name,Key\nfrom-csv,terraformLocalApiKey1234567890', format='csv', failOnWarnings=True)['ids'][0]
    imported = subprocess.run([terraform,'import','-input=false','-no-color',*variables,'aws_api_gateway_api_key.app',seeded],cwd=work,text=True,capture_output=True,timeout=120)
    assert imported.returncode == 0, imported.stdout + imported.stderr
    run('apply','-auto-approve');first=outputs()
    assert first['key'] == seeded
    def call(key=True):return requests.get(first['endpoint'],headers={'X-API-Key':first['value']} if key else {},timeout=10)
    assert call(False).status_code==403 and call().json()=={'keyId':first['key']}
    assert 'No changes' in run('plan','-detailed-exitcode')
    for resource,identifier in [('aws_api_gateway_api_key.app',first['key']),('aws_api_gateway_usage_plan.app',first['plan']),('aws_api_gateway_usage_plan_key.app',first['plan']+'/'+first['key'])]:
        subprocess.run([terraform,'state','rm',resource],cwd=work,check=True,capture_output=True)
        imported=subprocess.run([terraform,'import','-input=false','-no-color',*variables,resource,identifier],cwd=work,text=True,capture_output=True,timeout=120)
        assert imported.returncode==0,imported.stdout+imported.stderr
    assert 'No changes' in run('plan','-detailed-exitcode')
    before = usage(api, {'id':first['plan']}, {'id':first['key']})
    drift = api.import_api_keys(body=f'Name,Key,Description,Enabled,UsagePlanIds\ncsv-drift,{first["value"]},csv-description,false,{first["plan"]}', format='csv', failOnWarnings=True)
    assert drift['ids'] == [first['key']] and call().status_code == 403
    assert usage(api, {'id':first['plan']}, {'id':first['key']}) == before
    run('apply','-auto-approve')
    assert outputs() == first
    restored = api.get_api_key(apiKey=first['key'])
    assert restored['name'] == 'local-first' and restored['description'] == 'development first' and restored['enabled']
    assert restored['tags'] == {'Project':'local-usage','Label':'first'}
    assert usage(api, {'id':first['plan']}, {'id':first['key']}) == before
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=label=updated','-var=limit=200','-var=burst=50','-var=method_burst=40'];run('apply','-auto-approve')
    assert outputs()==first and call().status_code==200
    assert api.get_usage_plan(usagePlanId=first['plan'])['quota']['limit']==200
    assert api.get_usage_plan(usagePlanId=first['plan'])['apiStages'][0]['throttle']['//GET']['burstLimit']==40
    assert api.get_api_key(apiKey=first['key'])['tags']=={'Project':'local-usage','Label':'updated'}
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=enabled=false'];run('apply','-auto-approve');assert call().status_code==403
    variables[-1]='-var=enabled=true';run('apply','-auto-approve');assert call().status_code==200
    variables+=['-var=associated=false'];run('apply','-auto-approve');assert call().status_code==403
    variables[-1]='-var=associated=true';run('apply','-auto-approve');assert call().status_code==200
    process.kill();process.wait(timeout=10);start(emulator);assert call().status_code==200
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert api.get_rest_apis()['items']==[] and api.get_api_keys()['items']==[] and api.get_usage_plans()['items']==[]
