import json
import shutil
import sqlite3
import subprocess
from pathlib import Path

import requests
import pytest
from test_apigateway import start
from test_apigatewayv2_runtime import backend
from test_cognito import client as cognito_client
from test_cognito_auth import login
from test_sns import client


@pytest.mark.parametrize("provider_version",["6.74.0","5.100.0"])
def test_terraform_rest_cognito_import_pools_scopes_restart_destroy(emulator,tmp_path,backend,provider_version):
    terraform=str(Path('.tools/terraform').resolve())
    process,endpoint,database=start(emulator);work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/apigateway-cognito',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if provider_version!='6.74.0':
        configuration=work/'main.tf'
        configuration.write_text(configuration.read_text().replace('= 6.74.0','= '+provider_version))
        (work/'.terraform.lock.hcl').unlink()
    variables=['-var=endpoint='+endpoint,'-var=backend='+backend]
    def run(*args,variables_enabled=True):
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if variables_enabled else [])],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init',*(['-lockfile=readonly'] if provider_version=='6.74.0' else []),variables_enabled=False);run('apply','-auto-approve');first=outputs();url=first['endpoint']+'/orders'
    users=cognito_client(endpoint);tokens={name:login(users,{'ClientId':app})['AuthenticationResult'] for name,app in first['clients'].items()}
    def call(name,kind='IdToken'):return requests.get(url,headers={'Authorization':tokens[name][kind]},timeout=15)
    assert requests.get(url,timeout=5).status_code==401
    response=call('primary');assert response.status_code==201 and response.json()['headers']['x-user']
    assert call('secondary').status_code==401
    assert 'No changes' in run('plan','-detailed-exitcode')
    subprocess.run([terraform,'state','rm','aws_api_gateway_authorizer.identity'],cwd=work,check=True,capture_output=True)
    imported=subprocess.run([terraform,'import','-input=false','-no-color',*variables,'aws_api_gateway_authorizer.identity',first['api']+'/'+first['authorizer']],cwd=work,capture_output=True,text=True,timeout=120)
    assert imported.returncode==0,imported.stdout+imported.stderr
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=include_second=true','-var=scopes=["aws.cognito.signin.user.admin"]']
    run('apply','-auto-approve');second=outputs()
    assert second['authorizer']==first['authorizer'] and second['deployment']!=first['deployment']
    assert call('primary').status_code==401 and call('primary','AccessToken').status_code==201
    response=call('secondary','AccessToken');assert response.status_code==201 and response.json()['headers']['x-client']==[first['clients']['secondary']]
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables[-2]='-var=include_second=false';run('apply','-auto-approve')
    assert call('secondary','AccessToken').status_code==401
    variables[-1]='-var=scopes=[]';run('apply','-auto-approve')
    assert call('primary').status_code==201
    process.kill();process.wait(timeout=10);start(emulator)
    assert call('primary').status_code==201 and call('secondary').status_code==401
    assert 'No changes' in run('plan','-detailed-exitcode')
    with sqlite3.connect(database) as db:assert db.execute('SELECT COUNT(*) FROM rest_gateway_jwks').fetchone()[0]==0
    run('destroy','-auto-approve')
    assert client(endpoint,'apigateway').get_rest_apis()['items']==[]
    assert users.list_user_pools(MaxResults=10)['UserPools']==[]
