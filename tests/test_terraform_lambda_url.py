import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import requests

from test_lambda_runtime import client, deployment

SOURCE='''import os, json
def handler(event, context):
 return {"statusCode":200,"headers":{"content-type":"application/json","x-app":"local"},"body":json.dumps({"greeting":os.environ["GREETING"],"version":context.function_version,"arn":context.invoked_function_arn,"path":event["rawPath"],"body":event.get("body")})}
'''


def test_terraform_function_url_real_http_updates_and_restart(emulator,tmp_path):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    process,endpoint,_=emulator()
    work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/lambda-url',work)
    (work/'function.zip').write_bytes(deployment(SOURCE))
    def run(*args):
        result=subprocess.run([terraform,*args,'-input=false','-no-color'],cwd=work,text=True,capture_output=True,timeout=120)
        assert result.returncode == 0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def outputs():
        return {key:value['value'] for key,value in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    def request(values,greeting,origin):
        preflight=requests.options(values['function_url'],headers={'Origin':origin,'Access-Control-Request-Method':'POST','Access-Control-Request-Headers':'content-type'},timeout=10)
        assert preflight.status_code == 200
        assert preflight.headers['access-control-allow-origin'] == origin
        if os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1': return
        response=requests.post(values['function_url']+'api/hello',data='Terraform HTTP',headers={'Origin':origin,'content-type':'text/plain'},timeout=90)
        assert response.status_code == 200,response.text
        assert response.headers['access-control-allow-origin'] == origin
        assert response.json() == {'greeting':greeting,'version':values['version'],'arn':'arn:aws:lambda:us-east-1:000000000000:function:'+values['function_name']+':live','path':'/api/hello','body':'Terraform HTTP'}
    run('init','-lockfile=readonly')
    variables=['-var=endpoint='+endpoint]
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    initial=outputs()
    request(initial,'development','https://development.example')
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    request(outputs(),'development','https://development.example')
    variables+=['-var=value=staging','-var=origin=https://staging.example']
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    updated=outputs()
    assert updated['function_url'] == initial['function_url']
    assert updated['version'] != initial['version']
    request(updated,'staging','https://staging.example')
    assert requests.options(updated['function_url'],headers={'Origin':'https://development.example','Access-Control-Request-Method':'POST'},timeout=10).status_code == 403
    run('destroy','-auto-approve',*variables)
    assert requests.get(initial['function_url'],timeout=10).status_code == 403
    assert client(endpoint).list_functions()['Functions'] == []
