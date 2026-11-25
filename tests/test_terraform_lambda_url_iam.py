import json
import shutil
import subprocess
from pathlib import Path

import pytest
import requests

from test_lambda_runtime import deployment
from test_lambda_urls import SOURCE, runtime
from test_lambda_url_signatures import signed, send


def test_terraform_private_url_identity_policy_updates_restart_and_destroy(emulator,tmp_path,runtime):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    process,endpoint,_=emulator()
    work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/lambda-url-iam',work)
    (work/'function.zip').write_bytes(deployment(SOURCE))
    def run(*args):
        result=subprocess.run([terraform,*args,'-input=false','-no-color'],cwd=work,text=True,capture_output=True,timeout=120)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def outputs():
        return {key:value['value'] for key,value in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    def invoke(values):
        return send(signed(values['function_url'],key=values['access_key'],secret=values['secret_key']))
    run('init','-lockfile=readonly')
    variables=['-var=endpoint='+endpoint]
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    values=outputs()
    assert requests.get(values['function_url'],timeout=5).status_code==403
    response=invoke(values)
    assert response.status_code==202,response.text
    assert response.json()['event']['requestContext']['authorizer']['iam']['userArn']==values['caller_arn']
    process.kill();process.wait(timeout=10);emulator()
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    assert invoke(values).status_code==202
    run('apply','-auto-approve',*variables,'-var=allowed=false')
    assert 'No changes' in run('plan','-detailed-exitcode',*variables,'-var=allowed=false')
    assert invoke(values).status_code==403
    run('apply','-auto-approve',*variables)
    assert invoke(values).status_code==202
    run('destroy','-auto-approve',*variables)
    assert invoke(values).status_code==403
