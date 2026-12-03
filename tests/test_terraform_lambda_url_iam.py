import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import requests

from test_lambda_runtime import deployment
from test_lambda_urls import SOURCE, runtime
from test_lambda_url_signatures import signed, send
from test_discovered_logs import services
from test_discovered_credentials import api as credential_client


@pytest.mark.parametrize("independent,version",[(False,"6.70.0"),(True,"5.100.0"),(True,"6.74.0")],ids=["combined","independent-5","independent-6"])
def test_terraform_private_url_identity_policy_updates_restart_and_destroy(emulator,tmp_path,runtime,services,independent,version):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    owners={name:services(name) for name in ['iam','sts']} if independent else {}
    binary=os.environ.get('AWS_MOCK_LAMBDA_BINARY') if independent else None
    if independent and not binary:pytest.skip('Set AWS_MOCK_LAMBDA_BINARY')
    arguments=('--service-endpoints',str(tmp_path/'endpoints.json')) if independent else ()
    process,endpoint,_=emulator(*arguments,executable=binary)
    work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/lambda-url-iam',work)
    (work/'function.zip').write_bytes(deployment(SOURCE))
    if independent:
        main=work/'main.tf';main.write_text(main.read_text().replace('= 6.70.0','= '+version))
        shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl',work/'.terraform.lock.hcl')
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,text=True,capture_output=True,timeout=120)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def outputs():
        return {key:value['value'] for key,value in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    def invoke(values):
        return send(signed(values['function_url'],key=values['access_key'],secret=values['secret_key']))
    run('init','-lockfile=readonly')
    variables=['-var=endpoint='+endpoint]
    if independent:variables+=['-var=service_endpoints='+json.dumps({name:owner[1] for name,owner in owners.items()} | {'lambda':endpoint})]
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    values=outputs()
    assert requests.get(values['function_url'],timeout=5).status_code==403
    response=invoke(values)
    assert response.status_code==202,response.text
    assert response.json()['event']['requestContext']['authorizer']['iam']['userArn']==values['caller_arn']
    for resource,identifier in [('aws_lambda_function_url.app','rust-terraform-private-url/live'),('aws_iam_user.caller','rust-terraform-url-caller')]:
        subprocess.run([terraform,'state','rm',resource],cwd=work,check=True,capture_output=True)
        run('import',*variables,resource,identifier)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    credentials={'AccessKeyId':values['access_key'],'SecretAccessKey':values['secret_key']}
    temporary=credential_client('sts',owners['sts'][1] if independent else endpoint,credentials).get_session_token()['Credentials']
    def session_request():return send(signed(values['function_url'],key=temporary['AccessKeyId'],secret=temporary['SecretAccessKey'],token=temporary['SessionToken'],query=True))
    assert session_request().status_code==202
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    if independent:
        for name,(owner,_,_) in owners.items():owner.kill();owner.wait(timeout=10);services(name)
    assert session_request().status_code==202
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    assert invoke(values).status_code==202
    run('apply','-auto-approve',*variables,'-var=allowed=false')
    assert 'No changes' in run('plan','-detailed-exitcode',*variables,'-var=allowed=false')
    assert invoke(values).status_code==403
    assert session_request().status_code==403
    run('apply','-auto-approve',*variables)
    assert invoke(values).status_code==202
    run('destroy','-auto-approve',*variables)
    assert invoke(values).status_code==403
