import json
import shutil
import subprocess
from pathlib import Path

import pytest
from botocore.exceptions import ClientError

from test_lambda import deployment
from test_lambda_runtime import client
from test_lambda_policy import policy


def test_terraform_lambda_permissions_lifecycle_and_restart(emulator,tmp_path):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    process,endpoint,_=emulator()
    work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/lambda-policy',work)
    (work/'function.zip').write_bytes(deployment())
    def run(*args):
        result=subprocess.run([terraform,*args,'-input=false','-no-color'],cwd=work,capture_output=True,text=True,timeout=120)
        assert result.returncode == 0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def outputs():
        return {key:value['value'] for key,value in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly')
    variables=['-var=endpoint='+endpoint]
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    initial=outputs()
    api=client(endpoint)
    name=initial['function_name']
    document,_=policy(api,name)
    assert {s['Sid'] for s in document['Statement']} == {'AccountInvoke','OrganizationInvoke'}
    alias_policy,alias_revision=policy(api,initial['alias_arn'])
    assert {s['Sid'] for s in alias_policy['Statement']} == {'PublicUrl','PublicInvokeViaUrl'}
    source,_=policy(api,name,Qualifier=initial['version'])
    assert source['Statement'][0]['Condition']['ArnLike']['AWS:SourceArn'] == 'arn:aws:s3:::development-events'
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    assert policy(api,initial['alias_arn'])[1] == alias_revision
    variables+=['-var=value=staging','-var=source_bucket=staging-events']
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    updated=outputs()
    assert updated['version'] != initial['version']
    assert policy(api,initial['alias_arn']) == (alias_policy,alias_revision)
    with pytest.raises(ClientError,match='ResourceNotFoundException'):
        policy(api,name,Qualifier=initial['version'])
    source,_=policy(api,name,Qualifier=updated['version'])
    assert source['Statement'][0]['Condition']['ArnLike']['AWS:SourceArn'] == 'arn:aws:s3:::staging-events'
    run('destroy','-auto-approve',*variables)
    assert api.list_functions()['Functions'] == []
