import json
import shutil
import subprocess
import time
from pathlib import Path

import pytest
from botocore.exceptions import ClientError
from test_logs import client, messages


def test_terraform_logs_tags_retention_stream_events_restart_and_destroy(emulator,tmp_path):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    process,endpoint,_=emulator()
    api=client(endpoint)
    work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/logs',work)
    def run(*args):
        result=subprocess.run([terraform,*args,'-input=false','-no-color'],cwd=work,text=True,capture_output=True,timeout=120)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    run('init','-lockfile=readonly')
    variables=['-var=endpoint='+endpoint]
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    values={k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    assert api.list_tags_for_resource(resourceArn=values['group_arn'])['tags']=={'ManagedBy':'Terraform','Environment':'development'}
    now=int(time.time()*1000)
    api.put_log_events(logGroupName=values['group_name'],logStreamName=values['stream_name'],logEvents=[{'timestamp':now,'message':'Terraform-managed logs'}])
    process.kill();process.wait(timeout=10);emulator()
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    assert messages(api.get_log_events(logGroupIdentifier=values['group_arn'],logStreamName=values['stream_name']))==['Terraform-managed logs']
    variables+=['-var=retention=7','-var=environment=staging','-var=protected=true']
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    with pytest.raises(ClientError,match='ValidationException'):api.delete_log_group(logGroupName=values['group_name'])
    assert api.list_tags_for_resource(resourceArn=values['group_arn'])['tags']['Environment']=='staging'
    variables=variables[:-1]+['-var=protected=false']
    run('apply','-auto-approve',*variables)
    run('destroy','-auto-approve',*variables)
    assert api.describe_log_groups()['logGroups']==[]
