import json
import shutil
import subprocess
from pathlib import Path

import pytest
from test_eventbridge import client, event
from test_eventbridge_kinesis import wait_records
from test_sns import client as service, messages


def test_terraform_eventbridge_kinesis_delivery_import_update_restart_destroy(emulator,tmp_path):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    process,endpoint,_=emulator();api,kinesis,sqs=client(endpoint),service(endpoint,'kinesis'),service(endpoint,'sqs')
    work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/eventbridge-kinesis',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    variables=['-var=endpoint='+endpoint]
    def run(*args,variable=True):
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if variable else [])],cwd=work,text=True,capture_output=True,timeout=150)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    run('init','-lockfile=readonly',variable=False);run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    output={k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    event(api,bus=output['bus'],detail={'tenant':'alpha','order':42})
    result=wait_records(kinesis,1,output['stream']);assert len(result)==1
    assert result[0]['PartitionKey']=='"alpha"' and json.loads(result[0]['Data'])=={'tenant':'alpha','order':42,'environment':'development'}
    subprocess.run([terraform,'state','rm','aws_cloudwatch_event_target.stream'],cwd=work,capture_output=True,check=True)
    imported=subprocess.run([terraform,'import','-input=false','-no-color',*variables,'aws_cloudwatch_event_target.stream',output['bus']+'/orders/stream'],cwd=work,text=True,capture_output=True,timeout=120)
    assert imported.returncode==0,imported.stdout+imported.stderr
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=environment=staging','-var=partition_path=$.detail.order']
    run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
    event(api,bus=output['bus'],detail={'tenant':'beta','order':43})
    result=wait_records(kinesis,2,output['stream']);assert len(result)==2
    updated=next(r for r in result if r['PartitionKey']=='43')
    assert json.loads(updated['Data'])=={'tenant':'beta','order':43,'environment':'staging'}
    process.kill();process.wait(timeout=10);emulator()
    assert 'No changes' in run('plan','-detailed-exitcode')
    event(api,bus=output['bus'],detail={'tenant':'gamma','order':44})
    assert len(wait_records(kinesis,3,output['stream']))==3
    # A selected JSON string's quotes count toward the Kinesis partition-key limit.
    event(api,bus=output['bus'],detail={'tenant':'gamma','order':'x'*255})
    dead=messages(sqs,output['dead'],wait=5);assert len(dead)==1
    assert json.loads(dead[0]['Body'])['detail']['order']=='x'*255
    run('destroy','-auto-approve')
    assert kinesis.list_streams()['StreamNames']==[]
    assert [bus['Name'] for bus in api.list_event_buses()['EventBuses']]==['default']
    assert service(endpoint,'iam').list_roles()['Roles']==[]
