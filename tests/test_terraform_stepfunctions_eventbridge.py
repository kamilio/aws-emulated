import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_stepfunctions_discovered_events import status_services

from test_stepfunctions import client, start
from test_stepfunctions_eventbridge import status_events, executions
from test_eventbridge import client as events, event
from test_sns import client as service


@pytest.mark.parametrize('independent', [False, True], ids=['combined','independent'])
@pytest.mark.parametrize('version', ['5.100.0','6.74.0'])
def test_terraform_event_workflows_import_alias_update_restart_destroy(emulator, status_services, tmp_path, monkeypatch, independent, version):
    temporary=tmp_path.parent/'terraform-tmp';temporary.mkdir(exist_ok=True);monkeypatch.setenv('TMPDIR',str(temporary))
    binary=os.environ.get('AWS_MOCK_STEPFUNCTIONS_EVENTS_BINARY')
    processes=[]
    if independent:
        for name in ['sqs','events','states']:
            process,_,_=status_services(name);processes.append(process)
        endpoints=status_services.endpoints;endpoint=endpoints['states']
    else:
        process,endpoint,_=emulator(executable=binary)
        endpoints={name:endpoint for name in ['sqs','events','states']}
    api,ev,sqs=client(endpoints['states']),events(endpoints['events']),service(endpoints['sqs'],'sqs')
    terraform=str(Path('.tools/terraform').resolve())
    work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/stepfunctions-eventbridge',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    config=work/'main.tf';config.write_text(config.read_text().replace('= 6.70.0','= '+version))
    shutil.copyfile(f'tests/terraform/provider-compatibility/{version}.lock.hcl',work/'.terraform.lock.hcl')
    variables=['-var=endpoint='+endpoint,'-var=service_endpoints='+json.dumps(endpoints)]
    def run(*args,variables=variables):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*variables,*args[1:]],cwd=work,capture_output=True,text=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    def output():
        return {key:value['value'] for key,value in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    def received(order,environment):
        record=status_events(sqs,resources['queue'],1)[0]
        assert record['source']=='aws.states' and record['detail']['status']=='SUCCEEDED'
        assert json.loads(record['detail']['output'])=={'order':order,'environment':environment}
        return record
    run('init','-lockfile=readonly',variables=[]);run('apply','-auto-approve')
    resources=output()
    assert 'No changes' in run('plan','-detailed-exitcode')
    event(ev,detail={'order':7});record=received(7,'development')
    assert record['detail']['stateMachineAliasArn']==resources['alias'] and record['detail']['stateMachineVersionArn']==resources['version']
    # The provider requires a regional HTTPS queue import ID; API calls keep the local endpoint.
    for address,identity in [('aws_sfn_state_machine.work',resources['machine']),('aws_sfn_alias.live',resources['alias']),('aws_sqs_queue.results','https://sqs.us-east-1.amazonaws.com/'+resources['queue'].split('/',3)[3]),
        ('aws_cloudwatch_event_rule.orders','workflow-orders'),('aws_cloudwatch_event_rule.done','workflow-status'),
        ('aws_cloudwatch_event_target.workflow','workflow-orders/workflow'),('aws_cloudwatch_event_target.result','workflow-status/result')]:
        subprocess.run([terraform,'state','rm',address],cwd=work,capture_output=True,check=True)
        run('import',address,identity)
    run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables.append('-var=environment=staging');run('apply','-auto-approve')
    updated=output()
    assert updated['version']!=resources['version'] and updated['alias']==resources['alias']
    start(api,resources['version'],{'order':8});received(8,'development')
    event(ev,detail={'order':9});record=received(9,'staging')
    assert record['detail']['stateMachineVersionArn']==updated['version']
    event(ev,detail={'order':10});executions(api,resources['machine'],count=4)
    if independent:
        for process in processes: process.kill();process.wait(timeout=15)
        for name in ['sqs','events','states']: status_services(name)
    else:
        process.kill();process.wait(timeout=15);emulator(executable=binary)
    received(10,'staging')
    assert 'No changes' in run('plan','-detailed-exitcode') and output()==updated
    run('destroy','-auto-approve')
    assert api.list_state_machines()['stateMachines']==[] and ev.list_rules()['Rules']==[]
    assert sqs.list_queues().get('QueueUrls',[])==[]
