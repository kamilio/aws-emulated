import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_stepfunctions_discovered_events import status_services
from test_stepfunctions_logging import client, start, finished, logs_client, logged, read


@pytest.mark.parametrize('independent',[False,True],ids=['combined','independent'])
@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_terraform_workflow_logging_lifecycle(emulator,status_services,tmp_path,monkeypatch,independent,version):
    temporary=tmp_path.parent/'terraform-tmp';temporary.mkdir(exist_ok=True);monkeypatch.setenv('TMPDIR',str(temporary))
    binary=os.environ.get('AWS_MOCK_WORKFLOW_LOGS_FULL_BINARY')
    processes=[]
    if independent:
        for name in ['logs','states']:
            process,_,_=status_services(name);processes.append(process)
        endpoints=status_services.endpoints;endpoint=endpoints['states']
    else:
        process,endpoint,_=emulator(executable=binary);endpoints={'states':endpoint,'logs':endpoint}
    api,logs=client(endpoints['states']),logs_client(endpoints['logs'])
    terraform=str(Path('.tools/terraform').resolve());work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/stepfunctions-logs',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    config=work/'main.tf';config.write_text(config.read_text().replace('= 6.74.0','= '+version))
    shutil.copyfile(f'tests/terraform/provider-compatibility/{version}.lock.hcl',work/'.terraform.lock.hcl')
    variables=['-var=endpoint='+endpoint,'-var=service_endpoints='+json.dumps(endpoints)]
    def run(*args,variables=variables):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*variables,*args[1:]],cwd=work,capture_output=True,text=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    def output():
        return {key:value['value'] for key,value in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    def invoke(arn,kind,include,environment):
        execution=start(api,arn,{'order':7})
        if kind=='STANDARD': finished(api,execution)
        rows=logged(logs,'workflow-explicit',execution)
        assert len(rows)==4
        if include:
            assert json.loads(rows[-1]['details']['output'])=={'order':7,'environment':environment}
        else: assert 'order' not in json.dumps(rows)
        return execution,rows
    run('init','-lockfile=readonly',variables=[]);run('apply','-auto-approve');resources=output()
    assert 'No changes' in run('plan','-detailed-exitcode')
    saved=[invoke(arn,kind,True,'development') for kind,arn in resources['versions'].items()]
    automatic=start(api,resources['automatic'],{'private':'excluded'});finished(api,automatic)
    default_group='/aws/vendedlogs/states/logged-automatic'
    assert 'private' not in json.dumps(logged(logs,default_group,automatic))
    for address,identity in [*[(f'aws_sfn_state_machine.workflow["{kind}"]',arn) for kind,arn in resources['machines'].items()],
                             ('aws_sfn_state_machine.automatic',resources['automatic']),('aws_cloudwatch_log_group.workflow',resources['log_group'])]:
        subprocess.run([terraform,'state','rm',address],cwd=work,capture_output=True,check=True)
        run('import',address,identity)
    # Publish is a provider-only preference restored after import.
    run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=include_data=false','-var=environment=staging'];run('apply','-auto-approve');updated=output()
    assert updated['versions']!=resources['versions']
    for kind,arn in resources['versions'].items(): invoke(arn,kind,True,'development')
    for kind,arn in updated['versions'].items(): invoke(arn,kind,False,'staging')
    if independent:
        for process in processes: process.kill();process.wait(timeout=15)
        for name in ['logs','states']: status_services(name)
    else:
        process.kill();process.wait(timeout=15);emulator(executable=binary)
    assert 'No changes' in run('plan','-detailed-exitcode') and output()==updated
    for execution,rows in saved: assert read(logs,'workflow-explicit',execution)==rows
    for kind,arn in updated['machines'].items(): invoke(arn,kind,False,'staging')
    run('destroy','-auto-approve')
    assert api.list_state_machines()['stateMachines']==[]
    assert [v['logGroupName'] for v in logs.describe_log_groups()['logGroups']]==[default_group]
    # Automatic capture outlives the workflow; it is not a Terraform-owned group.
    logs.delete_log_group(logGroupName=default_group)
