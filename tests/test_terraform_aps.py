"""AMP Terraform lifecycle against independent AMP, Logs and STS owners."""
import json
from pathlib import Path
import shutil
import subprocess

import pytest
from test_discovered_logs import services
from test_aps import client


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_workspace_rules_logging_import_update_restart_and_destroy(services,tmp_path,monkeypatch,version):
    process,endpoint,_=services('aps');sts,sts_endpoint,_=services('sts');logs,logs_endpoint,_=services('logs')
    api=client(endpoint,'000000000000')
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/aps',work)
    scratch=tmp_path.parent/'scratch';scratch.mkdir(exist_ok=True);monkeypatch.setenv('TMPDIR',str(scratch))
    main=work/'main.tf';main.write_text(main.read_text().replace('= 6.74.0','= '+version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    terraform=str(Path('.tools/terraform').resolve())
    variables=['-var=endpoint='+endpoint,'-var=sts_endpoint='+sts_endpoint,'-var=logs_endpoint='+logs_endpoint]
    def run(*args):
        supplied=[] if args[0]=='init' else variables
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*supplied,*args[1:]],cwd=work,text=True,capture_output=True,timeout=240)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def output():return json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work))
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    values=output();wid=values['workspace']['value'];namespace=values['namespace']['value']
    assert values['matches']['value']==[wid]
    assert values['prometheus_endpoint']['value']==endpoint+'/workspaces/'+wid+'/'
    assert b'requests:one' in api.describe_rule_groups_namespace(workspaceId=wid,name='application-rules')['ruleGroupsNamespace']['data']
    assert 'No changes' in run('plan','-detailed-exitcode')
    for resource,identifier in [('aws_prometheus_workspace.application',wid),('aws_prometheus_rule_group_namespace.application',namespace)]:
        subprocess.run([terraform,'state','rm',resource],cwd=work,check=True,capture_output=True)
        run('import',resource,identifier)
        assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=revision=two'];run('apply','-auto-approve')
    workspace=api.describe_workspace(workspaceId=wid)['workspace'];rule=api.describe_rule_groups_namespace(workspaceId=wid,name='application-rules')['ruleGroupsNamespace']
    assert workspace['alias']=='application-two' and workspace['tags']=={'ManagedBy':'Terraform','Revision':'two'}
    assert rule['tags']==workspace['tags'] and b'requests:two' in rule['data']
    assert api.describe_logging_configuration(workspaceId=wid)['loggingConfiguration']['logGroupArn'].endswith('/two:*')
    assert output()['matches']['value']==[wid]
    assert 'No changes' in run('plan','-detailed-exitcode')
    for process,service in [(process,'aps'),(sts,'sts'),(logs,'logs')]:
        process.kill();process.wait(timeout=15);services(service)
    assert api.describe_workspace(workspaceId=wid)['workspace']==workspace
    assert api.describe_rule_groups_namespace(workspaceId=wid,name='application-rules')['ruleGroupsNamespace']==rule
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=logging=false'];run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert api.list_workspaces()['workspaces']==[]
