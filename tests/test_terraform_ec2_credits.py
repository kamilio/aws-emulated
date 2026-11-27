import json
import shutil
import subprocess
from pathlib import Path

import pytest

from test_instances import ec2_client, vm_tools, wait_application
from test_ec2_cpu_options import start, instance
from test_ec2_credits import credit


@pytest.mark.parametrize('version',['6.74.0','5.100.0','6.70.0'])
def test_terraform_credit_defaults_templates_live_update_import_restart_destroy(emulator,vm_tools,tmp_path,version):
    process,endpoint,database=start(emulator,vm_tools);ec2=ec2_client(endpoint)
    work=tmp_path/'terraform';terraform=str(Path('.tools/terraform').resolve())
    shutil.copytree('tests/terraform/ec2-credits',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if version!='6.74.0':
        main=work/'main.tf';main.write_text(main.read_text().replace('= 6.74.0','= '+version))
        lockfile='.terraform.lock.hcl' if version=='6.70.0' else version+'.lock.hcl'
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/lockfile,work/'.terraform.lock.hcl')
    variables=['-var=endpoint='+endpoint]
    def run(*args):
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if args[0]!='init' else [])],cwd=work,text=True,capture_output=True,timeout=240)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    def guest(iid):
        body=json.loads(wait_application(instance(ec2,iid)['PublicIpAddress'],ec2,iid))
        assert body['cpus']==2 and body['cores']==1 and 1024*1024*.85<body['memory']<1024*1024
        return body
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    first=outputs();iid=first['instance_id'];before=guest(iid)
    assert credit(ec2,iid)=='standard'
    assert ec2.get_default_credit_specification(InstanceFamily='t3')['InstanceFamilyCreditSpecification']['CpuCredits']=='standard'
    tid=first['template_id']
    def template_credit(version):
        return ec2.describe_launch_template_versions(LaunchTemplateId=tid,Versions=[str(version)])['LaunchTemplateVersions'][0]['LaunchTemplateData']['CreditSpecification']['CpuCredits']
    assert template_credit(1)=='unlimited'
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=credits=unlimited','-var=template_credits=standard','-var=default_credits=unlimited']
    run('plan','-out=credit.plan')
    plan=json.loads(subprocess.check_output([terraform,'show','-json','credit.plan'],cwd=work))
    changes=[r for r in plan['resource_changes'] if r['change']['actions']!=['no-op']]
    assert len(changes)==3 and all(r['change']['actions']==['update'] for r in changes)
    run('apply','-auto-approve');updated=outputs()
    assert updated==dict(first,template_version=2)
    assert credit(ec2,iid)=='unlimited' and guest(iid)==before
    assert template_credit(1)=='unlimited' and template_credit(2)=='standard'
    assert ec2.get_default_credit_specification(InstanceFamily='t3')['InstanceFamilyCreditSpecification']['CpuCredits']=='unlimited'
    assert 'No changes' in run('plan','-detailed-exitcode')
    for address,identifier in [('aws_instance.app',iid),('aws_launch_template.app',tid),('aws_ec2_default_credit_specification.app','t3')]:
        subprocess.run([terraform,'state','rm',address],cwd=work,check=True,capture_output=True)
        result=subprocess.run([terraform,'import','-input=false','-no-color',*variables,address,identifier],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
    run('plan','-out=credit.plan')
    plan=json.loads(subprocess.check_output([terraform,'show','-json','credit.plan'],cwd=work))
    assert all(r['change']['actions'] in [['no-op'],['update']] for r in plan['resource_changes'])
    run('apply','-auto-approve')
    assert outputs()['instance_id']==iid and credit(ec2,iid)=='unlimited'
    assert 'No changes' in run('plan','-detailed-exitcode')
    identity=guest(iid)['identity']
    process.kill();process.wait(timeout=15);start(emulator,vm_tools)
    assert guest(iid)['identity']==identity and credit(ec2,iid)=='unlimited'
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert not ec2.describe_volumes()['Volumes'] and not ec2.describe_network_interfaces()['NetworkInterfaces']
    assert not ec2.describe_launch_templates()['LaunchTemplates'] and not list(database.with_suffix('.ec2').iterdir())
    # Terraform removes default settings from state without resetting the account.
    assert ec2.get_default_credit_specification(InstanceFamily='t3')['InstanceFamilyCreditSpecification']['CpuCredits']=='unlimited'
