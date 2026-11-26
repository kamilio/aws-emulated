import json
import shutil
import subprocess
from pathlib import Path

import pytest
from test_instances import AMI, ec2_client, vm_tools, wait_application


def test_terraform_template_version_update_import_restart_and_destroy(emulator,vm_tools,tmp_path):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    qemu,qemu_img,image=vm_tools
    process,endpoint,_=emulator('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}')
    ec2=ec2_client(endpoint)
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/launch-template',work)
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def output():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    variables=['-var=endpoint='+endpoint]
    run('init','-lockfile=readonly');run('apply','-auto-approve',*variables)
    first=output();assert first['version']==1
    assert set(first['data_volumes']) == {'/dev/sdf'}
    assert ec2.describe_volumes(VolumeIds=list(first['data_volumes'].values()))['Volumes'][0]['Size'] == 1
    assert wait_application(first['public_ip'],ec2,first['instance_id']).strip()=='version-one'
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables+=['-var=greeting=version-two']
    run('apply','-auto-approve',*variables);second=output()
    assert second['template_id']==first['template_id'] and second['version']==2
    assert second['instance_id']!=first['instance_id']
    assert second['data_volumes']['/dev/sdf'] != first['data_volumes']['/dev/sdf']
    assert len(ec2.describe_volumes()['Volumes']) == 2
    assert wait_application(second['public_ip'],ec2,second['instance_id']).strip()=='version-two'
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    subprocess.run([terraform,'state','rm','aws_launch_template.app'],cwd=work,check=True,capture_output=True)
    run('import',*variables,'aws_launch_template.app',second['template_id'])
    # update_default_version is a provider-only preference, absent from import.
    run('plan','-out=import.tfplan',*variables)
    planned=json.loads(subprocess.check_output([terraform,'show','-json','import.tfplan'],cwd=work))
    changes=[r for r in planned['resource_changes'] if r['change']['actions']!=['no-op']]
    for resource in changes:
        change=resource['change']
        assert resource['address']=='aws_launch_template.app' and change['actions']==['update'],resource
        assert change['after']['update_default_version'] is True
        assert {k for k in change['before'] if change['before'][k]!=change['after'].get(k)} <= {'update_default_version','default_version'},change
    if changes:
        run('apply','-auto-approve',*variables)
    assert output()['version']==2 and output()['instance_id']==second['instance_id']
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    process.kill();process.wait(timeout=10);emulator()
    assert wait_application(second['public_ip'],ec2,second['instance_id']).strip()=='version-two'
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    run('destroy','-auto-approve',*variables)
    assert ec2.describe_launch_templates()['LaunchTemplates']==[]
    assert not ec2.describe_volumes()['Volumes']
    assert ec2.describe_iam_instance_profile_associations()['IamInstanceProfileAssociations']==[]
