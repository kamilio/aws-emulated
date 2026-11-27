import json
import shutil
import subprocess
from pathlib import Path

import pytest

from test_instances import ec2_client, vm_tools
from test_ec2_cpu_options import start, instance
from test_ec2_cpu_native import guest


@pytest.mark.parametrize('version',['6.74.0','5.100.0','6.70.0'])
def test_terraform_cpu_launch_update_import_restart_and_destroy(emulator,vm_tools,tmp_path,version):
    process,endpoint,database=start(emulator,vm_tools);ec2=ec2_client(endpoint)
    work=tmp_path/'terraform';terraform=str(Path('.tools/terraform').resolve())
    shutil.copytree('tests/terraform/ec2-cpu',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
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
    def changes():
        plan=json.loads(subprocess.check_output([terraform,'show','-json','cpu.plan'],cwd=work))
        return [r for r in plan['resource_changes'] if r['change']['actions']!=['no-op']]
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    first=outputs();iid=first['instance_id'];before=guest(ec2,iid,1,1,8192)
    assert first['valid_cores']==[1,2] and first['valid_threads']==[1,2] and first['default_cpus']==4
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=cores=2']
    run('plan','-out=cpu.plan');planned=changes()
    assert len(planned)==1 and planned[0]['address']=='aws_instance.app'
    assert planned[0]['change']['actions']==(['delete','create'] if version=='5.100.0' else ['update'])
    run('apply','-auto-approve');updated=outputs();current=updated['instance_id']
    after=guest(ec2,current,2,1,8192)
    if version=='5.100.0':
        assert current!=iid and after!=before and updated['volume_id']!=first['volume_id']
        assert instance(ec2,iid)['State']['Name']=='terminated'
    else:
        assert updated==first and after==before
    assert 'No changes' in run('plan','-detailed-exitcode')
    subprocess.run([terraform,'state','rm','aws_instance.app'],cwd=work,check=True,capture_output=True)
    result=subprocess.run([terraform,'import','-input=false','-no-color',*variables,'aws_instance.app',current],cwd=work,text=True,capture_output=True,timeout=180)
    assert result.returncode==0,result.stdout+result.stderr
    run('plan','-out=cpu.plan')
    assert all(r['change']['actions']==['update'] for r in changes())
    run('apply','-auto-approve')
    assert outputs()['instance_id']==current and guest(ec2,current,2,1,8192)==after
    assert 'No changes' in run('plan','-detailed-exitcode')
    process.kill();process.wait(timeout=15);start(emulator,vm_tools)
    assert guest(ec2,current,2,1,8192)==after
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert not ec2.describe_volumes()['Volumes'] and not ec2.describe_network_interfaces()['NetworkInterfaces']
    assert not list(database.with_suffix('.ec2').iterdir())


def test_terraform_type_resize_retains_explicit_default_cpu_counts(emulator,vm_tools,tmp_path):
    _,endpoint,database=start(emulator,vm_tools);ec2=ec2_client(endpoint)
    work=tmp_path/'terraform';terraform=str(Path('.tools/terraform').resolve())
    shutil.copytree('tests/terraform/ec2-cpu',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    variables=['-var=endpoint='+endpoint,'-var=instance_type=c6i.large','-var=cores=1','-var=threads=2']
    def run(*args):
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if args[0]!='init' else [])],cwd=work,text=True,capture_output=True,timeout=240)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    first=outputs();iid=first['instance_id'];identity=guest(ec2,iid,1,2,4096)
    assert first['default_cpus']==2
    variables+=['-var=instance_type=c6i.xlarge']
    run('apply','-auto-approve');second=outputs()
    for field in ['instance_id','public_ip','volume_id']:assert second[field]==first[field]
    assert second['default_cpus']==4
    assert guest(ec2,iid,1,2,8192)==identity
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert not ec2.describe_volumes()['Volumes'] and not list(database.with_suffix('.ec2').iterdir())
