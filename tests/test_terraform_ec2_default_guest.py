import json
import shutil
import subprocess
from pathlib import Path

import pytest

from test_instances import ec2_client, vm_tools
from test_ec2_cpu_options import start, instance
from test_ec2_cpu_native import guest
from test_ec2_defaults import cleanup


@pytest.mark.parametrize('version',['6.74.0','6.70.0','5.100.0'])
def test_terraform_guest_uses_default_subnet_and_named_group(emulator,vm_tools,tmp_path,version):
    process,endpoint,database=start(emulator,vm_tools);ec2=ec2_client(endpoint)
    work=tmp_path/'terraform';terraform=str(Path('.tools/terraform').resolve())
    shutil.copytree('tests/terraform/ec2-default-guest',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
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
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    first=outputs();iid=first['instance_id'];identity=guest(ec2,iid,1,2,1024)
    info=instance(ec2,iid)
    assert info['VpcId']==first['vpc_id'] and info['SubnetId']==first['subnet_id'] and info['Placement']['AvailabilityZone']=='us-east-1c'
    assert info['PrivateIpAddress'].startswith('172.31.') and info['SecurityGroups'][0]['GroupId']==first['security_group']
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=environment=staging'];run('apply','-auto-approve')
    assert outputs()==first and guest(ec2,iid,1,2,1024)==identity
    subprocess.run([terraform,'state','rm','aws_instance.app'],cwd=work,check=True,capture_output=True)
    result=subprocess.run([terraform,'import','-input=false','-no-color',*variables,'aws_instance.app',iid],cwd=work,text=True,capture_output=True,timeout=180)
    assert result.returncode==0,result.stdout+result.stderr
    run('plan','-out=guest.plan')
    plan=json.loads(subprocess.check_output([terraform,'show','-json','guest.plan'],cwd=work))
    assert all(r['change']['actions'] in [['no-op'],['update']] for r in plan['resource_changes'])
    run('apply','-auto-approve')
    assert outputs()==first and guest(ec2,iid,1,2,1024)==identity
    assert 'No changes' in run('plan','-detailed-exitcode')
    process.kill();process.wait(timeout=15);start(emulator,vm_tools)
    assert guest(ec2,iid,1,2,1024)==identity
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert not ec2.describe_volumes()['Volumes'] and not ec2.describe_network_interfaces()['NetworkInterfaces']
    assert not list(database.with_suffix('.ec2').iterdir())
    assert len(ec2.describe_subnets()['Subnets'])==6
    cleanup(ec2,first['vpc_id'])
    assert not ec2.describe_vpcs()['Vpcs']
