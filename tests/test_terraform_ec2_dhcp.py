import json
import shutil
import subprocess
from pathlib import Path

import pytest

from test_ec2_defaults import open_emulator
from test_ec2_dhcp import values


@pytest.mark.parametrize('version',['6.74.0','5.100.0','6.70.0'])
def test_dhcp_adoption_association_import_replacement_restart_destroy(emulator,tmp_path,version):
    process,endpoint,_,ec2=open_emulator(emulator)
    work=tmp_path/'terraform';terraform=str(Path('.tools/terraform').resolve())
    shutil.copytree('tests/terraform/ec2-dhcp',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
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
    first=outputs();assert first['default_domain']=='ec2.internal' and first['options_id']!=first['default_id']
    assert values(ec2.describe_dhcp_options(DhcpOptionsIds=[first['options_id']])['DhcpOptions'][0])['domain-name']==['development.internal']
    assert all(v['DhcpOptionsId']==first['options_id'] for v in ec2.describe_vpcs(VpcIds=first['vpcs'])['Vpcs'])
    # The provider's default-DHCP Create calls its read-only Update helper.
    # Its first adoption reads the untagged resource; the next Update writes tags.
    run('plan','-out=adoption.plan')
    plan=json.loads(subprocess.check_output([terraform,'show','-json','adoption.plan'],cwd=work))
    changes=[(v['address'],v['change']['actions']) for v in plan['resource_changes'] if v['change']['actions'] not in [['no-op'],['read']]]
    assert changes==[('aws_default_vpc_dhcp_options.ambient',['update'])]
    changed=next(v['change'] for v in plan['resource_changes'] if v['address']=='aws_default_vpc_dhcp_options.ambient')
    assert {k for k in changed['after'] if changed['before'].get(k)!=changed['after'][k]}=={'tags','tags_all'}
    run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    for address,identifier in [('aws_default_vpc_dhcp_options.ambient',first['default_id']),('aws_vpc_dhcp_options.app',first['options_id']),('aws_vpc_dhcp_options_association.app[0]',first['vpcs'][0])]:
        subprocess.run([terraform,'state','rm',address],cwd=work,check=True,capture_output=True)
        result=subprocess.run([terraform,'import','-input=false','-no-color',*variables,address,identifier],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=environment=staging'];run('apply','-auto-approve');assert outputs()==first
    ec2.associate_dhcp_options(DhcpOptionsId='default',VpcId=first['vpcs'][0])
    run('apply','-auto-approve');assert outputs()==first
    variables+=['-var=domain=staging.internal'];run('apply','-auto-approve')
    after=outputs();assert after['options_id']!=first['options_id'] and after['vpcs']==first['vpcs']
    assert {v['DhcpOptionsId'] for v in ec2.describe_dhcp_options()['DhcpOptions']}=={first['default_id'],after['options_id']}
    # Association Update changes its provider-generated ID. Terraform's apply
    # retains the old computed output until refresh; no AWS resource changes.
    run('plan','-out=association-outputs.plan')
    plan=json.loads(subprocess.check_output([terraform,'show','-json','association-outputs.plan'],cwd=work))
    assert all(v['change']['actions'] in [['no-op'],['read']] for v in plan['resource_changes'])
    assert {k for k,v in plan['output_changes'].items() if v['actions']!=['no-op']}=={'associations'}
    run('apply','-refresh-only','-auto-approve')
    assert outputs()['associations']==[after['options_id']+'-'+vid for vid in first['vpcs']]
    process.kill();process.wait(timeout=15);open_emulator(emulator)
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    remaining=ec2.describe_dhcp_options()['DhcpOptions'];assert len(remaining)==1 and remaining[0]['DhcpOptionsId']==first['default_id']
    assert {'Key':'Environment','Value':'staging'} in remaining[0]['Tags']
    assert not ec2.describe_vpcs(Filters=[{'Name':'is-default','Values':['false']}])['Vpcs']
