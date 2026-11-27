import json
import shutil
import subprocess
from pathlib import Path

import pytest

from test_ec2_defaults import open_emulator, cleanup


@pytest.mark.parametrize('version',['6.74.0','5.100.0','6.70.0'])
def test_terraform_default_network_create_adopt_recreate_import_restart_destroy(emulator,tmp_path,version):
    process,endpoint,_,ec2=open_emulator(emulator)
    # Exercise explicit recreation after the ambient default network was deleted.
    cleanup(ec2,ec2.describe_vpcs()['Vpcs'][0]['VpcId'])
    work=tmp_path/'terraform';terraform=str(Path('.tools/terraform').resolve())
    shutil.copytree('tests/terraform/ec2-defaults',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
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
    first=outputs();vid=first['vpc_id']
    assert first['discovered_vpc']==vid and first['adopted_vpc'] is False
    assert first['discovered_subnets']==sorted(first['subnets'].values()) and len(first['subnets'])==6
    assert 'No changes' in run('plan','-detailed-exitcode')
    zone='us-east-1c';old=first['subnets'][zone]
    cidr=ec2.describe_subnets(SubnetIds=[old])['Subnets'][0]['CidrBlock']
    ec2.delete_subnet(SubnetId=old)
    occupied=ec2.create_subnet(VpcId=vid,CidrBlock=cidr,AvailabilityZone=zone)['Subnet']['SubnetId']
    run('apply','-auto-approve');recreated=outputs();new=recreated['subnets'][zone]
    assert new!=old and ec2.describe_subnets(SubnetIds=[new])['Subnets'][0]['CidrBlock']!=cidr
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=public=false','-var=environment=staging']
    run('apply','-auto-approve')
    assert outputs()==recreated
    assert not ec2.describe_vpc_attribute(VpcId=vid,Attribute='enableDnsHostnames')['EnableDnsHostnames']['Value']
    managed=ec2.describe_subnets(SubnetIds=list(recreated['subnets'].values()))['Subnets']
    assert all(not s['MapPublicIpOnLaunch'] and {'Key':'Environment','Value':'staging'} in s['Tags'] for s in managed)
    for address,identifier in [('aws_default_vpc.app',vid),('aws_default_subnet.app["'+zone+'"]',new)]:
        subprocess.run([terraform,'state','rm',address],cwd=work,check=True,capture_output=True)
        result=subprocess.run([terraform,'import','-input=false','-no-color',*variables,address,identifier],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
    run('plan','-out=defaults.plan')
    plan=json.loads(subprocess.check_output([terraform,'show','-json','defaults.plan'],cwd=work))
    assert all(r['change']['actions'] in [['no-op'],['update'],['read']] for r in plan['resource_changes'])
    run('apply','-auto-approve')
    assert outputs()['vpc_id']==vid and outputs()['subnets']==recreated['subnets']
    assert 'No changes' in run('plan','-detailed-exitcode')
    process.kill();process.wait(timeout=15);open_emulator(emulator)
    assert 'No changes' in run('plan','-detailed-exitcode')
    ec2.delete_subnet(SubnetId=occupied)
    run('destroy','-auto-approve')
    assert not ec2.describe_subnets()['Subnets']
    assert ec2.describe_vpcs()['Vpcs'][0]['VpcId']==vid
    # The provider retains a default VPC unless force_destroy is enabled.
    variables+=['-var=force_destroy=true']
    run('apply','-auto-approve');adopted=outputs()
    assert adopted['vpc_id']==vid and adopted['adopted_vpc'] is True and len(adopted['subnets'])==6
    assert 'No changes' in run('plan','-detailed-exitcode')
    # force_destroy does not cascade through an independently attached gateway.
    gateway=ec2.describe_internet_gateways()['InternetGateways'][0]['InternetGatewayId']
    ec2.detach_internet_gateway(InternetGatewayId=gateway,VpcId=vid);ec2.delete_internet_gateway(InternetGatewayId=gateway)
    run('destroy','-auto-approve')
    assert not ec2.describe_vpcs()['Vpcs'] and not ec2.describe_subnets()['Subnets']
    assert not ec2.describe_security_groups()['SecurityGroups'] and not ec2.describe_network_acls()['NetworkAcls']
    assert not ec2.describe_route_tables()['RouteTables']
