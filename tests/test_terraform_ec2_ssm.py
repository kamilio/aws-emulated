import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

from test_instances import AMI, ec2_client, vm_tools
from test_ec2_ssm_native import start, app
from test_ec2_ssm import PUBLIC_AMI, versions
from test_ssm import client
from test_autoscaling import client as scaling_client, wait_for
from test_discovered_logs import services
from test_service_discovery import publish


@pytest.mark.parametrize('deployment',['combined','independent'])
@pytest.mark.parametrize('provider_version',['6.74.0','5.100.0'])
def test_terraform_ssm_image_alias_rotation_new_capacity_import_restart_destroy(emulator,vm_tools,tmp_path,provider_version,deployment,services):
    independent = deployment == 'independent'
    binary = os.environ.get('AWS_MOCK_AUTOSCALING_SSM_BINARY') if independent else None
    if independent and not binary: pytest.skip('Set AWS_MOCK_AUTOSCALING_SSM_BINARY without SSM')
    arguments = ('--service-endpoints', str(tmp_path/'endpoints.json')) if independent else ()
    process,endpoint,database=start(emulator,vm_tools,executable=binary,arguments=arguments)
    if independent:
        import requests
        assert set(requests.get(endpoint+'/health',timeout=5).json()['services']) == {'ec2','autoscaling'}
        source,ssm_endpoint,_=services('ssm')
        services.endpoints.update(ec2=endpoint,autoscaling=endpoint)
        publish(tmp_path,services.endpoints)
    else:
        ssm_endpoint=endpoint
    ec2=ec2_client(endpoint);ssm=client(ssm_endpoint);asg=scaling_client(endpoint)
    terraform=str(Path('.tools/terraform').resolve());work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/ec2-ssm',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if provider_version!='6.74.0':
        config=work/'main.tf';config.write_text(config.read_text().replace('= 6.74.0','= '+provider_version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/(provider_version+'.lock.hcl'),work/'.terraform.lock.hcl')
    variables=['-var=endpoint='+endpoint]
    if independent: variables+=['-var=service_endpoints='+json.dumps(services.endpoints)]
    def run(*args):
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if args[0]!='init' else [])],cwd=work,text=True,capture_output=True,timeout=240)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    def members(count):
        rows=wait_for(lambda:asg.describe_auto_scaling_groups()['AutoScalingGroups'][0]['Instances'],lambda rows:len(rows)==count and all(r['LifecycleState']=='InService' for r in rows),timeout=90)
        return {r['InstanceId']:ec2.describe_instances(InstanceIds=[r['InstanceId']])['Reservations'][0]['Instances'][0] for r in rows}
    run('init','-lockfile=readonly');run('apply','-auto-approve');first=outputs()
    old_members=members(1);old=next(iter(old_members.values()));body,release=app(ec2,old)
    assert 'ID=debian' in release and old['ImageId']==AMI
    tid=first['template_id'];alias='resolve:ssm:'+first['parameter']
    assert versions(ec2,tid)[0]['LaunchTemplateData']['ImageId']==alias
    assert versions(ec2,tid,ResolveAlias=True)[0]['LaunchTemplateData']['ImageId']==AMI
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=image='+PUBLIC_AMI,'-var=capacity=2']
    run('apply','-auto-approve');second=outputs();all_members=members(2)
    assert second['template_id']==tid and len(versions(ec2,tid))==1
    assert versions(ec2,tid,ResolveAlias=True)[0]['LaunchTemplateData']['ImageId']==PUBLIC_AMI
    assert versions(ec2,tid)[0]['LaunchTemplateData']['ImageId']==alias
    new=next(v for k,v in all_members.items() if k not in old_members)
    assert new['ImageId']==PUBLIC_AMI and 'ID="amzn"' in app(ec2,new)[1]
    assert app(ec2,old)[0]==body
    assert 'No changes' in run('plan','-detailed-exitcode')
    for address,identifier in [('aws_ssm_parameter.image',first['parameter']),('aws_launch_template.app',tid),('aws_autoscaling_group.app',first['group_name'])]:
        subprocess.run([terraform,'state','rm',address],cwd=work,check=True,capture_output=True)
        result=subprocess.run([terraform,'import','-input=false','-no-color',*variables,address,identifier],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
    # Reconcile provider-only import preferences without replacing existing guests.
    run('apply','-auto-approve')
    assert set(members(2))==set(all_members) and len(versions(ec2,tid))==1
    assert 'No changes' in run('plan','-detailed-exitcode')
    process.kill();process.wait(timeout=15)
    if independent:
        source.kill();source.wait(timeout=10);services('ssm')
    start(emulator,vm_tools,executable=binary,arguments=arguments)
    assert 'No changes' in run('plan','-detailed-exitcode')
    restored=members(2);assert set(restored)==set(all_members)
    assert app(ec2,restored[old['InstanceId']])[0]==body
    assert 'ID="amzn"' in app(ec2,restored[new['InstanceId']])[1]
    run('destroy','-auto-approve')
    assert ssm.describe_parameters()['Parameters']==[]
    assert ec2.describe_launch_templates()['LaunchTemplates']==[]
    assert not ec2.describe_volumes()['Volumes'] and not ec2.describe_network_interfaces()['NetworkInterfaces']
    assert not list(database.with_suffix('.ec2').iterdir())
