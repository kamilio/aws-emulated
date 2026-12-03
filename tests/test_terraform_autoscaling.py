import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_autoscaling import client,wait_for
from test_discovered_logs import services,until
from test_autoscaling_discovered_role import ROLE,usage
from test_iam_service_linked import delete
from test_rds_discovered_network import count
from test_sns import client as aws_client
from test_instances import AMI,ec2_client,vm_tools,wait_application


@pytest.mark.parametrize("independent",[False,True],ids=["combined","independent"])
@pytest.mark.parametrize("version",["6.70.0","5.100.0","6.74.0"])
def test_terraform_asg_actual_guests_versions_capacity_restart_and_destroy(emulator,vm_tools,tmp_path,services,independent,version):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    qemu,qemu_img,image=vm_tools
    vmargs=('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}')
    binary=os.environ.get('AWS_MOCK_AUTOSCALING_FULL_BINARY')
    if independent:
        binary=os.environ.get('AWS_MOCK_AUTOSCALING_BINARY')
        if not binary:pytest.skip('Set AWS_MOCK_AUTOSCALING_BINARY')
        ep,ee,_=services('ec2',*vmargs)
        ip,ie,_=services('iam')
        process,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=binary)
    else:
        process,endpoint,database=emulator(*vmargs,executable=binary);ee=ie=endpoint
    ec2=ec2_client(ee);api=client(endpoint);iam=aws_client(ie,'iam')
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/autoscaling',work)
    if version!='6.70.0':
        main=work/'main.tf';main.write_text(main.read_text().replace('= 6.70.0','= '+version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,env=dict(os.environ,TMPDIR=str(tmp_path.parent.resolve())),text=True,capture_output=True,timeout=240)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def output():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    def members(name,count):
        return wait_for(lambda:api.describe_auto_scaling_groups(AutoScalingGroupNames=[name])['AutoScalingGroups'][0]['Instances'],lambda rows:len(rows)==count and all(i['LifecycleState']=='InService' for i in rows),timeout=120)
    def application(iid):
        info=ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]
        return wait_application(info['PublicIpAddress'],ec2,iid).strip()
    variables=['-var=endpoint='+endpoint,'-var=verify_roles=true','-var=custom_role=false']
    if independent:variables+=['-var=service_endpoints='+json.dumps({'ec2':ee,'iam':ie,'autoscaling':endpoint})]
    run('init','-lockfile=readonly');run('apply','-auto-approve',*variables)
    first=output();assert first['version']==1
    identity=iam.get_role(RoleName=ROLE)['Role']['RoleId'];assert first['default_role_id']==identity
    def role(expected):
        group=api.describe_auto_scaling_groups(AutoScalingGroupNames=[first['group_name']])['AutoScalingGroups'][0]
        assert group['ServiceLinkedRoleARN']==expected
        usage(iam,[group['AutoScalingGroupARN']],expected.rsplit('/',1)[1])
    default=iam.get_role(RoleName=ROLE)['Role']['Arn'];role(default)
    initial=members(first['group_name'],1)[0]['InstanceId']
    assert application(initial)=='version-one'
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    for resource,identifier in [('aws_autoscaling_group.app',first['group_name']),('aws_launch_template.app',first['template_id'])]:
        subprocess.run([terraform,'state','rm',resource],cwd=work,check=True,capture_output=True)
        run('import',*variables,resource,identifier)
    # Import cannot recover provider-only deletion/wait settings or the local
    # instruction to update a template's default version. Reconcile only those.
    run('plan','-out=import.tfplan',*variables)
    plan=json.loads(subprocess.check_output([terraform,'show','-json','import.tfplan'],cwd=work))
    changes={r['address']:r['change'] for r in plan['resource_changes'] if r['mode']=='managed' and r['change']['actions']!=['no-op']}
    assert set(changes)=={'aws_autoscaling_group.app','aws_launch_template.app'},changes
    allowed={
        'aws_autoscaling_group.app':{'force_delete','force_delete_warm_pool','ignore_failed_scaling_activities','wait_for_capacity_timeout','capacity_reservation_specification'},
        'aws_launch_template.app':{'update_default_version','default_version'},
    }
    for address,change in changes.items():
        assert change['actions']==['update'],change
        changed={key for key in change['before'].keys()|change['after'].keys() if change['before'].get(key)!=change['after'].get(key)}
        assert changed and changed<=allowed[address],changed
        if 'capacity_reservation_specification' in changed:
            assert change['before']['capacity_reservation_specification']==[{'capacity_reservation_preference':None,'capacity_reservation_target':[]}]
            assert change['after']['capacity_reservation_specification']==[{'capacity_reservation_preference':'','capacity_reservation_target':[]}]
    run('apply','-auto-approve','import.tfplan')
    assert members(first['group_name'],1)[0]['InstanceId']==initial
    assert ec2.describe_launch_templates(LaunchTemplateIds=[first['template_id']])['LaunchTemplates'][0]['LatestVersionNumber']==1
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables[2]='-var=custom_role=true'
    variables+=['-var=greeting=version-two','-var=capacity=2']
    run('apply','-auto-approve',*variables);second=output()
    assert second['template_id']==first['template_id'] and second['version']==2
    role(first['custom_role_arn'])
    if independent:until(lambda:count(database,'autoscaling_roles')==1)
    current=members(first['group_name'],2)
    assert initial in {i['InstanceId'] for i in current}
    assert {application(i['InstanceId']) for i in current}=={'version-one','version-two'}
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    if independent:
        ep.kill();ep.wait(timeout=15);services('ec2',*vmargs)
        ip.kill();ip.wait(timeout=15);services('iam')
    assert {i['InstanceId'] for i in members(first['group_name'],2)}=={i['InstanceId'] for i in current}
    for item in current:assert application(item['InstanceId']) in ['version-one','version-two']
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    assert iam.get_role(RoleName=ROLE)['Role']['RoleId']==identity
    role(first['custom_role_arn'])
    variables[2]='-var=custom_role=false'
    variables[-1]='-var=capacity=1'
    run('apply','-auto-approve',*variables)
    assert len(members(first['group_name'],1))==1
    role(default)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    run('destroy','-auto-approve',*variables)
    assert api.describe_auto_scaling_groups()['AutoScalingGroups']==[]
    assert ec2.describe_volumes()['Volumes']==[]
    assert ec2.describe_network_interfaces()['NetworkInterfaces']==[]

    if independent:until(lambda:count(database,'autoscaling_roles')==0)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'
