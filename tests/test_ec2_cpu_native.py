import base64
import json
from pathlib import Path

from test_instances import vm_tools, wait_application
from test_ec2_cpu_options import start, cpu, instance
from test_instances import ec2_client, AMI
from test_ebs_attachments import network
from test_autoscaling import client as scaling_client, wait_for


def script():
    return Path('tests/terraform/ec2-cpu/user-data.sh').read_text()


def guest(ec2, iid, cores, threads, memory):
    info=instance(ec2,iid)
    assert info['CpuOptions']['CoreCount']==cores and info['CpuOptions']['ThreadsPerCore']==threads
    body=json.loads(wait_application(info['PublicIpAddress'],ec2,iid))
    assert body['cpus']==cores*threads and body['cores']==cores
    assert memory*1024*.85<body['memory']<memory*1024
    assert len(body['identity'].strip())==36
    return body['identity']


def template(ec2, group, options):
    return ec2.create_launch_template(LaunchTemplateName='native-cpu',LaunchTemplateData={
        'ImageId':AMI,'InstanceType':'c6i.xlarge','SecurityGroupIds':[group],
        'UserData':base64.b64encode(script().encode()).decode(),'CpuOptions':options
    })['LaunchTemplate']['LaunchTemplateId']


def test_guest_cpu_options_override_update_restart_and_type_changes(emulator,vm_tools):
    process,endpoint,database=start(emulator,vm_tools);ec2=ec2_client(endpoint)
    vpc,subnet,group=network(ec2);tid=template(ec2,group,cpu(2,2))
    request=dict(LaunchTemplate={'LaunchTemplateId':tid},MinCount=1,MaxCount=1,SubnetId=subnet,CpuOptions=cpu(1,1),ClientToken='native-cpu')
    iid=ec2.run_instances(**request)['Instances'][0]['InstanceId']
    try:
        original=instance(ec2,iid);identity=guest(ec2,iid,1,1,8192)
        ec2.stop_instances(InstanceIds=[iid],Force=True)
        ec2.modify_instance_cpu_options(InstanceId=iid,**cpu(2,1))
        ec2.start_instances(InstanceIds=[iid])
        assert guest(ec2,iid,2,1,8192)==identity
        process.kill();process.wait(timeout=15);process,_,_=start(emulator,vm_tools)
        assert guest(ec2,iid,2,1,8192)==identity
        assert ec2.run_instances(**request)['Instances'][0]['InstanceId']==iid
        for kind,cores,threads,memory in [('m6i.xlarge',2,1,16384),('t3.small',1,2,2048)]:
            ec2.stop_instances(InstanceIds=[iid],Force=True)
            ec2.modify_instance_attribute(InstanceId=iid,InstanceType={'Value':kind})
            ec2.start_instances(InstanceIds=[iid])
            assert guest(ec2,iid,cores,threads,memory)==identity
        current=instance(ec2,iid)
        for key in ['InstanceId','PrivateIpAddress','PublicIpAddress','BlockDeviceMappings']:
            assert current[key]==original[key]
        assert ec2.describe_launch_template_versions(LaunchTemplateId=tid)['LaunchTemplateVersions'][0]['LaunchTemplateData']['CpuOptions']==cpu(2,2)
    finally:
        ec2.terminate_instances(InstanceIds=[iid],Force=True);ec2.delete_launch_template(LaunchTemplateId=tid)
        ec2.delete_security_group(GroupId=group);ec2.delete_subnet(SubnetId=subnet);ec2.delete_vpc(VpcId=vpc)
    assert not list(database.with_suffix('.ec2').iterdir())


def test_autoscaling_members_use_versioned_cpu_options_and_recover(emulator,vm_tools):
    process,endpoint,database=start(emulator,vm_tools);ec2=ec2_client(endpoint);asg=scaling_client(endpoint)
    vpc,subnet,group=network(ec2);tid=template(ec2,group,cpu(2,1))
    asg.create_auto_scaling_group(AutoScalingGroupName='cpu-group',MinSize=0,MaxSize=2,DesiredCapacity=1,VPCZoneIdentifier=subnet,LaunchTemplate={'LaunchTemplateId':tid,'Version':'1'})
    def members(count):
        rows=wait_for(lambda:asg.describe_auto_scaling_groups()['AutoScalingGroups'][0]['Instances'],lambda r:len(r)==count and all(v['LifecycleState']=='InService' for v in r),timeout=90)
        return {r['InstanceId'] for r in rows}
    try:
        old=members(1).pop();first=guest(ec2,old,2,1,8192)
        ec2.create_launch_template_version(LaunchTemplateId=tid,SourceVersion='1',LaunchTemplateData={'CpuOptions':cpu(1,2)})
        asg.update_auto_scaling_group(AutoScalingGroupName='cpu-group',DesiredCapacity=2,LaunchTemplate={'LaunchTemplateId':tid,'Version':'2'})
        new=(members(2)-{old}).pop();second=guest(ec2,new,1,2,8192)
        assert second!=first and guest(ec2,old,2,1,8192)==first
        process.kill();process.wait(timeout=15);start(emulator,vm_tools)
        assert members(2)=={old,new}
        assert guest(ec2,old,2,1,8192)==first and guest(ec2,new,1,2,8192)==second
    finally:
        asg.delete_auto_scaling_group(AutoScalingGroupName='cpu-group',ForceDelete=True)
        wait_for(lambda:asg.describe_auto_scaling_groups()['AutoScalingGroups'],lambda r:not r,timeout=90)
        ec2.delete_launch_template(LaunchTemplateId=tid)
        ec2.delete_security_group(GroupId=group);ec2.delete_subnet(SubnetId=subnet);ec2.delete_vpc(VpcId=vpc)
    assert not ec2.describe_volumes()['Volumes'] and not list(database.with_suffix('.ec2').iterdir())
