from test_instances import ec2_client, vm_tools, AMI
from test_ec2_cpu_options import start
from test_ec2_credits import credit
from test_ebs_attachments import network
from test_autoscaling import client as scaling_client, wait_for


def test_autoscaling_uses_current_defaults_and_versioned_credit_overrides(emulator,vm_tools):
    process,endpoint,database=start(emulator,vm_tools);ec2=ec2_client(endpoint);asg=scaling_client(endpoint)
    vpc,subnet,group=network(ec2)
    tid=ec2.create_launch_template(LaunchTemplateName='credit-scaling',LaunchTemplateData={'ImageId':AMI,'InstanceType':'t3.micro','SecurityGroupIds':[group]})['LaunchTemplate']['LaunchTemplateId']
    ec2.modify_default_credit_specification(InstanceFamily='t3',CpuCredits='standard')
    asg.create_auto_scaling_group(AutoScalingGroupName='credits',MinSize=0,MaxSize=3,DesiredCapacity=1,VPCZoneIdentifier=subnet,LaunchTemplate={'LaunchTemplateId':tid,'Version':'1'})
    def members(count):
        rows=wait_for(lambda:asg.describe_auto_scaling_groups()['AutoScalingGroups'][0]['Instances'],lambda rows:len(rows)==count and all(r['LifecycleState']=='InService' for r in rows),timeout=90)
        return {r['InstanceId'] for r in rows}
    try:
        first=members(1).pop();assert credit(ec2,first)=='standard'
        ec2.modify_default_credit_specification(InstanceFamily='t3',CpuCredits='unlimited')
        asg.update_auto_scaling_group(AutoScalingGroupName='credits',DesiredCapacity=2)
        second=(members(2)-{first}).pop()
        assert credit(ec2,second)=='unlimited' and credit(ec2,first)=='standard'
        ec2.create_launch_template_version(LaunchTemplateId=tid,SourceVersion='1',LaunchTemplateData={'CreditSpecification':{'CpuCredits':'standard'}})
        asg.update_auto_scaling_group(AutoScalingGroupName='credits',DesiredCapacity=3,LaunchTemplate={'LaunchTemplateId':tid,'Version':'2'})
        third=(members(3)-{first,second}).pop();assert credit(ec2,third)=='standard'
        process.kill();process.wait(timeout=15);start(emulator,vm_tools)
        assert members(3)=={first,second,third}
        assert [credit(ec2,i) for i in [first,second,third]]==['standard','unlimited','standard']
    finally:
        asg.delete_auto_scaling_group(AutoScalingGroupName='credits',ForceDelete=True)
        # Reconciliation terminates one member at a time, each with a 30-second graceful deadline.
        wait_for(lambda:asg.describe_auto_scaling_groups()['AutoScalingGroups'],lambda rows:not rows,timeout=120)
        ec2.delete_launch_template(LaunchTemplateId=tid)
        ec2.delete_security_group(GroupId=group);ec2.delete_subnet(SubnetId=subnet);ec2.delete_vpc(VpcId=vpc)
    assert not ec2.describe_volumes()['Volumes'] and not list(database.with_suffix('.ec2').iterdir())
