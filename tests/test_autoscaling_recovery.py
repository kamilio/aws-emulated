import json
import sqlite3
from pathlib import Path

from test_autoscaling import client,network,wait_for
from test_instances import AMI,ec2_client,vm_tools


def test_asg_replays_interrupted_launch_without_duplicate_instance(emulator,vm_tools,tmp_path):
    qemu,qemu_img,image=vm_tools
    gate=tmp_path/'starting';release=tmp_path/'release';wrapper=tmp_path/'qemu-gate'
    wrapper.write_text('#!/usr/bin/env python3\nimport os,sys,time\nfrom pathlib import Path\nPath('+repr(str(gate))+').write_text("starting")\nwhile not Path('+repr(str(release))+').exists():time.sleep(.05)\nos.execv('+repr(qemu)+',['+repr(qemu)+',*sys.argv[1:]])\n')
    wrapper.chmod(0o755)
    process,endpoint,database=emulator('--qemu',str(wrapper),'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}')
    ec2=ec2_client(endpoint);api=client(endpoint)
    vpc,subnet,template=network(ec2)
    api.create_auto_scaling_group(AutoScalingGroupName='crash-during-launch',MinSize=0,MaxSize=1,DesiredCapacity=1,VPCZoneIdentifier=subnet,LaunchTemplate={'LaunchTemplateId':template})
    wait_for(gate.exists,bool,timeout=10)
    with sqlite3.connect(database) as db:
        document=json.loads(db.execute("SELECT document FROM ec2_resources WHERE kind='instance'").fetchone()[0]);original=document['instanceId']
        assert document['instanceState']['name']=='pending'
        task=json.loads(db.execute('SELECT internal FROM autoscaling_groups').fetchone()[0])['task']
        assert task['kind']=='launch'
    process.kill();process.wait(timeout=10);release.touch();emulator()
    members=wait_for(lambda:api.describe_auto_scaling_groups()['AutoScalingGroups'][0]['Instances'],lambda rows:len(rows)==1 and rows[0]['LifecycleState']=='InService')
    assert members[0]['InstanceId']==original
    instances=[i for r in ec2.describe_instances()['Reservations'] for i in r['Instances']]
    assert [i['InstanceId'] for i in instances]==[original]
    activities=api.describe_scaling_activities(AutoScalingGroupName='crash-during-launch')['Activities']
    assert len(activities)==1 and activities[0]['ActivityId']==task['id'] and activities[0]['StatusCode']=='Successful'
    api.delete_auto_scaling_group(AutoScalingGroupName='crash-during-launch',ForceDelete=True)
    wait_for(lambda:api.describe_auto_scaling_groups()['AutoScalingGroups'],lambda rows:not rows,timeout=90)
    ec2.delete_launch_template(LaunchTemplateId=template);ec2.delete_subnet(SubnetId=subnet);ec2.delete_vpc(VpcId=vpc)
    assert ec2.describe_volumes()['Volumes']==[]
