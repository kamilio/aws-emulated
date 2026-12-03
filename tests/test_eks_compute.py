import json
import os
import sqlite3
import time

import pytest
from test_eks import client, docker, rejects, runtime, start, wait
from test_eks_nodegroups import eventually, group_wait, nodes, pod, pod_wait, setup


def test_managed_compute_lifecycle_and_ownership(runtime, emulator, tmp_path):
    lifecycle(runtime, emulator, tmp_path)


def lifecycle(runtime, emulator, tmp_path, scaling=None, ec2_endpoint=None, ec2_database=None, iam=None):
    process, endpoint, database, owner = runtime
    api, admin, server, request = setup(endpoint, tmp_path, ec2_endpoint)
    ec2 = client(ec2_endpoint or endpoint, 'ec2')
    compute_database = ec2_database or database
    scaling = scaling or client(endpoint, 'autoscaling')
    api.create_nodegroup(**request)
    group = group_wait(api)
    asg_name = group['resources']['autoScalingGroups'][0]['name']
    def asg():
        return scaling.describe_auto_scaling_groups(AutoScalingGroupNames=[asg_name])['AutoScalingGroups'][0]
    def instance(i):
        return ec2.describe_instances(InstanceIds=[i])['Reservations'][0]['Instances'][0]
    def capacity(count):
        value = asg()
        workers = nodes(admin, server, 'workers')
        return value if len(value['Instances']) == count and all(i['LifecycleState'] == 'InService' for i in value['Instances']) and len(workers) == count and {n['spec']['providerID'].rsplit('/',1)[-1] for n in workers} == {i['InstanceId'] for i in value['Instances']} else None
    if iam is not None:
        from test_autoscaling_discovered_role import ROLE, usage
        identity=iam.get_role(RoleName=ROLE)['Role']['RoleId']
        usage(iam,[asg()['AutoScalingGroupARN']])
    first = eventually(lambda: capacity(1))['Instances'][0]['InstanceId']
    node = nodes(admin, server, 'workers')[0]
    native = next(n for n in docker('ps','--filter','label=aws-emulated.eks.owner='+owner,'--format','{{.Names}}').split() if json.loads(docker('inspect',n))[0]['Config']['Hostname'] == node['metadata']['name'])
    original = instance(first)
    volume = original['BlockDeviceMappings'][0]['Ebs']['VolumeId']
    eni = original['NetworkInterfaces'][0]['NetworkInterfaceId']
    image = original['ImageId']
    template = asg()['LaunchTemplate']
    assert original['State']['Name'] == 'running'
    assert original['SubnetId'] in request['subnets']
    assert node['spec']['providerID'] == f"aws:///{original['Placement']['AvailabilityZone']}/{first}"
    assert ec2.describe_volumes(VolumeIds=[volume])['Volumes'][0]['Attachments'][0]['InstanceId'] == first
    assert ec2.describe_network_interfaces(NetworkInterfaceIds=[eni])['NetworkInterfaces'][0]['Attachment']['InstanceId'] == first
    assert ec2.describe_launch_template_versions(LaunchTemplateId=template['LaunchTemplateId'], Versions=['1'])['LaunchTemplateVersions'][0]['LaunchTemplateData']['ImageId'] == image
    assert ec2.get_console_output(InstanceId=first)['Output']
    rejects(ec2.get_console_output,'InvalidInstanceID.NotFound',InstanceId='i-00000000000000000')
    assert scaling.describe_auto_scaling_instances(InstanceIds=[first])['AutoScalingInstances'][0]['AutoScalingGroupName'] == asg_name
    # Never silently route managed resources through the QEMU storage/network backend.
    for operation, arguments in [
        (ec2.modify_instance_attribute, dict(InstanceId=first,InstanceType={'Value':'t3.large'})),
        (ec2.create_image, dict(InstanceId=first,Name='invalid')),
        (ec2.create_snapshot, dict(VolumeId=volume)),
        (ec2.modify_volume, dict(VolumeId=volume,Size=30)),
        (ec2.detach_volume, dict(VolumeId=volume,Force=True)),
        (ec2.modify_network_interface_attribute, dict(NetworkInterfaceId=eni,SourceDestCheck={'Value':False})),
        (ec2.detach_network_interface, dict(AttachmentId=original['NetworkInterfaces'][0]['Attachment']['AttachmentId'],Force=True)),
        (ec2.delete_launch_template, dict(LaunchTemplateName=template['LaunchTemplateName'])),
        (ec2.deregister_image, dict(ImageId=image)),
        (ec2.run_instances, dict(ImageId=image,MinCount=1,MaxCount=1)),
        (ec2.run_instances, dict(LaunchTemplate={'LaunchTemplateId':template['LaunchTemplateId']},MinCount=1,MaxCount=1)),
        (scaling.create_auto_scaling_group, dict(AutoScalingGroupName='invalid-copy',LaunchTemplate={'LaunchTemplateId':template['LaunchTemplateId']},MinSize=0,MaxSize=1,VPCZoneIdentifier=','.join(request['subnets']))),
        (scaling.start_instance_refresh, dict(AutoScalingGroupName=asg_name)),
        (scaling.update_auto_scaling_group, dict(AutoScalingGroupName=asg_name,VPCZoneIdentifier=request['subnets'][0])),
        (scaling.put_scaling_policy, dict(AutoScalingGroupName=asg_name,PolicyName='unsupported',AdjustmentType='ChangeInCapacity',ScalingAdjustment=1)),
    ]:
        rejects(operation, 'NotImplemented', **arguments)
    assert instance(first) == original
    # Tags propagate only to future workers; changes do not overwrite existing tags.
    scaling.create_or_update_tags(Tags=[dict(ResourceId=asg_name,ResourceType='auto-scaling-group',Key='application',Value='local',PropagateAtLaunch=True)])
    pod(admin, server, 'app', 'workers', 'echo worker-running; sleep 86400', restart='Always')
    pod_wait(admin,server,'app')
    # Stop, persisted restart, and reboot affect the real worker container.
    scaling.suspend_processes(AutoScalingGroupName=asg_name,ScalingProcesses=['ReplaceUnhealthy'])
    ec2.stop_instances(InstanceIds=[first])
    eventually(lambda: instance(first)['State']['Name'] == 'stopped')
    assert json.loads(docker('inspect',native))[0]['State']['Running'] is False
    process.kill(); process.wait(timeout=15); process, _, _ = start(emulator)
    assert instance(first)['State']['Name'] == 'stopped'
    if iam is not None:
        assert iam.get_role(RoleName=ROLE)['Role']['RoleId']==identity
        usage(iam,[asg()['AutoScalingGroupARN']])
    time.sleep(3)
    assert json.loads(docker('inspect',native))[0]['State']['Running'] is False
    ec2.start_instances(InstanceIds=[first])
    eventually(lambda: instance(first)['State']['Name'] == 'running')
    group_wait(api)
    assert nodes(admin,server,'workers')[0]['metadata']['uid'] == node['metadata']['uid']
    old_start = json.loads(docker('inspect',native))[0]['State']['StartedAt']
    with sqlite3.connect(compute_database) as db:
        db.execute("CREATE TRIGGER fail_worker_reboot BEFORE UPDATE OF attributes ON ec2_resources WHEN json_extract(OLD.attributes,'$.restartRequested') IS NOT NULL AND json_extract(NEW.attributes,'$.restartRequested') IS NULL BEGIN SELECT RAISE(FAIL,'injected reboot completion failure'); END")
    ec2.reboot_instances(InstanceIds=[first])
    restarted = eventually(lambda: (info := json.loads(docker('inspect',native))[0])['State']['StartedAt'] != old_start and info['State']['StartedAt'])
    time.sleep(5)
    assert json.loads(docker('inspect',native))[0]['State']['StartedAt'] == restarted
    with sqlite3.connect(compute_database) as db: db.execute('DROP TRIGGER fail_worker_reboot')
    group_wait(api)
    assert nodes(admin,server,'workers')[0]['metadata']['uid'] == node['metadata']['uid']
    pod_wait(admin,server,'app')
    scaling.resume_processes(AutoScalingGroupName=asg_name,ScalingProcesses=['ReplaceUnhealthy'])
    # Capacity and launch suspension are read from the actual ASG.
    scaling.suspend_processes(AutoScalingGroupName=asg_name,ScalingProcesses=['Launch'])
    scaling.set_desired_capacity(AutoScalingGroupName=asg_name,DesiredCapacity=2)
    eventually(lambda: api.describe_nodegroup(clusterName='app',nodegroupName='workers')['nodegroup']['scalingConfig']['desiredSize']==2)
    time.sleep(3)
    assert len(asg()['Instances']) == 1
    scaling.resume_processes(AutoScalingGroupName=asg_name,ScalingProcesses=['Launch'])
    second = next(i['InstanceId'] for i in eventually(lambda: capacity(2))['Instances'] if i['InstanceId'] != first)
    assert {'Key':'application','Value':'local'} in instance(second)['Tags']
    # Oldest policy would select first, but protection must keep it.
    scaling.update_auto_scaling_group(AutoScalingGroupName=asg_name,TerminationPolicies=['OldestInstance'])
    scaling.set_instance_protection(AutoScalingGroupName=asg_name,InstanceIds=[first],ProtectedFromScaleIn=True)
    scaling.set_desired_capacity(AutoScalingGroupName=asg_name,DesiredCapacity=1)
    assert eventually(lambda: capacity(1))['Instances'][0]['InstanceId'] == first
    assert instance(second)['State']['Name'] == 'terminated'
    # A termination completion checkpoint failure must be retried without leaks.
    with sqlite3.connect(compute_database) as db:
        db.execute("CREATE TRIGGER fail_worker_termination BEFORE UPDATE OF document ON ec2_resources WHEN NEW.kind='instance' AND json_extract(NEW.document,'$.instanceState.name')='terminated' BEGIN SELECT RAISE(FAIL,'injected worker termination failure'); END")
    ec2.terminate_instances(InstanceIds=[first])
    eventually(lambda: not docker('ps','-aq','--filter','name=^/'+native+'$').strip())
    assert instance(first)['State']['Name'] == 'shutting-down'
    with sqlite3.connect(compute_database) as db: db.execute('DROP TRIGGER fail_worker_termination')
    replacement = eventually(lambda: capacity(1))['Instances'][0]['InstanceId']
    assert replacement != first
    assert instance(first)['State']['Name'] == 'terminated'
    rejects(ec2.describe_volumes,'InvalidVolume.NotFound',VolumeIds=[volume])
    rejects(ec2.describe_network_interfaces,'InvalidNetworkInterfaceID.NotFound',NetworkInterfaceIds=[eni])
    assert admin.get(server+'/api/v1/namespaces/default/pods/app',timeout=15).status_code == 404
    scaling.set_instance_health(InstanceId=replacement,HealthStatus='Unhealthy')
    eventually(lambda: instance(replacement)['State']['Name']=='terminated')
    last = eventually(lambda: capacity(1))['Instances'][0]['InstanceId']
    assert last != replacement
    assert any(a['StatusCode']=='Successful' and 'terminate' in a['Description'] for a in scaling.describe_scaling_activities(AutoScalingGroupName=asg_name)['Activities'])
    # Direct ASG deletion retires workers and degrades the EKS group; EKS deletion cleans up.
    scaling.delete_auto_scaling_group(AutoScalingGroupName=asg_name,ForceDelete=True)
    eventually(lambda: not scaling.describe_auto_scaling_groups(AutoScalingGroupNames=[asg_name])['AutoScalingGroups'])
    assert instance(last)['State']['Name']=='terminated'
    assert group_wait(api,status='DEGRADED')['health']['issues'][0]['code']=='AutoScalingGroupNotFound'
    api.delete_nodegroup(clusterName='app',nodegroupName='workers')
    group_wait(api,status='DELETED')
    rejects(ec2.describe_launch_templates,'InvalidLaunchTemplateId.NotFound',LaunchTemplateIds=[template['LaunchTemplateId']])
    rejects(ec2.describe_images,'InvalidAMIID.NotFound',ImageIds=[image])
    assert not ec2.describe_network_interfaces(Filters=[dict(Name='vpc-id',Values=[original['VpcId']])])['NetworkInterfaces']
    api.delete_cluster(name='app'); wait(api,'DELETED')


def test_compute_upgrade_and_omitted_runtime(runtime, emulator, tmp_path):
    old_binary = os.environ.get('AWS_MOCK_EKS_PRE_COMPUTE_BINARY')
    omitted_binary = os.environ.get('AWS_MOCK_EKS_OMITTED_BINARY')
    if not old_binary or not omitted_binary:
        pytest.skip('Set pre-compute and EKS-omitted binaries for upgrade/module-removal testing')
    process, endpoint, database, owner = runtime
    process.kill(); process.wait(timeout=15)
    process, _, _ = emulator(executable=old_binary)
    api, admin, server, request = setup(endpoint, tmp_path)
    api.create_nodegroup(**request)
    group_wait(api)
    original_node = nodes(admin,server,'workers')[0]
    pod(admin,server,'upgrade','workers','echo upgraded; sleep 86400')
    original_pod = pod_wait(admin,server,'upgrade')
    native = next(n for n in docker('ps','--filter','label=aws-emulated.eks.owner='+owner,'--format','{{.Names}}').split() if json.loads(docker('inspect',n))[0]['Config']['Hostname']==original_node['metadata']['name'])
    native_id = docker('inspect','--format','{{.Id}}',native)
    process.kill(); process.wait(timeout=15)
    # Provisioning fails atomically, preserving the existing native node and pod.
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_compute BEFORE INSERT ON autoscaling_groups BEGIN SELECT RAISE(FAIL,'injected compute provisioning failure'); END")
    process, _, _ = start(emulator)
    time.sleep(5)
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT count(*) FROM ec2_resources WHERE json_extract(attributes,'$.runtime')='eks'").fetchone()[0] == 0
        db.execute('DROP TRIGGER fail_compute')
    eventually(lambda: nodes(admin,server,'workers')[0]['metadata']['labels'].get('eks.amazonaws.com/instance-id'))
    current = nodes(admin,server,'workers')[0]
    assert current['metadata']['uid'] == original_node['metadata']['uid']
    assert pod_wait(admin,server,'upgrade')['metadata']['uid'] == original_pod['metadata']['uid']
    assert docker('inspect','--format','{{.Id}}',native) == native_id
    group = group_wait(api)
    asg_name = group['resources']['autoScalingGroups'][0]['name']
    assert current['spec']['providerID'] == original_node['spec']['providerID']
    instance_id = current['metadata']['labels']['eks.amazonaws.com/instance-id']
    ec2 = client(endpoint,'ec2'); scaling = client(endpoint,'autoscaling')
    before_instance = ec2.describe_instances(InstanceIds=[instance_id])
    before_asg = scaling.describe_auto_scaling_groups(AutoScalingGroupNames=[asg_name])
    process.kill(); process.wait(timeout=15)
    process, _, _ = emulator(executable=omitted_binary)
    for operation, arguments in [
        (ec2.stop_instances,dict(InstanceIds=[instance_id])),
        (ec2.terminate_instances,dict(InstanceIds=[instance_id])),
        (ec2.reboot_instances,dict(InstanceIds=[instance_id])),
        (scaling.set_desired_capacity,dict(AutoScalingGroupName=asg_name,DesiredCapacity=0)),
        (scaling.set_instance_health,dict(InstanceId=instance_id,HealthStatus='Unhealthy')),
        (scaling.delete_auto_scaling_group,dict(AutoScalingGroupName=asg_name,ForceDelete=True)),
    ]:
        rejects(operation,'NotImplemented',**arguments)
    time.sleep(3)
    assert ec2.describe_instances(InstanceIds=[instance_id])['Reservations'] == before_instance['Reservations']
    assert scaling.describe_auto_scaling_groups(AutoScalingGroupNames=[asg_name])['AutoScalingGroups'] == before_asg['AutoScalingGroups']
    assert docker('inspect','--format','{{.Id}}',native) == native_id
    process.kill(); process.wait(timeout=15); start(emulator)
    group_wait(api)
    assert eventually(lambda: nodes(admin,server,'workers'))[0]['metadata']['uid'] == original_node['metadata']['uid']
    assert pod_wait(admin,server,'upgrade')['metadata']['uid'] == original_pod['metadata']['uid']
    scaling.suspend_processes(AutoScalingGroupName=asg_name,ScalingProcesses=['ReplaceUnhealthy'])
    ec2.stop_instances(InstanceIds=[instance_id])
    eventually(lambda: ec2.describe_instances(InstanceIds=[instance_id])['Reservations'][0]['Instances'][0]['State']['Name']=='stopped')
    ec2.start_instances(InstanceIds=[instance_id])
    eventually(lambda: ec2.describe_instances(InstanceIds=[instance_id])['Reservations'][0]['Instances'][0]['State']['Name']=='running')
    group_wait(api)
    restarted_node=nodes(admin,server,'workers')[0]
    assert restarted_node['metadata']['uid']==original_node['metadata']['uid']
    assert restarted_node['spec']['providerID']==original_node['spec']['providerID']
    # A Never-restart pod can fail during an explicit worker shutdown.
    pod(admin,server,'after-restart','workers','echo restarted')
    pod_wait(admin,server,'after-restart','Succeeded')
    api.delete_nodegroup(clusterName='app',nodegroupName='workers')
    group_wait(api,status='DELETED')
    api.delete_cluster(name='app'); wait(api,'DELETED')
