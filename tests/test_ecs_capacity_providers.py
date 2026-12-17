"""Capacity provider API and installed local process placement, without containers."""
import json
import sys
import time

import pytest
from botocore.exceptions import ClientError
from test_ecs import client, definition

ASG = 'arn:aws:autoscaling:us-east-1:000000000000:autoScalingGroup:local:autoScalingGroupName/workers'


def create(api, name='workers', **kwargs):
    return api.create_capacity_provider(name=name, autoScalingGroupProvider={'autoScalingGroupArn': ASG, **kwargs})['capacityProvider']


def test_lifecycle_tags_pagination_restart_and_validation(emulator):
    process, endpoint, _ = emulator('--docker', '/nonexistent/docker')
    api = client(endpoint)
    provider = create(api)
    arn = provider['capacityProviderArn']
    assert provider['status'] == 'ACTIVE' and provider['type'] == 'EC2_AUTOSCALING'
    assert provider['updateStatus'] == 'CREATE_COMPLETE'
    with pytest.raises(ClientError): create(api, name='same-asg')
    with pytest.raises(ClientError): api.create_capacity_provider(name='foreign',autoScalingGroupProvider={'autoScalingGroupArn':ASG.replace('000000000000','111111111111')})
    config = provider['autoScalingGroupProvider']
    assert config['managedScaling'] == dict(status='DISABLED', targetCapacity=100, minimumScalingStepSize=1, maximumScalingStepSize=10000, instanceWarmupPeriod=300)
    assert config['managedTerminationProtection'] == 'DISABLED' and config['managedDraining'] == 'ENABLED'
    with pytest.raises(ClientError): create(api)
    api.tag_resource(resourceArn=arn, tags=[{'key':'owner','value':'local'}])
    assert api.list_tags_for_resource(resourceArn=arn)['tags'] == [{'key':'owner','value':'local'}]
    api.untag_resource(resourceArn=arn, tagKeys=['owner'])
    updated = api.update_capacity_provider(name='workers', autoScalingGroupProvider={'managedScaling': {'status':'ENABLED','targetCapacity':80}, 'managedTerminationProtection':'ENABLED'})['capacityProvider']
    assert updated['autoScalingGroupProvider']['managedScaling']['instanceWarmupPeriod'] == 300
    for bad in [{'managedScaling':{'targetCapacity':101}}, {'managedScaling':{'status':'DISABLED'}}, {'managedDraining':'bad'}]:
        with pytest.raises(ClientError): api.update_capacity_provider(name='workers',autoScalingGroupProvider=bad)
    assert api.describe_capacity_providers(capacityProviders=[arn],include=['TAGS'])['capacityProviders'] == [updated]
    api.create_cluster(clusterName='app',capacityProviders=['workers','FARGATE'])
    with pytest.raises(ClientError): api.create_cluster(clusterName='other',capacityProviders=['workers'])
    for other in [client(endpoint,account='111111111111'),client(endpoint,region='eu-west-1')]:
        assert other.describe_capacity_providers(capacityProviders=['workers'])['failures'] == [{'arn':'workers','reason':'MISSING'}]
    first = api.describe_capacity_providers(maxResults=1)
    names = [x['name'] for x in first['capacityProviders']]
    while first.get('nextToken'):
        first = api.describe_capacity_providers(maxResults=2,nextToken=first['nextToken'])
        names.extend(x['name'] for x in first['capacityProviders'])
    assert names == ['FARGATE','FARGATE_SPOT','workers']
    with pytest.raises(ClientError): api.delete_capacity_provider(capacityProvider=arn)
    with pytest.raises(ClientError): api.put_cluster_capacity_providers(cluster='app',capacityProviders=['workers','FARGATE'],defaultCapacityProviderStrategy=[{'capacityProvider':'workers','weight':1},{'capacityProvider':'FARGATE','weight':1}])
    process.kill(); process.wait(timeout=15); emulator('--docker','/nonexistent/docker')
    assert api.describe_capacity_providers(capacityProviders=[arn],include=['TAGS'])['capacityProviders'] == [updated]
    api.put_cluster_capacity_providers(cluster='app',capacityProviders=[],defaultCapacityProviderStrategy=[])
    assert api.delete_capacity_provider(capacityProvider=arn)['capacityProvider']['status'] == 'INACTIVE'
    assert [v['name'] for v in api.describe_capacity_providers()['capacityProviders']] == ['FARGATE','FARGATE_SPOT']
    with pytest.raises(ClientError): api.create_cluster(clusterName='invalid',capacityProviders=['workers'])
    for builtin in ['FARGATE','FARGATE_SPOT']:
        with pytest.raises(ClientError): api.delete_capacity_provider(capacityProvider=builtin)


@pytest.mark.parametrize("kind", ["EC2", "MANAGED_INSTANCES"])
def test_custom_provider_runs_installed_process_and_service_classification(emulator,tmp_path,kind):
    images = tmp_path/'images.json'
    marker = tmp_path/'ran'
    images.write_text(json.dumps({'worker:local':{'entryPoint':[sys.executable,'-c',f'from pathlib import Path; import time; Path({str(marker)!r}).write_text("running"); time.sleep(60)'],'workingDirectory':str(tmp_path)}}))
    _, endpoint, _ = emulator('--ecs-local',str(images),'--docker','/nonexistent/docker')
    api = client(endpoint)
    strategy = [{'capacityProvider':'workers','weight':1}]
    if kind=='MANAGED_INSTANCES':
        api.create_cluster(clusterName='app')
        managed(api)
        api.put_cluster_capacity_providers(cluster='app',capacityProviders=['workers'],defaultCapacityProviderStrategy=strategy)
    else:
        create(api)
        api.create_cluster(clusterName='app',capacityProviders=['workers'],defaultCapacityProviderStrategy=strategy)
    definition(api, networkMode='host' if kind=='MANAGED_INSTANCES' else 'none',requiresCompatibilities=[kind],containerDefinitions=[{'name':'worker','image':'worker:local','memory':64,'stopTimeout':1}])
    service = api.create_service(cluster='app',serviceName='worker',taskDefinition='app',desiredCount=0)['service']
    assert service['capacityProviderStrategy'] == strategy
    assert api.list_services(cluster='app',launchType=kind)['serviceArns'] == [service['serviceArn']]
    assert api.list_services(cluster='app',launchType='FARGATE')['serviceArns'] == []
    stats = {v['name']:v['value'] for v in api.describe_clusters(clusters=['app'],include=['STATISTICS'])['clusters'][0]['statistics']}
    assert stats['activeEC2ServiceCount'] == ('1' if kind=='EC2' else '0') and stats['activeFargateServiceCount'] == '0'
    task = api.run_task(cluster='app',taskDefinition='app')['tasks'][0]
    assert task['capacityProviderName'] == 'workers' and task['launchType'] == kind
    def wait(status):
        deadline=time.monotonic()+20
        while time.monotonic()<deadline:
            current=api.describe_tasks(cluster='app',tasks=[task['taskArn']])['tasks'][0]
            if current['lastStatus']==status:return current
            time.sleep(.1)
        raise AssertionError(current)
    try:
        wait('RUNNING')
        deadline=time.monotonic()+5
        while not marker.exists() and time.monotonic()<deadline:time.sleep(.05)
        assert marker.read_text()=='running'
        with pytest.raises(ClientError):api.put_cluster_capacity_providers(cluster='app',capacityProviders=[],defaultCapacityProviderStrategy=[])
    finally:
        api.stop_task(cluster='app',task=task['taskArn']);wait('STOPPED')
    result=api.update_service(cluster='app',service='worker',capacityProviderStrategy=[])['service']
    assert result['launchType']==kind


MANAGED = {
    'infrastructureRoleArn':'arn:aws:iam::000000000000:role/ecs-infrastructure',
    'instanceLaunchTemplate':{
        'ec2InstanceProfileArn':'arn:aws:iam::000000000000:instance-profile/workers',
        'networkConfiguration':{'subnets':['subnet-local']},
    },
}


def managed(api):
    return api.create_capacity_provider(name='workers',cluster='app',managedInstancesProvider={**MANAGED,'instanceLaunchTemplate':{**MANAGED['instanceLaunchTemplate'],'capacityOptionType':'SPOT'}})['capacityProvider']


def test_managed_instances_lifecycle_cluster_scope_and_atomic_update(emulator):
    process, endpoint, _ = emulator('--docker','/nonexistent/docker')
    api=client(endpoint)
    cluster=api.create_cluster(clusterName='app')['cluster']['clusterArn']
    api.create_cluster(clusterName='other')
    value=managed(api)
    arn=value['capacityProviderArn']
    assert value['type']=='MANAGED_INSTANCES' and value['cluster']==cluster
    create(api, name='asg-workers')
    with pytest.raises(ClientError):api.put_cluster_capacity_providers(cluster='app',capacityProviders=['workers','asg-workers'],defaultCapacityProviderStrategy=[{'capacityProvider':'workers','weight':1},{'capacityProvider':'asg-workers','weight':1}])
    with pytest.raises(ClientError):definition(api,family='bad-managed',networkMode='none',requiresCompatibilities=['MANAGED_INSTANCES'])
    default=definition(api,family='managed-default',requiresCompatibilities=['MANAGED_INSTANCES'])
    assert default['networkMode']=='awsvpc'

    assert api.describe_clusters(clusters=['app'])['clusters'][0]['capacityProviders']==['workers']
    assert api.describe_capacity_providers(cluster='other',capacityProviders=['workers'])['capacityProviders']==[]
    with pytest.raises(ClientError):api.put_cluster_capacity_providers(cluster='other',capacityProviders=['workers'],defaultCapacityProviderStrategy=[])
    with pytest.raises(ClientError):api.update_capacity_provider(name='workers',cluster='other',managedInstancesProvider={**MANAGED,'propagateTags':'CAPACITY_PROVIDER'})
    updated=api.update_capacity_provider(name='workers',cluster='app',managedInstancesProvider={**MANAGED,'propagateTags':'CAPACITY_PROVIDER','infrastructureOptimization':{'scaleInAfter':-1},'autoRepairConfiguration':{'actionsStatus':'DISABLED'}})['capacityProvider']
    assert updated['managedInstancesProvider']['instanceLaunchTemplate']=={**MANAGED['instanceLaunchTemplate'],'capacityOptionType':'SPOT'}
    def patch_template(template):
        return api.update_capacity_provider(name='workers',cluster='app',managedInstancesProvider={
            'infrastructureRoleArn':MANAGED['infrastructureRoleArn'],
            'instanceLaunchTemplate':template})['capacityProvider']
    updated=patch_template({'monitoring':'DETAILED'})
    expected={**MANAGED['instanceLaunchTemplate'],'capacityOptionType':'SPOT','monitoring':'DETAILED'}
    assert updated['managedInstancesProvider']['instanceLaunchTemplate']==expected
    updated=patch_template({'networkConfiguration':{'securityGroups':['sg-local']}})
    expected['networkConfiguration']={'subnets':['subnet-local'],'securityGroups':['sg-local']}
    assert updated['managedInstancesProvider']['instanceLaunchTemplate']==expected
    updated=patch_template({'networkConfiguration':{'subnets':['subnet-other']}})
    expected['networkConfiguration']['subnets']=['subnet-other']
    assert updated['managedInstancesProvider']['instanceLaunchTemplate']==expected
    assert patch_template({})==updated
    with pytest.raises(ClientError):patch_template({'networkConfiguration':{'subnets':[]}})

    for invalid in [{'propagateTags':'bad'},{'infrastructureOptimization':{'scaleInAfter':3601}},{'autoRepairConfiguration':{'actionsStatus':'bad'}}]:
        with pytest.raises(ClientError):api.update_capacity_provider(name='workers',cluster='app',managedInstancesProvider={**MANAGED,**invalid})
    assert api.describe_capacity_providers(capacityProviders=[arn],include=['TAGS'])['capacityProviders']==[updated]
    process.kill();process.wait(timeout=15);emulator('--docker','/nonexistent/docker')
    assert api.describe_capacity_providers(capacityProviders=[arn],include=['TAGS'])['capacityProviders']==[updated]
    with pytest.raises(ClientError):api.delete_capacity_provider(capacityProvider=arn,cluster='other')
    api.put_cluster_capacity_providers(cluster='app',capacityProviders=[],defaultCapacityProviderStrategy=[])
    assert api.delete_capacity_provider(capacityProvider=arn,cluster='app')['capacityProvider']['updateStatus']=='DELETE_COMPLETE'
