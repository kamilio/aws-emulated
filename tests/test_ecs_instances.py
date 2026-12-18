"""Synthetic ECS container instances; no host registration or runtime processes."""
import concurrent.futures
import json
import time

import pytest
from botocore.exceptions import ClientError
from test_ecs import client, start


def error(code, call, **args):
    with pytest.raises(ClientError) as caught:
        call(**args)
    assert caught.value.response['Error']['Code'] == code, caught.value


def register(api, cluster='default', **kwargs):
    return api.register_container_instance(cluster=cluster,
        totalResources=[{'name':'CPU','type':'INTEGER','integerValue':2048},
                        {'name':'MEMORY','type':'LONG','longValue':4096},
                        {'name':'PORTS','type':'STRINGSET','stringSetValue':['22','80']}], **kwargs)['containerInstance']


def test_registration_resources_counts_lifecycle_and_restart(emulator):
    process, endpoint, _ = start(emulator)
    api = client(endpoint)
    api.create_cluster(clusterName='default')
    assert api.describe_clusters(clusters=['default'])['clusters'][0]['registeredContainerInstancesCount'] == 0
    instance = register(api, instanceIdentityDocument=json.dumps({'instanceId':'i-0123456789abcdef0'}),
        versionInfo={'agentVersion':'1.99.0','agentHash':'local','dockerVersion':'synthetic'}, tags=[{'key':'owner','value':'local'}],
        attributes=[{'name':'ecs.instance-type','value':'local.fixture'},{'name':'color','value':'blue'}])
    arn = instance['containerInstanceArn']; short = arn.rsplit('/', 1)[1]
    assert '/default/' in arn and len(short) == 32
    assert instance['registeredResources'] == instance['remainingResources']
    assert instance['runningTasksCount'] == instance['pendingTasksCount'] == 0
    assert instance['status'] == 'ACTIVE' and instance['agentConnected']
    assert instance['ec2InstanceId'] == 'i-0123456789abcdef0'
    assert api.describe_clusters(clusters=['default'])['clusters'][0]['registeredContainerInstancesCount'] == 1
    result = api.describe_container_instances(containerInstances=[short, 'missing'], include=['TAGS','CONTAINER_INSTANCE_HEALTH'])
    assert result['containerInstances'][0]['tags'] == [{'key':'owner','value':'local'}]
    assert result['containerInstances'][0]['healthStatus']['overallStatus'] == 'UNKNOWN'
    assert result['failures'] == [{'arn':'missing','reason':'MISSING'}]
    assert 'tags' not in api.describe_container_instances(containerInstances=[arn])['containerInstances'][0]
    error('ClusterContainsContainerInstancesException', api.delete_cluster, cluster='default')
    updated = api.update_container_instances_state(containerInstances=[short], status='DRAINING')['containerInstances'][0]
    assert updated['status'] == 'DRAINING' and updated['version'] > instance['version']
    assert api.list_container_instances(status='DRAINING')['containerInstanceArns'] == [arn]
    assert api.list_container_instances(status='ACTIVE')['containerInstanceArns'] == []
    assert api.list_container_instances()['containerInstanceArns'] == [arn]
    assert api.register_container_instance(containerInstanceArn=arn, versionInfo={'agentVersion':'2'})['containerInstance']['status'] == 'DRAINING'
    api.update_container_instances_state(containerInstances=[short], status='ACTIVE')
    api.tag_resource(resourceArn=arn, tags=[{'key':'extra','value':'value'}])
    api.untag_resource(resourceArn=arn, tagKeys=['owner'])
    assert api.list_tags_for_resource(resourceArn=arn)['tags'] == [{'key':'extra','value':'value'}]
    process.kill(); process.wait(timeout=15); start(emulator)
    assert api.describe_container_instances(containerInstances=[short])['containerInstances'][0]['versionInfo']['agentVersion'] == '2'
    assert api.describe_clusters(clusters=['default'])['clusters'][0]['registeredContainerInstancesCount'] == 1
    assert api.deregister_container_instance(containerInstance=short)['containerInstance']['status'] == 'INACTIVE'
    assert api.list_container_instances()['containerInstanceArns'] == []
    assert api.describe_container_instances(containerInstances=[arn])['containerInstances'][0]['status'] == 'INACTIVE'
    error('InvalidParameterException', api.register_container_instance, containerInstanceArn=arn)
    assert api.update_container_instances_state(containerInstances=[arn], status='ACTIVE')['failures'][0]['reason'] == 'INACTIVE'
    assert api.delete_cluster(cluster='default')['cluster']['status'] == 'INACTIVE'


def test_attributes_limit_atomic_batches_filtering_and_concurrency(emulator):
    _, endpoint, _ = start(emulator); api = client(endpoint)
    api.create_cluster(clusterName='default')
    arn = register(api, attributes=[{'name':'ecs.os-type','value':'linux'}])['containerInstanceArn']
    short = arn.rsplit('/',1)[1]
    def attribute(name, value='blue', target=arn):
        return {'name':name,'value':value,'targetId':target}
    request = [attribute(f'custom.{i}') for i in range(10)]
    assert len(api.put_attributes(attributes=request)['attributes']) == 10
    assert len(api.list_attributes(targetType='container-instance')['attributes']) == 11
    error('AttributeLimitExceededException', api.put_attributes, attributes=[attribute('overflow')])
    assert api.list_attributes(targetType='container-instance', attributeName='overflow')['attributes'] == []
    api.put_attributes(attributes=[attribute('custom.0','green')])
    assert api.list_attributes(targetType='container-instance', attributeName='custom.0', attributeValue='green')['attributes'][0]['value'] == 'green'
    error('TargetNotFoundException', api.put_attributes, attributes=[attribute('custom.0','wrong'), attribute('other', target=arn.replace(short,'missing'))])
    assert api.list_attributes(targetType='container-instance', attributeName='custom.0')['attributes'][0]['value'] == 'green'
    api.delete_attributes(attributes=[{'name':'custom.1','targetId':short,'targetType':'container-instance'}])
    assert api.list_attributes(targetType='container-instance', attributeName='custom.1')['attributes'] == []
    def write(number):
        try:
            api.put_attributes(attributes=[attribute(f'parallel.{number}')]); return True
        except ClientError as caught:
            assert caught.response['Error']['Code'] == 'AttributeLimitExceededException'; return False
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        assert sum(pool.map(write, range(4))) == 1
    assert len(api.list_attributes(targetType='container-instance')['attributes']) == 11
    for expression in ['attribute:ecs.os-type == linux', 'attribute:ecs.os-type exists', 'attribute:custom.0 != blue', 'agentConnected == true']:
        assert api.list_container_instances(filter=expression)['containerInstanceArns'] == [arn]
    assert api.list_container_instances(filter='attribute:custom.0 == blue')['containerInstanceArns'] == []
    error('NotImplemented', api.list_container_instances, filter='attribute:custom.0 == green and agentConnected == true')
    error('InvalidParameterException', api.put_attributes, attributes=[attribute('ecs.os-type','windows')])
    error('InvalidParameterException', api.put_attributes, attributes=[attribute('invalid name')])
    error('InvalidParameterException', api.put_attributes, attributes=[attribute('custom.0',' padded ')])
    error('InvalidParameterException', api.put_attributes, attributes=[attribute('custom.0',target=short)])


def test_scope_pagination_validation_and_reregister_atomicity(emulator):
    _, endpoint, _ = start(emulator); api = client(endpoint)
    api.create_cluster(clusterName='default'); api.create_cluster(clusterName='other')
    arns = [register(api, attributes=[{'name':'sequence','value':str(i)}])['containerInstanceArn'] for i in range(3)]
    first = api.list_container_instances(maxResults=1)
    second = api.list_container_instances(maxResults=2, nextToken=first['nextToken'])
    assert sorted(first['containerInstanceArns'] + second['containerInstanceArns']) == sorted(arns)
    error('InvalidParameterException', api.list_container_instances, cluster='other', nextToken=first['nextToken'])
    page = api.list_attributes(targetType='container-instance', maxResults=1)
    assert len(page['attributes']) == 1
    assert len(api.list_attributes(targetType='container-instance', maxResults=2, nextToken=page['nextToken'])['attributes']) == 2
    error('InvalidParameterException', api.list_attributes, targetType='container-instance', attributeName='sequence', nextToken=page['nextToken'])
    assert api.describe_container_instances(cluster='other', containerInstances=[arns[0]])['failures'][0]['reason'] == 'MISSING'
    for other in [client(endpoint,account='111111111111'), client(endpoint,region='eu-west-1')]:
        other.create_cluster(clusterName='default')
        assert other.list_container_instances()['containerInstanceArns'] == []
        assert other.describe_container_instances(containerInstances=[arns[0]])['failures'][0]['reason'] == 'MISSING'
    before = api.describe_container_instances(containerInstances=[arns[0]], include=['TAGS'])['containerInstances'][0]
    error('InvalidParameterException', api.register_container_instance, containerInstanceArn=arns[0], totalResources=[{'name':'CPU','type':'INTEGER','integerValue':-1}])
    after = api.describe_container_instances(containerInstances=[arns[0]], include=['TAGS'])['containerInstances'][0]
    assert before == after
    error('InvalidParameterException', api.update_container_instances_state, containerInstances=arns, status='INACTIVE')
    error('InvalidParameterException', api.update_container_instances_state, containerInstances=arns*4, status='DRAINING')
    error('InvalidParameterException', api.list_container_instances, maxResults=101)
    error('InvalidParameterException', api.list_attributes, targetType='container-instance', attributeValue='unscoped')


def test_concurrent_registration_and_count_filters(emulator):
    _, endpoint, _ = start(emulator); api = client(endpoint)
    error('ClusterNotFoundException', api.register_container_instance, cluster='missing')
    api.create_cluster(clusterName='default')
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        instances = list(pool.map(lambda _: register(api), range(8)))
    assert len({v['containerInstanceArn'] for v in instances}) == 8
    assert api.describe_clusters(clusters=['default'])['clusters'][0]['registeredContainerInstancesCount'] == 8
    assert len(api.list_container_instances(filter='runningTasksCount == 0')['containerInstanceArns']) == 8
    assert len(api.list_container_instances(filter='pendingTasksCount == 0')['containerInstanceArns']) == 8
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(lambda v: api.deregister_container_instance(containerInstance=v['containerInstanceArn'], force=True), instances))
    assert api.describe_clusters(clusters=['default'])['clusters'][0]['registeredContainerInstancesCount'] == 0
    assert api.list_container_instances()['containerInstanceArns'] == []


@pytest.mark.parametrize('restart', [False, True])
def test_update_container_agent_lifecycle_and_restart(emulator, restart):
    process, endpoint, _ = start(emulator); api = client(endpoint)
    api.create_cluster(clusterName='default')
    instance = register(api, versionInfo={'agentVersion':'1.80.0','agentHash':'old','dockerVersion':'synthetic'},
        tags=[{'key':'owner','value':'local'}])
    arn = instance['containerInstanceArn']; short = arn.rsplit('/', 1)[1]
    pending = api.update_container_agent(containerInstance=short)['containerInstance']
    assert pending['agentUpdateStatus'] == 'PENDING'
    assert pending['versionInfo'] == instance['versionInfo']
    error('UpdateInProgressException', api.update_container_agent, containerInstance=arn)
    if restart:
        process.kill(); process.wait(timeout=15); start(emulator)
        api = client(endpoint)
    deadline = time.monotonic() + 10
    while True:
        updated = api.describe_container_instances(containerInstances=[arn], include=['TAGS'])['containerInstances'][0]
        if updated.get('agentUpdateStatus') == 'UPDATED' or time.monotonic() >= deadline:
            break
        time.sleep(0.1)
    assert updated['agentUpdateStatus'] == 'UPDATED'
    assert updated['versionInfo'] == {'agentVersion':'1.108.3','dockerVersion':'synthetic'}
    for field in ['registeredResources', 'remainingResources', 'tags', 'status', 'agentConnected']:
        assert updated[field] == instance[field]
    error('NoUpdateAvailableException', api.update_container_agent, containerInstance=arn)


def test_update_container_agent_errors_and_cluster_scope(emulator):
    _, endpoint, _ = start(emulator); api = client(endpoint)
    api.create_cluster(clusterName='default'); api.create_cluster(clusterName='other')
    for version in ['1.108.3', '1.109.0', '2.0.0']:
        arn = register(api, versionInfo={'agentVersion':version})['containerInstanceArn']
        error('NoUpdateAvailableException', api.update_container_agent, containerInstance=arn)
    missing = register(api)['containerInstanceArn']
    error('MissingVersionException', api.update_container_agent, containerInstance=missing)
    windows = register(api, versionInfo={'agentVersion':'1.80.0'},
        attributes=[{'name':'ecs.os-type','value':'windows'}])['containerInstanceArn']
    error('ClientException', api.update_container_agent, containerInstance=windows)
    arn = register(api, versionInfo={'agentVersion':'1.80.0'})['containerInstanceArn']
    error('ClientException', api.update_container_agent, cluster='other', containerInstance=arn)
    api.deregister_container_instance(containerInstance=arn)
    error('ClientException', api.update_container_agent, containerInstance=arn)


def test_deregister_cancels_pending_agent_update(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    api.create_cluster(clusterName='default')
    instance = register(api, versionInfo={'agentVersion': '1.75.0'})
    arn = instance['containerInstanceArn']
    api.update_container_agent(containerInstance=arn)
    removed = api.deregister_container_instance(containerInstance=arn)['containerInstance']
    assert removed['agentUpdateStatus'] == 'FAILED'
    assert removed['versionInfo'] == instance['versionInfo']
    assert not removed['agentConnected']
