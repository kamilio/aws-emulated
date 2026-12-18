"""Cloud Map retains independent ECS ownership through retries and DNS outages."""
from concurrent.futures import ThreadPoolExecutor
import uuid

import pytest
import requests

from test_cloudmap_independent import namespace as dns_namespace
from test_discovered_logs import services, until
from test_scheduler import records, execute
from test_servicediscovery import namespace, client as cloud_client
from test_sns import client


def rpc(endpoint,action,data,account='000000000000',region='us-east-1'):
    return requests.post(endpoint,headers={'x-amz-target':'AwsEmulatedCloudMap.'+action,'authorization':f'AWS4-HMAC-SHA256 Credential={account}/19700101/{region}/servicediscovery/aws4_request, SignedHeaders=host, Signature=local'},json=data,timeout=10)


def setup(services,account='000000000000',region='us-east-1'):
    process,endpoint,database=services('servicediscovery');api=cloud_client(endpoint,region=region,key=account)
    ns=namespace(api,'tasks');registry=api.create_service(Name='web',NamespaceId=ns['Id'],HealthCheckCustomConfig={'FailureThreshold':1})['Service']
    partition=registry['Arn'].split(':')[1]
    task=f'arn:{partition}:ecs:{region}:{account}:task/app/{uuid.uuid4().hex}'
    request={'TaskArn':task,'ServiceArn':registry['Arn'],'Revision':1,'Health':'HEALTHY','Attributes':{'AWS_INSTANCE_IPV4':'10.247.1.4','AWS_INSTANCE_PORT':'8080','REGION':region,'ECS_CLUSTER_NAME':'app','ECS_SERVICE_NAME':'web','ECS_TASK_DEFINITION_FAMILY':'app'}}
    def call(action,data=request):
        result=rpc(endpoint,action,data,account,region);assert result.status_code==200,result.text;return result.json()
    return process,endpoint,database,api,registry,request,call


@pytest.mark.parametrize('account,region',[('000000000000','us-east-1'),('111122223333','cn-north-1'),('111122223333','us-gov-west-1')])
def test_scoped_replay_ordered_health_restart_and_release(services,account,region):
    process,endpoint,database,api,registry,request,call=setup(services,account,region)
    snapshot=call('GetEcsRegistry',{'ServiceArn':registry['Arn']});assert snapshot['Service']['Arn']==registry['Arn'] and snapshot['VPCs'] is None
    with ThreadPoolExecutor(4) as pool:list(pool.map(lambda _:call('SyncEcsInstance'),range(4)))
    iid=request['TaskArn'].rsplit('/',1)[1]
    assert api.get_instances_health_status(ServiceId=registry['Id'])['Status']=={iid:'HEALTHY'}
    call('SyncEcsInstance',dict(request,Revision=2,Health='UNHEALTHY'))
    call('SyncEcsInstance')
    assert api.get_instances_health_status(ServiceId=registry['Id'])['Status']=={iid:'UNHEALTHY'}
    process.kill();process.wait(timeout=10);services('servicediscovery')
    call('SyncEcsInstance',dict(request,Revision=3));assert len(api.list_instances(ServiceId=registry['Id'])['Instances'])==1
    discovered=call('DiscoverGatewayInstances',{'ServiceArn':registry['Arn']})
    assert discovered['Instances'][0]['EcsTaskArn']==request['TaskArn']
    assert 'EcsTaskArn' not in api.discover_instances(NamespaceName='tasks',ServiceName='web')['Instances'][0]
    assert call('ReleaseEcsInstance')['released']
    assert call('ReleaseEcsInstance')['released']
    assert rpc(endpoint,'SyncEcsInstance',dict(request,Revision=99),account,region).status_code==400
    assert not api.list_instances(ServiceId=registry['Id'])['Instances']
    assert records(database,'SELECT released FROM discovery_ecs_tasks')==[(1,)]


def test_receipt_failure_scope_cancellation_and_manual_ownership(services):
    _,endpoint,database,api,registry,request,call=setup(services)
    execute(database,"CREATE TRIGGER fail_receipt BEFORE INSERT ON discovery_ecs_tasks BEGIN SELECT RAISE(FAIL,'failed receipt'); END")
    assert rpc(endpoint,'SyncEcsInstance',request).status_code>=400
    assert not api.list_instances(ServiceId=registry['Id'])['Instances']
    assert not records(database,'SELECT task FROM discovery_ecs_instances')
    execute(database,'DROP TRIGGER fail_receipt')
    for account,region in [('111111111111','us-east-1'),('000000000000','eu-west-1')]:
        assert rpc(endpoint,'SyncEcsInstance',request,account,region).status_code==400
        assert rpc(endpoint,'ReleaseEcsInstance',request,account,region).status_code==400
    cancelled=dict(request,TaskArn=request['TaskArn'].rsplit('/',1)[0]+'/'+uuid.uuid4().hex)
    assert call('ReleaseEcsInstance',cancelled)['released']
    assert rpc(endpoint,'SyncEcsInstance',cancelled).status_code==400
    call('SyncEcsInstance');iid=request['TaskArn'].rsplit('/',1)[1]
    assert rpc(endpoint,'SyncEcsInstance',dict(request,Health='UNHEALTHY')).status_code==400
    assert rpc(endpoint,'SyncEcsInstance',dict(request,Revision=2,Attributes=dict(request['Attributes'],AWS_INSTANCE_IPV4='10.247.1.5'))).status_code==400
    api.deregister_instance(ServiceId=registry['Id'],InstanceId=iid);call('SyncEcsInstance')
    assert len(api.list_instances(ServiceId=registry['Id'])['Instances'])==1
    api.register_instance(ServiceId=registry['Id'],InstanceId=iid,Attributes={'AWS_INSTANCE_IPV4':'192.0.2.1','manual':'kept'})
    assert rpc(endpoint,'SyncEcsInstance',dict(request,Revision=2)).json()['__type']=='ResourceInUse'
    assert call('ReleaseEcsInstance')['released']
    assert api.list_instances(ServiceId=registry['Id'])['Instances'][0]['Attributes']=={'AWS_INSTANCE_IPV4':'192.0.2.1','manual':'kept'}


def test_remote_dns_outage_release_and_failed_checkpoint_recover(services):
    _,ee,_=services('ec2');ec2=client(ee,'ec2');vpc=ec2.create_vpc(CidrBlock='10.247.0.0/16')['Vpc']['VpcId']
    rp,_,rd=services('route53','--dns-bind','127.0.0.1:0')
    cp,endpoint,cd,api,_,request,call=setup(services)
    ns=dns_namespace(api,'tasks.internal','private',Vpc=vpc)
    registry=api.create_service(Name='web',NamespaceId=ns['Id'],DnsConfig={'DnsRecords':[{'Type':'A','TTL':5}]},HealthCheckCustomConfig={'FailureThreshold':1})['Service']
    request=dict(request,ServiceArn=registry['Arn']);iid=request['TaskArn'].rsplit('/',1)[1]
    snapshot=call('GetEcsRegistry',{'ServiceArn':registry['Arn']});assert snapshot['VPCs']==[{'VPCId':vpc,'VPCRegion':'us-east-1'}]
    rp.kill();rp.wait(timeout=10)
    call('SyncEcsInstance',request)
    assert not call('ReleaseEcsInstance',request)['released']
    assert rpc(endpoint,'SyncEcsInstance',dict(request,Revision=2)).status_code==400
    cp.kill();cp.wait(timeout=10);services('servicediscovery');services('route53','--dns-bind','127.0.0.1:0')
    execute(cd,"CREATE TRIGGER fail_release BEFORE DELETE ON discovery_instances BEGIN SELECT RAISE(FAIL,'failed release'); END")
    until(lambda:not records(cd,'SELECT namespace FROM discovery_dns_jobs'))
    assert rpc(endpoint,'ReleaseEcsInstance',request).status_code>=400
    assert len(api.list_instances(ServiceId=registry['Id'])['Instances'])==1
    execute(cd,'DROP TRIGGER fail_release')
    until(lambda:call('ReleaseEcsInstance',request)['released'])
    assert not api.list_instances(ServiceId=registry['Id'])['Instances']
    assert not records(rd,'SELECT service FROM route53_service_records WHERE service=?',[registry['Id']])


def test_concurrent_ecs_registrations_share_last_service_slot(services):
    _, endpoint, _, api, registry, request, call = setup(services)
    sid = registry['Id']
    for index in range(999):
        api.register_instance(ServiceId=sid, InstanceId=str(index), Attributes={'role': 'manual'})
    tasks = [dict(request, TaskArn=request['TaskArn'].rsplit('/', 1)[0] + '/' + uuid.uuid4().hex)
             for _ in range(3)]
    with ThreadPoolExecutor(3) as pool:
        replies = list(pool.map(lambda task: rpc(endpoint, 'SyncEcsInstance', task), tasks))
    assert sum(reply.ok for reply in replies) == 1
    assert api.get_service(Id=sid)['Service']['InstanceCount'] == 1000
    for reply in replies:
        if not reply.ok:
            assert 'ResourceLimitExceeded' in reply.text
    winner = next(task for task, reply in zip(tasks, replies) if reply.ok)
    retry = next(task for task, reply in zip(tasks, replies) if not reply.ok)
    call('SyncEcsInstance', winner)
    api.deregister_instance(ServiceId=sid, InstanceId='0')
    call('SyncEcsInstance', retry)
    assert api.get_service(Id=sid)['Service']['InstanceCount'] == 1000
    assert api.get_instance(ServiceId=sid, InstanceId=retry['TaskArn'].rsplit('/', 1)[1])['Instance']['Attributes'] == request['Attributes']
