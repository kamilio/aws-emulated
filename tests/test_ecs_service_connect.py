"""Service Connect namespace membership and real native Cloud Map registrations, with no tasks."""
import json
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from test_ecs import client, definition
from test_sns import client as aws_client


def until(read, predicate, timeout=10):
    end=time.monotonic()+timeout
    while True:
        result=read()
        if predicate(result): return result
        assert time.monotonic()<end, result
        time.sleep(.03)


def namespace(cloudmap, name):
    operation=cloudmap.create_http_namespace(Name=name)['OperationId']
    result=until(lambda: cloudmap.get_operation(OperationId=operation)['Operation'], lambda o:o['Status']=='SUCCESS')
    return cloudmap.get_namespace(Id=result['Targets']['NAMESPACE'])['Namespace']


def setup(address):
    ecs=client(address); cm=aws_client(address,'servicediscovery')
    ecs.create_cluster(clusterName='app')
    definition(ecs, networkMode='bridge', containerDefinitions=[{'name':'web','image':'local-only-placeholder','memory':64,'portMappings':[{'name':'http','containerPort':8080,'appProtocol':'http'}]}])
    return ecs,cm


def config(ns=None, discovery='web', alias='api'):
    value={'enabled':True,'services':[{'portName':'http','discoveryName':discovery,'clientAliases':[{'port':80,'dnsName':alias}]}]}
    if ns is not None:value['namespace']=ns
    return value


def create(ecs, name, configuration, cluster='app'):
    return ecs.create_service(cluster=cluster, serviceName=name, taskDefinition='app', desiredCount=0, serviceConnectConfiguration=configuration)['service']


def primary(service):
    return next(d for d in service['deployments'] if d['status']=='PRIMARY')


def test_service_connect_real_registration_namespace_defaults_and_restart(emulator):
    process,address,database=emulator();ecs,cm=setup(address)
    cluster=ecs.update_cluster(cluster='app',serviceConnectDefaults={'namespace':'shared.local'})['cluster']
    ns=cm.get_namespace(Id=cluster['serviceConnectDefaults']['namespace'])['Namespace']
    assert ns['Name']=='shared.local' and ns['Type']=='HTTP'
    first=create(ecs,'server',config())
    deployment=primary(first)
    assert deployment['serviceConnectConfiguration']['namespace']==ns['Arn']
    resource=deployment['serviceConnectResources'][0]
    registration=cm.get_service(Id=resource['discoveryArn'])['Service']
    assert registration['Name']=='web' and registration['NamespaceId']==ns['Id'] and registration['InstanceCount']==0
    assert cm.get_namespace(Id=ns['Id'])['Namespace']['ServiceCount']==1
    client_service=create(ecs,'client',{'enabled':True})
    assert primary(client_service)['serviceConnectResources']==[]
    assert set(ecs.list_services_by_namespace(namespace='shared.local')['serviceArns'])=={first['serviceArn'],client_service['serviceArn']}
    process.kill();process.wait(timeout=10);emulator()
    assert cm.get_service(Id=resource['discoveryArn'])['Service']['Arn']==registration['Arn']
    assert len(ecs.list_services_by_namespace(namespace=ns['Arn'])['serviceArns'])==2
    assert ecs.list_tasks(cluster='app')['taskArns']==[]
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM ecs_service_connect').fetchone()[0]==2


def test_service_connect_update_disable_delete_cleanup_and_name_reuse(emulator):
    _,address,_=emulator();ecs,cm=setup(address)
    first_ns=namespace(cm,'one.local');second_ns=namespace(cm,'two.local')
    first=create(ecs,'server',config(first_ns['Arn']))
    old=primary(first)['serviceConnectResources'][0]['discoveryArn']
    updated=ecs.update_service(cluster='app',service='server',serviceConnectConfiguration=config(second_ns['Name']))['service']
    new=primary(updated)['serviceConnectResources'][0]['discoveryArn']
    assert old!=new and ecs.list_services_by_namespace(namespace=first_ns['Name'])['serviceArns']==[]
    with pytest.raises(ClientError,match='ServiceNotFound'):cm.get_service(Id=old)
    assert cm.get_namespace(Id=first_ns['Id'])['Namespace']['ServiceCount']==0
    disabled=ecs.update_service(cluster='app',service='server',serviceConnectConfiguration={'enabled':False})['service']
    assert primary(disabled)['serviceConnectConfiguration']=={'enabled':False}
    assert primary(disabled)['serviceConnectResources']==[]
    assert ecs.list_services_by_namespace(namespace=second_ns['Name'])['serviceArns']==[]
    with pytest.raises(ClientError,match='ServiceNotFound'):cm.get_service(Id=new)
    enabled=ecs.update_service(cluster='app',service='server',serviceConnectConfiguration=config(second_ns['Arn']))['service']
    resource=primary(enabled)['serviceConnectResources'][0]['discoveryArn']
    ecs.delete_service(cluster='app',service='server',force=True)
    until(lambda:ecs.describe_services(cluster='app',services=['server'])['services'][0],lambda s:s['status']=='INACTIVE')
    with pytest.raises(ClientError,match='ServiceNotFound'):cm.get_service(Id=resource)
    recreated=create(ecs,'server',config(second_ns['Arn']))
    assert primary(recreated)['serviceConnectResources'][0]['discoveryArn']!=resource
    ecs.delete_service(cluster='app',service='server',force=True)
    until(lambda:ecs.describe_services(cluster='app',services=['server'])['services'][0],lambda s:s['status']=='INACTIVE')
    operation=cm.delete_namespace(Id=second_ns['Id'])['OperationId']
    assert until(lambda:cm.get_operation(OperationId=operation)['Operation'],lambda o:o['Status']=='SUCCESS')


def test_service_connect_namespace_pages_span_clusters_and_bind_scope(emulator):
    _,address,_=emulator();ecs,cm=setup(address);ns=namespace(cm,'pages.local');other=namespace(cm,'other.local')
    ecs.create_cluster(clusterName='another')
    arns=[]
    for n in range(12):arns.append(create(ecs,f'client-{n:02}',{'enabled':True,'namespace':ns['Arn']},'app' if n%2 else 'another')['serviceArn'])
    first=ecs.list_services_by_namespace(namespace=ns['Name'])
    assert len(first['serviceArns'])==10
    second=ecs.list_services_by_namespace(namespace=ns['Arn'],nextToken=first['nextToken'])
    assert first['serviceArns']+second['serviceArns']==sorted(arns)
    with pytest.raises(ClientError,match='InvalidParameterException'):
        ecs.list_services_by_namespace(namespace=other['Arn'],nextToken=first['nextToken'])
    for kwargs in [{'namespace':'missing'},{'namespace':ns['Arn'].replace('000000000000','111122223333')}]:
        with pytest.raises(ClientError,match='NamespaceNotFoundException'):ecs.list_services_by_namespace(**kwargs)
    for limit in [0,101]:
        with pytest.raises(ClientError,match='InvalidParameterException'):ecs.list_services_by_namespace(namespace=ns['Name'],maxResults=limit)
    with pytest.raises(ClientError,match='NamespaceNotFoundException'):
        client(address,region='us-west-2').list_services_by_namespace(namespace=ns['Arn'])


def test_service_connect_validation_is_atomic_and_proxy_features_are_explicit(emulator):
    _,address,database=emulator();ecs,cm=setup(address);ns=namespace(cm,'checks.local')
    first=create(ecs,'server',config(ns['Arn']))
    for name,configuration in [('alias',config(ns['Arn'],discovery='other')),('discovery',config(ns['Arn'],alias='other'))]:
        with pytest.raises(ClientError,match='InvalidParameterException'):create(ecs,name,configuration)
    bad=config(ns['Arn'],discovery='other',alias='other');bad['services'][0]['portName']='missing'
    with pytest.raises(ClientError,match='InvalidParameterException'):create(ecs,'port',bad)
    with pytest.raises(ClientError,match='NotImplemented'):
        ecs.update_service(cluster='app',service='server',desiredCount=1)
    with pytest.raises(ClientError,match='NotImplemented'):
        create(ecs,'logging',dict(config(ns['Arn'],discovery='logs',alias='logs'),logConfiguration={'logDriver':'awslogs'}))
    assert ecs.describe_services(cluster='app',services=['server'])['services'][0]['desiredCount']==0
    assert ecs.list_services_by_namespace(namespace=ns['Name'])['serviceArns']==[first['serviceArn']]
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER refuse_service BEFORE INSERT ON ecs_services BEGIN SELECT RAISE(ABORT,'service checkpoint failure'); END")
    with pytest.raises(ClientError):create(ecs,'rollback',config(ns['Arn'],discovery='rollback',alias='rollback'))
    assert cm.get_namespace(Id=ns['Id'])['Namespace']['ServiceCount']==1
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM ecs_service_connect').fetchone()[0]==1
        db.execute('DROP TRIGGER refuse_service')
    assert ecs.list_tasks(cluster='app')['taskArns']==[]


def test_service_connect_defaults_changes_and_task_definition_updates(emulator):
    _,address,_=emulator();ecs,cm=setup(address)
    initial=ecs.update_cluster(cluster='app',serviceConnectDefaults={'namespace':'initial.local'})['cluster']['serviceConnectDefaults']['namespace']
    original=create(ecs,'server',config())
    resources=primary(original)['serviceConnectResources']
    other=ecs.update_cluster(cluster='app',serviceConnectDefaults={'namespace':'later.local'})['cluster']['serviceConnectDefaults']['namespace']
    assert initial!=other
    later=create(ecs,'later',{'enabled':True})
    assert ecs.list_services_by_namespace(namespace=initial)['serviceArns']==[original['serviceArn']]
    assert ecs.list_services_by_namespace(namespace=other)['serviceArns']==[later['serviceArn']]
    ecs.update_cluster(cluster='app',serviceConnectDefaults={'namespace':''})
    with pytest.raises(ClientError,match='InvalidParameterException'):create(ecs,'no-default',{'enabled':True})
    updated=ecs.update_service(cluster='app',service='server',forceNewDeployment=True)['service']
    assert primary(updated)['serviceConnectResources']==resources
    definition(ecs,networkMode='bridge',containerDefinitions=[{'name':'web','image':'local-only-placeholder','memory':64}])
    with pytest.raises(ClientError,match='InvalidParameterException'):
        ecs.update_service(cluster='app',service='server',taskDefinition='app')
    unchanged=ecs.describe_services(cluster='app',services=['server'])['services'][0]
    assert unchanged['taskDefinition']==original['taskDefinition']
    assert primary(unchanged)['serviceConnectResources']==resources
    assert cm.get_namespace(Id=initial)['Namespace']['ServiceCount']==1


def test_service_connect_recovers_deleted_cloudmap_resources_and_cleans_stale_records(emulator):
    _,address,database=emulator();ecs,cm=setup(address);ns=namespace(cm,'repair.local')
    original=create(ecs,'server',config(ns['Arn']))
    old=primary(original)['serviceConnectResources'][0]['discoveryArn']
    cm.delete_service(Id=old)
    repaired=ecs.update_service(cluster='app',service='server',forceNewDeployment=True)['service']
    replacement=primary(repaired)['serviceConnectResources'][0]['discoveryArn']
    assert replacement!=old
    assert cm.get_service(Id=replacement)['Service']['Name']=='web'
    assert cm.get_namespace(Id=ns['Id'])['Namespace']['ServiceCount']==1
    cm.delete_service(Id=replacement)
    unrelated=cm.create_service(Name='web',NamespaceId=ns['Id'],Type='HTTP')['Service']
    with pytest.raises(ClientError,match='InvalidParameterException'):
        ecs.update_service(cluster='app',service='server',forceNewDeployment=True)
    # A name collision must neither adopt nor delete someone else's resource.
    disabled=ecs.update_service(cluster='app',service='server',serviceConnectConfiguration={'enabled':False})['service']
    assert primary(disabled)['serviceConnectConfiguration']=={'enabled':False}
    assert primary(disabled)['serviceConnectResources']==[]
    assert cm.get_service(Id=unrelated['Id'])['Service']['Arn']==unrelated['Arn']
    assert ecs.list_services_by_namespace(namespace=ns['Arn'])['serviceArns']==[]
    cm.delete_service(Id=unrelated['Id'])
    enabled=ecs.update_service(cluster='app',service='server',serviceConnectConfiguration=config(ns['Arn']))['service']
    cm.delete_service(Id=primary(enabled)['serviceConnectResources'][0]['discoveryArn'])
    ecs.delete_service(cluster='app',service='server',force=True)
    until(lambda:ecs.describe_services(cluster='app',services=['server'])['services'][0],lambda s:s['status']=='INACTIVE')
    assert ecs.list_services_by_namespace(namespace=ns['Arn'])['serviceArns']==[]
    assert cm.get_namespace(Id=ns['Id'])['Namespace']['ServiceCount']==0
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM ecs_service_connect').fetchone()[0]==0
