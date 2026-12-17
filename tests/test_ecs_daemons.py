"""Daemon telemetry executes installed local programs, never VMs or containers."""
import json
import sqlite3
import sys
import time

import pytest
from botocore.exceptions import ClientError
from test_ecs import client
from test_ecs_instances import register,error
from test_ecs_capacity_providers import MANAGED


def wait(check,timeout=35):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        value=check()
        if value:return value
        time.sleep(.1)
    raise AssertionError('Daemon state did not converge')


def setup(emulator,tmp_path):
    script=tmp_path/'telemetry.py'
    script.write_text('import os,time\nfrom pathlib import Path\nPath(os.environ["OUTPUT"]).joinpath("telemetry-"+str(os.getpid())).write_text(os.environ["VERSION"])\nwhile True: time.sleep(.1)\n')
    manifest=tmp_path/'images.json';manifest.write_text(json.dumps({'telemetry:local':{'entryPoint':[sys.executable,str(script)],'workingDirectory':str(tmp_path)}}))
    process,url,db=emulator('--ecs-local',str(manifest),'--docker','/nonexistent/docker')
    api=client(url);cluster=api.create_cluster(clusterName='app')['cluster']['clusterArn']
    provider=api.create_capacity_provider(name='workers',cluster='app',managedInstancesProvider=MANAGED)['capacityProvider']['capacityProviderArn']
    def definition(version):
        return api.register_daemon_task_definition(family='telemetry',containerDefinitions=[{'name':'collector','image':'telemetry:local','environment':[{'name':'OUTPUT','value':str(tmp_path)},{'name':'VERSION','value':version}]}])['daemonTaskDefinitionArn']
    return process,url,db,api,cluster,provider,definition,manifest


def tasks(api):
    ids=api.list_tasks(cluster='app')['taskArns']
    return api.describe_tasks(cluster='app',tasks=ids)['tasks'] if ids else []


def running(api,count,definition=None):
    rows=tasks(api)
    if len(rows)!=count or not all(row['lastStatus']=='RUNNING' and row['desiredStatus']=='RUNNING' for row in rows):return False
    if definition and any(row['taskDefinitionArn']!=definition for row in rows):return False
    return rows


def test_daemon_real_per_instance_processes_update_restart_drain_and_delete(emulator,tmp_path):
    process,url,db,api,cluster,provider,definition,manifest=setup(emulator,tmp_path)
    first=definition('v1');a=register(api,'app')['containerInstanceArn'];b=register(api,'app')['containerInstanceArn']
    create=dict(daemonName='telemetry',clusterArn=cluster,daemonTaskDefinitionArn=first,capacityProviderArns=[provider],critical=False,clientToken='local-telemetry',propagateTags='DAEMON',tags=[{'key':'purpose','value':'telemetry'}])
    daemon=api.create_daemon(**create);identifier=daemon['daemonArn'];assert api.create_daemon(**create)['daemonArn']==identifier
    assert api.list_tags_for_resource(resourceArn=identifier)['tags']==[{'key':'purpose','value':'telemetry'}]
    initial=wait(lambda:running(api,2,first))
    assert {row['containerInstanceArn'] for row in initial}=={a,b}
    assert len({row['taskArn'] for row in initial})==2
    wait(lambda:len(list(tmp_path.glob('telemetry-*')))>=2)
    assert all(p.read_text()=='v1' for p in tmp_path.glob('telemetry-*'))
    doc=wait(lambda:(lambda d:d if d['currentRevisions'] and d['currentRevisions'][0]['totalRunningCount']==2 else None)(api.describe_daemon(daemonArn=identifier)['daemon']))
    revision=doc['currentRevisions'][0]['arn']
    snapshot=api.describe_daemon_revisions(daemonRevisionArns=[revision])['daemonRevisions'][0]
    assert snapshot['daemonTaskDefinitionArn']==first and snapshot['critical'] is False
    deployment=api.describe_daemon_deployments(daemonDeploymentArns=[daemon['deploymentArn']])['daemonDeployments'][0]
    assert deployment['status']=='SUCCESSFUL' and deployment['targetDaemonRevision']['totalRunningInstanceCount']==2
    # A stopped telemetry process is replaced on its registered instance.
    api.stop_task(cluster='app',task=initial[0]['taskArn'],reason='test telemetry restart')
    replaced=wait(lambda:(lambda rows:rows if rows and all(row['taskArn']!=initial[0]['taskArn'] for row in rows) else None)(running(api,2,first)))
    assert {row['containerInstanceArn'] for row in replaced}=={a,b}
    second=definition('v2')
    updated=api.update_daemon(daemonArn=identifier,daemonTaskDefinitionArn=second,capacityProviderArns=[provider])
    wait(lambda:running(api,2,second));wait(lambda:any(p.read_text()=='v2' for p in tmp_path.glob('telemetry-*')))
    assert api.describe_daemon_revisions(daemonRevisionArns=[revision])['daemonRevisions'][0]==snapshot
    history=api.list_daemon_deployments(daemonArn=identifier,maxResults=1)
    assert len(history['daemonDeployments'])==1 and history['nextToken']
    assert len(api.list_daemon_deployments(daemonArn=identifier,nextToken=history['nextToken'])['daemonDeployments'])==1
    process.kill();process.wait(timeout=10);emulator('--ecs-local',str(manifest),'--docker','/nonexistent/docker')
    wait(lambda:running(api,2,second))
    api.update_container_instances_state(cluster='app',containerInstances=[a],status='DRAINING')
    remaining=wait(lambda:running(api,1,second));assert remaining[0]['containerInstanceArn']==b
    api.update_container_instances_state(cluster='app',containerInstances=[a],status='ACTIVE');wait(lambda:running(api,2,second))
    error('ClusterContainsServicesException',api.delete_cluster,cluster='app')
    error('ClientException',api.put_cluster_capacity_providers,cluster='app',capacityProviders=[],defaultCapacityProviderStrategy=[])
    assert api.delete_daemon(daemonArn=identifier)['status']=='DELETE_IN_PROGRESS'
    wait(lambda:not api.list_daemons(clusterArn=cluster)['daemonSummariesList'])
    wait(lambda:not tasks(api))
    error('ClientException',api.describe_daemon,daemonArn=identifier)


def test_daemon_guards_scope_ambiguous_provider_and_late_registration(emulator,tmp_path):
    _,url,_,api,cluster,provider,definition,_=setup(emulator,tmp_path);td=definition('guard')
    params=dict(daemonName='guard',clusterArn=cluster,daemonTaskDefinitionArn=td,capacityProviderArns=[provider])
    error('NotImplemented',api.create_daemon,**params)
    for fields in [{'enableExecuteCommand':True},{'deploymentConfiguration':{'drainPercent':50}},{'deploymentConfiguration':{'bakeTimeInMinutes':1}}]:
        error('NotImplemented',api.create_daemon,**params,critical=False,**fields)
    daemon=api.create_daemon(**params,critical=False);identifier=daemon['daemonArn']
    assert tasks(api)==[]
    error('ClientException',client(url,account='111111111111').describe_daemon,daemonArn=identifier)
    assert api.describe_daemon_revisions(daemonRevisionArns=['arn:aws:ecs:us-east-1:000000000000:daemon-revision/missing'])['failures'][0]['reason']=='MISSING'
    other=api.create_capacity_provider(name='other',cluster='app',managedInstancesProvider=MANAGED)['capacityProvider']['capacityProviderArn']
    instance=register(api,'app')['containerInstanceArn']
    time.sleep(1);assert tasks(api)==[]
    api.put_attributes(cluster='app',attributes=[{'name':'aws-emulated.capacity-provider','value':provider,'targetType':'container-instance','targetId':instance}])
    wait(lambda:running(api,1,td))
    api.delete_daemon(daemonArn=identifier);wait(lambda:not api.list_daemons(clusterArn=cluster)['daemonSummariesList'])


def test_daemon_scheduling_without_explicit_local_runtime_is_unsupported(emulator):
    _,url,_=emulator('--docker','/nonexistent/docker');api=client(url)
    error('NotImplemented',api.create_daemon,daemonName='telemetry',daemonTaskDefinitionArn='arn:aws:ecs:us-east-1:000000000000:daemon-task-definition/telemetry:1',capacityProviderArns=['arn:aws:ecs:us-east-1:000000000000:capacity-provider/workers'],critical=False)


def test_failed_daemon_admission_isolated_per_instance(emulator, tmp_path):
    _, _, db, api, cluster, provider, definition, _ = setup(emulator, tmp_path)
    first, second = sorted(register(api, 'app')['containerInstanceArn'] for _ in range(2))
    with sqlite3.connect(db) as connection:
        connection.execute("""CREATE TRIGGER unavailable_instance BEFORE INSERT ON ecs_tasks
            WHEN json_extract(NEW.document,'$.containerInstanceArn') = (SELECT min(arn) FROM ecs_container_instances)
            BEGIN SELECT RAISE(ABORT,'instance unavailable'); END""")
    td = definition('isolated')
    daemon = api.create_daemon(daemonName='isolated', clusterArn=cluster, daemonTaskDefinitionArn=td,
                               capacityProviderArns=[provider], critical=False)
    healthy = wait(lambda: running(api, 1, td))[0]
    assert healthy['containerInstanceArn'] == second
    assert api.describe_daemon_deployments(
        daemonDeploymentArns=[daemon['deploymentArn']])['daemonDeployments'][0]['status'] == 'IN_PROGRESS'
    with sqlite3.connect(db) as connection:
        connection.execute('DROP TRIGGER unavailable_instance')
    recovered = wait(lambda: running(api, 2, td))
    assert {r['containerInstanceArn'] for r in recovered} == {first, second}
    assert healthy['taskArn'] in {r['taskArn'] for r in recovered}
    api.delete_daemon(daemonArn=daemon['daemonArn'])
    wait(lambda: not tasks(api))
