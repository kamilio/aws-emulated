"""Application stdout/stderr reaches CloudWatch without installing a log agent."""
import os
import shlex

import pytest

from test_discovered_logs import services, events, until
from test_eks import client, docker, kubernetes, network, wait, start, runtime
from test_eks_nodegroups import eventually
from test_eks_pod_identity import create
from test_logs_cli import cli
from test_scheduler import execute, records
from test_service_discovery import publish

GROUP = '/aws/containerinsights/app/application'
IMAGE = 'public.ecr.aws/docker/library/busybox:1.37'


@pytest.fixture
def pods(runtime, emulator, services, tmp_path):
    process, endpoint, database, owner = runtime
    _, ee, _ = services('ec2')
    target, le, _ = services('logs')
    services.endpoints['eks'] = endpoint
    publish(tmp_path, services.endpoints)
    process.kill(); process.wait(timeout=15)
    process, _, _ = start(emulator, '--service-endpoints', str(tmp_path/'endpoints.json'))
    api = client(endpoint); api.create_cluster(**network(ee)); wait(api,'ACTIVE',timeout=600)
    admin, server = kubernetes(endpoint,tmp_path)
    names = docker('ps','--filter','label=aws-emulated.eks.owner='+owner,'--format','{{.Names}}').split()
    node = next(name for name in names if not name.endswith('-forward'))
    return dict(process=process,endpoint=endpoint,database=database,owner=owner,target=target,
        logs=client(le,'logs'),logs_endpoint=le,api=api,admin=admin,server=server,node=node)


def application(c, name='application'):
    script = 'echo application-stdout; echo application-stderr >&2; echo duplicate; echo duplicate; sleep 3600'
    pod = create(c['admin'],c['server'],{'apiVersion':'v1','kind':'Pod','metadata':{'name':name},'spec':{
        'restartPolicy':'Never','terminationGracePeriodSeconds':1,
        'initContainers':[{'name':'init','image':IMAGE,'command':['sh','-c','echo application-init']}],
        'containers':[{'name':'main','image':IMAGE,'command':['sh','-c',script]},
            {'name':'sidecar','image':IMAGE,'command':['sh','-c','echo application-sidecar; sleep 3600']}]}})
    eventually(lambda:c['admin'].get(c['server']+'/api/v1/namespaces/default/pods/'+name,timeout=15).json()['status']['phase']=='Running',timeout=300)
    return pod


def emit(c, text, stream='stdout', name='application'):
    script = 'printf "%s\\n" '+shlex.quote(text)+' > /proc/1/fd/'+('2' if stream=='stderr' else '1')
    docker('exec',c['node'],'/bin/kubectl','--kubeconfig','/etc/rancher/k3s/k3s.yaml','exec',name,'-c','main','--','sh','-c',script)


def matching(c, text):
    return [event for event in events(c['logs'],GROUP) if event['message'].strip()==text]


def queued(database, text):
    return records(database,"SELECT count(*) FROM native_log_deliveries WHERE log_group=? AND events LIKE ?",(GROUP,'%'+text+'%'))[0][0]


def test_default_pod_logs_identity_rollback_outages_restart_and_deletion(pods, services, emulator):
    c=pods;pod=application(c);database=c['database']
    expected = {'application-stdout':('main','stdout'),'application-stderr':('main','stderr'),
        'application-init':('init','stdout'),'application-sidecar':('sidecar','stdout')}
    for message,(container,stream) in expected.items():
        output=until(lambda:matching(c,message),timeout=60)
        assert len(output)==1 and output[0]['logStreamName']==f"default/application/{pod['metadata']['uid']}/{container}/0/{stream}"
    assert len(matching(c,'duplicate'))==2
    assert 'application-stdout' in cli(c['logs_endpoint'],'logs','tail',GROUP,'--since','1h')
    assert client(c['logs_endpoint'],'logs',account='111122223333').describe_log_groups()['logGroups']==[]
    assert client(c['logs_endpoint'],'logs',region='eu-west-1').describe_log_groups()['logGroups']==[]
    assert not records(database,"SELECT name FROM sqlite_master WHERE name='logs_groups'")

    execute(database,"CREATE TRIGGER fail_pod_stage BEFORE INSERT ON eks_pod_log_records WHEN CAST(NEW.message AS TEXT) LIKE '%source-rollback%' BEGIN SELECT RAISE(FAIL,'pod source rollback'); END")
    emit(c,'source-rollback')
    eventually(lambda:'pod source rollback' in database.with_name('server.log').read_text())
    assert not matching(c,'source-rollback') and not queued(database,'source-rollback')
    execute(database,'DROP TRIGGER fail_pod_stage')
    until(lambda:matching(c,'source-rollback'),timeout=60)
    assert len(matching(c,'source-rollback'))==1

    execute(database,"CREATE TRIGGER fail_pod_queue BEFORE INSERT ON native_log_deliveries WHEN NEW.log_group='/aws/containerinsights/app/application' AND NEW.events LIKE '%queue-rollback%' BEGIN SELECT RAISE(FAIL,'pod enqueue rollback'); END")
    emit(c,'queue-rollback')
    until(lambda:records(database,"SELECT count(*) FROM eks_pod_log_records WHERE CAST(message AS TEXT) LIKE '%queue-rollback%'")[0][0]>0)
    assert not matching(c,'queue-rollback')
    c['process'].kill();c['process'].wait(timeout=15)
    execute(database,'DROP TRIGGER fail_pod_queue')
    c['process'],_,_=start(emulator)
    eventually(lambda:c['admin'].get(c['server']+'/readyz',timeout=10).status_code==200)
    until(lambda:matching(c,'queue-rollback'),timeout=60)
    assert len(matching(c,'queue-rollback'))==1
    assert c['admin'].get(c['server']+'/api/v1/namespaces/default/pods/application',timeout=15).json()['metadata']['uid']==pod['metadata']['uid']
    assert len(matching(c,'duplicate'))==2

    # Deleting an automatic destination recreates it for the next captured event.
    c['logs'].delete_log_group(logGroupName=GROUP)
    emit(c,'recreated-application-group')
    until(lambda:matching(c,'recreated-application-group'),timeout=60)
    c['target'].kill();c['target'].wait(timeout=15)
    emit(c,'durable-without-logs')
    until(lambda:queued(database,'durable-without-logs'),timeout=60)
    c['admin'].delete(c['server']+'/api/v1/namespaces/default/pods/application',timeout=15).raise_for_status()
    eventually(lambda:c['admin'].get(c['server']+'/api/v1/namespaces/default/pods/application',timeout=15).status_code==404)
    c['process'].kill();c['process'].wait(timeout=15);c['process'],_,_=start(emulator)
    eventually(lambda:c['admin'].get(c['server']+'/readyz',timeout=10).status_code==200)
    services('logs')
    until(lambda:matching(c,'durable-without-logs'),timeout=90)
    assert len(matching(c,'durable-without-logs'))==1
    eventually(lambda:records(database,'SELECT count(*) FROM eks_pod_log_files WHERE container LIKE ?',('default/application/'+pod['metadata']['uid']+'/%',))[0][0]==0,timeout=60)
    c['api'].delete_cluster(name='app');wait(c['api'],'DELETED')
    assert records(database,'SELECT count(*) FROM eks_pod_log_files')==[(0,)]
    assert records(database,'SELECT count(*) FROM eks_pod_log_records')==[(0,)]
    assert records(database,'SELECT count(*) FROM eks_pod_log_pending')==[(0,)]
    assert matching(c,'durable-without-logs')


def test_stopped_node_is_retained_until_pod_checkpoint_recovers(pods, emulator, services, tmp_path):
    from test_eks_discovered_logs import find, containers
    c=pods;application(c);database=c['database']
    until(lambda:matching(c,'application-stdout'),timeout=60)
    c['target'].kill();c['target'].wait(timeout=15)
    execute(database,"CREATE TRIGGER fail_pod_final BEFORE UPDATE ON eks_pod_log_files BEGIN SELECT RAISE(FAIL,'pod final checkpoint'); END")
    emit(c,'pod-before-final-checkpoint')
    c['api'].delete_cluster(name='app')
    eventually(lambda:find(c['owner'])['State']['Running'] is False)
    assert c['api'].describe_cluster(name='app')['cluster']['status']=='DELETING'
    assert records(database,'SELECT count(*) FROM eks_pod_log_files')[0][0]>0
    c['process'].kill();c['process'].wait(timeout=15);execute(database,'DROP TRIGGER fail_pod_final')
    full=os.environ['AWS_MOCK_EKS_FULL_BINARY']
    process,_,_=emulator('--endpoint',c['endpoint'],executable=full)
    eventually(lambda:'Restore the EKS log destination' in database.with_name('server.log').read_text())
    assert not find(c['owner'])['State']['Running']
    assert client(c['endpoint'],'logs').describe_log_groups()['logGroups']==[]
    process.kill();process.wait(timeout=15)
    emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=full)
    wait(c['api'],'DELETED')
    assert not containers(c['owner']) and queued(database,'pod-before-final-checkpoint')
    for table in ['eks_pod_log_files','eks_pod_log_records','eks_pod_log_pending']:
        assert records(database,'SELECT count(*) FROM '+table)==[(0,)]
    services('logs');until(lambda:matching(c,'pod-before-final-checkpoint'),timeout=90)
    assert len(matching(c,'pod-before-final-checkpoint'))==1
    assert client(c['endpoint'],'logs').describe_log_groups()['logGroups']==[]


@pytest.fixture
def legacy_runtime(monkeypatch, request):
    monkeypatch.setenv('AWS_MOCK_EKS_BINARY', os.environ['AWS_MOCK_EKS_POD_LOGS_BASELINE_BINARY'])
    return request.getfixturevalue('runtime')


def test_existing_cluster_backfills_pod_logs_and_keeps_local_owner(legacy_runtime, emulator, services, tmp_path):
    process,endpoint,database,owner=legacy_runtime
    api=client(endpoint);api.create_cluster(**network(endpoint));wait(api,'ACTIVE',timeout=600)
    admin,server=kubernetes(endpoint,tmp_path)
    node=next(n for n in docker('ps','--filter','label=aws-emulated.eks.owner='+owner,'--format','{{.Names}}').split() if not n.endswith('-forward'))
    c=dict(admin=admin,server=server,node=node,logs=client(endpoint,'logs'))
    pod=application(c)
    script='awk \'BEGIN {printf "unicode:"; for(i=0;i<20000;i++)printf "😀"; printf "\\n"}\' > /proc/1/fd/1'
    docker('exec',node,'/bin/kubectl','--kubeconfig','/etc/rancher/k3s/k3s.yaml','exec','application','-c','main','--','sh','-c',script)
    assert not records(database,"SELECT name FROM sqlite_master WHERE name='eks_pod_log_files'")
    assert not c['logs'].describe_log_groups(logGroupNamePrefix=GROUP)['logGroups']
    _,le,_=services('logs');services.endpoints['eks']=endpoint;publish(tmp_path,services.endpoints)
    process.kill();process.wait(timeout=15)
    process,_,_=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ['AWS_MOCK_EKS_FULL_BINARY'])
    until(lambda:matching(c,'application-stdout'),timeout=60)
    until(lambda:matching(c,'unicode:'+'😀'*20000),timeout=60)
    assert len(matching(c,'duplicate'))==2
    eventually(lambda:admin.get(server+'/readyz',timeout=10).status_code==200)
    assert admin.get(server+'/api/v1/namespaces/default/pods/application',timeout=15).json()['metadata']['uid']==pod['metadata']['uid']
    assert records(database,"SELECT json_extract(internal,'$.logOwner') FROM eks_clusters")==[('local',)]
    assert client(le,'logs').describe_log_groups()['logGroups']==[]
    process.kill();process.wait(timeout=15)
    emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ['AWS_MOCK_EKS_FULL_BINARY'])
    eventually(lambda:admin.get(server+'/readyz',timeout=10).status_code==200)
    emit(c,'local-owner-after-restart')
    until(lambda:matching(c,'local-owner-after-restart'),timeout=60)
    assert len(matching(c,'duplicate'))==2 and len(matching(c,'unicode:'+'😀'*20000))==1
    api.delete_cluster(name='app');wait(api,'DELETED')
    assert matching(c,'local-owner-after-restart') and not client(le,'logs').describe_log_groups()['logGroups']


def test_restarted_and_ephemeral_containers_keep_distinct_streams(pods):
    c=pods
    pod=create(c['admin'],c['server'],{'apiVersion':'v1','kind':'Pod','metadata':{'name':'restarts'},'spec':{
        'restartPolicy':'Always','terminationGracePeriodSeconds':1,
        'volumes':[{'name':'state','emptyDir':{}}],
        'containers':[{'name':'main','image':IMAGE,'volumeMounts':[{'name':'state','mountPath':'/state'}],
            'command':['sh','-c','if [ ! -e /state/started ]; then touch /state/started; echo first-run; exit 0; fi; echo second-run; sleep 3600']}]}})
    path=c['server']+'/api/v1/namespaces/default/pods/restarts'
    def restarted():
        status=c['admin'].get(path,timeout=15).json()['status']
        return status.get('phase')=='Running' and any(s['restartCount']==1 and 'running' in s['state'] for s in status.get('containerStatuses',[]))
    eventually(restarted,timeout=180)
    prefix='default/restarts/'+pod['metadata']['uid']+'/'
    for message,restart in [('first-run',0),('second-run',1)]:
        output=until(lambda:matching(c,message),timeout=60)
        assert len(output)==1 and output[0]['logStreamName']==prefix+f'main/{restart}/stdout'
    response=c['admin'].patch(path+'/ephemeralcontainers',headers={'Content-Type':'application/strategic-merge-patch+json'},
        json={'spec':{'ephemeralContainers':[{'name':'debug','image':IMAGE,'command':['sh','-c','echo ephemeral-output; echo ephemeral-error >&2']}]}},timeout=20)
    response.raise_for_status()
    for message,stream in [('ephemeral-output','stdout'),('ephemeral-error','stderr')]:
        output=until(lambda:matching(c,message),timeout=90)
        assert len(output)==1 and output[0]['logStreamName']==prefix+'debug/0/'+stream
    c['api'].delete_cluster(name='app');wait(c['api'],'DELETED')
    assert len(matching(c,'first-run'))==1 and len(matching(c,'second-run'))==1
