"""Native EKS server/worker output survives independent Logs outages and cleanup."""
import json
import os
import subprocess

import pytest

from test_discovered_logs import services, events, pending, until
from test_eks import runtime, start, client, docker, wait
from test_eks_discovered_roles import independent
from test_eks_nodegroups import group_wait, eventually, setup, nodes
from test_logs_cli import cli
from test_scheduler import records, execute
from test_service_discovery import publish


def emit(container, message):
    result=subprocess.run([os.environ.get('AWS_MOCK_DOCKER','docker'),'exec','-i',container,'sh','-c','cat > /proc/1/fd/1'],input=message+'\n',text=True,capture_output=True,timeout=20)
    assert result.returncode==0,result.stderr


def containers(owner):
    names=docker('ps','-aq','--filter','label=aws-emulated.eks.owner='+owner).split()
    return json.loads(docker('inspect',*names)) if names else []


def find(owner, worker=False):
    return next(c for c in containers(owner) if bool(c['Config']['Labels'].get('aws-emulated.eks.node'))==worker and not c['Name'].endswith('-forward'))


def test_native_output_faults_outage_deletion_and_remote_binding(runtime,emulator,services,tmp_path):
    target,le,ld=services('logs');logs=client(le,'logs')
    process,endpoint,database,iam,ie,idb,api,admin,server,request=independent(runtime,emulator,services,tmp_path)
    owner=runtime[3]
    api.create_nodegroup(**request);group_wait(api)
    server_container=find(owner);worker=find(owner,True)
    group='/aws/eks/app/cluster';workers='/aws/eks/app/nodegroup/workers'
    until(lambda:events(logs,group));until(lambda:events(logs,workers))
    assert not records(database,"SELECT name FROM sqlite_master WHERE name='logs_groups'")
    assert client(le,'logs',account='111122223333').describe_log_groups()['logGroups']==[]
    assert client(le,'logs',region='eu-west-1').describe_log_groups()['logGroups']==[]
    secret=records(database,"SELECT json_extract(internal,'$.authSecret') FROM eks_clusters")[0][0]
    emit(server_container['Id'],'eks-private-callback='+secret)
    until(lambda:any('eks-private-callback=[REDACTED]' in e['message'] for e in events(logs,group)))
    assert secret not in json.dumps(events(logs,group))
    emit(worker['Id'],'eks-worker-cli-output')
    until(lambda:any('eks-worker-cli-output' in e['message'] for e in events(logs,workers)))
    assert 'eks-worker-cli-output' in cli(le,'logs','tail',workers,'--since','1h')
    logs.delete_log_group(logGroupName=workers);emit(worker['Id'],'eks-recreated-worker-group')
    until(lambda:any('eks-recreated-worker-group' in e['message'] for e in events(logs,workers)))
    target.kill();target.wait(timeout=15)
    execute(database,"CREATE TRIGGER fail_capture BEFORE UPDATE OF cursors ON eks_log_sources BEGIN SELECT RAISE(FAIL,'capture checkpoint'); END")
    emit(server_container['Id'],'eks-source-rollback-server');emit(worker['Id'],'eks-source-rollback-worker')
    eventually(lambda:'EKS runtime log capture will retry' in database.with_name('server.log').read_text())
    assert records(database,"SELECT count(*) FROM native_log_deliveries WHERE events LIKE '%eks-source-rollback%'")==[(0,)]
    process.kill();process.wait(timeout=15);execute(database,'DROP TRIGGER fail_capture')
    process,_,_=start(emulator,'--service-endpoints',str(tmp_path/'endpoints.json'))
    eventually(lambda:records(database,"SELECT count(*) FROM native_log_deliveries WHERE events LIKE '%eks-source-rollback%'")[0][0]>=2)
    assert find(owner)['Id']==server_container['Id'] and find(owner,True)['Id']==worker['Id']
    emit(worker['Id'],'eks-worker-before-removal')
    api.delete_nodegroup(clusterName='app',nodegroupName='workers');group_wait(api,status='DELETED')
    assert all(not c['Config']['Labels'].get('aws-emulated.eks.node') for c in containers(owner))
    execute(database,"CREATE TRIGGER fail_final BEFORE UPDATE OF cursors ON eks_log_sources BEGIN SELECT RAISE(FAIL,'final checkpoint'); END")
    emit(server_container['Id'],'eks-server-before-removal')
    api.delete_cluster(name='app')
    eventually(lambda:find(owner)['State']['Running'] is False)
    assert api.describe_cluster(name='app')['cluster']['status']=='DELETING'
    assert records(database,'SELECT count(*) FROM eks_log_sources')==[(1,)]
    process.kill();process.wait(timeout=15);execute(database,'DROP TRIGGER fail_final')
    full=os.environ['AWS_MOCK_EKS_FULL_BINARY']
    process,_,_=emulator('--endpoint',endpoint,executable=full)
    eventually(lambda:'Restore the EKS log destination' in database.with_name('server.log').read_text())
    assert find(owner)['Id']==server_container['Id']
    assert client(endpoint,'logs').describe_log_groups()['logGroups']==[]
    process.kill();process.wait(timeout=15)
    process,_,_=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=full)
    wait(api,'DELETED');assert not containers(owner)
    assert records(database,'SELECT count(*) FROM eks_log_sources')==[(0,)]
    assert pending(database)>0
    services('logs');until(lambda:pending(database)==0,timeout=90)
    for destination,markers in [(group,['eks-source-rollback-server','eks-server-before-removal']),(workers,['eks-source-rollback-worker','eks-worker-before-removal'])]:
        output=events(logs,destination)
        for marker in markers:assert sum(marker in e['message'] for e in output)==1
    assert client(endpoint,'logs').describe_log_groups()['logGroups']==[]


def test_old_workers_keep_identity_and_local_log_ownership(runtime,emulator,services,tmp_path):
    process,endpoint,database,owner=runtime
    old=os.environ['AWS_MOCK_EKS_OLD_BINARY'];full=os.environ['AWS_MOCK_EKS_FULL_BINARY']
    process.kill();process.wait(timeout=15);process,_,_=emulator(executable=old)
    api,admin,server,request=setup(endpoint,tmp_path)
    api.create_nodegroup(**request);group_wait(api)
    native=find(owner);worker=find(owner,True);uid=nodes(admin,server,'workers')[0]['metadata']['uid']
    emit(native['Id'],'eks-before-logging-upgrade')
    process.kill();process.wait(timeout=15);process,_,_=emulator(executable=full)
    local=client(endpoint,'logs');group='/aws/eks/app/cluster'
    until(lambda:any('eks-before-logging-upgrade' in e['message'] for e in events(local,group)))
    assert eventually(lambda:nodes(admin,server,'workers'))[0]['metadata']['uid']==uid
    assert find(owner)['Id']==native['Id'] and find(owner,True)['Id']==worker['Id']
    _,le,_=services('logs')
    process.kill();process.wait(timeout=15)
    process,_,_=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=full)
    emit(native['Id'],'eks-local-after-discovery')
    until(lambda:any('eks-local-after-discovery' in e['message'] for e in events(local,group)))
    assert sum('eks-before-logging-upgrade' in e['message'] for e in events(local,group))==1
    assert client(le,'logs').describe_log_groups()['logGroups']==[]
    assert records(database,"SELECT json_extract(internal,'$.logOwner') FROM eks_clusters")==[('local',)]
    api.delete_nodegroup(clusterName='app',nodegroupName='workers');group_wait(api,status='DELETED')
    api.delete_cluster(name='app');wait(api,'DELETED')
    assert events(local,group)


@pytest.mark.parametrize('version',['6.74.0','5.100.0'])
@pytest.mark.parametrize('control_logs',[False,True],ids=['runtime','control'])
def test_terraform_workers_with_independent_logs(runtime,emulator,services,tmp_path,version,control_logs):
    from test_terraform_eks_nodegroups import lifecycle
    process,endpoint,database,owner=runtime
    ec2,ee,_=services('ec2');scaling,se,_=services('autoscaling');iam,ie,_=services('iam');sts,te,_=services('sts');logs,le,_=services('logs')
    services.endpoints['eks']=endpoint;publish(tmp_path,services.endpoints)
    process.kill();process.wait(timeout=15)
    process,_,_=start(emulator,'--service-endpoints',str(tmp_path/'endpoints.json'))
    def restart(service,process):
        process.kill();process.wait(timeout=15);services(service)
    lifecycle((process,endpoint,database,owner),emulator,tmp_path,version,se,lambda:restart('autoscaling',scaling),ee,lambda:restart('ec2',ec2),ie,te,lambda:restart('iam',iam),lambda:restart('sts',sts),le,lambda:restart('logs',logs),control_logs=control_logs)
    assert not records(database,"SELECT name FROM sqlite_master WHERE name IN ('logs_groups','iam_resources','ec2_resources','autoscaling_groups','local_credentials')")
    assert records(database,'SELECT count(*) FROM eks_log_sources')==[(0,)]
    until(lambda:pending(database)==0)
