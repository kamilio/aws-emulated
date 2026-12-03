"""Managed Kubernetes capacity and membership belong to independent Auto Scaling."""
import json
import os
import sqlite3
import threading
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import requests
from botocore.exceptions import ClientError

import boto3
import pytest
from botocore.config import Config

from test_discovered_logs import services, until
from test_eks import runtime, start, client, wait, rejects
from test_eks_compute import lifecycle
from test_eks_nodegroups import setup, group_wait, nodes
from test_scheduler import records, execute
from test_service_discovery import publish


def scaling_client(endpoint):
    return boto3.client('autoscaling',endpoint_url=endpoint,region_name='us-east-1',aws_access_key_id='000000000000',aws_secret_access_key='test',config=Config(retries={'mode':'standard','total_max_attempts':20}))


def test_native_managed_workers_with_independent_scaling(runtime,emulator,services,tmp_path):
    process,endpoint,database,owner=runtime
    _,scaling_endpoint,scaling_db=services('autoscaling')
    services.endpoints.update(dict.fromkeys(['ec2','eks','iam'],endpoint));publish(tmp_path,services.endpoints)
    process.kill();process.wait(timeout=15)
    process,_,_=start(emulator,'--service-endpoints',str(tmp_path/'endpoints.json'))
    iam=client(endpoint,'iam')
    lifecycle((process,endpoint,database,owner),emulator,tmp_path,scaling_client(scaling_endpoint),iam=iam)
    from test_rds_discovered_network import count
    from test_iam_service_linked import delete
    until(lambda:count(scaling_db,'autoscaling_roles')==0)
    assert delete(iam,'AWSServiceRoleForAutoScaling')[1]['Status']=='SUCCEEDED'
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='autoscaling_groups'").fetchall()
        assert db.execute('SELECT count(*) FROM eks_scaling_tasks').fetchone()[0]==0
    with sqlite3.connect(scaling_db) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('eks_nodegroups','ec2_resources')").fetchall()
        assert db.execute('SELECT released FROM autoscaling_eks_owners').fetchall()==[(1,)]
        assert db.execute('SELECT finished FROM autoscaling_eks_requests').fetchall()==[(1,)]


def independent(runtime,emulator,services,tmp_path):
    process,endpoint,database,_=runtime
    owner,se,sd=services('autoscaling')
    services.endpoints.update(dict.fromkeys(['ec2','eks','iam'],endpoint));publish(tmp_path,services.endpoints)
    process.kill();process.wait(timeout=15)
    process,_,_=start(emulator,'--service-endpoints',str(tmp_path/'endpoints.json'))
    api,_,_,request=setup(endpoint,tmp_path)
    request['scalingConfig']['desiredSize']=0
    return process,endpoint,database,owner,se,sd,api,request


@pytest.mark.parametrize('checkpoint',['owner','source'])
def test_committed_updates_recover_after_crash_outage_and_module_upgrade(runtime,emulator,services,tmp_path,checkpoint):
    full=os.environ.get('AWS_MOCK_EKS_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_EKS_FULL_BINARY to verify adding the Auto Scaling module')
    process,endpoint,database,owner,se,sd,api,request=independent(runtime,emulator,services,tmp_path)
    api.create_nodegroup(**request);group=group_wait(api)
    name=group['resources']['autoScalingGroups'][0]['name'];asg=scaling_client(se)
    def current():return asg.describe_auto_scaling_groups(AutoScalingGroupNames=[name])['AutoScalingGroups'][0]
    if checkpoint=='owner':
        target=sd
        statement="CREATE TRIGGER fail BEFORE UPDATE ON autoscaling_eks_requests WHEN NEW.finished=1 AND json_extract(NEW.response,'$[0].MaxSize')=2 BEGIN SELECT RAISE(FAIL,'owner commit failed'); END"
    else:
        target=database
        statement="CREATE TRIGGER fail BEFORE DELETE ON eks_scaling_tasks WHEN json_extract(OLD.result,'$.group.MaxSize')=2 BEGIN SELECT RAISE(FAIL,'source acknowledgement failed'); END"
    execute(target,statement)
    update=dict(clusterName='app',nodegroupName='workers',scalingConfig={'maxSize':2},clientRequestToken='durable-change')
    with pytest.raises(ClientError):api.update_nodegroup_config(**update)
    pending=records(database,'SELECT token,result FROM eks_scaling_tasks')
    assert len(pending)==1 and json.loads(pending[0][1])['group']['MaxSize']==2
    assert current()['MaxSize']==(3 if checkpoint=='owner' else 2)
    owner.kill();owner.wait(timeout=15)
    replay=api.update_nodegroup_config(**update)['update']
    assert len(api.list_updates(name='app',nodegroupName='workers')['updateIds'])==1
    process.kill();process.wait(timeout=15)
    # Adding a local ASG catalog must not steal a remotely owned group or discard its task.
    process,_,_=emulator('--endpoint',endpoint,executable=full)
    assert client(endpoint,'autoscaling').describe_auto_scaling_groups()['AutoScalingGroups']==[]
    assert api.update_nodegroup_config(**update)['update']['id']==replay['id']
    with pytest.raises(ClientError):api.update_nodegroup_config(**dict(update,clientRequestToken='new-change',scalingConfig={'maxSize':1}))
    assert records(database,'SELECT token,result FROM eks_scaling_tasks')==pending
    execute(target,'DROP TRIGGER fail')
    owner,_,_=services('autoscaling')
    assert records(database,'SELECT token,result FROM eks_scaling_tasks')==pending
    process.kill();process.wait(timeout=15)
    process,_,_=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=full)
    until(lambda:not records(database,'SELECT token FROM eks_scaling_tasks'))
    assert group_wait(api)['scalingConfig']['maxSize']==2 and current()['MaxSize']==2
    assert client(endpoint,'autoscaling').describe_auto_scaling_groups()['AutoScalingGroups']==[]
    assert api.describe_update(name='app',nodegroupName='workers',updateId=replay['id'])['update']['status']=='Successful'
    api.delete_nodegroup(clusterName='app',nodegroupName='workers');group_wait(api,status='DELETED')
    assert asg.describe_auto_scaling_groups()['AutoScalingGroups']==[]
    api.delete_cluster(name='app');wait(api,'DELETED')


@contextmanager
def delayed_scaling(services,tmp_path,endpoint,action):
    accepted,release=threading.Event(),threading.Event()
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_POST(self):
            body=self.rfile.read(int(self.headers['content-length']))
            response=requests.post(endpoint,data=body,headers={k:v for k,v in self.headers.items() if k.lower()!='host'},timeout=10)
            if self.headers.get('x-amz-target','').endswith('.'+action) and not accepted.is_set():
                accepted.set();release.wait(20)
            try:
                self.send_response(response.status_code);self.send_header('content-length',str(len(response.content)));self.end_headers();self.wfile.write(response.content)
            except (BrokenPipeError,ConnectionResetError):pass
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    publish(tmp_path,dict(services.endpoints,autoscaling=f'http://127.0.0.1:{server.server_port}'))
    try:yield accepted,release
    finally:
        release.set();server.shutdown();server.server_close();thread.join(timeout=5)
        publish(tmp_path,services.endpoints)


@pytest.mark.parametrize('action',['ReserveEksScaling','FinishEksScaling'])
def test_lost_owner_reply_recovers_without_duplicate_groups(runtime,emulator,services,tmp_path,action):
    process,endpoint,database,owner,se,sd,api,request=independent(runtime,emulator,services,tmp_path)
    with delayed_scaling(services,tmp_path,se,action) as (accepted,release):
        api.create_nodegroup(**request)
        assert accepted.wait(15)
        assert len(records(database,'SELECT token FROM eks_scaling_tasks'))==1
        assert len(scaling_client(se).describe_auto_scaling_groups()['AutoScalingGroups'])==1
        # Public reads and unrelated source writes cannot be blocked by remote I/O.
        group=api.describe_nodegroup(clusterName='app',nodegroupName='workers')['nodegroup']
        api.tag_resource(resourceArn=group['nodegroupArn'],tags={'during-handoff':'preserved'})
        process.kill();process.wait(timeout=15);release.set()
    process,_,_=start(emulator)
    assert group_wait(api)['tags']=={'during-handoff':'preserved'}
    until(lambda:not records(database,'SELECT token FROM eks_scaling_tasks'))
    assert len(scaling_client(se).describe_auto_scaling_groups()['AutoScalingGroups'])==1
    assert records(sd,'SELECT count(*) FROM autoscaling_eks_requests')==[(1,)]
    api.delete_nodegroup(clusterName='app',nodegroupName='workers');group_wait(api,status='DELETED')
    api.delete_cluster(name='app');wait(api,'DELETED')


@pytest.mark.parametrize('version',['6.74.0','5.100.0'])
def test_terraform_managed_workers_with_independent_scaling(runtime,emulator,services,tmp_path,version):
    from test_terraform_eks_nodegroups import lifecycle as terraform_lifecycle
    process,endpoint,database,owner=runtime
    scaling,se,sd=services('autoscaling')
    services.endpoints.update(dict.fromkeys(['ec2','eks','iam','sts'],endpoint));publish(tmp_path,services.endpoints)
    process.kill();process.wait(timeout=15)
    process,_,_=start(emulator,'--service-endpoints',str(tmp_path/'endpoints.json'))
    def restart_scaling():
        scaling.kill();scaling.wait(timeout=15);services('autoscaling')
    terraform_lifecycle((process,endpoint,database,owner),emulator,tmp_path,version,se,restart_scaling)
    assert not records(database,"SELECT name FROM sqlite_master WHERE name='autoscaling_groups'")
    assert not records(database,'SELECT token FROM eks_scaling_tasks')
    assert records(sd,'SELECT released FROM autoscaling_eks_owners')==[(1,)]


def test_existing_combined_workers_keep_local_scaling_after_upgrade(runtime,emulator,services,tmp_path):
    old=os.environ.get('AWS_MOCK_EKS_OLD_BINARY');full=os.environ.get('AWS_MOCK_EKS_FULL_BINARY')
    if not old or not full:pytest.skip('Set old and current full EKS binaries for the ownership upgrade test')
    process,endpoint,database,_=runtime
    process.kill();process.wait(timeout=15)
    process,_,_=emulator(executable=old)
    api,admin,server,request=setup(endpoint,tmp_path)
    api.create_nodegroup(**request);group=group_wait(api)
    name=group['resources']['autoScalingGroups'][0]['name']
    local=scaling_client(endpoint)
    original=local.describe_auto_scaling_groups(AutoScalingGroupNames=[name])['AutoScalingGroups'][0]
    native=nodes(admin,server,'workers')[0]
    iid=original['Instances'][0]['InstanceId']
    ec2=client(endpoint,'ec2')
    instance=ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]
    _,se,_=services('autoscaling');_,ee,_=services('ec2');_,ie,idb=services('iam')
    local_role=client(endpoint,'iam').get_role(RoleName='workers')['Role']['RoleId']
    services.endpoints.update(dict.fromkeys(['eks','sts'],endpoint));publish(tmp_path,services.endpoints)
    process.kill();process.wait(timeout=15)
    process,_,_=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=full)
    api.update_nodegroup_config(clusterName='app',nodegroupName='workers',scalingConfig={'maxSize':2})
    assert group_wait(api)['scalingConfig']['maxSize']==2
    current=local.describe_auto_scaling_groups(AutoScalingGroupNames=[name])['AutoScalingGroups'][0]
    assert current['AutoScalingGroupARN']==original['AutoScalingGroupARN'] and current['MaxSize']==2
    assert current['LaunchTemplate']==original['LaunchTemplate']
    assert [i['InstanceId'] for i in current['Instances']]==[iid]
    assert nodes(admin,server,'workers')[0]['metadata']['uid']==native['metadata']['uid']
    current_instance=ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]
    for field in ['ImageId','NetworkInterfaces','BlockDeviceMappings']:
        assert current_instance[field]==instance[field]
    assert client(ee,'ec2').describe_instances()['Reservations']==[]
    assert scaling_client(se).describe_auto_scaling_groups()['AutoScalingGroups']==[]
    assert not records(database,'SELECT token FROM eks_scaling_tasks')
    assert not records(database,'SELECT id FROM eks_compute_owners')
    assert not records(database,'SELECT id FROM eks_role_owners')
    assert records(database,"SELECT json_extract(internal,'$.roleOwner') FROM eks_nodegroups")==[(None,)]
    assert client(endpoint,'iam').get_role(RoleName='workers')['Role']['RoleId']==local_role
    rejects(client(endpoint,'iam').delete_role,'DeleteConflict',RoleName='workers')
    assert client(ie,'iam').list_roles()['Roles']==[]
    assert records(idb,'SELECT count(*) FROM iam_eks_node_roles')==[(0,)]
    assert records(database,"SELECT json_extract(internal,'$.computeOwner') FROM eks_nodegroups")==[(None,)]
    assert records(database,"SELECT json_extract(internal,'$.scalingOwner') FROM eks_nodegroups")==[(None,)]
    api.delete_nodegroup(clusterName='app',nodegroupName='workers');group_wait(api,status='DELETED')
    api.delete_cluster(name='app');wait(api,'DELETED')
