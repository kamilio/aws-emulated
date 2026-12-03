"""Worker roles remain owned by IAM across EKS failures and module upgrades."""
import os
import json
from concurrent.futures import ThreadPoolExecutor

import pytest
from test_discovered_logs import services
from test_eks import client, rejects, runtime, start, wait
from test_eks_nodegroups import setup, group_wait, eventually, nodes, pod, pod_wait
from test_eks_discovered_network import delayed_ec2
from test_scheduler import records, execute
from test_service_discovery import publish


def independent(runtime,emulator,services,tmp_path):
    process,endpoint,database,owner=runtime
    _,ee,ed=services('ec2');services('autoscaling');iam,ie,idb=services('iam')
    services.endpoints['eks']=endpoint;publish(tmp_path,services.endpoints)
    process.kill();process.wait(timeout=15)
    process,_,_=start(emulator,'--service-endpoints',str(tmp_path/'endpoints.json'))
    api,admin,server,request=setup(endpoint,tmp_path,ee,ie)
    return process,endpoint,database,iam,ie,idb,api,admin,server,request


def test_worker_role_ownership_survives_outages_checkpoints_and_module_upgrade(runtime,emulator,services,tmp_path):
    process,endpoint,database,iam,ie,idb,api,admin,server,request=independent(runtime,emulator,services,tmp_path)
    identity=client(ie,'iam')
    for target,statement in [
        (database,"CREATE TRIGGER fail BEFORE INSERT ON eks_role_owners BEGIN SELECT RAISE(FAIL,'source role intent'); END"),
        (idb,"CREATE TRIGGER fail BEFORE INSERT ON iam_eks_node_roles WHEN NEW.released=0 BEGIN SELECT RAISE(FAIL,'role acquisition'); END"),
        (database,"CREATE TRIGGER fail BEFORE INSERT ON eks_compute_owners BEGIN SELECT RAISE(FAIL,'compute intent'); END"),
        (database,"CREATE TRIGGER fail BEFORE INSERT ON eks_nodegroups BEGIN SELECT RAISE(FAIL,'node group acknowledgement'); END"),
    ]:
        execute(target,statement)
        rejects(api.create_nodegroup,'InternalError',**request)
        assert api.list_nodegroups(clusterName='app')['nodegroups']==[]
        assert records(database,'SELECT count(*) FROM eks_role_owners')==[(0,)]
        assert records(idb,'SELECT count(*) FROM iam_eks_node_roles WHERE released=0')==[(0,)]
        execute(target,'DROP TRIGGER fail')
    rejects(api.create_nodegroup,**dict(request,nodeRole=request['nodeRole'].replace('/eks/','/wrong/')))
    rejects(api.create_nodegroup,**dict(request,nodeRole=request['nodeRole'].replace('000000000000','111122223333')))
    request['clientRequestToken']='role-owner'
    admitted=api.create_nodegroup(**request)['nodegroup'];group_wait(api)
    role_id=identity.get_role(RoleName='workers')['Role']['RoleId']
    assert records(database,"SELECT json_extract(internal,'$.roleId') FROM eks_nodegroups")==[(role_id,)]
    assert not records(database,"SELECT name FROM sqlite_master WHERE name IN ('iam_resources','ec2_resources','autoscaling_groups','local_credentials')")
    rejects(identity.delete_role,'DeleteConflict',RoleName='workers')
    pod(admin,server,'role-worker','workers','echo role-worker-ready; sleep 86400',restart='Always')
    uid=pod_wait(admin,server,'role-worker')['metadata']['uid'];worker=nodes(admin,server,'workers')[0]
    iam.kill();iam.wait(timeout=15)
    rejects(api.create_nodegroup,'InternalError',**dict(request,nodegroupName='unavailable',clientRequestToken='unavailable'))
    assert api.list_nodegroups(clusterName='app')['nodegroups']==['workers']
    assert records(database,'SELECT count(*) FROM eks_role_owners')==[(2,)]
    assert api.create_nodegroup(**request)['nodegroup']['nodegroupArn']==admitted['nodegroupArn']
    api.update_nodegroup_config(clusterName='app',nodegroupName='workers',labels={'addOrUpdateLabels':{'iam-outage':'survived'}});group_wait(api)
    assert pod_wait(admin,server,'role-worker')['metadata']['uid']==uid
    full=os.environ['AWS_MOCK_EKS_FULL_BINARY']
    process.kill();process.wait(timeout=15)
    process,_,_=emulator('--endpoint',endpoint,executable=full)
    assert api.create_nodegroup(**request)['nodegroup']['nodegroupArn']==admitted['nodegroupArn']
    assert client(endpoint,'iam').list_roles()['Roles']==[]
    assert eventually(lambda:nodes(admin,server,'workers'))[0]['metadata']['uid']==worker['metadata']['uid']
    iam,_,_=services('iam');rejects(identity.delete_role,'DeleteConflict',RoleName='workers')
    local=client(endpoint,'iam')
    remote_role=identity.get_role(RoleName='workers')['Role']
    shadow=local.create_role(RoleName='workers',Path='/eks/',AssumeRolePolicyDocument=json.dumps(remote_role['AssumeRolePolicyDocument']))['Role']
    assert shadow['Arn']==remote_role['Arn'] and shadow['RoleId']!=remote_role['RoleId']
    local.delete_role(RoleName='workers')
    rejects(identity.delete_role,'DeleteConflict',RoleName='workers')
    # The saved remote binding wins even after IAM is compiled into the source.
    process.kill();process.wait(timeout=15)
    process,_,_=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=full)
    eventually(lambda:records(database,'SELECT count(*) FROM eks_role_owners')==[(1,)])
    second=dict(request,nodegroupName='empty',clientRequestToken='empty',scalingConfig={'minSize':0,'maxSize':1,'desiredSize':0})
    api.create_nodegroup(**second);group_wait(api,'empty')
    assert records(idb,'SELECT count(*) FROM iam_eks_node_roles WHERE released=0')==[(2,)]
    api.delete_nodegroup(clusterName='app',nodegroupName='empty');group_wait(api,'empty','DELETED')
    rejects(identity.delete_role,'DeleteConflict',RoleName='workers')
    # Failed owner release keeps the role protected after workers are gone.
    execute(idb,"CREATE TRIGGER fail BEFORE UPDATE OF released ON iam_eks_node_roles WHEN OLD.released=0 BEGIN SELECT RAISE(FAIL,'role release'); END")
    execute(database,"CREATE TRIGGER fail_ack BEFORE UPDATE OF internal ON eks_nodegroups WHEN json_extract(NEW.internal,'$.roleReleased')=1 BEGIN SELECT RAISE(FAIL,'role release acknowledgement'); END")
    execute(database,"CREATE TRIGGER fail_delete BEFORE DELETE ON eks_nodegroups BEGIN SELECT RAISE(FAIL,'source group deletion'); END")
    api.delete_nodegroup(clusterName='app',nodegroupName='workers')
    eventually(lambda:records(database,'SELECT count(*) FROM eks_nodegroup_nodes')==[(0,)] and 'EKS node role cleanup will retry' in database.with_name('server.log').read_text())
    rejects(identity.delete_role,'DeleteConflict',RoleName='workers')
    process.kill();process.wait(timeout=15)
    process,_,_=emulator('--endpoint',endpoint,executable=full)
    execute(idb,'DROP TRIGGER fail')
    assert records(idb,'SELECT count(*) FROM iam_eks_node_roles WHERE released=0')==[(1,)]
    process.kill();process.wait(timeout=15)
    process,_,_=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=full)
    eventually(lambda:records(idb,'SELECT count(*) FROM iam_eks_node_roles WHERE released=0')==[(0,)])
    assert records(database,'SELECT count(*) FROM eks_role_owners')==[(1,)]
    assert api.describe_nodegroup(clusterName='app',nodegroupName='workers')['nodegroup']['status']=='DELETING'
    identity.delete_role(RoleName='workers')
    execute(database,'DROP TRIGGER fail_ack')
    eventually(lambda:records(database,"SELECT json_extract(internal,'$.roleReleased') FROM eks_nodegroups")==[(1,)])
    assert records(database,'SELECT count(*) FROM eks_role_owners')==[(1,)]
    process.kill();process.wait(timeout=15);iam.kill();iam.wait(timeout=15);services('iam')
    process,_,_=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=full)
    execute(database,'DROP TRIGGER fail_delete');group_wait(api,status='DELETED')
    assert records(database,'SELECT count(*) FROM eks_role_owners')==[(0,)]
    api.delete_cluster(name='app');wait(api,'DELETED')


@pytest.mark.parametrize('action',['AcquireEksNodeRole','ReleaseEksNodeRole'])
def test_lost_role_replies_recover_after_source_crash(runtime,emulator,services,tmp_path,action):
    process,endpoint,database,iam,ie,idb,api,admin,server,request=independent(runtime,emulator,services,tmp_path)
    request['scalingConfig']['desiredSize']=0
    identity=client(ie,'iam')
    if action=='ReleaseEksNodeRole':api.create_nodegroup(**request);group_wait(api)
    with delayed_ec2(services,tmp_path,ie,action,service='iam') as (accepted,release):
        with ThreadPoolExecutor(max_workers=1) as pool:
            if action=='AcquireEksNodeRole':pending=pool.submit(api.create_nodegroup,**request)
            else:api.delete_nodegroup(clusterName='app',nodegroupName='workers')
            assert accepted.wait(20)
            if action=='AcquireEksNodeRole':rejects(identity.delete_role,'DeleteConflict',RoleName='workers')
            cluster=api.describe_cluster(name='app')['cluster']
            api.tag_resource(resourceArn=cluster['arn'],tags={'during-role-call':'preserved'})
            process.kill();process.wait(timeout=15);release.set()
            if action=='AcquireEksNodeRole':
                with pytest.raises(Exception):pending.result(timeout=10)
    process,_,_=start(emulator,'--endpoint',endpoint)
    assert records(database,'SELECT count(*) FROM eks_role_owners')==[(1,)]
    process.kill();process.wait(timeout=15)
    process,_,_=start(emulator,'--service-endpoints',str(tmp_path/'endpoints.json'))
    if action=='ReleaseEksNodeRole':group_wait(api,status='DELETED')
    eventually(lambda:records(database,'SELECT count(*) FROM eks_role_owners')==[(0,)])
    assert records(idb,'SELECT count(*) FROM iam_eks_node_roles WHERE released=0')==[(0,)]
    assert api.describe_cluster(name='app')['cluster']['tags']=={'during-role-call':'preserved'}
    identity.delete_role(RoleName='workers');api.delete_cluster(name='app');wait(api,'DELETED')


@pytest.mark.parametrize('version',['6.74.0','5.100.0'])
def test_terraform_workers_with_independent_iam(runtime,emulator,services,tmp_path,version):
    from test_terraform_eks_nodegroups import lifecycle
    process,endpoint,database,owner=runtime
    ec2,ee,_=services('ec2');scaling,se,_=services('autoscaling');iam,ie,idb=services('iam');sts,te,_=services('sts')
    services.endpoints['eks']=endpoint;publish(tmp_path,services.endpoints)
    process.kill();process.wait(timeout=15)
    process,_,_=start(emulator,'--service-endpoints',str(tmp_path/'endpoints.json'))
    def restart(service,process):
        process.kill();process.wait(timeout=15);services(service)
    lifecycle((process,endpoint,database,owner),emulator,tmp_path,version,se,lambda:restart('autoscaling',scaling),ee,lambda:restart('ec2',ec2),ie,te,lambda:restart('iam',iam),lambda:restart('sts',sts))
    assert not records(database,"SELECT name FROM sqlite_master WHERE name IN ('iam_resources','ec2_resources','autoscaling_groups','local_credentials')")
    assert records(database,'SELECT count(*) FROM eks_role_owners')==[(0,)]
    assert records(idb,'SELECT count(*) FROM iam_eks_node_roles WHERE released=0')==[(0,)]


def test_independent_role_with_local_compute_and_scaling(runtime,emulator,services,tmp_path):
    process,endpoint,database,owner=runtime
    mixed=os.environ['AWS_MOCK_EKS_LOCAL_COMPUTE_BINARY']
    iam,ie,idb=services('iam')
    services.endpoints.update(dict.fromkeys(['eks','ec2','autoscaling'],endpoint));publish(tmp_path,services.endpoints)
    process.kill();process.wait(timeout=15)
    process,_,_=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=mixed)
    api,admin,server,request=setup(endpoint,tmp_path,iam_endpoint=ie)
    admitted=api.create_nodegroup(**request)['nodegroup'];group_wait(api)
    owner=admitted['nodegroupArn'].rsplit('/',1)[-1]
    assert records(database,'SELECT id FROM eks_role_owners')==[(owner,)]
    assert records(idb,'SELECT owner FROM iam_eks_node_roles WHERE released=0')==[(owner,)]
    assert records(database,"SELECT json_extract(internal,'$.computeOwner'),json_extract(internal,'$.scalingOwner') FROM eks_nodegroups")==[(None,None)]
    worker=nodes(admin,server,'workers')[0]
    assert client(endpoint,'ec2').describe_instances()['Reservations']
    assert not records(database,"SELECT name FROM sqlite_master WHERE name='iam_resources'")
    process.kill();process.wait(timeout=15)
    process,_,_=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=mixed)
    assert eventually(lambda:nodes(admin,server,'workers'))[0]['metadata']['uid']==worker['metadata']['uid']
    rejects(client(ie,'iam').delete_role,'DeleteConflict',RoleName='workers')
    api.delete_nodegroup(clusterName='app',nodegroupName='workers');group_wait(api,status='DELETED')
    assert records(database,'SELECT count(*) FROM eks_role_owners')==[(0,)]
    assert records(idb,'SELECT count(*) FROM iam_eks_node_roles WHERE released=0')==[(0,)]
    client(ie,'iam').delete_role(RoleName='workers');api.delete_cluster(name='app');wait(api,'DELETED')
