"""Managed Kubernetes workers use an EC2 owner with no EKS/ASG database."""
import sqlite3
import pytest
from test_discovered_logs import services
from test_eks import runtime, start
from test_eks_compute import lifecycle
from test_eks_discovered_scaling import scaling_client
from test_service_discovery import publish


def test_native_managed_workers_with_independent_compute(runtime,emulator,services,tmp_path):
    process,endpoint,database,owner=runtime
    _,ec2_endpoint,ec2_db=services('ec2')
    _,scaling_endpoint,scaling_db=services('autoscaling')
    services.endpoints.update(dict.fromkeys(['eks','iam','sts'],endpoint));publish(tmp_path,services.endpoints)
    process.kill();process.wait(timeout=15)
    process,_,_=start(emulator,'--service-endpoints',str(tmp_path/'endpoints.json'))
    lifecycle((process,endpoint,database,owner),emulator,tmp_path,scaling_client(scaling_endpoint),ec2_endpoint,ec2_db)
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('ec2_resources','autoscaling_groups')").fetchall()
        assert db.execute('SELECT count(*) FROM eks_compute_owners').fetchone()[0]==0
        assert db.execute('SELECT count(*) FROM eks_scaling_tasks').fetchone()[0]==0
    with sqlite3.connect(ec2_db) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('eks_nodegroups','autoscaling_groups')").fetchall()
        assert db.execute('SELECT released FROM ec2_eks_compute').fetchall()==[(1,)]
        assert db.execute('SELECT count(*) FROM ec2_eks_workers').fetchone()[0]==0
    with sqlite3.connect(scaling_db) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('eks_nodegroups','ec2_resources')").fetchall()


def independent(runtime,emulator,services,tmp_path):
    from test_eks_nodegroups import setup
    process,endpoint,database,_=runtime
    ec2,ee,ed=services('ec2');asg,se,sd=services('autoscaling')
    services.endpoints.update(dict.fromkeys(['eks','iam','sts'],endpoint));publish(tmp_path,services.endpoints)
    process.kill();process.wait(timeout=15)
    process,_,_=start(emulator,'--service-endpoints',str(tmp_path/'endpoints.json'))
    api,admin,server,request=setup(endpoint,tmp_path,ee)
    return process,endpoint,database,ec2,ee,ed,api,request


def test_admission_allocation_and_cleanup_checkpoints_recover(runtime,emulator,services,tmp_path):
    import os
    from test_eks import client, rejects, wait
    from test_eks_nodegroups import group_wait, eventually
    from test_scheduler import records, execute
    process,endpoint,database,owner,ee,ed,api,request=independent(runtime,emulator,services,tmp_path)
    ec2=client(ee,'ec2')
    for target,statement in [
        (database,"CREATE TRIGGER fail BEFORE INSERT ON eks_compute_owners BEGIN SELECT RAISE(FAIL,'source intent'); END"),
        (ed,"CREATE TRIGGER fail BEFORE INSERT ON ec2_eks_compute WHEN NEW.released=0 BEGIN SELECT RAISE(FAIL,'owner group receipt'); END"),
        (database,"CREATE TRIGGER fail BEFORE INSERT ON eks_nodegroups BEGIN SELECT RAISE(FAIL,'source group acknowledgement'); END"),
    ]:
        execute(target,statement)
        rejects(api.create_nodegroup,'InternalError',**request)
        assert api.list_nodegroups(clusterName='app')['nodegroups']==[]
        assert records(database,'SELECT count(*) FROM eks_compute_owners')==[(0,)]
        assert not ec2.describe_launch_templates()['LaunchTemplates']
        assert not ec2.describe_images(Owners=['self'])['Images']
        execute(target,'DROP TRIGGER fail')
    execute(database,"CREATE TRIGGER fail BEFORE UPDATE OF document ON eks_nodegroup_nodes WHEN json_extract(OLD.document,'$.instanceId') IS NULL AND json_extract(NEW.document,'$.instanceId') IS NOT NULL BEGIN SELECT RAISE(FAIL,'source allocation acknowledgement'); END")
    request['clientRequestToken']='durable-worker'
    admitted=api.create_nodegroup(**request)['nodegroup']
    def allocations():return [i for r in ec2.describe_instances()['Reservations'] for i in r['Instances']]
    allocated=eventually(lambda:allocations())
    assert len(allocated)==1
    iid=allocated[0]['InstanceId'];eni=allocated[0]['NetworkInterfaces'][0]['NetworkInterfaceId']
    assert records(database,"SELECT json_extract(document,'$.instanceId') FROM eks_nodegroup_nodes")==[(None,)]
    intent=records(database,'SELECT id,document FROM eks_nodegroup_nodes')
    process.kill();process.wait(timeout=15);owner.kill();owner.wait(timeout=15)
    full=os.environ.get('AWS_MOCK_EKS_FULL_BINARY')
    assert full,'Set AWS_MOCK_EKS_FULL_BINARY to verify adding local EC2 and Auto Scaling'
    process,_,_=emulator('--endpoint',endpoint,executable=full)
    assert api.create_nodegroup(**request)['nodegroup']['nodegroupArn']==admitted['nodegroupArn']
    assert client(endpoint,'ec2').describe_instances()['Reservations']==[]
    assert client(endpoint,'autoscaling').describe_auto_scaling_groups()['AutoScalingGroups']==[]
    assert records(database,'SELECT id,document FROM eks_nodegroup_nodes')==intent
    owner,_,_=services('ec2');execute(database,'DROP TRIGGER fail')
    process.kill();process.wait(timeout=15)
    process,_,_=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=full)
    group_wait(api)
    assert [i['InstanceId'] for i in allocations()]==[iid]
    assert ec2.get_console_output(InstanceId=iid)['Output']
    assert client(endpoint,'ec2').describe_instances()['Reservations']==[]
    execute(ed,"CREATE TRIGGER fail_worker BEFORE UPDATE OF released ON ec2_eks_workers BEGIN SELECT RAISE(FAIL,'owner worker cleanup'); END")
    execute(ed,"CREATE TRIGGER fail_group BEFORE UPDATE OF released ON ec2_eks_compute WHEN OLD.released=0 BEGIN SELECT RAISE(FAIL,'owner group cleanup'); END")
    execute(database,"CREATE TRIGGER fail_node BEFORE DELETE ON eks_nodegroup_nodes BEGIN SELECT RAISE(FAIL,'source worker cleanup acknowledgement'); END")
    execute(database,"CREATE TRIGGER fail_source BEFORE DELETE ON eks_nodegroups BEGIN SELECT RAISE(FAIL,'source cleanup acknowledgement'); END")
    api.delete_nodegroup(clusterName='app',nodegroupName='workers')
    eventually(lambda: any(issue['code']=='NodeTerminationFailure' for issue in api.describe_nodegroup(clusterName='app',nodegroupName='workers')['nodegroup']['health']['issues']) or 'owner worker cleanup' in ed.with_name('server.log').read_text())
    assert ec2.describe_network_interfaces(NetworkInterfaceIds=[eni])['NetworkInterfaces']
    process.kill();process.wait(timeout=15);owner.kill();owner.wait(timeout=15)
    execute(ed,'DROP TRIGGER fail_worker');owner,_,_=services('ec2')
    process,_,_=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=full)
    eventually(lambda:ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]['State']['Name']=='terminated')
    assert records(database,'SELECT count(*) FROM eks_nodegroup_nodes')==[(1,)]
    execute(database,'DROP TRIGGER fail_node')
    eventually(lambda:records(database,'SELECT count(*) FROM eks_nodegroup_nodes')==[(0,)])
    assert api.describe_nodegroup(clusterName='app',nodegroupName='workers')['nodegroup']['status']=='DELETING'
    assert ec2.describe_launch_templates()['LaunchTemplates']
    execute(ed,'DROP TRIGGER fail_group')
    eventually(lambda:records(ed,'SELECT count(*) FROM ec2_eks_compute WHERE released=0')==[(0,)])
    assert api.describe_nodegroup(clusterName='app',nodegroupName='workers')['nodegroup']['status']=='DELETING'
    assert not ec2.describe_launch_templates()['LaunchTemplates']
    process.kill();process.wait(timeout=15);process,_,_=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=full)
    execute(database,'DROP TRIGGER fail_source');group_wait(api,status='DELETED')
    assert records(database,'SELECT count(*) FROM eks_compute_owners')==[(0,)]
    api.delete_cluster(name='app');wait(api,'DELETED')


@pytest.mark.parametrize('action',['AcquireEksCompute','AllocateEksWorker','ReleaseEksCompute'])
def test_lost_owner_replies_recover_without_resource_leaks(runtime,emulator,services,tmp_path,action):
    from concurrent.futures import ThreadPoolExecutor
    from test_eks import client, wait
    from test_eks_nodegroups import group_wait, eventually
    from test_eks_discovered_network import delayed_ec2
    from test_scheduler import records
    process,endpoint,database,owner,ee,ed,api,request=independent(runtime,emulator,services,tmp_path)
    ec2=client(ee,'ec2')
    if action!='AllocateEksWorker':request['scalingConfig']['desiredSize']=0
    if action=='ReleaseEksCompute':
        api.create_nodegroup(**request);group_wait(api)
    with delayed_ec2(services,tmp_path,ee,action) as (accepted,release):
        with ThreadPoolExecutor(max_workers=1) as pool:
            if action=='AcquireEksCompute':pending=pool.submit(api.create_nodegroup,**request)
            elif action=='AllocateEksWorker':api.create_nodegroup(**request)
            else:api.delete_nodegroup(clusterName='app',nodegroupName='workers')
            assert accepted.wait(20)
            if action!='AcquireEksCompute':
                group=api.describe_nodegroup(clusterName='app',nodegroupName='workers')['nodegroup']
                resource=group['nodegroupArn'] if action=='AllocateEksWorker' else api.describe_cluster(name='app')['cluster']['arn']
                api.tag_resource(resourceArn=resource,tags={'during-owner-call':'preserved'})
            else:assert api.list_nodegroups(clusterName='app')['nodegroups']==[]
            allocated=[i['InstanceId'] for r in ec2.describe_instances()['Reservations'] for i in r['Instances']]
            process.kill();process.wait(timeout=15);release.set()
            if action=='AcquireEksCompute':
                with pytest.raises(Exception):pending.result(timeout=10)
    process,_,_=start(emulator,'--endpoint',endpoint)
    assert records(database,'SELECT count(*) FROM eks_compute_owners')==[(1,)]
    process.kill();process.wait(timeout=15)
    process,_,_=start(emulator,'--service-endpoints',str(tmp_path/'endpoints.json'))
    if action=='AllocateEksWorker':
        assert group_wait(api)['tags']=={'during-owner-call':'preserved'}
        assert [i['InstanceId'] for r in ec2.describe_instances()['Reservations'] for i in r['Instances']]==allocated
        api.delete_nodegroup(clusterName='app',nodegroupName='workers');group_wait(api,status='DELETED')
    elif action=='ReleaseEksCompute':group_wait(api,status='DELETED')
    eventually(lambda:records(database,'SELECT count(*) FROM eks_compute_owners')==[(0,)])
    assert not ec2.describe_launch_templates()['LaunchTemplates']
    assert records(ed,'SELECT count(*) FROM ec2_eks_compute WHERE released=0')==[(0,)]
    api.delete_cluster(name='app');wait(api,'DELETED')


@pytest.mark.parametrize('version',['6.74.0','5.100.0'])
def test_terraform_managed_workers_with_independent_compute(runtime,emulator,services,tmp_path,version):
    from test_terraform_eks_nodegroups import lifecycle as terraform_lifecycle
    process,endpoint,database,owner=runtime
    ec2,ee,ed=services('ec2');scaling,se,sd=services('autoscaling')
    services.endpoints.update(dict.fromkeys(['eks','iam','sts'],endpoint));publish(tmp_path,services.endpoints)
    process.kill();process.wait(timeout=15)
    process,_,_=start(emulator,'--service-endpoints',str(tmp_path/'endpoints.json'))
    def restart_scaling():
        scaling.kill();scaling.wait(timeout=15);services('autoscaling')
    def restart_ec2():
        ec2.kill();ec2.wait(timeout=15);services('ec2')
    terraform_lifecycle((process,endpoint,database,owner),emulator,tmp_path,version,se,restart_scaling,ee,restart_ec2)
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('ec2_resources','autoscaling_groups')").fetchall()
        assert db.execute('SELECT count(*) FROM eks_compute_owners').fetchone()[0]==0
