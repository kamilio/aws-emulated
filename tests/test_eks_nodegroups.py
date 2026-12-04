import json
import os
import sqlite3
import time

import requests
import pytest
from botocore.exceptions import ClientError
from test_eks import client, docker, kubernetes, network, rejects, runtime, start, wait


def eventually(check, timeout=180):
    deadline = time.monotonic() + timeout
    value = None
    while time.monotonic() < deadline:
        try:
            value = check()
            if value:
                return value
        except (requests.ConnectionError, requests.Timeout):
            pass
        time.sleep(.5)
    raise AssertionError(f'Condition did not complete: {value}')


def group_wait(api, name='workers', status='ACTIVE', timeout=240):
    def check():
        try:
            value = api.describe_nodegroup(clusterName='app', nodegroupName=name)['nodegroup']
        except ClientError as error:
            if status == 'DELETED' and error.response['Error']['Code'] == 'ResourceNotFoundException':
                return True
            raise
        assert value['status'] != 'CREATE_FAILED', value
        return value if value['status'] == status else None
    return eventually(check, timeout)


def setup(endpoint, tmp_path, ec2_endpoint=None, iam_endpoint=None):
    api = client(endpoint)
    request = network(ec2_endpoint or endpoint)
    api.create_cluster(**request)
    wait(api, 'ACTIVE')
    admin, server = kubernetes(endpoint, tmp_path)
    trust = json.dumps({'Version':'2012-10-17', 'Statement':[{'Effect':'Allow', 'Principal':{'Service':'ec2.amazonaws.com'}, 'Action':'sts:AssumeRole'}]})
    role = client(iam_endpoint or endpoint, 'iam').create_role(RoleName='workers', Path='/eks/', AssumeRolePolicyDocument=trust)['Role']['Arn']
    group = dict(clusterName='app', nodegroupName='workers', nodeRole=role, subnets=request['resourcesVpcConfig']['subnetIds'], scalingConfig={'minSize':0, 'maxSize':3, 'desiredSize':1})
    return api, admin, server, group


def nodes(admin, server, group=None):
    response = admin.get(server+'/api/v1/nodes', params={'labelSelector':'eks.amazonaws.com/nodegroup='+group} if group else {}, timeout=15)
    response.raise_for_status()
    return response.json()['items']


def pod(admin, server, name, group, command, tolerations=None, restart="Never"):
    value = {'apiVersion':'v1', 'kind':'Pod', 'metadata':{'name':name, 'labels':{'app':name}}, 'spec':{'nodeSelector':{'eks.amazonaws.com/nodegroup':group}, 'terminationGracePeriodSeconds':1, 'restartPolicy':restart, 'containers':[{'name':'app', 'image':'public.ecr.aws/docker/library/busybox:1.37', 'command':['sh','-c',command]}]}}
    if tolerations:
        value['spec']['tolerations'] = tolerations
    response = admin.post(server+'/api/v1/namespaces/default/pods', json=value, timeout=20)
    assert response.status_code == 201, response.text
    return value


def pod_wait(admin, server, name, phase='Running'):
    def check():
        response = admin.get(server+'/api/v1/namespaces/default/pods/'+name, timeout=15)
        response.raise_for_status()
        value = response.json()
        assert value['status']['phase'] != 'Failed', value
        return value if value['status']['phase'] == phase else None
    return eventually(check)


def test_workers_placement_network_scaling_and_restart(runtime, emulator, tmp_path):
    process, endpoint, database, owner = runtime
    api, admin, server, group = setup(endpoint, tmp_path)
    created = api.create_nodegroup(**group, labels={'pool':'primary','remove':'old'}, clientRequestToken='workers', tags={'stage':'dev'})['nodegroup']
    assert created['status'] == 'CREATING'
    assert api.create_nodegroup(**group, labels={'pool':'primary','remove':'old'}, clientRequestToken='workers', tags={'stage':'dev'})['nodegroup']['nodegroupArn'] == created['nodegroupArn']
    active = group_wait(api)
    assert active['health']['issues'] == []
    assert active['instanceTypes'] == ['t3.medium']
    worker = nodes(admin, server, 'workers')[0]
    assert worker['metadata']['labels']['pool'] == 'primary'
    assert worker['metadata']['labels']['topology.kubernetes.io/zone'] == 'us-east-1a'
    assert all(n['spec'].get('unschedulable') for n in nodes(admin, server) if 'eks.amazonaws.com/nodegroup' not in n['metadata']['labels'])
    rejects(api.delete_cluster, 'ResourceInUseException', name='app')
    rejects(client(endpoint,'iam').delete_role, 'DeleteConflict', RoleName='workers')
    taint = {'key':'dedicated', 'value':'batch', 'effect':'NO_SCHEDULE'}
    api.create_nodegroup(**dict(group, nodegroupName='batch'), taints=[taint], capacityType='SPOT', labels={'pool':'batch'})
    group_wait(api, 'batch')
    page = api.list_nodegroups(clusterName='app',maxResults=1)
    assert len(page['nodegroups']) == 1
    assert set(page['nodegroups']+api.list_nodegroups(clusterName='app',maxResults=1,nextToken=page['nextToken'])['nodegroups']) == {'workers','batch'}
    api.untag_resource(resourceArn=created['nodegroupArn'],tagKeys=['stage'])
    assert api.list_tags_for_resource(resourceArn=created['nodegroupArn'])['tags'] == {}
    batch = nodes(admin, server, 'batch')[0]
    assert worker['metadata']['name'] != batch['metadata']['name']
    assert batch['metadata']['labels']['eks.amazonaws.com/capacityType'] == 'SPOT'
    assert {'key':'dedicated','value':'batch','effect':'NoSchedule'} in batch['spec']['taints']
    pod(admin, server, 'web', 'workers', 'mkdir -p /www; echo managed-workers > /www/index.html; httpd -f -p 8080 -h /www', restart='Always')
    web = pod_wait(admin, server, 'web')
    assert web['spec']['nodeName'] == worker['metadata']['name']
    service = {'apiVersion':'v1','kind':'Service','metadata':{'name':'web'},'spec':{'selector':{'app':'web'},'ports':[{'port':80,'targetPort':8080}]}}
    admin.post(server+'/api/v1/namespaces/default/services',json=service,timeout=15).raise_for_status()
    pod(admin, server, 'blocked', 'batch', 'echo should-wait')
    eventually(lambda: any(c['type']=='PodScheduled' and c['status']=='False' and c.get('reason')=='Unschedulable' for c in admin.get(server+'/api/v1/namespaces/default/pods/blocked',timeout=15).json()['status'].get('conditions',[])))
    # DNS, Service routing and pod-to-pod networking across distinct worker containers.
    pod(admin, server, 'client', 'batch', 'for i in $(seq 1 60); do wget -T 2 -qO- http://web.default.svc.cluster.local && exit 0; sleep 1; done; exit 1', [{'key':'dedicated','value':'batch','effect':'NoSchedule','operator':'Equal'}])
    result = pod_wait(admin, server, 'client', 'Succeeded')
    assert result['spec']['nodeName'] == batch['metadata']['name']
    response = admin.get(server+'/api/v1/namespaces/default/pods/client/log',timeout=20)
    assert response.text == 'managed-workers\n', response.text
    # Preserve a manually added label and taint while changing managed fields.
    path = server+'/api/v1/nodes/'+worker['metadata']['name']
    admin.patch(path, headers={'Content-Type':'application/merge-patch+json'},json={'metadata':{'labels':{'manual':'kept'}},'spec':{'taints':[{'key':'manual','value':'kept','effect':'PreferNoSchedule'}]}},timeout=15).raise_for_status()
    arguments = dict(clusterName='app',nodegroupName='workers',labels={'addOrUpdateLabels':{'pool':'updated'},'removeLabels':['remove']}, scalingConfig={'desiredSize':2},clientRequestToken='scale')
    update = api.update_nodegroup_config(**arguments)['update']
    assert api.update_nodegroup_config(**arguments)['update']['id'] == update['id']
    assert api.list_updates(name='app',nodegroupName='workers')['updateIds'] == [update['id']]
    group_wait(api)
    assert api.describe_update(name='app',nodegroupName='workers',updateId=update['id'])['update']['status'] == 'Successful'
    current = nodes(admin,server,'workers')
    assert len(current) == 2
    assert {n['metadata']['labels']['topology.kubernetes.io/zone'] for n in current} == {'us-east-1a','us-east-1b'}
    assert all(n['metadata']['labels']['pool']=='updated' and 'remove' not in n['metadata']['labels'] for n in current)
    first = admin.get(path,timeout=15).json()
    assert first['metadata']['labels']['manual'] == 'kept'
    assert {'key':'manual','value':'kept','effect':'PreferNoSchedule'} in first['spec']['taints']
    api.update_nodegroup_config(clusterName='app',nodegroupName='batch',taints={'removeTaints':[taint]})
    group_wait(api,'batch')
    pod_wait(admin,server,'blocked','Succeeded')
    # Emulator and worker restarts reuse persistent node identity and workload state.
    worker_container = next(n for n in docker('ps','--filter','label=aws-emulated.eks.nodegroup='+created['nodegroupArn'].split('/')[-1],'--format','{{.Names}}').split() if json.loads(docker('inspect',n))[0]['Config']['Hostname']==worker['metadata']['name'])
    container_id = docker('inspect','--format','{{.Id}}',worker_container)
    process.kill(); process.wait(timeout=15)
    process, _, _ = start(emulator)
    group_wait(api)
    assert eventually(lambda: admin.get(path,timeout=15)).json()['metadata']['uid'] == worker['metadata']['uid']
    assert pod_wait(admin,server,'web')['metadata']['uid'] == web['metadata']['uid']
    docker('pause',worker_container)
    try:
        degraded = group_wait(api,status='DEGRADED')
        assert degraded['health']['issues']
    finally:
        docker('unpause',worker_container)
    group_wait(api)
    docker('kill', worker_container)
    eventually(lambda: json.loads(docker('inspect',worker_container))[0]['State']['Running'])
    group_wait(api)
    assert docker('inspect','--format','{{.Id}}',worker_container) == container_id
    assert eventually(lambda: admin.get(path,timeout=15)).json()['metadata']['uid'] == worker['metadata']['uid']
    pod_wait(admin,server,'web')
    docker('rm','-fv', worker_container)
    eventually(lambda: docker('ps','-q','--filter','name=^/'+worker_container+'$').strip())
    eventually(lambda: api.describe_nodegroup(clusterName='app',nodegroupName='workers')['nodegroup']['status']=='ACTIVE' and admin.get(path,timeout=15).json()['metadata']['uid']==worker['metadata']['uid'])
    # The node password survives container recreation; fresh lease proves rejoin.
    def rejoined():
        info = json.loads(docker('inspect',worker_container))[0]
        lease = admin.get(server+'/apis/coordination.k8s.io/v1/namespaces/kube-node-lease/leases/'+worker['metadata']['name'],timeout=15).json()
        from datetime import datetime
        return datetime.fromisoformat(lease['spec']['renewTime']) > datetime.fromisoformat(info['State']['StartedAt'])
    eventually(rejoined)
    assert pod_wait(admin,server,'web')['metadata']['uid'] == web['metadata']['uid']
    # Scale-in drains workloads, removes Kubernetes nodes and retires volumes.
    api.update_nodegroup_config(clusterName='app',nodegroupName='workers',scalingConfig={'desiredSize':0})
    group_wait(api)
    assert nodes(admin,server,'workers') == []
    assert not docker('volume','ls','-q','--filter','label=aws-emulated.eks.nodegroup='+created['nodegroupArn'].split('/')[-1]).split()
    assert admin.get(server+'/api/v1/namespaces/default/pods/web',timeout=15).status_code == 404
    api.update_nodegroup_config(clusterName='app',nodegroupName='workers',scalingConfig={'desiredSize':1})
    group_wait(api)
    replacement = nodes(admin,server,'workers')[0]
    assert replacement['metadata']['name'] != worker['metadata']['name']
    for name in ['workers','batch']:
        api.delete_nodegroup(clusterName='app',nodegroupName=name)
        group_wait(api,name,'DELETED')
    assert all(n['spec'].get('unschedulable') for n in nodes(admin,server))
    client(endpoint,'iam').delete_role(RoleName='workers')
    api.delete_cluster(name='app'); wait(api,'DELETED')
    for kind,args in [('container',('ps','-aq')),('volume',('volume','ls','-q')),('network',('network','ls','-q'))]:
        assert not docker(*args,'--filter','label=aws-emulated.eks.owner='+owner).split(), kind
    with sqlite3.connect(database) as db:
        for table in ['eks_nodegroups','eks_nodegroup_nodes','eks_nodegroup_updates']:
            assert db.execute('SELECT count(*) FROM '+table).fetchone()[0] == 0


def test_nodegroup_validation_atomic_writes_and_cleanup_recovery(runtime, emulator, tmp_path):
    process, endpoint, database, owner = runtime
    api, admin, server, group = setup(endpoint, tmp_path)
    ec2 = client(endpoint,'ec2')
    vpc = ec2.describe_subnets(SubnetIds=group['subnets'])['Subnets'][0]['VpcId']
    extra = ec2.create_subnet(VpcId=vpc, CidrBlock='10.80.9.0/24',AvailabilityZone='us-east-1a')['Subnet']['SubnetId']
    group['subnets'] = [extra]
    for fields, code in [
        ({'nodeRole':'arn:aws:iam::000000000000:role/absent'},'InvalidParameterException'),
        ({'nodeRole':'arn:aws:iam::111111111111:role/workers'},'InvalidParameterException'),
        ({'subnets':['subnet-absent']},'InvalidParameterException'),
        ({'scalingConfig':{'desiredSize':1}},'InvalidParameterException'),
        ({'scalingConfig':{'minSize':2,'desiredSize':1,'maxSize':3}},'InvalidParameterException'),
        ({'labels':{'kubernetes.io/hostname':'fake'}},'InvalidParameterException'),
        ({'labels':{'bad key':'invalid'}},'InvalidParameterException'),
        ({'taints':[{'key':'dedicated','effect':'INVALID'}]},'InvalidParameterException'),
        ({'instanceTypes':['m7g.large']},'NotImplemented'),
        ({'launchTemplate':{'id':'lt-absent'}},'NotImplemented'),
        ({'remoteAccess':{'ec2SshKey':'unsupported'}},'NotImplemented'),
        ({'version':'1.34'},'NotImplemented'),
        ({'amiType':'AL2_x86_64'},'NotImplemented'),
        ({'nodeRepairConfig':{'enabled':True}},'NotImplemented'),
    ]:
        rejects(api.create_nodegroup,code,**dict(group,**fields))
    assert api.list_nodegroups(clusterName='app')['nodegroups'] == []
    # Admission failures roll back the group and the cluster's managed-compute flag.
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_group_admission BEFORE UPDATE OF internal ON eks_clusters BEGIN SELECT RAISE(FAIL,'injected node group admission failure'); END")
    try:
        rejects(api.create_nodegroup,'InternalError',**group)
        assert api.list_nodegroups(clusterName='app')['nodegroups'] == []
    finally:
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_group_admission')
    # Native node registration can succeed before its completion checkpoint.
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_group_active BEFORE UPDATE OF document ON eks_nodegroup_nodes WHEN json_extract(NEW.document,'$.state')='ACTIVE' BEGIN SELECT RAISE(FAIL,'injected node checkpoint failure'); END")
    created = api.create_nodegroup(**group,tags={'stage':'dev'},clientRequestToken='create')['nodegroup']
    eventually(lambda: 'injected node checkpoint failure' in database.with_name('server.log').read_text(),240)
    rejects(ec2.delete_subnet,'DependencyViolation',SubnetId=extra)
    api.tag_resource(resourceArn=created['nodegroupArn'],tags={'concurrent':'kept'})
    native = nodes(admin,server,'workers')[0]
    worker_ids = docker('ps','-aq','--filter','label=aws-emulated.eks.nodegroup='+created['nodegroupArn'].split('/')[-1])
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_group_active')
    process, _, _ = start(emulator)
    active = group_wait(api)
    assert active['tags'] == {'stage':'dev','concurrent':'kept'}
    assert docker('ps','-aq','--filter','label=aws-emulated.eks.nodegroup='+created['nodegroupArn'].split('/')[-1]) == worker_ids
    assert nodes(admin,server,'workers')[0]['metadata']['uid'] == native['metadata']['uid']
    for other in [client(endpoint,account='111111111111'),client(endpoint,region='eu-west-1')]:
        rejects(other.describe_nodegroup,'ResourceNotFoundException',clusterName='app',nodegroupName='workers')
        rejects(other.list_tags_for_resource,'ResourceNotFoundException',resourceArn=created['nodegroupArn'])
    for change in [
        {'labels':{'addOrUpdateLabels':{'overlap':'value'},'removeLabels':['overlap']}},
        {'taints':{'addOrUpdateTaints':[{'key':'overlap','effect':'NO_SCHEDULE'}],'removeTaints':[{'key':'overlap','effect':'NO_SCHEDULE'}]}},
    ]:
        rejects(api.update_nodegroup_config,clusterName='app',nodegroupName='workers',**change)
    if reduced := os.environ.get('AWS_MOCK_EKS_OMITTED_BINARY'):
        process.kill(); process.wait(timeout=15)
        process, _, _ = emulator(executable=reduced)
        rejects(ec2.delete_subnet,'DependencyViolation',SubnetId=extra)
        rejects(client(endpoint,'iam').delete_role,'DeleteConflict',RoleName='workers')
        process.kill(); process.wait(timeout=15)
        process, _, _ = start(emulator)
        eventually(lambda: nodes(admin,server,'workers'))
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_group_update BEFORE UPDATE OF document ON eks_nodegroups WHEN json_extract(NEW.document,'$.status')='UPDATING' BEGIN SELECT RAISE(FAIL,'injected node group update failure'); END")
    try:
        rejects(api.update_nodegroup_config,'InternalError',clusterName='app',nodegroupName='workers',scalingConfig={'desiredSize':2},clientRequestToken='update')
        assert api.list_updates(name='app',nodegroupName='workers')['updateIds'] == []
        assert api.describe_nodegroup(clusterName='app',nodegroupName='workers')['nodegroup']['scalingConfig']['desiredSize'] == 1
    finally:
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_group_update')
    # A deleted worker volume must cause replacement, not reuse the old node identity.
    container = worker_ids.strip()
    info = json.loads(docker('inspect',container))[0]
    volume = next(v['Name'] for v in info['Mounts'] if v.get('Destination')=='/var/lib/rancher/k3s')
    process.kill(); process.wait(timeout=15)
    docker('rm','-fv',container); docker('volume','rm',volume)
    process, _, _ = start(emulator)
    eventually(lambda: (items := nodes(admin,server,'workers')) and all(v['metadata']['name']!=native['metadata']['name'] for v in items),240)
    group_wait(api)
    assert len(nodes(admin,server,'workers')) == 1
    # Cleanup is resumable after deleting native objects but before deleting database rows.
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_group_delete BEFORE DELETE ON eks_nodegroup_nodes BEGIN SELECT RAISE(FAIL,'injected worker delete failure'); END")
    api.delete_nodegroup(clusterName='app',nodegroupName='workers')
    eventually(lambda: 'injected worker delete failure' in database.with_name('server.log').read_text())
    assert not docker('ps','-aq','--filter','label=aws-emulated.eks.nodegroup='+created['nodegroupArn'].split('/')[-1]).split()
    assert not docker('volume','ls','-q','--filter','label=aws-emulated.eks.nodegroup='+created['nodegroupArn'].split('/')[-1]).split()
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_group_delete')
    start(emulator); group_wait(api,status='DELETED')
    ec2.delete_subnet(SubnetId=extra)
    api.delete_cluster(name='app'); wait(api,'DELETED')


def test_worker_cleanup_refuses_foreign_container(runtime, emulator, tmp_path):
    process, endpoint, database, owner = runtime
    api, admin, server, group = setup(endpoint,tmp_path)
    created = api.create_nodegroup(**group)['nodegroup']
    group_wait(api)
    native = nodes(admin,server,'workers')[0]
    container = docker('ps','--filter','label=aws-emulated.eks.nodegroup='+created['nodegroupArn'].split('/')[-1],'--format','{{.Names}}').strip()
    process.kill(); process.wait(timeout=15)
    docker('rm','-fv',container)
    docker('create','--name',container,'--label','test=foreign-worker','public.ecr.aws/docker/library/busybox:1.37','sleep','3600')
    try:
        process, _, _ = start(emulator)
        group_wait(api,status='DEGRADED')
        api.delete_nodegroup(clusterName='app',nodegroupName='workers')
        eventually(lambda: any(issue['code']=='NodeTerminationFailure' for issue in api.describe_nodegroup(clusterName='app',nodegroupName='workers')['nodegroup']['health']['issues']))
        assert json.loads(docker('inspect',container))[0]['Config']['Labels']['test'] == 'foreign-worker'
        node = admin.get(server+'/api/v1/nodes/'+native['metadata']['name'],timeout=15).json()
        assert node['metadata']['uid'] == native['metadata']['uid']
        assert not node['spec'].get('unschedulable')
    finally:
        process.kill(); process.wait(timeout=15)
        docker('rm','-fv',container)
    volume = container+'-data'
    docker('volume','rm',volume)
    docker('volume','create','--label','test=foreign-worker',volume)
    with sqlite3.connect(database) as db:
        db.execute("UPDATE eks_nodegroups SET document=json_set(document,'$.health.issues',json('[]'))")
    try:
        process, _, _ = start(emulator)
        eventually(lambda: any(issue['code']=='NodeTerminationFailure' for issue in api.describe_nodegroup(clusterName='app',nodegroupName='workers')['nodegroup']['health']['issues']))
        assert json.loads(docker('volume','inspect',volume))[0]['Labels']['test'] == 'foreign-worker'
        node = admin.get(server+'/api/v1/nodes/'+native['metadata']['name'],timeout=15).json()
        assert node['metadata']['uid'] == native['metadata']['uid']
        assert not node['spec'].get('unschedulable')
    finally:
        process.kill(); process.wait(timeout=15)
        docker('volume','rm',volume)
    start(emulator); group_wait(api,status='DELETED')
    api.delete_cluster(name='app'); wait(api,'DELETED')


@pytest.mark.parametrize('deleting', [False, True])
def test_drain_deadline_terminates_worker_without_removing_user_finalizers(runtime, tmp_path, deleting):
    _, endpoint, database, _ = runtime
    api, admin, server, group = setup(endpoint,tmp_path)
    created = api.create_nodegroup(**group)['nodegroup']
    group_wait(api)
    worker = nodes(admin,server,'workers')[0]
    pod(admin,server,'held','workers','sleep 3600')
    pod_wait(admin,server,'held')
    path = server+'/api/v1/namespaces/default/pods/held'
    patch = {'Content-Type':'application/merge-patch+json'}
    admin.patch(path,headers=patch,json={'metadata':{'finalizers':['example.com/hold']}},timeout=15).raise_for_status()
    update = api.update_nodegroup_config(clusterName='app',nodegroupName='workers',scalingConfig={'desiredSize':0})['update']
    eventually(lambda: admin.get(path,timeout=15).json()['metadata'].get('deletionTimestamp'))
    assert api.describe_update(name='app',nodegroupName='workers',updateId=update['id'])['update']['status'] == 'InProgress'
    assert docker('ps','-q','--filter','label=aws-emulated.eks.nodegroup='+created['nodegroupArn'].split('/')[-1]).strip()
    with sqlite3.connect(database) as db:
        deadline = db.execute("SELECT json_extract(document,'$.deleteDeadline') FROM eks_nodegroup_nodes").fetchone()[0]
        assert deadline > time.time()+800
    if deleting:
        api.delete_nodegroup(clusterName='app',nodegroupName='workers')
        assert api.describe_update(name='app',nodegroupName='workers',updateId=update['id'])['update']['status'] == 'Cancelled'
        with sqlite3.connect(database) as db:
            deadline = db.execute("SELECT json_extract(document,'$.deleteDeadline') FROM eks_nodegroup_nodes").fetchone()[0]
            assert time.time()+250 < deadline < time.time()+310
    with sqlite3.connect(database) as db:
        # Advance the persisted deadline instead of waiting five/fifteen minutes.
        db.execute("UPDATE eks_nodegroup_nodes SET document=json_set(document,'$.deleteDeadline',0)")
    group_wait(api,status='DELETED' if deleting else 'ACTIVE')
    if not deleting:
        assert api.describe_update(name='app',nodegroupName='workers',updateId=update['id'])['update']['status'] == 'Successful'
    assert not docker('ps','-aq','--filter','label=aws-emulated.eks.nodegroup='+created['nodegroupArn'].split('/')[-1]).strip()
    assert not docker('volume','ls','-q','--filter','label=aws-emulated.eks.nodegroup='+created['nodegroupArn'].split('/')[-1]).strip()
    assert admin.get(path,timeout=15).json()['metadata']['finalizers'] == ['example.com/hold']
    admin.patch(path,headers=patch,json={'metadata':{'finalizers':[]}},timeout=15).raise_for_status()
    eventually(lambda: admin.get(path,timeout=15).status_code==404)
    eventually(lambda: admin.get(server+'/api/v1/nodes/'+worker['metadata']['name'],timeout=15).status_code==404)
    if not deleting:
        api.delete_nodegroup(clusterName='app',nodegroupName='workers'); group_wait(api,status='DELETED')
    api.delete_cluster(name='app'); wait(api,'DELETED')
