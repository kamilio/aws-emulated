import hashlib
import os
import sqlite3
import subprocess
import time
import base64

import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError


def client(endpoint, service='eks', account='000000000000', region='us-east-1'):
    return boto3.client(service, endpoint_url=endpoint, region_name=region, aws_access_key_id=account, aws_secret_access_key='test', config=Config(retries={'max_attempts': 0}))


def start(emulator, *args):
    return emulator(*args, executable=os.environ.get('AWS_MOCK_EKS_BINARY'))


def network(endpoint):
    ec2 = client(endpoint, 'ec2')
    vpc = ec2.create_vpc(CidrBlock='10.80.0.0/16')['Vpc']['VpcId']
    subnets = [ec2.create_subnet(VpcId=vpc, CidrBlock=f'10.80.{i}.0/24', AvailabilityZone='us-east-1'+zone)['Subnet']['SubnetId'] for i, zone in enumerate(['a', 'b'])]
    group = ec2.create_security_group(VpcId=vpc, GroupName='cluster', Description='EKS tests')['GroupId']
    return dict(name='app', roleArn='arn:aws:iam::000000000000:role/cluster', version='1.35', resourcesVpcConfig={'subnetIds': subnets, 'securityGroupIds': [group]})


def wait(api, status, name='app', timeout=180):
    deadline = time.monotonic()+timeout
    while time.monotonic() < deadline:
        try: cluster = api.describe_cluster(name=name)['cluster']
        except ClientError as error:
            if status == 'DELETED' and error.response['Error']['Code'] == 'ResourceNotFoundException': return
            raise
        if cluster['status'] == status: return cluster
        if status == 'ACTIVE': assert cluster['status'] != 'FAILED', cluster
        time.sleep(.25)
    raise AssertionError(cluster)


def rejects(action, code='InvalidParameterException', **kwargs):
    with pytest.raises(ClientError) as error: action(**kwargs)
    assert error.value.response['Error']['Code'] == code, error.value
    if code == 'ResourceInUseException': assert error.value.response['ResponseMetadata']['HTTPStatusCode'] == 409


def test_validation_isolation_pagination_failure_and_restart(emulator):
    process, endpoint, database = start(emulator, '--docker', '/nonexistent/eks-test-docker')
    api = client(endpoint); request = network(endpoint)
    for mutation, code in [({'name':'bad/name'}, 'InvalidParameterException'), ({'version':'1.34'}, 'NotImplemented'), ({'roleArn':'arn:aws:iam::111111111111:role/wrong'}, 'InvalidParameterException'), ({'resourcesVpcConfig':{'subnetIds':request['resourcesVpcConfig']['subnetIds'][:1]}}, 'InvalidParameterException'), ({'resourcesVpcConfig':dict(request['resourcesVpcConfig'], endpointPrivateAccess=True)}, 'NotImplemented'), ({'kubernetesNetworkConfig':{'serviceIpv4Cidr':'10.80.0.0/16'}}, 'InvalidParameterException'), ({'kubernetesNetworkConfig':{'serviceIpv4Cidr':'10.42.0.0/16'}}, 'InvalidParameterException'), ({'logging':{'clusterLogging':[{'types':['invalid'],'enabled':True}]}}, 'InvalidParameterException'), ({'accessConfig':{'authenticationMode':'wrong'}}, 'InvalidParameterException')]:
        rejects(api.create_cluster, code, **dict(request, **mutation))
    ec2 = client(endpoint, 'ec2')
    vpc = ec2.describe_subnets(SubnetIds=request['resourcesVpcConfig']['subnetIds'])['Subnets'][0]['VpcId']
    same_zone = ec2.create_subnet(VpcId=vpc, CidrBlock='10.80.3.0/24', AvailabilityZone='us-east-1a')['Subnet']['SubnetId']
    rejects(api.create_cluster, **dict(request, resourcesVpcConfig={'subnetIds':[request['resourcesVpcConfig']['subnetIds'][0],same_zone]}))
    foreign_vpc = ec2.create_vpc(CidrBlock='10.81.0.0/16')['Vpc']['VpcId']
    foreign_subnet = ec2.create_subnet(VpcId=foreign_vpc,CidrBlock='10.81.0.0/24',AvailabilityZone='us-east-1b')['Subnet']['SubnetId']
    rejects(api.create_cluster, **dict(request, resourcesVpcConfig={'subnetIds':[request['resourcesVpcConfig']['subnetIds'][0],foreign_subnet]}))
    foreign_group = ec2.create_security_group(VpcId=foreign_vpc,GroupName='foreign',Description='foreign')['GroupId']
    rejects(api.create_cluster, **dict(request, resourcesVpcConfig=dict(request['resourcesVpcConfig'],securityGroupIds=[foreign_group])))
    assert api.list_clusters()['clusters'] == []
    request.update(clientRequestToken='same', tags={'stage':'dev'}, deletionProtection=True)
    first = api.create_cluster(**request)['cluster']; arn = first['arn']
    assert api.create_cluster(**request)['cluster']['arn'] == arn
    rejects(api.create_cluster, **dict(request, tags={'changed':'value'}))
    rejects(api.create_cluster, 'ResourceInUseException', **dict(request, clientRequestToken='other'))
    assert wait(api, 'FAILED')['health']['issues'][0]['code'] == 'InternalFailure'
    assert api.create_cluster(**request)['cluster']['status'] == 'FAILED'
    api.tag_resource(resourceArn=arn, tags={'stage':'test','remove':'value'})
    api.untag_resource(resourceArn=arn, tagKeys=['remove'])
    assert api.list_tags_for_resource(resourceArn=arn)['tags'] == {'stage':'test'}
    for other in [client(endpoint, account='111111111111'), client(endpoint, region='eu-west-1')]:
        assert other.list_clusters()['clusters'] == []
        rejects(other.describe_cluster, 'ResourceNotFoundException', name='app')
        rejects(other.tag_resource, 'ResourceNotFoundException', resourceArn=arn, tags={'scope':'bad'})
    for name in ['beta', 'gamma']: api.create_cluster(**dict(request, name=name, clientRequestToken=name))
    page = api.list_clusters(maxResults=1)
    assert page['clusters'] == ['app']
    assert api.list_clusters(maxResults=1, nextToken=page['nextToken'])['clusters'] == ['beta']
    rejects(client(endpoint, region='eu-west-1').list_clusters, nextToken=page['nextToken'])
    ec2 = client(endpoint, 'ec2')
    rejects(ec2.delete_subnet, 'DependencyViolation', SubnetId=request['resourcesVpcConfig']['subnetIds'][0])
    rejects(ec2.delete_security_group, 'DependencyViolation', GroupId=request['resourcesVpcConfig']['securityGroupIds'][0])
    rejects(api.delete_cluster, name='app')
    api.update_cluster_config(name='app', deletionProtection=False)
    assert not api.describe_cluster(name='app')['cluster']['deletionProtection']
    process.kill(); process.wait(timeout=15); start(emulator)
    assert api.describe_cluster(name='app')['cluster']['arn'] == arn
    assert api.list_tags_for_resource(resourceArn=arn)['tags'] == {'stage':'test'}
    # Admission and failed runtime state survive without leaking certificate material.
    assert 'certificateAuthority' not in api.describe_cluster(name='app')['cluster']
    with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM eks_clusters').fetchone()[0] == 3


def docker(*args):
    return subprocess.check_output([os.environ.get('AWS_MOCK_DOCKER', 'docker'), *args], text=True, stderr=subprocess.STDOUT, timeout=60)


@pytest.fixture
def runtime(emulator):
    if os.environ.get('AWS_MOCK_TEST_EKS') != '1': pytest.skip('Set AWS_MOCK_TEST_EKS=1 with the selected EKS runtime installed')
    process, endpoint, database = start(emulator)
    owner = hashlib.sha256(str(database.resolve()).encode()).hexdigest()
    try: yield process, endpoint, database, owner
    finally:
        emulator.stop()
        if os.environ.get('AWS_MOCK_EKS_NATIVE') != 'true':
            ids = docker('ps','-aq','--filter','label=aws-emulated.eks.owner='+owner).split()
            if ids: docker('rm','-fv',*ids)
            volumes = docker('volume','ls','-q','--filter','label=aws-emulated.eks.owner='+owner).split()
            if volumes: docker('volume','rm',*volumes)
            networks = docker('network','ls','-q','--filter','label=aws-emulated.eks.owner='+owner).split()
            if networks: docker('network','rm',*networks)


def kubernetes(endpoint, tmp_path):
    response = requests.get(endpoint+'/_aws/eks/clusters/app/kubeconfig', timeout=10)
    response.raise_for_status(); config = response.json()
    ca = tmp_path/'ca.pem'; cert = tmp_path/'cert.pem'; key = tmp_path/'key.pem'
    ca.write_bytes(base64.b64decode(config['clusters'][0]['cluster']['certificate-authority-data']))
    cert.write_bytes(base64.b64decode(config['users'][0]['user']['client-certificate-data']))
    key.write_bytes(base64.b64decode(config['users'][0]['user']['client-key-data']))
    session = requests.Session(); session.trust_env = False; session.verify = str(ca); session.cert = (str(cert), str(key))
    server = config['clusters'][0]['cluster']['server']
    return session, server


def test_real_cluster_pod_restart_adoption_update_and_cleanup(runtime, emulator, tmp_path):
    process, endpoint, database, owner = runtime
    api = client(endpoint); request = network(endpoint)
    # Runtime completion must be retryable after Docker has already started the server.
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_eks_active BEFORE UPDATE OF document ON eks_clusters WHEN json_extract(NEW.document,'$.status')='ACTIVE' BEGIN SELECT RAISE(FAIL,'injected EKS completion failure'); END")
    api.create_cluster(**request, clientRequestToken='stable')
    deadline = time.monotonic()+240
    while time.monotonic() < deadline:
        if 'injected EKS completion failure' in database.with_name('server.log').read_text(): break
        current = api.describe_cluster(name='app')['cluster']; assert current['status'] != 'FAILED', current
        time.sleep(.5)
    else: raise AssertionError(database.with_name('server.log').read_text())
    original = docker('ps','-aq','--filter','label=aws-emulated.eks.owner='+owner).split()
    assert len(original) == 2
    api.tag_resource(resourceArn=api.describe_cluster(name='app')['cluster']['arn'], tags={'concurrent':'preserved'})
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_eks_active')
    process, _, _ = start(emulator)
    cluster = wait(api, 'ACTIVE'); assert cluster['tags'] == {'concurrent':'preserved'}
    assert docker('ps','-aq','--filter','label=aws-emulated.eks.owner='+owner).split() == original
    session, server = kubernetes(endpoint, tmp_path)
    assert server == cluster['endpoint']
    assert session.get(server+'/version', timeout=15).json()['gitVersion'] == 'v1.35.0+k3s1'
    pod = {'apiVersion':'v1','kind':'Pod','metadata':{'name':'workload'},'spec':{'restartPolicy':'Never','containers':[{'name':'app','image':'public.ecr.aws/docker/library/busybox:1.37','command':['sh','-c','echo rust-eks-workload; sleep 1800']}]}}
    response = session.post(server+'/api/v1/namespaces/default/pods', json=pod, timeout=20)
    assert response.status_code == 201, response.text
    deadline = time.monotonic()+180
    while time.monotonic() < deadline:
        current = session.get(server+'/api/v1/namespaces/default/pods/workload', timeout=15).json()
        if current['status']['phase'] == 'Running': break
        time.sleep(1)
    else: raise AssertionError(current)
    assert session.get(server+'/api/v1/namespaces/default/pods/workload/log',timeout=20).text == 'rust-eks-workload\n'
    pod_uid = current['metadata']['uid']
    names = docker('ps','--filter','label=aws-emulated.eks.owner='+owner,'--format','{{.Names}}').split()
    server_name = next(name for name in names if not name.endswith('-forward'))
    docker('pause', server_name)
    try:
        deadline = time.monotonic()+30
        while time.monotonic() < deadline:
            health = api.describe_cluster(name='app')['cluster']['health']['issues']
            if health and health[0]['code'] == 'ClusterUnreachable': break
            time.sleep(.2)
        else: raise AssertionError('A stalled Kubernetes API was reported healthy')
    finally: docker('unpause', server_name)
    deadline = time.monotonic()+30
    while time.monotonic() < deadline:
        if not api.describe_cluster(name='app')['cluster']['health']['issues']: break
        time.sleep(.2)
    else: raise AssertionError('Cluster health did not recover')
    update = api.update_cluster_config(name='app', deletionProtection=True, clientRequestToken='protect')['update']
    assert api.update_cluster_config(name='app', deletionProtection=True, clientRequestToken='protect')['update'] == update
    assert api.describe_update(name='app', updateId=update['id'])['update']['status'] == 'Successful'
    rejects(api.update_cluster_config, name='app', deletionProtection=False, clientRequestToken='protect')
    rejects(api.delete_cluster, name='app')
    process.kill(); process.wait(timeout=15); process, _, _ = start(emulator)
    deadline = time.monotonic()+60
    while time.monotonic() < deadline:
        try:
            current = session.get(server+'/api/v1/namespaces/default/pods/workload', timeout=10)
            if current.status_code == 200: break
        except requests.ConnectionError: pass
        time.sleep(.5)
    assert current.json()['metadata']['uid'] == pod_uid
    assert wait(api,'ACTIVE')['certificateAuthority'] == cluster['certificateAuthority']
    # A server container restart changes its network namespace; the TLS relay
    # must rejoin it without replacing persistent Kubernetes resources.
    names = docker('ps','--filter','label=aws-emulated.eks.owner='+owner,'--format','{{.Names}}').split()
    server_name = next(name for name in names if not name.endswith('-forward'))
    docker('kill', server_name)
    deadline = time.monotonic()+150
    while time.monotonic() < deadline:
        try:
            response = session.get(server+'/api/v1/namespaces/default/pods/workload',timeout=10)
            if response.status_code == 200 and response.json()['metadata']['uid'] == pod_uid: break
        except requests.RequestException: pass
        time.sleep(.5)
    else: raise AssertionError('Kubernetes endpoint did not recover after server restart')
    assert wait(api,'ACTIVE')['certificateAuthority'] == cluster['certificateAuthority']
    api.update_cluster_config(name='app', deletionProtection=False)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_eks_delete BEFORE DELETE ON eks_clusters BEGIN SELECT RAISE(FAIL,'injected EKS delete failure'); END")
    api.delete_cluster(name='app')
    deadline = time.monotonic()+30
    while time.monotonic() < deadline:
        if 'injected EKS delete failure' in database.with_name('server.log').read_text(): break
        time.sleep(.1)
    else: raise AssertionError('Cleanup did not reach the injected checkpoint failure')
    assert not docker('ps','-aq','--filter','label=aws-emulated.eks.owner='+owner).split()
    assert not docker('volume','ls','-q','--filter','label=aws-emulated.eks.owner='+owner).split()
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_eks_delete')
    start(emulator); wait(api,'DELETED')
    assert not docker('ps','-aq','--filter','label=aws-emulated.eks.owner='+owner).split()
    assert not docker('volume','ls','-q','--filter','label=aws-emulated.eks.owner='+owner).split()
    ec2 = client(endpoint, 'ec2')
    for subnet in request['resourcesVpcConfig']['subnetIds']: ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_security_group(GroupId=request['resourcesVpcConfig']['securityGroupIds'][0])
    with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM eks_updates').fetchone()[0] == 0


def test_foreign_volume_is_never_adopted_or_deleted(runtime):
    _, endpoint, database, owner = runtime
    api = client(endpoint); request = network(endpoint)
    # Install the conflicting object before admission: the runtime name is read
    # from durable state, so a fixed ID can exercise a real ownership collision.
    foreign_id = 'f'*32
    name = f'aws-emulated-eks-{owner[:12]}-{foreign_id}-data'
    docker('volume','create','--label','aws-emulated.eks.owner=unrelated','--label','aws-emulated.eks.id='+foreign_id,name)
    try:
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER fixed_eks_id AFTER INSERT ON eks_clusters BEGIN UPDATE eks_clusters SET internal=json_set(internal,'$.id','"+foreign_id+"') WHERE name=NEW.name AND account=NEW.account AND region=NEW.region; END")
        api.create_cluster(**request)
        failed = wait(api,'FAILED')
        assert 'owned by another' in failed['health']['issues'][0]['message']
        api.delete_cluster(name='app')
        deadline = time.monotonic()+15
        while time.monotonic() < deadline:
            if 'EKS cleanup will retry' in database.with_name('server.log').read_text(): break
            time.sleep(.1)
        else: raise AssertionError('Ownership conflict was not reached during deletion')
        assert docker('volume','inspect',name)
        assert api.describe_cluster(name='app')['cluster']['status'] == 'DELETING'
    finally: docker('volume','rm',name)
    wait(api,'DELETED')
