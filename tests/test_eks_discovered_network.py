"""EKS cluster networking has an independent EC2 owner and durable cleanup."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import os
import sqlite3
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import requests
from botocore.exceptions import ClientError

from test_discovered_logs import services, until
from test_eks import client, network, rejects, runtime, start, wait, kubernetes
from test_eks_security_groups import defaults, group, rules
from test_eks_nodegroups import eventually
from test_service_discovery import publish


def launch(services, **kwargs):
    return services('eks', '--docker', '/usr/bin/true', **kwargs)


def count(database, table):
    with sqlite3.connect(database) as db:
        return db.execute('SELECT count(*) FROM '+table).fetchone()[0]


def owned(ec2):
    return [g for g in ec2.describe_security_groups()['SecurityGroups'] if g['GroupName'].startswith('eks-cluster-sg-')]


def test_reservations_repair_scope_and_independent_restarts(services):
    ep, ee, ed = services('ec2'); sp, se, sd = launch(services)
    api, ec2 = client(se), client(ee, 'ec2'); request = network(ee)
    cluster = api.create_cluster(**request, clientRequestToken='same')['cluster']
    identity = defaults(ec2, cluster); wait(api, 'FAILED')
    assert api.create_cluster(**request, clientRequestToken='same')['cluster']['arn'] == cluster['arn']
    rejects(api.create_cluster, 'InvalidParameterException', **dict(request, clientRequestToken='same', tags={'different':'request'}))
    assert len(owned(ec2)) == 1
    with sqlite3.connect(sd) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('ec2_resources','autoscaling_groups')").fetchall()
    with sqlite3.connect(ed) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='eks_clusters'").fetchall()
    for other in [client(se,account='111122223333'),client(se,region='eu-west-1')]:
        rejects(other.create_cluster, 'InvalidParameterException', **request)
        assert other.list_clusters()['clusters'] == []
    def protected():
        for subnet in request['resourcesVpcConfig']['subnetIds']:
            rejects(ec2.delete_subnet,'DependencyViolation',SubnetId=subnet)
        for gid in [identity,*request['resourcesVpcConfig']['securityGroupIds']]:
            rejects(ec2.delete_security_group,'DependencyViolation',GroupId=gid)
    protected(); sp.kill(); sp.wait(timeout=10); protected()
    sp, _, _ = launch(services)
    assert api.describe_cluster(name='app')['cluster']['resourcesVpcConfig']['clusterSecurityGroupId'] == identity
    ep.kill(); ep.wait(timeout=10); services('ec2'); protected()
    ec2.create_tags(Resources=[identity],Tags=[{'Key':'Name','Value':'changed'},{'Key':'application','Value':'keep'}])
    for egress, operation in [(False,ec2.revoke_security_group_ingress),(True,ec2.revoke_security_group_egress)]:
        operation(GroupId=identity,SecurityGroupRuleIds=[r['SecurityGroupRuleId'] for r in rules(ec2,identity) if r['IsEgress']==egress])
    api.update_cluster_config(name='app',deletionProtection=False,clientRequestToken='repair')
    defaults(ec2,cluster,internet=False)
    assert {'Key':'application','Value':'keep'} in group(ec2,identity)['Tags']
    api.delete_cluster(name='app'); wait(api,'DELETED')
    assert not owned(ec2) and count(sd,'eks_networks') == 0
    for subnet in request['resourcesVpcConfig']['subnetIds']:ec2.delete_subnet(SubnetId=subnet)
    for gid in request['resourcesVpcConfig']['securityGroupIds']:ec2.delete_security_group(GroupId=gid)
    ec2.delete_vpc(VpcId=cluster['resourcesVpcConfig']['vpcId'])


def test_allocation_intent_and_cluster_checkpoints_roll_back(services):
    _, ee, ed=services('ec2'); _,se,sd=launch(services)
    api,ec2=client(se),client(ee,'ec2');request=network(ee)
    for database, statement, table in [
        (sd,"CREATE TRIGGER fail BEFORE INSERT ON eks_networks BEGIN SELECT RAISE(FAIL,'intent failure'); END",'eks_networks'),
        (ed,"CREATE TRIGGER fail BEFORE INSERT ON ec2_eks_networks WHEN NEW.released=0 BEGIN SELECT RAISE(FAIL,'allocation failure'); END",'ec2_eks_networks'),
        (sd,"CREATE TRIGGER fail BEFORE INSERT ON eks_clusters BEGIN SELECT RAISE(FAIL,'cluster failure'); END",'eks_clusters'),
    ]:
        with sqlite3.connect(database) as db:db.execute(statement)
        rejects(api.create_cluster,'InternalError',**request)
        assert not owned(ec2) and api.list_clusters()['clusters']==[] and count(sd,'eks_networks')==0
        with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail')
    for mutation in [{'kubernetesNetworkConfig':{'serviceIpv4Cidr':'10.80.0.0/16'}},{'resourcesVpcConfig':{'subnetIds':request['resourcesVpcConfig']['subnetIds'][:1]}},{'accessConfig':{'authenticationMode':'wrong'}}]:
        rejects(api.create_cluster,'InvalidParameterException',**dict(request,**mutation))
        assert not owned(ec2) and count(sd,'eks_networks')==0
    api.create_cluster(**request);api.delete_cluster(name='app');wait(api,'DELETED')


def test_deletion_outage_missing_discovery_and_failed_release_preserve_ownership(services):
    ep,ee,ed=services('ec2');sp,se,sd=launch(services)
    api,ec2=client(se),client(ee,'ec2');request=network(ee)
    cluster=api.create_cluster(**request)['cluster'];identity=defaults(ec2,cluster)
    ep.kill();ep.wait(timeout=10);api.delete_cluster(name='app')
    until(lambda:api.describe_cluster(name='app')['cluster']['health']['issues'])
    assert api.describe_cluster(name='app')['cluster']['status']=='DELETING'
    sp.kill();sp.wait(timeout=10);sp,_,_=launch(services,discovery=False)
    with sqlite3.connect(ed) as db:db.execute("CREATE TRIGGER fail BEFORE UPDATE OF released ON ec2_eks_networks BEGIN SELECT RAISE(FAIL,'release failure'); END")
    services('ec2');defaults(ec2,cluster)
    rejects(ec2.delete_security_group,'DependencyViolation',GroupId=identity)
    sp.kill();sp.wait(timeout=10);launch(services)
    until(lambda:any(issue['message']=='Database operation failed' for issue in api.describe_cluster(name='app')['cluster']['health']['issues']))
    defaults(ec2,cluster)
    with sqlite3.connect(ed) as db:db.execute('DROP TRIGGER fail')
    wait(api,'DELETED');assert not owned(ec2) and count(sd,'eks_networks')==0


def test_another_cluster_blocks_owned_security_group_cleanup(services):
    _,ee,_=services('ec2');_,se,_=launch(services)
    api,ec2=client(se),client(ee,'ec2');request=network(ee)
    cluster=api.create_cluster(**request)['cluster'];identity=defaults(ec2,cluster)
    api.create_cluster(**dict(request,name='dependent',resourcesVpcConfig=dict(request['resourcesVpcConfig'],securityGroupIds=[identity])))
    api.delete_cluster(name='app')
    until(lambda:any(issue['code']=='ConfigurationConflict' for issue in api.describe_cluster(name='app')['cluster']['health']['issues']))
    defaults(ec2,cluster)
    api.delete_cluster(name='dependent');wait(api,'DELETED',name='dependent');wait(api,'DELETED')
    assert not owned(ec2)


def test_released_token_fences_late_acquisition_and_replays_are_scoped(services):
    _,ee,_=services('ec2');request=network(ee)
    with requests.Session() as http:
        http.trust_env=False
        def call(action, owner, region='us-east-1', body=request):
            return http.post(ee,json={'owner':owner,'request':body},headers={'x-amz-target':'AwsEmulatedEc2.'+action,'Authorization':f'AWS4-HMAC-SHA256 Credential=000000000000/19700101/{region}/ec2/aws4_request, SignedHeaders=host, Signature=local'},timeout=5)
        owner='1'*32
        assert call('ReleaseEksNetwork',owner).status_code==200
        assert call('AcquireEksNetwork',owner).status_code==400
        owner='2'*32
        first=call('AcquireEksNetwork',owner);assert first.status_code==200,first.text
        assert call('AcquireEksNetwork',owner).json()==first.json()
        assert call('AcquireEksNetwork',owner,body=dict(request,name='different')).status_code==400
        assert call('EnsureEksNetwork',owner,region='eu-west-1').status_code==400
        assert call('ReleaseEksNetwork',owner).status_code==200
        assert not owned(client(ee,'ec2'))


@contextmanager
def delayed_ec2(services,tmp_path,ee,action,service="ec2"):
    accepted,release=threading.Event(),threading.Event()
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_POST(self):
            body=self.rfile.read(int(self.headers['content-length']))
            with requests.Session() as http:
                http.trust_env=False
                response=http.post(ee,data=body,headers={k:v for k,v in self.headers.items() if k.lower()!='host'},timeout=5)
            if self.headers.get('x-amz-target','').endswith('.'+action) and not accepted.is_set():
                accepted.set();release.wait(20)
            try:
                self.send_response(response.status_code);self.send_header('content-length',str(len(response.content)));self.end_headers();self.wfile.write(response.content)
            except (BrokenPipeError,ConnectionResetError):pass
    proxy=ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread=threading.Thread(target=proxy.serve_forever,daemon=True);thread.start()
    publish(tmp_path,dict(services.endpoints,**{service:f'http://127.0.0.1:{proxy.server_port}'}))
    try:yield accepted,release
    finally:
        release.set();proxy.shutdown();proxy.server_close();thread.join(timeout=5)
        publish(tmp_path,services.endpoints)


def test_crash_after_acquisition_recovers_orphan_without_holding_database_lock(services,tmp_path):
    _,ee,_=services('ec2');sp,se,sd=launch(services)
    api,ec2=client(se),client(ee,'ec2');request=network(ee)
    with delayed_ec2(services,tmp_path,ee,'AcquireEksNetwork') as (accepted,release):
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending=pool.submit(api.create_cluster,**request)
            assert accepted.wait(10)
            assert api.list_clusters()['clusters']==[] and len(owned(ec2))==1
            sp.kill();sp.wait(timeout=10);release.set()
            with pytest.raises(Exception):pending.result(timeout=10)
        assert count(sd,'eks_networks')==1 and count(sd,'eks_clusters')==0
        sp,_,_=launch(services,discovery=False)
        rejects(ec2.delete_subnet,'DependencyViolation',SubnetId=request['resourcesVpcConfig']['subnetIds'][0])
        assert len(owned(ec2))==1
        sp.kill();sp.wait(timeout=10);launch(services)
        until(lambda:not owned(ec2));assert count(sd,'eks_networks')==0


def test_real_kubernetes_survives_independent_ec2_outage(runtime,services,emulator,tmp_path):
    sp,se,sd,_=runtime;ep,ee,_=services('ec2')
    sp.kill();sp.wait(timeout=15);sp,_,_=start(emulator,'--service-endpoints',str(tmp_path/'endpoints.json'))
    api=client(se);request=network(ee);api.create_cluster(**request)
    cluster=wait(api,'ACTIVE',timeout=600);defaults(client(ee,'ec2'),cluster)
    admin,server=kubernetes(se,tmp_path)
    pod={'apiVersion':'v1','kind':'Pod','metadata':{'name':'independent-network'},'spec':{'containers':[{'name':'app','image':'public.ecr.aws/docker/library/busybox:1.37','command':['sh','-c','echo independent-ec2; sleep 1800']}]}}
    response=admin.post(server+'/api/v1/namespaces/default/pods',json=pod,timeout=20)
    assert response.status_code==201,response.text
    def running():
        current=admin.get(server+'/api/v1/namespaces/default/pods/independent-network',timeout=10).json()
        return current if current.get('status',{}).get('phase')=='Running' else None
    first=eventually(running)
    ep.kill();ep.wait(timeout=10)
    sp.kill();sp.wait(timeout=15);start(emulator)
    wait(api,'ACTIVE',timeout=240)
    assert eventually(running)['metadata']['uid']==first['metadata']['uid']
    assert admin.get(server+'/api/v1/namespaces/default/pods/independent-network/log',timeout=10).text=='independent-ec2\n'
    services('ec2');defaults(client(ee,'ec2'),cluster)
    api.update_cluster_config(name='app',deletionProtection=True)
    rejects(api.delete_cluster,'InvalidParameterException',name='app')
    api.update_cluster_config(name='app',deletionProtection=False)
    api.delete_cluster(name='app');wait(api,'DELETED')
    assert not owned(client(ee,'ec2'))


def test_remote_ownership_survives_adding_local_modules_and_removing_discovery(services,emulator,tmp_path):
    full=os.environ.get('AWS_MOCK_EKS_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_EKS_FULL_BINARY to the current full executable')
    _,ee,_=services('ec2')
    sp,se,sd=start(emulator,'--docker','/usr/bin/true','--service-endpoints',str(tmp_path/'endpoints.json'))
    api,ec2=client(se),client(ee,'ec2');request=network(ee)
    cluster=api.create_cluster(**request,clientRequestToken='created')['cluster'];identity=defaults(ec2,cluster);wait(api,'FAILED')
    sp.kill();sp.wait(timeout=10)
    sp,_,_=emulator(executable=full)
    with sqlite3.connect(sd) as db:
        assert db.execute("SELECT count(*) FROM ec2_resources WHERE kind='security-group' AND json_extract(attributes,'$.eksCluster') IS NOT NULL").fetchone()[0]==0
    api.update_cluster_config(name='app',deletionProtection=False,clientRequestToken='updated')
    assert defaults(ec2,cluster)==identity
    sp.kill();sp.wait(timeout=10)
    sp,_,_=emulator('--docker','/usr/bin/true','--endpoint',se,executable=full)
    assert api.create_cluster(**request,clientRequestToken='created')['cluster']['arn']==cluster['arn']
    assert api.update_cluster_config(name='app',deletionProtection=False,clientRequestToken='updated')['update']['status']=='Successful'
    rejects(api.update_cluster_config,'ServiceDisabled',name='app',deletionProtection=False)
    api.delete_cluster(name='app')
    until(lambda:any('Restore discovery' in issue['message'] for issue in api.describe_cluster(name='app')['cluster']['health']['issues']))
    assert defaults(ec2,cluster)==identity
    sp.kill();sp.wait(timeout=10)
    start(emulator,'--docker','/usr/bin/true','--service-endpoints',str(tmp_path/'endpoints.json'))
    wait(api,'DELETED');assert not owned(ec2) and count(sd,'eks_networks')==0


def test_legacy_local_cluster_retains_network_when_modules_are_removed(services,emulator,tmp_path):
    legacy=os.environ.get('AWS_MOCK_EKS_LEGACY_BINARY')
    if not legacy:pytest.skip('Set AWS_MOCK_EKS_LEGACY_BINARY to the previous full executable')
    _,ee,ed=services('ec2')
    sp,se,sd=emulator('--docker','/usr/bin/true',executable=legacy)
    api,local=client(se),client(se,'ec2');request=network(se)
    cluster=api.create_cluster(**request)['cluster'];identity=defaults(local,cluster);wait(api,'FAILED')
    sp.kill();sp.wait(timeout=10)
    start(emulator,'--docker','/usr/bin/true','--service-endpoints',str(tmp_path/'endpoints.json'))
    api.update_cluster_config(name='app',deletionProtection=False)
    assert api.describe_cluster(name='app')['cluster']['resourcesVpcConfig']['clusterSecurityGroupId']==identity
    assert count(ed,'ec2_eks_networks')==0
    with sqlite3.connect(sd) as db:
        assert db.execute('SELECT json_extract(internal,\'$.networkOwner\') FROM eks_clusters').fetchone()[0] is None
    api.delete_cluster(name='app');wait(api,'DELETED')
    with sqlite3.connect(sd) as db:
        assert not db.execute('SELECT id FROM ec2_resources WHERE id=?',[identity]).fetchall()
        assert db.execute("SELECT count(*) FROM ec2_resources WHERE kind='subnet'").fetchone()[0]>=2
    assert count(ed,'ec2_eks_networks')==0


def test_failed_admission_and_release_resume_after_another_source_crash(services):
    _,ee,ed=services('ec2');sp,se,sd=launch(services)
    api,ec2=client(se),client(ee,'ec2');request=network(ee)
    with sqlite3.connect(sd) as db:db.execute("CREATE TRIGGER fail BEFORE INSERT ON eks_clusters BEGIN SELECT RAISE(FAIL,'admission failure'); END")
    with sqlite3.connect(ed) as db:db.execute("CREATE TRIGGER fail BEFORE UPDATE OF released ON ec2_eks_networks BEGIN SELECT RAISE(FAIL,'release failure'); END")
    rejects(api.create_cluster,'InternalError',**request)
    assert api.list_clusters()['clusters']==[] and len(owned(ec2))==1
    sp.kill();sp.wait(timeout=10);launch(services)
    rejects(ec2.delete_subnet,'DependencyViolation',SubnetId=request['resourcesVpcConfig']['subnetIds'][0])
    with sqlite3.connect(ed) as db:db.execute('DROP TRIGGER fail')
    until(lambda:not owned(ec2));until(lambda:count(sd,'eks_networks')==0)


def test_ec2_release_acknowledgement_survives_source_delete_failure(services):
    _,ee,ed=services('ec2');sp,se,sd=launch(services)
    api,ec2=client(se),client(ee,'ec2');api.create_cluster(**network(ee))
    with sqlite3.connect(sd) as db:db.execute("CREATE TRIGGER fail BEFORE DELETE ON eks_clusters BEGIN SELECT RAISE(FAIL,'source deletion failure'); END")
    api.delete_cluster(name='app')
    until(lambda:not owned(ec2))
    assert api.describe_cluster(name='app')['cluster']['status']=='DELETING'
    assert count(sd,'eks_networks')==1
    sp.kill();sp.wait(timeout=10)
    with sqlite3.connect(sd) as db:db.execute('DROP TRIGGER fail')
    launch(services);wait(api,'DELETED');assert count(sd,'eks_networks')==0
    with sqlite3.connect(ed) as db:assert db.execute('SELECT released FROM ec2_eks_networks').fetchall()==[(1,)]


@pytest.mark.parametrize('change',['tags','recreate'])
def test_delayed_network_repair_preserves_concurrent_cluster_changes(services,tmp_path,change):
    _,ee,_=services('ec2');_,se,_=launch(services)
    api,ec2=client(se),client(ee,'ec2');request=network(ee)
    cluster=api.create_cluster(**request)['cluster'];wait(api,'FAILED')
    with delayed_ec2(services,tmp_path,ee,'EnsureEksNetwork') as (accepted,release):
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending=pool.submit(api.update_cluster_config,name='app',deletionProtection=False,clientRequestToken='repair')
            assert accepted.wait(10)
            if change=='tags':
                api.tag_resource(resourceArn=cluster['arn'],tags={'concurrent':'keep'})
                ec2.create_tags(Resources=[cluster['resourcesVpcConfig']['clusterSecurityGroupId']],Tags=[{'Key':'concurrent','Value':'keep'}])
            else:
                api.delete_cluster(name='app');wait(api,'DELETED')
                replacement=api.create_cluster(**request)['cluster'];wait(api,'FAILED')
                assert replacement['resourcesVpcConfig']['clusterSecurityGroupId']!=cluster['resourcesVpcConfig']['clusterSecurityGroupId']
            release.set()
            if change=='tags':pending.result(timeout=10)
            else:
                with pytest.raises(ClientError) as failure:pending.result(timeout=10)
                assert failure.value.response['Error']['Code']=='ResourceInUseException'
    current=api.describe_cluster(name='app')['cluster']
    if change=='tags':
        assert current['tags']=={'concurrent':'keep'}
        assert {'Key':'concurrent','Value':'keep'} in group(ec2,defaults(ec2,current))['Tags']
    else:
        assert current['resourcesVpcConfig']==replacement['resourcesVpcConfig']
        assert api.list_updates(name='app')['updateIds']==[]
    api.delete_cluster(name='app');wait(api,'DELETED')
