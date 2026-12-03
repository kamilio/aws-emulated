"""Independent IAM protects native load balancer lifetimes and survives failures."""
from concurrent.futures import ThreadPoolExecutor
import os
import sqlite3
import uuid

import pytest
import requests
from botocore.exceptions import ClientError

from test_discovered_logs import services, until
from test_elasticache_discovered_role import ipc
from test_elbv2 import backend, free_port
from test_iam_service_linked import delete
from test_msk_discovered_role import wrong_owner
from test_rds_discovered_credentials import intercepted
from test_rds_discovered_network import count
from test_service_discovery import publish
from test_sns import client

ROLE='AWSServiceRoleForElasticLoadBalancing'
SERVICE='elasticloadbalancing.amazonaws.com'


def network(ec2,region='us-east-1'):
    vpc=ec2.create_vpc(CidrBlock='10.83.0.0/16')['Vpc']['VpcId']
    subnets=[ec2.create_subnet(VpcId=vpc,CidrBlock=f'10.83.{i}.0/24',AvailabilityZone=region+zone)['Subnet']['SubnetId'] for i,zone in enumerate(['a','b'])]
    return vpc,subnets


def owners(services,**scope):
    _,ee,ed=services('ec2');ec2=client(ee,'ec2',**scope)
    ip,ie,idb=services('iam');iam=client(ie,'iam',**scope)
    lp,le,ld=services('elasticloadbalancing');api=client(le,'elbv2',**scope)
    vpc,subnets=network(ec2,scope.get('region','us-east-1'))
    return (ip,iam,idb),(lp,api,ld),(ec2,vpc,subnets,ed)


def create(api,subnets,name='owned',**kwargs):
    return api.create_load_balancer(Name=name,Subnets=subnets,**kwargs)['LoadBalancers'][0]


def usage(iam,arns):
    result=delete(iam,ROLE)[1];regions={}
    for arn in arns:regions.setdefault(arn.split(':')[3],[]).append(arn)
    assert result['Status']=='FAILED',result
    assert result['Reason']['RoleUsageList']==[{'Region':r,'Resources':sorted(v)} for r,v in sorted(regions.items())]


def fixed(api,lb):
    port=free_port()
    listener=api.create_listener(LoadBalancerArn=lb['LoadBalancerArn'],Protocol='HTTP',Port=port,DefaultActions=[{'Type':'fixed-response','FixedResponseConfig':{'StatusCode':'200','MessageBody':'independent IAM'}}])['Listeners'][0]
    session=requests.Session();session.trust_env=False
    return lambda:session.get(f'http://{lb["DNSName"]}:{port}/',timeout=5).text,listener


@pytest.mark.parametrize('account,region,kind',[('000000000000','us-east-1','application'),('111122223333','cn-north-1','network'),('444455556666','us-gov-west-1','application')])
def test_scope_replay_independent_restarts_and_shared_role(services,account,region,kind):
    (ip,iam,idb),(lp,api,ld),(ec2,vpc,subnets,ed)=owners(services,account=account,region=region)
    original=iam.create_service_linked_role(AWSServiceName=SERVICE)['Role']
    lb=create(api,subnets,Type=kind);arn=lb['LoadBalancerArn']
    assert create(api,subnets,Type=kind)==lb
    until(lambda:count(ld,'elbv2_networks')==1)
    usage(iam,[arn]);assert count(idb,'iam_elbv2_roles','released=0')==1
    with sqlite3.connect(ld) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('ec2_resources','iam_resources')").fetchall()
        assert db.execute('SELECT role_id FROM elbv2_roles').fetchone()[0]==original['RoleId']
    for proc,name in [(ip,'iam'),(lp,'elasticloadbalancing')]:
        proc.kill();proc.wait(timeout=15);services(name)
    assert api.describe_load_balancers()['LoadBalancers']==[lb]
    assert iam.get_role(RoleName=ROLE)['Role']['RoleId']==original['RoleId']
    api.delete_load_balancer(LoadBalancerArn=arn)
    until(lambda:count(ld,'elbv2_roles')==0 and count(ld,'elbv2_networks')==0)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'
    for subnet in subnets:ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_vpc(VpcId=vpc)


@pytest.mark.parametrize('fault',['journal','checkpoint','source','destination','collision'])
def test_failed_admission_cleans_role_and_network(services,fault):
    (_,iam,idb),(_,api,ld),(_,_,subnets,ed)=owners(services)
    failures={'journal':(ld,'BEFORE INSERT ON elbv2_roles'),'checkpoint':(ld,'BEFORE UPDATE ON elbv2_roles'),'source':(ld,'BEFORE INSERT ON elbv2_resources'),'destination':(idb,'BEFORE INSERT ON iam_elbv2_roles WHEN NEW.released=0')}
    if fault=='collision':iam.create_role(RoleName=ROLE,AssumeRolePolicyDocument='{"Version":"2012-10-17","Statement":[]}')
    else:
        path,clause=failures[fault]
        with sqlite3.connect(path) as db:db.execute(f"CREATE TRIGGER reject_write {clause} BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    with pytest.raises(ClientError):create(api,subnets)
    assert api.describe_load_balancers()['LoadBalancers']==[]
    until(lambda:count(ld,'elbv2_roles')==0 and count(ld,'elbv2_networks')==0)
    assert count(idb,'iam_elbv2_roles','released=0')==0 and count(ed,'ec2_elbv2_networks','released=0')==0
    if fault!='collision':
        with sqlite3.connect(path) as db:db.execute('DROP TRIGGER reject_write')
    if fault in ['journal','destination']:assert iam.list_roles()['Roles']==[]
    elif fault!='collision':assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


@pytest.mark.parametrize('settings',[{'Scheme':'invalid'},{'IpAddressType':'dualstack'},{'Tags':[{'Key':'duplicate','Value':'one'},{'Key':'duplicate','Value':'two'}]}])
def test_validation_happens_before_iam_mutation(services,settings):
    (_,iam,idb),(_,api,ld),(_,_,subnets,_)=owners(services)
    with pytest.raises(ClientError):create(api,subnets,**settings)
    assert iam.list_roles()['Roles']==[] and count(ld,'elbv2_roles')==0
    until(lambda:count(ld,'elbv2_networks')==0)


@pytest.mark.parametrize('mode',['before','delay'])
def test_crash_fences_delayed_acquisition(services,tmp_path,mode):
    (_,iam,idb),(lp,api,ld),(_,_,subnets,ed)=owners(services)
    with intercepted(services,tmp_path,'AcquireElbv2ServiceRole',mode,'iam') as (accepted,release),ThreadPoolExecutor() as pool:
        pending=pool.submit(create,api,subnets);assert accepted.wait(10)
        lp.kill();lp.wait(timeout=15);publish(tmp_path,services.endpoints)
        services('elasticloadbalancing')
        until(lambda:count(ld,'elbv2_roles')==0 and count(ld,'elbv2_networks')==0)
        release.set()
        with pytest.raises(Exception):pending.result(timeout=15)
    assert api.describe_load_balancers()['LoadBalancers']==[]
    assert count(idb,'iam_elbv2_roles','released=0')==0 and count(ed,'ec2_elbv2_networks','released=0')==0
    if mode=='before':assert iam.list_roles()['Roles']==[]
    else:assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_iam_outage_preserves_real_http_updates_and_restart(services):
    (ip,iam,idb),(lp,api,ld),(_,vpc,subnets,_)=owners(services)
    lb=create(api,subnets);arn=lb['LoadBalancerArn'];original=iam.get_role(RoleName=ROLE)['Role']['RoleId']
    with backend('upstream') as (port,_):
        group=api.create_target_group(Name='traffic',Protocol='HTTP',Port=port,TargetType='ip',VpcId=vpc)['TargetGroups'][0]['TargetGroupArn']
        api.register_targets(TargetGroupArn=group,Targets=[{'Id':'127.0.0.1','Port':port}])
        listen=free_port();api.create_listener(LoadBalancerArn=arn,Protocol='HTTP',Port=listen,DefaultActions=[{'Type':'forward','TargetGroupArn':group}])
        session=requests.Session();session.trust_env=False
        def traffic():assert session.get(f'http://{lb["DNSName"]}:{listen}/hello',timeout=5).json()['backend']=='upstream'
        traffic();ip.kill();ip.wait(timeout=15)
        assert create(api,subnets)==lb
        with pytest.raises(ClientError):create(api,subnets,name='blocked')
        api.add_tags(ResourceArns=[arn],Tags=[{'Key':'during-outage','Value':'kept'}]);traffic()
        lp.kill();lp.wait(timeout=15);services('elasticloadbalancing');traffic()
        api.delete_load_balancer(LoadBalancerArn=arn);api.delete_target_group(TargetGroupArn=group)
        assert api.describe_load_balancers()['LoadBalancers']==[] and count(ld,'elbv2_roles')>=1
        services('iam');until(lambda:count(ld,'elbv2_roles')==0)
        assert iam.get_role(RoleName=ROLE)['Role']['RoleId']==original
        assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


@pytest.mark.parametrize('action',['AcquireElbv2ServiceRole','ReleaseElbv2ServiceRole'])
def test_wrong_acknowledgement_keeps_cleanup_intent(services,tmp_path,action):
    (_,iam,idb),(_,api,ld),(_,_,subnets,_)=owners(services)
    if action.startswith('Release'):arn=create(api,subnets)['LoadBalancerArn']
    with wrong_owner(services,tmp_path,action):
        if action.startswith('Acquire'):
            with pytest.raises(ClientError):create(api,subnets)
        else:
            api.delete_load_balancer(LoadBalancerArn=arn)
            assert count(ld,'elbv2_roles')==1
            assert count(idb,'iam_elbv2_roles','released=1')==1
    until(lambda:count(ld,'elbv2_roles')==0)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_protocol_scope_release_before_acquire_and_regional_dependencies(services):
    _,ie,idb=services('iam');iam=client(ie,'iam')
    owner='arn:aws:elasticloadbalancing:us-east-1:000000000000:loadbalancer/app/owned/'+uuid.uuid4().hex[:16]
    body={'Owner':owner}
    for scope in [{'account':'111111111111'},{'region':'eu-west-1'},{'region':'cn-north-1'}]:
        for action in ['AcquireElbv2ServiceRole','ReleaseElbv2ServiceRole']:
            assert ipc(ie,action,body,**scope).status_code==400
    first=ipc(ie,'AcquireElbv2ServiceRole',body);assert first.status_code==200
    assert ipc(ie,'AcquireElbv2ServiceRole',body).json()==first.json()
    other=owner.replace('us-east-1','eu-west-1')
    assert ipc(ie,'AcquireElbv2ServiceRole',{'Owner':other},region='eu-west-1').status_code==200
    usage(iam,[owner,other])
    for arn in [owner,other]:
        assert ipc(ie,'ReleaseElbv2ServiceRole',{'Owner':arn},region=arn.split(':')[3]).status_code==200
    assert ipc(ie,'AcquireElbv2ServiceRole',body).status_code==400
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'
    later={'Owner':owner.replace('/owned/','/later/')}
    assert ipc(ie,'ReleaseElbv2ServiceRole',later).status_code==200
    assert ipc(ie,'AcquireElbv2ServiceRole',later).status_code==400
    assert iam.list_roles()['Roles']==[]


def test_failed_release_checkpoint_and_recreated_name_keep_separate_lifetimes(services):
    (_,iam,idb),(lp,api,ld),(_,_,subnets,_)=owners(services)
    old=create(api,subnets)['LoadBalancerArn']
    with sqlite3.connect(ld) as db:db.execute("CREATE TRIGGER reject_release BEFORE DELETE ON elbv2_roles BEGIN SELECT RAISE(ABORT,'failed checkpoint'); END")
    api.delete_load_balancer(LoadBalancerArn=old)
    assert count(ld,'elbv2_roles')==1 and count(idb,'iam_elbv2_roles','released=0')==0
    new=create(api,subnets)['LoadBalancerArn'];assert old!=new;usage(iam,[new])
    lp.kill();lp.wait(timeout=15)
    with sqlite3.connect(ld) as db:db.execute('DROP TRIGGER reject_release')
    services('elasticloadbalancing');until(lambda:count(ld,'elbv2_roles')==1);usage(iam,[new])
    api.delete_load_balancer(LoadBalancerArn=new);assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


@pytest.mark.parametrize('initial_local',[False,True])
def test_module_changes_retain_original_role_owner(emulator,services,tmp_path,initial_local):
    combined=os.environ.get('AWS_MOCK_ELBV2_IAM_BINARY');reduced=os.environ.get('AWS_MOCK_ELASTICLOADBALANCING_BINARY')
    if not combined or not reduced:pytest.skip('Set standalone and combined ELBv2/IAM binaries')
    _,ee,_=services('ec2');_,ie,idb=services('iam');remote=client(ie,'iam')
    process,endpoint,ld=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=combined if initial_local else reduced)
    api=client(endpoint,'elbv2');local=client(endpoint,'iam');ec2=client(endpoint if initial_local else ee,'ec2')
    _,subnets=network(ec2);lb=create(api,subnets);arn=lb['LoadBalancerArn'];traffic,_=fixed(api,lb)
    owner=local if initial_local else remote;identity=owner.get_role(RoleName=ROLE)['Role']['RoleId']
    process.kill();process.wait(timeout=15);process,_,_=emulator(executable=reduced if initial_local else combined)
    assert traffic()=='independent IAM'
    if initial_local:
        assert count(ld,'elbv2_roles')==0 and remote.list_roles()['Roles']==[]
        process.kill();process.wait(timeout=15);emulator(executable=combined);usage(local,[arn])
    else:
        local.create_service_linked_role(AWSServiceName=SERVICE);assert delete(local,ROLE)[1]['Status']=='SUCCEEDED'
        usage(remote,[arn]);assert create(api,subnets)==lb
    assert owner.get_role(RoleName=ROLE)['Role']['RoleId']==identity
    api.delete_load_balancer(LoadBalancerArn=arn);until(lambda:count(ld,'elbv2_roles')==0)
    assert delete(owner,ROLE)[1]['Status']=='SUCCEEDED'


@pytest.mark.parametrize('mode',['before','delay'])
def test_interrupted_adoption_preserves_existing_listener(services,tmp_path,mode):
    _,ee,_=services('ec2');_,subnets=network(client(ee,'ec2'))
    lp,le,ld=services('elasticloadbalancing');api=client(le,'elbv2');lb=create(api,subnets);traffic,_=fixed(api,lb)
    lp.kill();lp.wait(timeout=15);_,ie,idb=services('iam');iam=client(ie,'iam')
    with intercepted(services,tmp_path,'AcquireElbv2ServiceRole',mode,'iam') as (accepted,release):
        lp,_,_=services('elasticloadbalancing');assert accepted.wait(10)
        assert traffic()=='independent IAM'
        lp.kill();lp.wait(timeout=15);publish(tmp_path,services.endpoints);services('elasticloadbalancing')
        until(lambda:count(idb,'iam_elbv2_roles','released=0')==1);release.set()
    assert api.describe_load_balancers()['LoadBalancers']==[lb] and traffic()=='independent IAM'
    usage(iam,[lb['LoadBalancerArn']]);api.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_local_network_revalidated_after_iam_await(emulator,services,tmp_path):
    binary=os.environ.get('AWS_MOCK_ELBV2_EC2_BINARY')
    if not binary:pytest.skip('Set ELBv2/EC2 executable without IAM')
    _,ie,idb=services('iam');iam=client(ie,'iam')
    _,endpoint,ld=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=binary)
    api=client(endpoint,'elbv2');ec2=client(endpoint,'ec2');_,subnets=network(ec2)
    with intercepted(services,tmp_path,'AcquireElbv2ServiceRole','delay','iam') as (accepted,release),ThreadPoolExecutor() as pool:
        pending=pool.submit(create,api,subnets);assert accepted.wait(10)
        ec2.delete_subnet(SubnetId=subnets[0]);release.set()
        with pytest.raises(ClientError):pending.result(timeout=15)
    assert api.describe_load_balancers()['LoadBalancers']==[]
    until(lambda:count(ld,'elbv2_roles')==0);assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_pre_role_upgrade_adopts_without_changing_endpoints(services,monkeypatch):
    previous=os.environ.get('AWS_MOCK_ELBV2_PRE_ROLE_BINARY');current=os.environ.get('AWS_MOCK_ELASTICLOADBALANCING_BINARY')
    if not previous or not current:pytest.skip('Set pre-role and current ELBv2 executables')
    monkeypatch.setenv('AWS_MOCK_ELASTICLOADBALANCING_BINARY',previous)
    (_,iam,idb),(lp,api,ld),(_,_,subnets,_)=owners(services)
    lb=create(api,subnets);traffic,_=fixed(api,lb);assert iam.list_roles()['Roles']==[]
    lp.kill();lp.wait(timeout=15);monkeypatch.setenv('AWS_MOCK_ELASTICLOADBALANCING_BINARY',current);services('elasticloadbalancing')
    until(lambda:count(idb,'iam_elbv2_roles','released=0')==1)
    assert api.describe_load_balancers()['LoadBalancers']==[lb] and traffic()=='independent IAM'
    usage(iam,[lb['LoadBalancerArn']]);api.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_idempotent_delete_in_other_scope_does_not_release_active_owner(services):
    (_,iam,idb),(_,api,ld),(_,_,subnets,_)=owners(services)
    arn=create(api,subnets)['LoadBalancerArn']
    for scope in [{'account':'111111111111'},{'region':'eu-west-1'}]:
        client(api.meta.endpoint_url,'elbv2',**scope).delete_load_balancer(LoadBalancerArn=arn)
        usage(iam,[arn]);assert count(ld,'elbv2_roles')==1
    api.delete_load_balancer(LoadBalancerArn=arn);assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_deletion_protection_and_failed_delete_keep_role_dependency(services):
    (_,iam,idb),(_,api,ld),(_,_,subnets,_)=owners(services)
    arn=create(api,subnets)['LoadBalancerArn']
    api.modify_load_balancer_attributes(LoadBalancerArn=arn,Attributes=[{'Key':'deletion_protection.enabled','Value':'true'}])
    with pytest.raises(ClientError,match='OperationNotPermitted'):api.delete_load_balancer(LoadBalancerArn=arn)
    usage(iam,[arn])
    api.modify_load_balancer_attributes(LoadBalancerArn=arn,Attributes=[{'Key':'deletion_protection.enabled','Value':'false'}])
    with sqlite3.connect(ld) as db:db.execute("CREATE TRIGGER reject_delete BEFORE DELETE ON elbv2_resources BEGIN SELECT RAISE(ABORT,'failed delete'); END")
    with pytest.raises(ClientError):api.delete_load_balancer(LoadBalancerArn=arn)
    usage(iam,[arn]);assert count(idb,'iam_elbv2_roles','released=0')==1
    with sqlite3.connect(ld) as db:db.execute('DROP TRIGGER reject_delete')
    api.delete_load_balancer(LoadBalancerArn=arn);assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_concurrent_creation_replays_share_one_role_reference(services):
    (_,iam,idb),(_,api,ld),(_,_,subnets,_)=owners(services)
    with ThreadPoolExecutor(max_workers=6) as pool:results=list(pool.map(lambda _:create(api,subnets),range(6)))
    assert all(lb==results[0] for lb in results)
    assert count(ld,'elbv2_roles')==1 and count(idb,'iam_elbv2_roles','released=0')==1
    usage(iam,[results[0]['LoadBalancerArn']])
    api.delete_load_balancer(LoadBalancerArn=results[0]['LoadBalancerArn']);assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_account_role_collision_does_not_starve_other_adoptions(services):
    _,ee,_=services('ec2');lp,le,ld=services('elasticloadbalancing')
    arns=[]
    for account in ['111111111111','222222222222']:
        _,subnets=network(client(ee,'ec2',account=account))
        arns.append(create(client(le,'elbv2',account=account),subnets)['LoadBalancerArn'])
    lp.kill();lp.wait(timeout=15);_,ie,idb=services('iam')
    bad=client(ie,'iam',account='111111111111');good=client(ie,'iam',account='222222222222')
    bad.create_role(RoleName=ROLE,AssumeRolePolicyDocument='{"Version":"2012-10-17","Statement":[]}')
    services('elasticloadbalancing')
    until(lambda:count(idb,'iam_elbv2_roles',"account='222222222222' AND released=0")==1,timeout=4)
    usage(good,[arns[1]])
    assert count(idb,'iam_elbv2_roles',"account='111111111111' AND released=0")==0
    for arn in arns:client(le,'elbv2',account=arn.split(':')[4]).delete_load_balancer(LoadBalancerArn=arn)
    until(lambda:count(ld,'elbv2_roles')==0)
    assert delete(good,ROLE)[1]['Status']=='SUCCEEDED';bad.delete_role(RoleName=ROLE)
