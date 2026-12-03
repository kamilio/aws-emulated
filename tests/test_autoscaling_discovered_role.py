"""Independent IAM ownership follows Auto Scaling group and role-assignment lifetimes."""
from concurrent.futures import ThreadPoolExecutor
import os
import sqlite3
import uuid

import pytest
from botocore.exceptions import ClientError

from test_autoscaling import network, wait_for
from test_autoscaling_discovered_ec2 import group, members, guest_application, instances
from test_discovered_logs import services, until
from test_elasticache_discovered_role import ipc
from test_iam_service_linked import delete
from test_instances import AMI, vm_tools
from test_rds_discovered_credentials import intercepted
from test_rds_discovered_network import count
from test_service_discovery import publish
from test_sns import client

ROLE='AWSServiceRoleForAutoScaling'
SERVICE='autoscaling.amazonaws.com'


def request(subnet,template,name='workers',**kwargs):
    return dict(AutoScalingGroupName=name,MinSize=0,MaxSize=3,DesiredCapacity=0,VPCZoneIdentifier=subnet,LaunchTemplate={'LaunchTemplateId':template,'Version':'$Latest'},**kwargs)


def owners(services,**scope):
    _,ee,ed=services('ec2');ec2=client(ee,'ec2',**scope)
    ip,ie,idb=services('iam');iam=client(ie,'iam',**scope)
    ap,ae,ad=services('autoscaling');api=client(ae,'autoscaling',**scope)
    vpc,subnet,template=network(ec2)
    return (ip,iam,idb),(ap,api,ad),(ec2,vpc,subnet,template,ed)


def binding(database):
    with sqlite3.connect(database) as db:return db.execute('SELECT role_token FROM autoscaling_groups').fetchone()[0]


def usage(iam,arns,name=ROLE):
    result=delete(iam,name)[1];regions={}
    for arn in arns:regions.setdefault(arn.split(':')[3],[]).append(arn)
    assert result['Status']=='FAILED',result
    assert result['Reason']['RoleUsageList']==[{'Region':r,'Resources':sorted(v)} for r,v in sorted(regions.items())]


def remove(api,database):
    api.delete_auto_scaling_group(AutoScalingGroupName='workers',ForceDelete=True)
    until(lambda:not api.describe_auto_scaling_groups()['AutoScalingGroups'])
    until(lambda:count(database,'autoscaling_roles')==0)


@pytest.mark.parametrize('account,region',[('000000000000','us-east-1'),('111122223333','cn-north-1'),('444455556666','us-gov-west-1')])
def test_default_custom_and_return_assignments_scope_and_restart(services,account,region):
    (ip,iam,idb),(ap,api,ad),(_,_,subnet,template,_)=owners(services,account=account,region=region)
    api.create_auto_scaling_group(**request(subnet,template));arn=group(api)['AutoScalingGroupARN'];first=binding(ad)
    original=iam.get_role(RoleName=ROLE)['Role'];usage(iam,[arn])
    custom=iam.create_service_linked_role(AWSServiceName=SERVICE,CustomSuffix='workers')['Role']
    for selected in [custom,original,custom]:
        api.update_auto_scaling_group(AutoScalingGroupName='workers',ServiceLinkedRoleARN=selected['Arn'])
        assert group(api)['ServiceLinkedRoleARN']==selected['Arn'] and binding(ad)!=first
        first=binding(ad);until(lambda:count(ad,'autoscaling_roles')==1)
        usage(iam,[arn],selected['RoleName'])
    assert count(idb,'iam_autoscaling_roles','released=0')==1
    before=group(api)
    for proc,name in [(ip,'iam'),(ap,'autoscaling')]:
        proc.kill();proc.wait(timeout=15);services(name)
    assert group(api)==before and iam.get_role(RoleName=custom['RoleName'])['Role']['RoleId']==custom['RoleId']
    with sqlite3.connect(ad) as db:assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('iam_resources','ec2_resources')").fetchall()
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'
    remove(api,ad);assert delete(iam,custom['RoleName'])[1]['Status']=='SUCCEEDED'


@pytest.mark.parametrize('fault',['journal','checkpoint','source','destination','collision'])
def test_failed_creation_never_publishes_partial_group(services,fault):
    (_,iam,idb),(_,api,ad),(_,_,subnet,template,_)=owners(services)
    failures={'journal':(ad,'BEFORE INSERT ON autoscaling_roles'),'checkpoint':(ad,'BEFORE UPDATE ON autoscaling_roles'),'source':(ad,'BEFORE INSERT ON autoscaling_groups'),'destination':(idb,'BEFORE INSERT ON iam_autoscaling_roles WHEN NEW.released=0')}
    if fault=='collision':iam.create_role(RoleName=ROLE,AssumeRolePolicyDocument='{"Version":"2012-10-17","Statement":[]}')
    else:
        path,clause=failures[fault]
        with sqlite3.connect(path) as db:db.execute(f"CREATE TRIGGER reject_write {clause} BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    with pytest.raises(ClientError):api.create_auto_scaling_group(**request(subnet,template))
    assert api.describe_auto_scaling_groups()['AutoScalingGroups']==[]
    until(lambda:count(ad,'autoscaling_roles')==0)
    assert count(idb,'iam_autoscaling_roles','released=0')==0
    if fault!='collision':
        with sqlite3.connect(path) as db:db.execute('DROP TRIGGER reject_write')
    if fault in ['journal','destination']:assert iam.list_roles()['Roles']==[]
    elif fault!='collision':assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_invalid_settings_and_missing_custom_roles_do_not_create_default(services):
    (_,iam,idb),(_,api,ad),(_,_,subnet,template,_)=owners(services)
    default='arn:aws:iam::000000000000:role/aws-service-role/autoscaling.amazonaws.com/'+ROLE
    for change in [dict(MinSize=4,MaxSize=1),dict(ServiceLinkedRoleARN=default+'_missing'),dict(ServiceLinkedRoleARN=default.replace('000000000000','111111111111')),dict(ServiceLinkedRoleARN=default.replace(SERVICE,'ecs.amazonaws.com'))]:
        with pytest.raises(ClientError):api.create_auto_scaling_group(**(request(subnet,template)|change))
    until(lambda:count(ad,'autoscaling_roles')==0)
    assert iam.list_roles()['Roles']==[] and not api.describe_auto_scaling_groups()['AutoScalingGroups']


@pytest.mark.parametrize('fault',['checkpoint','group'])
def test_failed_switch_preserves_previous_role_and_settings(services,fault):
    (_,iam,idb),(_,api,ad),(_,_,subnet,template,_)=owners(services)
    api.create_auto_scaling_group(**request(subnet,template));before=group(api);token=binding(ad)
    custom=iam.create_service_linked_role(AWSServiceName=SERVICE,CustomSuffix='workers')['Role']
    table='autoscaling_roles' if fault=='checkpoint' else 'autoscaling_groups'
    with sqlite3.connect(ad) as db:db.execute(f"CREATE TRIGGER reject_update BEFORE UPDATE ON {table} BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    with pytest.raises(ClientError):api.update_auto_scaling_group(AutoScalingGroupName='workers',ServiceLinkedRoleARN=custom['Arn'],DefaultCooldown=17)
    with sqlite3.connect(ad) as db:db.execute('DROP TRIGGER reject_update')
    until(lambda:count(ad,'autoscaling_roles')==1)
    assert group(api)==before and binding(ad)==token
    usage(iam,[before['AutoScalingGroupARN']]);assert delete(iam,custom['RoleName'])[1]['Status']=='SUCCEEDED'
    remove(api,ad);assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


@pytest.mark.parametrize('mode',['before','delay'])
@pytest.mark.parametrize('updating',[False,True])
def test_crash_fences_uncommitted_assignment(services,tmp_path,mode,updating):
    (_,iam,idb),(ap,api,ad),(_,_,subnet,template,_)=owners(services)
    if updating:
        api.create_auto_scaling_group(**request(subnet,template));before=group(api)
        custom=iam.create_service_linked_role(AWSServiceName=SERVICE,CustomSuffix='new')['Role']
        call=lambda:api.update_auto_scaling_group(AutoScalingGroupName='workers',ServiceLinkedRoleARN=custom['Arn'])
    else:call=lambda:api.create_auto_scaling_group(**request(subnet,template))
    with intercepted(services,tmp_path,'AcquireAutoScalingServiceRole',mode,'iam') as (accepted,release),ThreadPoolExecutor() as pool:
        pending=pool.submit(call);assert accepted.wait(10)
        ap.kill();ap.wait(timeout=15);publish(tmp_path,services.endpoints);services('autoscaling')
        until(lambda:count(ad,'autoscaling_roles')==int(updating));release.set()
        with pytest.raises(Exception):pending.result(timeout=15)
    assert count(idb,'iam_autoscaling_roles','released=0')==int(updating)
    if updating:
        assert group(api)==before;usage(iam,[before['AutoScalingGroupARN']]);assert delete(iam,custom['RoleName'])[1]['Status']=='SUCCEEDED'
        remove(api,ad);assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'
    else:assert not api.describe_auto_scaling_groups()['AutoScalingGroups']


def test_concurrent_tags_during_role_change_are_not_overwritten(services,tmp_path):
    (_,iam,idb),(_,api,ad),(_,_,subnet,template,_)=owners(services)
    api.create_auto_scaling_group(**request(subnet,template));arn=group(api)['AutoScalingGroupARN']
    custom=iam.create_service_linked_role(AWSServiceName=SERVICE,CustomSuffix='new')['Role']
    with intercepted(services,tmp_path,'AcquireAutoScalingServiceRole','delay','iam') as (accepted,release),ThreadPoolExecutor() as pool:
        pending=pool.submit(api.update_auto_scaling_group,AutoScalingGroupName='workers',ServiceLinkedRoleARN=custom['Arn']);assert accepted.wait(10)
        api.create_or_update_tags(Tags=[{'ResourceId':'workers','ResourceType':'auto-scaling-group','Key':'concurrent','Value':'kept'}]);release.set()
        with pytest.raises(ClientError,match='ResourceContention'):pending.result(timeout=15)
    assert group(api)['Tags'][0]['Value']=='kept';usage(iam,[arn])
    until(lambda:count(ad,'autoscaling_roles')==1)
    assert delete(iam,custom['RoleName'])[1]['Status']=='SUCCEEDED';remove(api,ad)


@pytest.mark.parametrize('mode',['before','delay'])
def test_interrupted_adoption_preserves_group_metadata(services,tmp_path,mode):
    _,ee,_=services('ec2');_,subnet,template=network(client(ee,'ec2'))
    ap,ae,ad=services('autoscaling');api=client(ae,'autoscaling');api.create_auto_scaling_group(**request(subnet,template));before=group(api)
    ap.kill();ap.wait(timeout=15);_,ie,idb=services('iam');iam=client(ie,'iam')
    with intercepted(services,tmp_path,'AcquireAutoScalingServiceRole',mode,'iam') as (accepted,release):
        ap,_,_=services('autoscaling');assert accepted.wait(10)
        api.create_or_update_tags(Tags=[{'ResourceId':'workers','ResourceType':'auto-scaling-group','Key':'concurrent','Value':'kept'}]);token=binding(ad)
        ap.kill();ap.wait(timeout=15);publish(tmp_path,services.endpoints);services('autoscaling')
        until(lambda:count(idb,'iam_autoscaling_roles','released=0')==1);release.set()
    assert binding(ad)==token and group(api)['AutoScalingGroupARN']==before['AutoScalingGroupARN']
    assert group(api)['Tags'][0]['Value']=='kept';usage(iam,[before['AutoScalingGroupARN']]);remove(api,ad)


@pytest.mark.parametrize('action',['AcquireAutoScalingServiceRole','ReleaseAutoScalingServiceRole'])
def test_wrong_acknowledgement_keeps_cleanup_intent(services,tmp_path,action):
    (_,iam,idb),(_,api,ad),(_,_,subnet,template,_)=owners(services)
    if action.startswith('Release'):api.create_auto_scaling_group(**request(subnet,template))
    with intercepted(services,tmp_path,action,'wrong','iam'):
        if action.startswith('Acquire'):
            with pytest.raises(ClientError):api.create_auto_scaling_group(**request(subnet,template))
        else:
            api.delete_auto_scaling_group(AutoScalingGroupName='workers');until(lambda:not api.describe_auto_scaling_groups()['AutoScalingGroups'])
            until(lambda:count(idb,'iam_autoscaling_roles','released=1')==1);assert count(ad,'autoscaling_roles')==1
    until(lambda:count(ad,'autoscaling_roles')==0)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_protocol_scope_role_binding_replay_and_tombstones(services):
    _,ie,idb=services('iam');iam=client(ie,'iam')
    custom=iam.create_service_linked_role(AWSServiceName=SERVICE,CustomSuffix='new')['Role']
    body={'Token':str(uuid.uuid4()),'Owner':f'arn:aws:autoscaling:us-east-1:000000000000:autoScalingGroup:{uuid.uuid4()}:autoScalingGroupName/workers','RoleArn':custom['Arn']}
    first=ipc(ie,'AcquireAutoScalingServiceRole',body);assert first.status_code==200
    assert ipc(ie,'AcquireAutoScalingServiceRole',body).json()==first.json()
    for changed in [dict(body,RoleArn=custom['Arn']+'_other'),dict(body,Owner=body['Owner']+'other')]:
        assert ipc(ie,'AcquireAutoScalingServiceRole',changed).status_code==400
    for scope in [{'account':'111111111111'},{'region':'eu-west-1'},{'region':'cn-north-1'}]:
        assert ipc(ie,'AcquireAutoScalingServiceRole',body,**scope).status_code==400
    usage(iam,[body['Owner']],custom['RoleName'])
    assert ipc(ie,'ReleaseAutoScalingServiceRole',{'Token':body['Token']}).status_code==200
    assert ipc(ie,'AcquireAutoScalingServiceRole',body).status_code==400
    assert delete(iam,custom['RoleName'])[1]['Status']=='SUCCEEDED'
    body['Token']=str(uuid.uuid4());assert ipc(ie,'ReleaseAutoScalingServiceRole',{'Token':body['Token']}).status_code==200
    assert ipc(ie,'AcquireAutoScalingServiceRole',body).status_code==400
    assert iam.list_roles()['Roles']==[]


@pytest.mark.parametrize('initial_local',[False,True])
def test_module_changes_preserve_original_owner(emulator,services,tmp_path,initial_local):
    combined=os.environ.get('AWS_MOCK_ASG_IAM_BINARY');reduced=os.environ.get('AWS_MOCK_AUTOSCALING_BINARY')
    if not combined or not reduced:pytest.skip('Set combined and standalone Auto Scaling executables')
    _,ee,_=services('ec2');_,ie,idb=services('iam');remote=client(ie,'iam')
    ap,ae,ad=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=combined if initial_local else reduced)
    api=client(ae,'autoscaling');local=client(ae,'iam');ec2=client(ae if initial_local else ee,'ec2')
    _,subnet,template=network(ec2);api.create_auto_scaling_group(**request(subnet,template));arn=group(api)['AutoScalingGroupARN']
    owner=local if initial_local else remote;identity=owner.get_role(RoleName=ROLE)['Role']['RoleId']
    ap.kill();ap.wait(timeout=15);ap,_,_=emulator(executable=reduced if initial_local else combined)
    if initial_local:
        assert count(ad,'autoscaling_roles')==0 and remote.list_roles()['Roles']==[]
        ap.kill();ap.wait(timeout=15);emulator(executable=combined);usage(local,[arn])
    else:
        local.create_service_linked_role(AWSServiceName=SERVICE);assert delete(local,ROLE)[1]['Status']=='SUCCEEDED'
        api.update_auto_scaling_group(AutoScalingGroupName='workers',DefaultCooldown=17);usage(remote,[arn])
    assert owner.get_role(RoleName=ROLE)['Role']['RoleId']==identity
    remove(api,ad);assert delete(owner,ROLE)[1]['Status']=='SUCCEEDED'


def test_native_guests_scale_and_survive_iam_outage(services,vm_tools):
    qemu,img,image=vm_tools
    ep,ee,ed=services('ec2','--qemu',qemu,'--qemu-img',img,'--ec2-image',f'{AMI}={image}');ec2=client(ee,'ec2')
    ip,ie,idb=services('iam');iam=client(ie,'iam');ap,ae,ad=services('autoscaling');api=client(ae,'autoscaling')
    vpc,subnet,template=network(ec2);version,application=guest_application(ec2,vpc,subnet,template);version('independent IAM')
    api.create_auto_scaling_group(**request(subnet,template));arn=group(api)['AutoScalingGroupARN'];identity=iam.get_role(RoleName=ROLE)['Role']['RoleId']
    api.set_desired_capacity(AutoScalingGroupName='workers',DesiredCapacity=1);iid=members(api,1)[0]['InstanceId'];assert application(iid)=='independent IAM'
    ip.kill();ip.wait(timeout=15)
    api.update_auto_scaling_group(AutoScalingGroupName='workers',DefaultCooldown=0)
    api.set_desired_capacity(AutoScalingGroupName='workers',DesiredCapacity=2);ids={v['InstanceId'] for v in members(api,2)};assert iid in ids
    for instance in ids:assert application(instance)=='independent IAM'
    ap.kill();ap.wait(timeout=15);services('autoscaling');assert {v['InstanceId'] for v in members(api,2)}==ids
    api.delete_auto_scaling_group(AutoScalingGroupName='workers',ForceDelete=True)
    until(lambda:not api.describe_auto_scaling_groups()['AutoScalingGroups'],timeout=120)
    assert instances(ec2)==[] and count(ad,'autoscaling_roles')==1
    services('iam');until(lambda:count(ad,'autoscaling_roles')==0)
    assert iam.get_role(RoleName=ROLE)['Role']['RoleId']==identity and delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def managed_request(services):
    _,ee,_=services('ec2');_,subnet,template=network(client(ee,'ec2'))
    ap,ae,ad=services('autoscaling');api=client(ae,'autoscaling')
    api.create_auto_scaling_group(**request(subnet,template));doc=group(api)
    api.delete_auto_scaling_group(AutoScalingGroupName='workers');until(lambda:not api.describe_auto_scaling_groups()['AutoScalingGroups'])
    owner=uuid.uuid4().hex;name='eks-workers-'+owner
    doc['AutoScalingGroupName']=name
    doc['AutoScalingGroupARN']=f'arn:aws:autoscaling:us-east-1:000000000000:autoScalingGroup:{uuid.uuid4()}:autoScalingGroupName/{name}'
    doc['CreatedTime']=doc['CreatedTime'].isoformat()
    private={'eks':{'runtime':'eks','cluster':'app','nodegroup':'workers','groupId':owner,'remote':True},'memberTimes':{},'nextAttempt':0,'createdWithTargets':[]}
    return (ap,api,ad),{'owner':owner,'token':uuid.uuid4().hex,'sequence':1,'create':{'group':doc,'internal':private}}


def handoff(endpoint,action,body):
    import requests
    return requests.post(endpoint,json=body,headers={'x-amz-target':'AwsEmulatedAutoScaling.'+action},timeout=15)


@pytest.mark.parametrize('fault',['collision','outage'])
def test_managed_handoff_waits_for_role_admission_and_recovers(services,fault):
    (_,api,ad),body=managed_request(services)
    ip,ie,idb=services('iam');iam=client(ie,'iam')
    if fault=='collision':iam.create_role(RoleName=ROLE,AssumeRolePolicyDocument='{"Version":"2012-10-17","Statement":[]}')
    else:ip.kill();ip.wait(timeout=15)
    failed=handoff(api.meta.endpoint_url,'ReserveEksScaling',body);assert failed.status_code>=400,failed.text
    provisional=api.describe_auto_scaling_groups()['AutoScalingGroups'];assert len(provisional)==1 and provisional[0]['Instances']==[]
    assert handoff(api.meta.endpoint_url,'FinishEksScaling',dict(body,result=None)).status_code==200
    if fault=='collision':iam.delete_role(RoleName=ROLE)
    else:services('iam')
    body.update(token=uuid.uuid4().hex,sequence=2)
    ready=handoff(api.meta.endpoint_url,'ReserveEksScaling',body);assert ready.status_code==200,ready.text
    snapshot=ready.json();usage(iam,[snapshot[0]['AutoScalingGroupARN']])
    assert count(idb,'iam_autoscaling_roles','released=0')==1
    deleted=handoff(api.meta.endpoint_url,'FinishEksScaling',dict(body,result={'group':snapshot[0],'internal':snapshot[1],'delete':True}));assert deleted.status_code==200,deleted.text
    until(lambda:count(ad,'autoscaling_roles')==0)
    assert not api.describe_auto_scaling_groups()['AutoScalingGroups'] and delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_managed_reservation_crash_retains_one_role_binding(services,tmp_path):
    (ap,api,ad),body=managed_request(services);_,ie,idb=services('iam');iam=client(ie,'iam')
    with intercepted(services,tmp_path,'AcquireAutoScalingServiceRole','delay','iam') as (accepted,release),ThreadPoolExecutor() as pool:
        pending=pool.submit(handoff,api.meta.endpoint_url,'ReserveEksScaling',body);assert accepted.wait(10)
        token=binding(ad);ap.kill();ap.wait(timeout=15);publish(tmp_path,services.endpoints);services('autoscaling')
        until(lambda:count(idb,'iam_autoscaling_roles','released=0')==1);release.set()
        with pytest.raises(Exception):pending.result(timeout=15)
    replay=handoff(api.meta.endpoint_url,'ReserveEksScaling',body);assert replay.status_code==200,replay.text
    assert binding(ad)==token and count(ad,'autoscaling_roles')==1
    snapshot=replay.json();usage(iam,[snapshot[0]['AutoScalingGroupARN']])
    result={'group':snapshot[0],'internal':snapshot[1],'delete':True}
    assert handoff(api.meta.endpoint_url,'FinishEksScaling',dict(body,result=result)).status_code==200
    until(lambda:count(ad,'autoscaling_roles')==0);assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_account_collision_does_not_starve_other_group_adoptions(services):
    _,ee,_=services('ec2');ap,ae,ad=services('autoscaling');apis=[];arns=[]
    for account in ['111111111111','222222222222']:
        _,subnet,template=network(client(ee,'ec2',account=account));api=client(ae,'autoscaling',account=account)
        api.create_auto_scaling_group(**request(subnet,template));apis.append(api);arns.append(group(api)['AutoScalingGroupARN'])
    ap.kill();ap.wait(timeout=15);_,ie,idb=services('iam');bad=client(ie,'iam',account='111111111111');good=client(ie,'iam',account='222222222222')
    bad.create_role(RoleName=ROLE,AssumeRolePolicyDocument='{"Version":"2012-10-17","Statement":[]}');services('autoscaling')
    until(lambda:count(idb,'iam_autoscaling_roles',"account='222222222222' AND released=0")==1,timeout=4);usage(good,[arns[1]])
    for api in apis:api.delete_auto_scaling_group(AutoScalingGroupName='workers')
    until(lambda:count(ad,'autoscaling_roles')==0)
    assert delete(good,ROLE)[1]['Status']=='SUCCEEDED';bad.delete_role(RoleName=ROLE)


def test_pre_role_upgrade_preserves_group_identity_and_settings(services,monkeypatch):
    previous=os.environ.get('AWS_MOCK_ASG_PRE_ROLE_BINARY');current=os.environ.get('AWS_MOCK_AUTOSCALING_BINARY')
    if not previous or not current:pytest.skip('Set previous and current standalone Auto Scaling executables')
    monkeypatch.setenv('AWS_MOCK_AUTOSCALING_BINARY',previous)
    (_,iam,idb),(ap,api,ad),(_,_,subnet,template,_)=owners(services)
    api.create_auto_scaling_group(**request(subnet,template));before=group(api);assert iam.list_roles()['Roles']==[]
    ap.kill();ap.wait(timeout=15);monkeypatch.setenv('AWS_MOCK_AUTOSCALING_BINARY',current);services('autoscaling')
    until(lambda:count(idb,'iam_autoscaling_roles','released=0')==1)
    assert group(api)==before;usage(iam,[before['AutoScalingGroupARN']]);remove(api,ad)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_failed_release_checkpoint_does_not_unprotect_recreated_group(services):
    (_,iam,idb),(ap,api,ad),(_,_,subnet,template,_)=owners(services)
    api.create_auto_scaling_group(**request(subnet,template));old=group(api)['AutoScalingGroupARN']
    with sqlite3.connect(ad) as db:db.execute("CREATE TRIGGER reject_release BEFORE DELETE ON autoscaling_roles BEGIN SELECT RAISE(ABORT,'checkpoint failed'); END")
    api.delete_auto_scaling_group(AutoScalingGroupName='workers');until(lambda:not api.describe_auto_scaling_groups()['AutoScalingGroups'])
    until(lambda:count(idb,'iam_autoscaling_roles','released=0')==0)
    api.create_auto_scaling_group(**request(subnet,template));new=group(api)['AutoScalingGroupARN'];assert new!=old;usage(iam,[new])
    ap.kill();ap.wait(timeout=15)
    with sqlite3.connect(ad) as db:db.execute('DROP TRIGGER reject_release')
    services('autoscaling');until(lambda:count(ad,'autoscaling_roles')==1);usage(iam,[new]);remove(api,ad)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


@pytest.mark.parametrize('updating',[False,True])
def test_local_network_is_rechecked_after_iam_admission(emulator,services,tmp_path,updating):
    binary=os.environ.get('AWS_MOCK_ASG_EC2_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_ASG_EC2_BINARY to cli,autoscaling,ec2')
    _,ie,idb=services('iam');iam=client(ie,'iam')
    _,ae,ad=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=binary)
    api=client(ae,'autoscaling');ec2=client(ae,'ec2');vpc,subnet,template=network(ec2)
    if updating:
        api.create_auto_scaling_group(**request(subnet,template));before=group(api)
        selected=iam.create_service_linked_role(AWSServiceName=SERVICE,CustomSuffix='new')['Role']
        subnet=ec2.create_subnet(VpcId=vpc,CidrBlock='10.89.1.0/24')['Subnet']['SubnetId']
        call=lambda:api.update_auto_scaling_group(AutoScalingGroupName='workers',VPCZoneIdentifier=subnet,ServiceLinkedRoleARN=selected['Arn'])
    else:call=lambda:api.create_auto_scaling_group(**request(subnet,template))
    with intercepted(services,tmp_path,'AcquireAutoScalingServiceRole','delay','iam') as (accepted,release),ThreadPoolExecutor() as pool:
        pending=pool.submit(call);assert accepted.wait(10)
        ec2.delete_subnet(SubnetId=subnet);release.set()
        with pytest.raises(ClientError,match='ValidationError'):pending.result(timeout=15)
    until(lambda:count(ad,'autoscaling_roles')==int(updating))
    if updating:
        assert group(api)==before;usage(iam,[before['AutoScalingGroupARN']])
        assert delete(iam,selected['RoleName'])[1]['Status']=='SUCCEEDED';remove(api,ad)
    else:assert not api.describe_auto_scaling_groups()['AutoScalingGroups']
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'
