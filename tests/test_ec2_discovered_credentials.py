"""QEMU instances resolve profiles and session generations through independent owners."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from types import SimpleNamespace

import pytest
import requests
from botocore.exceptions import ClientError

from test_instances import AMI, vm_tools, ec2_client
from test_ec2_metadata import profile
from test_sns import client
from test_discovered_logs import services, until
from test_discovered_credentials import api
from test_scheduler import records, execute
from test_secretsmanager_discovered_writes import delayed_kms
from test_service_discovery import publish


@pytest.fixture
def guest(services,emulator,vm_tools,tmp_path):
    binary=os.environ.get('AWS_MOCK_EC2_CREDENTIALS_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_EC2_CREDENTIALS_BINARY to cli,ec2')
    ip,ie,idb=services('iam');sp,se,sdb=services('sts');_,qe,qdb=services('sqs')
    iam=client(ie,'iam');first,role=profile(iam,'first');second,other=profile(iam,'second')
    qemu,qemu_img,image=vm_tools
    args=('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}','--service-endpoints',str(tmp_path/'endpoints.json'))
    process,endpoint,database=emulator(*args,executable=binary);ec2=ec2_client(endpoint)
    vpc=ec2.create_vpc(CidrBlock='10.93.0.0/16')['Vpc']['VpcId']
    subnet=ec2.create_subnet(VpcId=vpc,CidrBlock='10.93.0.0/24')['Subnet']['SubnetId']
    launch=dict(ImageId=AMI,MinCount=1,MaxCount=1,InstanceType='t3.micro',SubnetId=subnet,IamInstanceProfile={'Arn':first['Arn']},MetadataOptions={'HttpTokens':'required'},ClientToken='same-guest')
    instance=ec2.run_instances(**launch)['Instances'][0];iid=instance['InstanceId']
    seed=json.loads(records(database,"SELECT attributes FROM ec2_resources WHERE kind='instance' AND id=?",[iid])[0][0])['seedToken']
    url=f'{endpoint}/__aws_mock/ec2/{iid}/{seed}/imds/latest/'
    token=requests.put(url+'api/token',headers={'x-aws-ec2-metadata-token-ttl-seconds':'21600'},timeout=5);assert token.status_code==200
    headers={'x-aws-ec2-metadata-token':token.text}
    aid=ec2.describe_iam_instance_profile_associations(Filters=[{'Name':'instance-id','Values':[iid]}])['IamInstanceProfileAssociations'][0]['AssociationId']
    state=SimpleNamespace(process=process,endpoint=endpoint,database=database,binary=binary,args=args,root=tmp_path,ec2=ec2,iam=iam,ip=ip,ie=ie,idb=idb,sp=sp,se=se,sdb=sdb,qe=qe,qdb=qdb,first=first,role=role,second=second,other=other,instance=instance,iid=iid,aid=aid,url=url,headers=headers,launch=launch)
    try:yield state
    finally:
        ec2.terminate_instances(InstanceIds=[iid])


def metadata(s,path='iam/security-credentials/first',headers=None):
    return requests.get(s.url+'meta-data/'+path,headers=s.headers if headers is None else headers,timeout=15)


def credentials(s,name='first'):
    response=metadata(s,'iam/security-credentials/'+name);assert response.status_code==200,response.text
    value=response.json();assert value['Code']=='Success',value
    return {'AccessKeyId':value['AccessKeyId'],'SecretAccessKey':value['SecretAccessKey'],'SessionToken':value['Token']}


def released(s,credentials):
    def gone():
        try:api('sqs',s.qe,credentials).list_queues();return False
        except ClientError as e:return e.response['Error']['Code']=='InvalidClientTokenId'
    until(gone)


def test_metadata_sdk_profile_replacement_stop_and_restart(guest,services,emulator):
    s=guest
    assert metadata(s,headers={}).status_code==401
    assert metadata(s,headers={'x-aws-ec2-metadata-token':'wrong'}).status_code==401
    assert metadata(s,'iam/info').json()['InstanceProfileId']==s.first['InstanceProfileId']
    assert metadata(s,'iam/security-credentials/').text=='first'
    first=credentials(s);assert credentials(s)==first
    identity=api('sts',s.se,first).get_caller_identity();assert identity['UserId']==s.role['RoleId']+':'+s.iid
    s.iam.put_role_policy(RoleName='first',PolicyName='queue-test',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':['sqs:CreateQueue','sqs:GetQueueAttributes','sqs:SendMessage','sqs:ReceiveMessage'],'Resource':'arn:aws:sqs:us-east-1:000000000000:from-instance'}]}))
    sqs=api('sqs',s.qe,first);queue=sqs.create_queue(QueueName='from-instance')['QueueUrl']
    sqs.send_message(QueueUrl=queue,MessageBody='guest role');assert sqs.receive_message(QueueUrl=queue)['Messages'][0]['Body']=='guest role'
    assert not records(s.database,"SELECT name FROM sqlite_master WHERE name IN ('iam_resources','local_credentials')")
    for path in [s.database,*s.database.parent.glob(s.database.name+'-*')]:assert first['SecretAccessKey'].encode() not in path.read_bytes()
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=s.binary)
    assert credentials(s)==first
    s.sp.kill();s.sp.wait(timeout=10);s.sp,_,_=services('sts');assert credentials(s)==first
    s.ec2.replace_iam_instance_profile_association(AssociationId=s.aid,IamInstanceProfile={'Name':'second'})
    assert metadata(s).status_code==404
    second=credentials(s,'second');assert api('sts',s.se,second).get_caller_identity()['UserId']==s.other['RoleId']+':'+s.iid
    released(s,first)
    s.ec2.stop_instances(InstanceIds=[s.iid]);released(s,second)
    assert metadata(s,'iam/info').status_code==403
    s.ec2.start_instances(InstanceIds=[s.iid]);third=credentials(s,'second');assert third['AccessKeyId']!=second['AccessKeyId']
    s.ec2.disassociate_iam_instance_profile(AssociationId=s.aid);released(s,third)
    assert metadata(s,'iam/info').status_code==404


def test_outages_late_reply_failed_checkpoint_and_ownership_upgrade(guest,services,emulator):
    s=guest
    execute(s.database,"CREATE TRIGGER fail BEFORE INSERT ON ec2_profile_credentials BEGIN SELECT RAISE(FAIL,'credential staging'); END")
    assert metadata(s).status_code==500
    assert records(s.sdb,'SELECT count(*) FROM local_credentials')==[(0,)]
    execute(s.database,'DROP TRIGGER fail')
    with delayed_kms(services,s.root,s.se,action='GetEc2InstanceCredentials',service='sts') as (entered,resume):
        with ThreadPoolExecutor(1) as pool:
            pending=pool.submit(metadata,s);assert entered.wait(10)
            assert s.ec2.describe_instances(InstanceIds=[s.iid])['Reservations']
            s.ec2.replace_iam_instance_profile_association(AssociationId=s.aid,IamInstanceProfile={'Name':'second'})
            resume.set();assert pending.result(timeout=15).status_code==404
    until(lambda:records(s.sdb,"SELECT count(*) FROM local_credentials WHERE json_extract(document,'$.Status')='Active'")==[(0,)])
    second=credentials(s,'second')
    s.ip.kill();s.ip.wait(timeout=10)
    assert s.ec2.run_instances(**s.launch)['Instances'][0]['InstanceId']==s.iid
    assert metadata(s,'iam/info').status_code>=400
    s.ip,_,_=services('iam')
    full=os.environ.get('AWS_MOCK_EC2_CREDENTIALS_FULL_BINARY')
    if full:
        s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=full)
        local=client(s.endpoint,'iam');shadow,_=profile(local,'second');assert shadow['Arn']==s.second['Arn']
        assert credentials(s,'second')==second
        assert metadata(s,'iam/info').json()['InstanceProfileId']==s.second['InstanceProfileId']
    s.sp.kill();s.sp.wait(timeout=10)
    assert metadata(s,'iam/security-credentials/second').json()['Code']=='AssumeRoleUnauthorizedAccess'
    s.ec2.disassociate_iam_instance_profile(AssociationId=s.aid)
    assert records(s.database,'SELECT count(*) FROM ec2_profile_credentials')[0][0]>=1
    s.sp,_,_=services('sts');released(s,second)
    until(lambda:records(s.database,'SELECT count(*) FROM ec2_profile_credentials')==[(0,)])


def test_role_membership_change_and_profile_name_reuse(guest):
    s=guest;first=credentials(s)
    s.iam.remove_role_from_instance_profile(InstanceProfileName='first',RoleName='first')
    assert metadata(s,'iam/security-credentials/').status_code==404;released(s,first)
    s.iam.add_role_to_instance_profile(InstanceProfileName='first',RoleName='second')
    second=credentials(s,'second');assert api('sts',s.se,second).get_caller_identity()['UserId']==s.other['RoleId']+':'+s.iid
    s.iam.remove_role_from_instance_profile(InstanceProfileName='first',RoleName='second')
    s.iam.delete_instance_profile(InstanceProfileName='first')
    replacement=s.iam.create_instance_profile(InstanceProfileName='first')['InstanceProfile'];assert replacement['InstanceProfileId']!=s.first['InstanceProfileId']
    s.iam.add_role_to_instance_profile(InstanceProfileName='first',RoleName='second')
    assert metadata(s,'iam/info').status_code==404
    released(s,second)
    s.ec2.disassociate_iam_instance_profile(AssociationId=s.aid)



def test_metadata_authorization_rechecked_after_owner_response(guest,services):
    s=guest
    response=requests.put(s.url+'api/token',headers={'x-aws-ec2-metadata-token-ttl-seconds':'1'},timeout=5)
    headers={'x-aws-ec2-metadata-token':response.text}
    with delayed_kms(services,s.root,s.ie,action='GetInstanceProfile',service='iam') as (entered,resume):
        with ThreadPoolExecutor(1) as pool:
            pending=pool.submit(metadata,s,headers=headers);assert entered.wait(10)
            import time
            time.sleep(1.1)
            resume.set();assert pending.result(timeout=15).status_code==401
    assert records(s.sdb,'SELECT count(*) FROM local_credentials')==[(0,)]
    with delayed_kms(services,s.root,s.se,action='GetEc2InstanceCredentials',service='sts') as (entered,resume):
        with ThreadPoolExecutor(1) as pool:
            pending=pool.submit(metadata,s);assert entered.wait(10)
            s.ec2.modify_instance_metadata_options(InstanceId=s.iid,HttpEndpoint='disabled')
            resume.set();assert pending.result(timeout=15).status_code==403
    s.ec2.modify_instance_metadata_options(InstanceId=s.iid,HttpEndpoint='enabled')
    assert credentials(s)


@pytest.mark.parametrize('local',['iam','sts'])
def test_mixed_owners_and_module_additions_keep_existing_credentials(guest,services,emulator,local):
    s=guest
    binary=os.environ.get('AWS_MOCK_EC2_LOCAL_'+local.upper()+'_BINARY')
    full=os.environ.get('AWS_MOCK_EC2_CREDENTIALS_FULL_BINARY')
    if not binary or not full:pytest.skip('Mixed and full EC2 credential executables are required')
    s.ec2.disassociate_iam_instance_profile(AssociationId=s.aid)
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=binary)
    services.endpoints[local]=s.endpoint;publish(s.root,services.endpoints)
    if local=='iam':
        selected,role=profile(client(s.endpoint,'iam'),'first')
        assert selected['InstanceProfileId']!=s.first['InstanceProfileId']
    else:selected,role=s.first,s.role
    s.ec2.associate_iam_instance_profile(InstanceId=s.iid,IamInstanceProfile={'Arn':selected['Arn']})
    first=credentials(s)
    sts=s.endpoint if local=='sts' else s.se
    assert api('sts',sts,first).get_caller_identity()['UserId']==role['RoleId']+':'+s.iid
    client(s.endpoint if local=='iam' else s.ie,'iam').put_role_policy(RoleName='first',PolicyName='queue-test',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':'sqs:ListQueues','Resource':'*'}]}))
    assert api('sqs',s.qe,first).list_queues().get('QueueUrls',[])==[]
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=full)
    if local=='sts':
        shadow,_=profile(client(s.endpoint,'iam'),'first');assert shadow['InstanceProfileId']!=selected['InstanceProfileId']
    assert credentials(s)==first
    assert metadata(s,'iam/info').json()['InstanceProfileId']==selected['InstanceProfileId']
    if local=='iam':
        for path in [s.database,*s.database.parent.glob(s.database.name+'-*')]:assert first['SecretAccessKey'].encode() not in path.read_bytes()
    aid=s.ec2.describe_iam_instance_profile_associations(Filters=[{'Name':'instance-id','Values':[s.iid]}])['IamInstanceProfileAssociations'][0]['AssociationId']
    s.ec2.disassociate_iam_instance_profile(AssociationId=aid);released(s,first)


def test_source_crash_and_lost_release_checkpoint_preserve_session_ownership(guest,services,emulator):
    s=guest
    with delayed_kms(services,s.root,s.se,action='GetEc2InstanceCredentials',service='sts') as (entered,resume):
        with ThreadPoolExecutor(1) as pool:
            pending=pool.submit(metadata,s);assert entered.wait(10)
            s.process.kill();s.process.wait(timeout=15)
            s.process,_,_=emulator(*s.args,executable=s.binary)
            resume.set()
            with pytest.raises(requests.RequestException):pending.result(timeout=15)
    issued=credentials(s)
    assert records(s.sdb,'SELECT count(*) FROM local_credentials')==[(1,)]
    publish(s.root,{'iam':s.ie,'sqs':s.qe})
    assert metadata(s).json()['Code']=='AssumeRoleUnauthorizedAccess'
    publish(s.root,services.endpoints);assert credentials(s)==issued
    execute(s.database,"CREATE TRIGGER fail_ack BEFORE DELETE ON ec2_profile_credentials BEGIN SELECT RAISE(FAIL,'lost release checkpoint'); END")
    s.ip.kill();s.ip.wait(timeout=10)
    s.ec2.disassociate_iam_instance_profile(AssociationId=s.aid);released(s,issued)
    assert records(s.database,'SELECT count(*) FROM ec2_profile_credentials')==[(1,)]
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=s.binary)
    execute(s.database,'DROP TRIGGER fail_ack')
    until(lambda:records(s.database,'SELECT count(*) FROM ec2_profile_credentials')==[(0,)])


def test_upgrade_keeps_legacy_local_profile_and_credentials(services,emulator,vm_tools,tmp_path):
    legacy=os.environ.get('AWS_MOCK_EC2_CREDENTIALS_LEGACY_BINARY')
    current=os.environ.get('AWS_MOCK_EC2_CREDENTIALS_BINARY')
    if not legacy or not current:pytest.skip('Previous combined and current EC2-only executables are required')
    _,ie,_=services('iam');shadow,_=profile(client(ie,'iam'),'legacy')
    qemu,qemu_img,image=vm_tools
    args=('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}','--service-endpoints',str(tmp_path/'endpoints.json'))
    process,endpoint,database=emulator(*args,executable=legacy)
    selected,role=profile(client(endpoint,'iam'),'legacy');assert selected['InstanceProfileId']!=shadow['InstanceProfileId']
    ec2=ec2_client(endpoint)
    vpc=ec2.create_vpc(CidrBlock='10.93.0.0/16')['Vpc']['VpcId']
    subnet=ec2.create_subnet(VpcId=vpc,CidrBlock='10.93.0.0/24')['Subnet']['SubnetId']
    instance=ec2.run_instances(ImageId=AMI,MinCount=1,MaxCount=1,InstanceType='t3.micro',SubnetId=subnet,IamInstanceProfile={'Name':'legacy'})['Instances'][0];iid=instance['InstanceId']
    try:
        seed=json.loads(records(database,"SELECT attributes FROM ec2_resources WHERE kind='instance' AND id=?",[iid])[0][0])['seedToken']
        s=SimpleNamespace(url=f'{endpoint}/__aws_mock/ec2/{iid}/{seed}/imds/latest/',headers={})
        first=credentials(s,'legacy')
        assert not records(database,"SELECT name FROM sqlite_master WHERE name='ec2_profile_credentials'")
        process.kill();process.wait(timeout=15);emulator(*args,executable=current)
        assert credentials(s,'legacy')==first
        assert metadata(s,'iam/info').json()['InstanceProfileId']==selected['InstanceProfileId']
        assert api('ec2',endpoint,first).describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]['InstanceId']==iid
        assert records(database,'SELECT count(*) FROM ec2_profile_credentials')==[(0,)]
    finally:ec2.terminate_instances(InstanceIds=[iid])
