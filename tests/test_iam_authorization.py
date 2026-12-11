"""Issued users and role sessions must satisfy IAM grants before state can change."""
import json
import sqlite3

import pytest
from botocore.exceptions import ClientError

from test_discovered_credentials import api
from test_discovered_logs import services, until
from test_cloudtrail_metadata import find


@pytest.fixture(params=[False,True],ids=['combined','independent'])
def owners(request,emulator,services):
    if request.param:
        _,endpoint,_=services('cloudtrail');audit=api('cloudtrail',endpoint)
        ip,endpoint,idb=services('iam');iam=api('iam',endpoint)
        sp,endpoint,_=services('sts');sts=api('sts',endpoint)
        restart=lambda:services('iam')
    else:
        ip,endpoint,idb=emulator();sp=ip;iam=api('iam',endpoint);sts=api('sts',endpoint);audit=api('cloudtrail',endpoint)
        restart=emulator
    return iam,sts,audit,idb,ip,sp,restart


def policy(*statements):return json.dumps({'Version':'2012-10-17','Statement':list(statements)})
def grant(actions,resource='*',condition=None,effect='Allow'):
    result={'Effect':effect,'Action':actions,'Resource':resource}
    if condition is not None:result['Condition']=condition
    return result


def user(iam,name='caller',path='/staff/'):
    identity=iam.create_user(UserName=name,Path=path)['User']
    key=iam.create_access_key(UserName=name)['AccessKey']
    return api('iam',iam.meta.endpoint_url,key),identity,key


def denied(call,**args):
    with pytest.raises(ClientError) as caught:call(**args)
    assert caught.value.response['Error']['Code']=='AccessDenied',caught.value.response
    assert caught.value.response['ResponseMetadata']['HTTPStatusCode']==403
    return caught.value.response


def test_default_deny_scoped_self_access_and_audited_refusal(owners):
    iam,_,audit,_,_,_,_=owners;caller,identity,_=user(iam)
    response=denied(caller.create_user,UserName='not-created')
    item=until(lambda:find(audit,response['ResponseMetadata']['RequestId']))
    assert item['errorCode']=='AccessDenied' and item['errorMessage']==response['Error']['Message']
    assert item['requestParameters'] is None and item['responseElements'] is None
    assert item['userIdentity']['principalId']==identity['UserId']
    assert [u['UserName'] for u in iam.list_users()['Users']]==['caller']
    iam.put_user_policy(UserName='caller',PolicyName='self',PolicyDocument=policy(grant(['iam:GetUser','iam:CreateAccessKey','iam:DeleteAccessKey'],'arn:aws:iam::*:user/staff/${aws:username}')))
    assert caller.get_user()['User']['Arn']==identity['Arn']
    key=caller.create_access_key()['AccessKey'];caller.delete_access_key(AccessKeyId=key['AccessKeyId'])
    iam.create_user(UserName='other',Path='/staff/')
    denied(caller.get_user,UserName='other');denied(caller.list_users)
    denied(caller.put_user_policy,UserName='caller',PolicyName='escape',PolicyDocument=policy(grant('iam:*')))


def test_groups_managed_versions_boundaries_and_restart(owners):
    iam,_,_,_,process,_,restart=owners;caller,identity,_=user(iam)
    iam.create_group(GroupName='readers');iam.add_user_to_group(GroupName='readers',UserName='caller')
    arn=iam.create_policy(PolicyName='read',PolicyDocument=policy(grant('iam:GetUser',identity['Arn'])))['Policy']['Arn']
    iam.attach_group_policy(GroupName='readers',PolicyArn=arn)
    assert caller.get_user()['User']['UserName']=='caller'
    boundary=iam.create_policy(PolicyName='boundary',PolicyDocument=policy(grant('iam:ListUsers')))['Policy']['Arn']
    iam.put_user_permissions_boundary(UserName='caller',PermissionsBoundary=boundary)
    denied(caller.get_user)
    iam.create_policy_version(PolicyArn=boundary,PolicyDocument=policy(grant('iam:GetUser',identity['Arn'])),SetAsDefault=True)
    assert caller.get_user()['User']['UserName']=='caller'
    iam.put_group_policy(GroupName='readers',PolicyName='deny',PolicyDocument=policy(grant('iam:GetUser','*',effect='Deny')))
    denied(caller.get_user);iam.delete_group_policy(GroupName='readers',PolicyName='deny')
    iam.create_policy_version(PolicyArn=arn,PolicyDocument=policy(grant('iam:ListUsers')),SetAsDefault=True)
    denied(caller.get_user)
    process.kill();process.wait(timeout=10);restart();denied(caller.get_user)
    iam.delete_user_permissions_boundary(UserName='caller')
    iam.attach_user_policy(UserName='caller',PolicyArn='arn:aws:iam::aws:policy/IAMReadOnlyAccess')
    assert caller.get_user()['User']['UserName']=='caller'
    denied(caller.create_user,UserName='still-not-created')


def test_group_and_profile_actions_use_their_actual_resource(owners):
    iam,_,_,_,_,_,_=owners;caller,identity,_=user(iam)
    group=iam.create_group(GroupName='team',Path='/groups/')['Group']
    iam.put_user_policy(UserName='caller',PolicyName='wrong-resource',PolicyDocument=policy(grant('iam:AddUserToGroup',identity['Arn'])))
    denied(caller.add_user_to_group,GroupName='team',UserName='caller')
    iam.put_user_policy(UserName='caller',PolicyName='right-resource',PolicyDocument=policy(grant('iam:AddUserToGroup',group['Arn'])))
    caller.add_user_to_group(GroupName='team',UserName='caller')
    assert iam.get_group(GroupName='team')['Users'][0]['UserName']=='caller'
    role=iam.create_role(RoleName='execution',Path='/roles/',AssumeRolePolicyDocument=policy({'Effect':'Allow','Principal':{'Service':'ec2.amazonaws.com'},'Action':'sts:AssumeRole'}))['Role']
    profile=iam.create_instance_profile(InstanceProfileName='guest',Path='/profiles/')['InstanceProfile']
    iam.put_user_policy(UserName='caller',PolicyName='profile',PolicyDocument=policy(grant('iam:AddRoleToInstanceProfile',role['Arn'])))
    denied(caller.add_role_to_instance_profile,InstanceProfileName='guest',RoleName='execution')
    iam.put_user_policy(UserName='caller',PolicyName='profile',PolicyDocument=policy(grant('iam:AddRoleToInstanceProfile',profile['Arn'])))
    caller.add_role_to_instance_profile(InstanceProfileName='guest',RoleName='execution')
    assert iam.get_instance_profile(InstanceProfileName='guest')['InstanceProfile']['Roles'][0]['Arn']==role['Arn']


def test_tag_on_create_conditions_set_operators_and_resource_tags(owners):
    iam,_,_,_,_,_,_=owners;caller,_,_=user(iam)
    scope='arn:aws:iam::*:user/apps/*'
    conditions={'StringEquals':{'aws:RequestTag/Team':'dev'},'ForAllValues:StringEquals':{'aws:TagKeys':['Team','Owner']},'Null':{'aws:TagKeys':'false'}}
    iam.put_user_policy(UserName='caller',PolicyName='create',PolicyDocument=policy(grant('iam:CreateUser',scope,conditions)))
    denied(caller.create_user,UserName='app',Path='/apps/',Tags=[{'Key':'Team','Value':'dev'}])
    iam.put_user_policy(UserName='caller',PolicyName='tag',PolicyDocument=policy(grant('iam:TagUser',scope,conditions)))
    denied(caller.create_user,UserName='app',Path='/apps/')
    denied(caller.create_user,UserName='app',Path='/wrong/',Tags=[{'Key':'Team','Value':'dev'}])
    denied(caller.create_user,UserName='app',Path='/apps/',Tags=[{'Key':'Team','Value':'dev'},{'Key':'Admin','Value':'true'}])
    caller.create_user(UserName='app',Path='/apps/',Tags=[{'Key':'Team','Value':'dev'},{'Key':'Owner','Value':'caller'}])
    iam.put_user_policy(UserName='caller',PolicyName='delete',PolicyDocument=policy(grant('iam:DeleteUser',scope,{'StringEquals':{'aws:ResourceTag/Team':'dev'}})))
    iam.tag_user(UserName='app',Tags=[{'Key':'Team','Value':'prod'}]);denied(caller.delete_user,UserName='app')
    iam.tag_user(UserName='app',Tags=[{'Key':'Team','Value':'dev'}]);caller.delete_user(UserName='app')


def test_not_action_not_resource_and_conditions_use_actual_peer(owners):
    iam,_,_,_,_,_,_=owners;caller,identity,_=user(iam)
    iam.create_user(UserName='protected')
    iam.put_user_policy(UserName='caller',PolicyName='negated',PolicyDocument=policy({'Effect':'Allow','NotAction':'iam:Delete*','NotResource':'arn:aws:iam::*:user/protected','Condition':{'IpAddress':{'aws:SourceIp':'127.0.0.0/8'},'Bool':{'aws:SecureTransport':'false'},'StringEquals':{'aws:PrincipalAccount':identity['Arn'].split(':')[4]}}}))
    assert caller.get_user()['User']['Arn']==identity['Arn']
    denied(caller.get_user,UserName='protected');denied(caller.delete_user,UserName='caller')
    iam.put_user_policy(UserName='caller',PolicyName='negated',PolicyDocument=policy(grant('iam:GetUser',condition={'IpAddress':{'aws:SourceIp':'203.0.113.0/24'}})))
    caller.meta.events.register('before-sign.iam.GetUser',lambda request,**kwargs:request.headers.add_header('X-Forwarded-For','203.0.113.7'))
    denied(caller.get_user)


def test_assumed_role_session_context_and_recreated_role_isolation(owners):
    iam,sts,_,_,_,_,_=owners
    iam.create_user(UserName='target')
    trust=policy({'Effect':'Allow','Principal':{'AWS':'arn:aws:iam::111122223333:root'},'Action':['sts:AssumeRole','sts:TagSession','sts:SetSourceIdentity']})
    role=iam.create_role(RoleName='reader',AssumeRolePolicyDocument=trust,Tags=[{'Key':'Team','Value':'default'}])['Role']
    conditions={'StringEquals':{'aws:PrincipalTag/Team':'dev','aws:SourceIdentity':'worker'},'Bool':{'aws:MultiFactorAuthPresent':'false'}}
    iam.put_role_policy(RoleName='reader',PolicyName='read',PolicyDocument=policy(grant('iam:GetUser','arn:aws:iam::*:user/target',conditions)))
    credentials=sts.assume_role(RoleArn=role['Arn'],RoleSessionName='local',SourceIdentity='worker',Tags=[{'Key':'Team','Value':'dev'}])['Credentials']
    caller=api('iam',iam.meta.endpoint_url,credentials)
    assert caller.get_user(UserName='target')['User']['UserName']=='target'
    boundary=iam.create_policy(PolicyName='role-limit',PolicyDocument=policy(grant('iam:ListUsers')))['Policy']['Arn']
    iam.put_role_permissions_boundary(RoleName='reader',PermissionsBoundary=boundary)
    denied(caller.get_user,UserName='target')
    iam.create_policy_version(PolicyArn=boundary,PolicyDocument=policy(grant('iam:GetUser')),SetAsDefault=True)
    assert caller.get_user(UserName='target')['User']['UserName']=='target'
    iam.delete_role_permissions_boundary(RoleName='reader')
    iam.put_role_policy(RoleName='reader',PolicyName='read',PolicyDocument=policy(grant('iam:GetUser',effect='Deny')))
    denied(caller.get_user,UserName='target')
    iam.delete_role_policy(RoleName='reader',PolicyName='read');iam.delete_role(RoleName='reader')
    replacement=iam.create_role(RoleName='reader',AssumeRolePolicyDocument=trust)['Role']
    iam.put_role_policy(RoleName='reader',PolicyName='read',PolicyDocument=policy(grant('iam:*')))
    assert replacement['RoleId']!=role['RoleId'];denied(caller.get_user,UserName='target')


def test_permissions_boundary_request_and_unknown_issued_keys(owners):
    iam,_,_,_,_,_,_=owners;caller,_,_=user(iam)
    arn=iam.create_policy(PolicyName='limit',PolicyDocument=policy(grant('iam:GetUser')))['Policy']['Arn']
    iam.put_user_policy(UserName='caller',PolicyName='bounded',PolicyDocument=policy(grant('iam:CreateUser','arn:aws:iam::*:user/bounded',{'StringEquals':{'iam:PermissionsBoundary':arn}})))
    denied(caller.create_user,UserName='bounded')
    caller.create_user(UserName='bounded',PermissionsBoundary=arn)
    with pytest.raises(ClientError) as caught:api('iam',iam.meta.endpoint_url,{'AccessKeyId':'AKIAFAKEEXAMPLE','SecretAccessKey':'fake'}).list_users()
    assert caught.value.response['Error']['Code']=='InvalidClientTokenId'


def test_provider_certificate_and_service_linked_resources_use_scoped_arns(owners):
    from test_acm import certificate,material
    iam,_,_,_,_,_,_=owners;caller,identity,_=user(iam)
    account=identity['Arn'].split(':')[4];prefix=f'arn:aws:iam::{account}:'
    provider=prefix+'oidc-provider/issuer.example'
    cert=prefix+'server-certificate/tls/Certificate'
    role=prefix+'role/aws-service-role/autoscaling.amazonaws.com/AWSServiceRoleForAutoScaling_local'
    iam.put_user_policy(UserName='caller',PolicyName='resources',PolicyDocument=policy(grant('iam:*',[provider,cert,role])))
    created=caller.create_open_id_connect_provider(Url='https://issuer.example',ClientIDList=['audience'],ThumbprintList=['a'*40])
    assert created['OpenIDConnectProviderArn']==provider
    caller.tag_open_id_connect_provider(OpenIDConnectProviderArn=provider,Tags=[{'Key':'owner','Value':'caller'}])
    assert caller.get_open_id_connect_provider(OpenIDConnectProviderArn=provider)['Tags']==[{'Key':'owner','Value':'caller'}]
    denied(caller.create_open_id_connect_provider,Url='https://other.example',ClientIDList=['audience'],ThumbprintList=['a'*40])
    pem=material(certificate())
    caller.upload_server_certificate(ServerCertificateName='Certificate',Path='/tls/',CertificateBody=pem['Certificate'].decode(),PrivateKey=pem['PrivateKey'].decode())
    assert caller.get_server_certificate(ServerCertificateName='certificate')['ServerCertificate']['ServerCertificateMetadata']['Arn']==cert
    denied(caller.upload_server_certificate,ServerCertificateName='Other',Path='/tls/',CertificateBody=pem['Certificate'].decode(),PrivateKey=pem['PrivateKey'].decode())
    caller.delete_server_certificate(ServerCertificateName='CERTIFICATE')
    created=caller.create_service_linked_role(AWSServiceName='autoscaling.amazonaws.com',CustomSuffix='local')
    assert created['Role']['Arn']==role
    task=caller.delete_service_linked_role(RoleName=created['Role']['RoleName'])['DeletionTaskId']
    assert until(lambda:caller.get_service_linked_role_deletion_status(DeletionTaskId=task)['Status']=='SUCCEEDED')
    assert caller.get_service_linked_role_deletion_status(DeletionTaskId=task)['Status']=='SUCCEEDED'
    caller.delete_open_id_connect_provider(OpenIDConnectProviderArn=provider)


@pytest.mark.parametrize('region,other_region,partition',[
    ('us-east-1','eu-west-1','aws'),
    ('cn-north-1','cn-northwest-1','aws-cn'),
    ('us-gov-west-1','us-gov-east-1','aws-us-gov'),
])
def test_global_identity_uses_partition_account_and_requested_region(owners,region,other_region,partition):
    root,_,_,_,_,_,_=owners
    iam=api('iam',root.meta.endpoint_url,region=region)
    identity=iam.create_user(UserName='regional',Path='/scope/')['User']
    key=iam.create_access_key(UserName='regional')['AccessKey']
    assert identity['Arn']==f'arn:{partition}:iam::111122223333:user/scope/regional'
    iam.put_user_policy(UserName='regional',PolicyName='self',PolicyDocument=policy(grant('iam:GetUser',identity['Arn'],{'StringEquals':{'aws:RequestedRegion':region,'aws:PrincipalAccount':'111122223333'}})))
    caller=api('iam',iam.meta.endpoint_url,key,region=region)
    assert caller.get_user()['User']['UserId']==identity['UserId']
    denied(api('iam',iam.meta.endpoint_url,key,region=other_region).get_user)
    foreign=api('iam',iam.meta.endpoint_url,account='444455556666',region=region)
    foreign.create_user(UserName='regional',Path='/scope/')
    foreign.put_user_policy(UserName='regional',PolicyName='admin',PolicyDocument=policy(grant('iam:*')))
    denied(caller.create_user,UserName='unauthorized')
    iam.put_user_policy(UserName='regional',PolicyName='self',PolicyDocument=policy(grant('iam:GetUser',f'arn:{partition}:iam::444455556666:user/scope/regional')))
    denied(caller.get_user)


def test_unsupported_conditions_refuse_mutation(owners):
    iam,_,_,_,_,_,_=owners;caller,_,_=user(iam)
    iam.put_user_policy(UserName='caller',PolicyName='unknown',PolicyDocument=policy(grant('iam:CreateUser','*',{'ForAnyValue:StringEquals':{'aws:CalledVia':'cloudformation.amazonaws.com'}})))
    with pytest.raises(ClientError) as caught:caller.create_user(UserName='not-created')
    assert caught.value.response['Error']['Code']=='NotImplemented'
    assert [u['UserName'] for u in iam.list_users()['Users']]==['caller']


def test_binary_conditions_require_matching_current_values(owners):
    iam,_,_,_,_,_,_=owners;caller,_,_=user(iam)
    iam.put_user_policy(UserName='caller',PolicyName='binary',PolicyDocument=policy(grant('iam:CreateUser','*',{'BinaryEquals':{'aws:PrincipalTag/Token':'AQ=='}})))
    denied(caller.create_user,UserName='missing-token')
    iam.tag_user(UserName='caller',Tags=[{'Key':'Token','Value':'Ag=='}])
    denied(caller.create_user,UserName='wrong-token')
    iam.tag_user(UserName='caller',Tags=[{'Key':'Token','Value':'AQ=='}])
    assert caller.create_user(UserName='matching-token')['User']['UserName']=='matching-token'
    iam.untag_user(UserName='caller',TagKeys=['Token'])
    denied(caller.create_user,UserName='removed-token')
    assert sorted(u['UserName'] for u in iam.list_users()['Users'])==['caller','matching-token']
