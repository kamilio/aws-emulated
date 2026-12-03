"""Function URL policy snapshots preserve stable identity, scope, and current grants."""
import json

import pytest
import requests

from test_discovered_logs import services
from test_sns import client
from test_lambda_url_authorization import policy


ACCOUNT='111122223333'


def snapshot(endpoint,identity,account=ACCOUNT,region='us-east-1',code=200):
    response=requests.post(endpoint,json={'IdentityId':identity},headers={
        'content-type':'application/x-amz-json-1.0','x-amz-target':'AwsEmulatedIam.GetFunctionUrlPolicies',
        'authorization':f'AWS4-HMAC-SHA256 Credential={account}/20261203/{region}/iam/aws4_request'},timeout=5)
    assert response.status_code==code,response.text
    return response.json()


@pytest.mark.parametrize('region',['us-east-1','cn-north-1','us-gov-west-1'])
def test_current_user_groups_managed_versions_boundaries_and_scope(services,region):
    process,endpoint,_=services('iam');iam=client(endpoint,'iam',account=ACCOUNT,region=region)
    identity=iam.create_user(UserName='url-user',Tags=[{'Key':'Team','Value':'development'}])['User']
    key=iam.create_access_key(UserName='url-user')['AccessKey']
    managed=iam.create_policy(PolicyName='invoke',PolicyDocument=policy())['Policy']['Arn']
    boundary=iam.create_policy(PolicyName='boundary',PolicyDocument=policy(actions='lambda:*'))['Policy']['Arn']
    iam.attach_user_policy(UserName='url-user',PolicyArn=managed)
    iam.put_user_permissions_boundary(UserName='url-user',PermissionsBoundary=boundary)
    iam.put_user_policy(UserName='url-user',PolicyName='inline',PolicyDocument=policy(actions='s3:GetObject'))
    iam.create_group(GroupName='developers');iam.add_user_to_group(GroupName='developers',UserName='url-user')
    iam.put_group_policy(GroupName='developers',PolicyName='deny',PolicyDocument=policy(effect='Deny'))
    aws_policy=f"arn:{identity['Arn'].split(':')[1]}:iam::aws:policy/AWSLambda_FullAccess"
    iam.attach_group_policy(GroupName='developers',PolicyArn=aws_policy)
    value=snapshot(endpoint,identity['UserId'],region=region)
    assert set(value)=={'IdentityId','Entity','Policies','Boundary'}
    assert value['Entity']=={k:identity[k] for k in ['Arn','UserId','UserName','Tags']}
    assert len(value['Policies'])==4
    for expected in [policy(),policy(actions='s3:GetObject'),policy(effect='Deny')]:assert json.loads(expected) in value['Policies']
    assert value['Boundary']==json.loads(policy(actions='lambda:*'))
    assert key['AccessKeyId'] not in json.dumps(value) and key['SecretAccessKey'] not in json.dumps(value)
    assert snapshot(endpoint,identity['UserId'],account='999900001111',region=region)['Entity'] is None
    other_region='us-gov-west-1' if not region.startswith('us-gov-') else 'us-east-1'
    assert snapshot(endpoint,identity['UserId'],region=other_region)['Entity'] is None
    iam.create_policy_version(PolicyArn=managed,PolicyDocument=policy(actions='lambda:InvokeFunctionUrl'),SetAsDefault=True)
    changed=snapshot(endpoint,identity['UserId'],region=region)
    assert json.loads(policy()) not in changed['Policies']
    assert json.loads(policy(actions='lambda:InvokeFunctionUrl')) in changed['Policies']
    iam.update_user(UserName='url-user',NewUserName='renamed',NewPath='/local/')
    renamed=snapshot(endpoint,identity['UserId'],region=region)
    assert renamed['Entity']['UserId']==identity['UserId'] and renamed['Entity']['Arn'].endswith(':user/local/renamed')
    assert renamed['Policies']==changed['Policies']
    iam.remove_user_from_group(GroupName='developers',UserName='renamed')
    iam.delete_user_permissions_boundary(UserName='renamed')
    final=snapshot(endpoint,identity['UserId'],region=region)
    assert len(final['Policies'])==2 and final['Boundary'] is None
    process.kill();process.wait(timeout=10);services('iam')
    assert snapshot(endpoint,identity['UserId'],region=region)==final


def test_role_replacement_does_not_transfer_policies_to_old_identity(services):
    _,endpoint,_=services('iam');iam=client(endpoint,'iam',account=ACCOUNT)
    trust=policy(actions='sts:AssumeRole',Principal='*')
    old=iam.create_role(RoleName='url-role',AssumeRolePolicyDocument=trust)['Role']
    iam.put_role_policy(RoleName='url-role',PolicyName='invoke',PolicyDocument=policy())
    value=snapshot(endpoint,old['RoleId']);assert value['Entity']['RoleId']==old['RoleId']
    assert value['Policies']==[json.loads(policy())]
    iam.delete_role_policy(RoleName='url-role',PolicyName='invoke');iam.delete_role(RoleName='url-role')
    new=iam.create_role(RoleName='url-role',AssumeRolePolicyDocument=trust)['Role']
    iam.put_role_policy(RoleName='url-role',PolicyName='replacement',PolicyDocument=policy(effect='Deny'))
    assert new['Arn']==old['Arn'] and new['RoleId']!=old['RoleId']
    assert snapshot(endpoint,old['RoleId'])=={'IdentityId':old['RoleId'],'Entity':None,'Policies':[],'Boundary':None}
    assert snapshot(endpoint,new['RoleId'])['Policies']==[json.loads(policy(effect='Deny'))]
    for invalid in ['',{'RoleId':new['RoleId']},'../role','x'*129]:snapshot(endpoint,invalid,code=400)
