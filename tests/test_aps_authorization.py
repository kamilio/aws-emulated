"""AMP authorization against live IAM state, colocated or independently discovered."""
import json
import os
import sqlite3

import pytest
from botocore.exceptions import ClientError

from test_discovered_credentials import api, ACCOUNT
from test_discovered_logs import services
from test_iam_authorization import policy, grant
from test_aps import RULES


@pytest.fixture(params=[False,True],ids=['combined','independent'])
def owners(request,emulator,services):
    if request.param:
        ip,ie,idb=services('iam');sp,se,_=services('sts');ap,ae,adb=services('aps')
    else:
        binary=os.environ.get('AWS_MOCK_APS_COMBINED_BINARY')
        if not binary:pytest.skip('Set AWS_MOCK_APS_COMBINED_BINARY to cli,aps,iam,sts,s3')
        ap,ae,adb=emulator(executable=binary);ip=sp=ap;ie=se=ae;idb=adb
    iam=api('iam',ie);iam.create_user(UserName='caller',Tags=[{'Key':'Team','Value':'metrics'}])
    key=iam.create_access_key(UserName='caller')['AccessKey']
    return dict(root=api('amp',ae),caller=api('amp',ae,key),iam=iam,sts=api('sts',se),key=key,ap=ap,ip=ip,sp=sp,adb=adb,idb=idb,independent=request.param)


def permission(o,*statements):o['iam'].put_user_policy(UserName='caller',PolicyName='access',PolicyDocument=policy(*statements))


def denied(call,**args):
    with pytest.raises(ClientError) as caught:call(**args)
    assert caught.value.response['Error']['Code']=='AccessDeniedException',caught.value.response
    assert caught.value.response['ResponseMetadata']['HTTPStatusCode']==403


def test_default_deny_workspace_scope_and_current_revocation(owners):
    o=owners;root=o['root'];user=o['caller']
    denied(user.create_workspace,alias='forbidden',clientToken='never-accepted')
    assert root.list_workspaces()['workspaces']==[]
    with sqlite3.connect(o['adb']) as db:assert db.execute('SELECT count(*) FROM aps_receipts').fetchone()[0]==0
    a=root.create_workspace();b=root.create_workspace()
    permission(o,grant(['aps:DescribeWorkspace','aps:UpdateWorkspaceAlias','aps:ListRuleGroupsNamespaces'],a['arn']))
    assert user.describe_workspace(workspaceId=a['workspaceId'])['workspace']['workspaceId']==a['workspaceId']
    user.update_workspace_alias(workspaceId=a['workspaceId'],alias='allowed')
    assert user.list_rule_groups_namespaces(workspaceId=a['workspaceId'])['ruleGroupsNamespaces']==[]
    denied(user.describe_workspace,workspaceId=b['workspaceId'])
    denied(user.delete_workspace,workspaceId=a['workspaceId'])
    permission(o,grant('aps:*'),grant('aps:DescribeWorkspace',a['arn'],effect='Deny'))
    denied(user.describe_workspace,workspaceId=a['workspaceId'])
    assert user.describe_workspace(workspaceId=b['workspaceId'])['workspace']['workspaceId']==b['workspaceId']
    o['iam'].delete_user_policy(UserName='caller',PolicyName='access')
    denied(user.describe_workspace,workspaceId=b['workspaceId'])


def test_namespace_scope_and_resource_tag_changes(owners):
    o=owners;root=o['root'];user=o['caller'];a=root.create_workspace();b=root.create_workspace()
    scope=a['arn'].replace(':workspace/',':rulegroupsnamespace/')+'/*'
    permission(o,grant(['aps:CreateRuleGroupsNamespace','aps:DescribeRuleGroupsNamespace','aps:PutRuleGroupsNamespace'],scope))
    created=user.create_rule_groups_namespace(workspaceId=a['workspaceId'],name='rules',data=RULES)
    denied(user.create_rule_groups_namespace,workspaceId=b['workspaceId'],name='rules',data=RULES)
    user.put_rule_groups_namespace(workspaceId=a['workspaceId'],name='rules',data=b'updated')
    assert root.describe_rule_groups_namespace(workspaceId=a['workspaceId'],name='rules')['ruleGroupsNamespace']['data']==b'updated'
    root.tag_resource(resourceArn=created['arn'],tags={'Team':'metrics'})
    permission(o,grant('aps:DescribeRuleGroupsNamespace',scope,{'StringEquals':{'aws:ResourceTag/Team':'metrics'}}))
    assert user.describe_rule_groups_namespace(workspaceId=a['workspaceId'],name='rules')['ruleGroupsNamespace']['name']=='rules'
    root.tag_resource(resourceArn=created['arn'],tags={'Team':'other'})
    denied(user.describe_rule_groups_namespace,workspaceId=a['workspaceId'],name='rules')
    permission(o,grant(['aps:TagResource','aps:ListTagsForResource'],a['arn']))
    user.tag_resource(resourceArn=a['arn'],tags={'one':'two'})
    assert user.list_tags_for_resource(resourceArn=a['arn'])['tags']=={'one':'two'}
    denied(user.tag_resource,resourceArn=b['arn'],tags={'bad':'write'})
    denied(user.untag_resource,resourceArn=a['arn'],tagKeys=['one'])


def test_tagged_create_checks_tag_permission_and_immutable_retry(owners):
    o=owners;user=o['caller'];root=o['root'];wid=root.create_workspace()['workspaceId']
    permission(o,grant(['aps:CreateWorkspace','aps:CreateRuleGroupsNamespace']))
    denied(user.create_workspace,alias='tagged',tags={'Team':'metrics'},clientToken='retry')
    condition={'StringEquals':{'aws:RequestTag/Team':'${aws:PrincipalTag/Team}'},'ForAllValues:StringEquals':{'aws:TagKeys':['Team']}}
    permission(o,grant(['aps:CreateWorkspace','aps:CreateRuleGroupsNamespace']),grant('aps:TagResource','*',condition))
    denied(user.create_workspace,alias='tagged',tags={'Team':'other'},clientToken='retry')
    created=user.create_workspace(alias='tagged',tags={'Team':'metrics'},clientToken='retry')
    denied(user.create_rule_groups_namespace,workspaceId=wid,name='tagged',data=RULES,tags={'Team':'other'})
    user.create_rule_groups_namespace(workspaceId=wid,name='tagged',data=RULES,tags={'Team':'metrics'})
    permission(o,grant('aps:CreateWorkspace'))
    denied(user.create_workspace,alias='tagged',tags={'Team':'metrics'},clientToken='retry')
    assert root.describe_workspace(workspaceId=created['workspaceId'])['workspace']['tags']=={'Team':'metrics'}


def test_boundaries_roles_and_revoked_credentials(owners):
    o=owners;root=o['root'];user=o['caller'];iam=o['iam'];created=root.create_workspace()
    permission(o,grant('aps:*'))
    boundary=iam.create_policy(PolicyName='read-only',PolicyDocument=policy(grant('aps:DescribeWorkspace')))['Policy']['Arn']
    iam.put_user_permissions_boundary(UserName='caller',PermissionsBoundary=boundary)
    assert user.describe_workspace(workspaceId=created['workspaceId'])['workspace']['workspaceId']==created['workspaceId']
    denied(user.update_workspace_alias,workspaceId=created['workspaceId'],alias='blocked')
    trust=policy({'Effect':'Allow','Principal':{'AWS':f'arn:aws:iam::{ACCOUNT}:root'},'Action':['sts:AssumeRole','sts:TagSession']})
    role=iam.create_role(RoleName='reader',AssumeRolePolicyDocument=trust,PermissionsBoundary=boundary)['Role']
    iam.put_role_policy(RoleName='reader',PolicyName='read',PolicyDocument=policy(grant('aps:DescribeWorkspace',created['arn'],{'StringEquals':{'aws:PrincipalTag/Team':'metrics'}})))
    credentials=o['sts'].assume_role(RoleArn=role['Arn'],RoleSessionName='development',Tags=[{'Key':'Team','Value':'metrics'}])['Credentials']
    session=api('amp',root.meta.endpoint_url,credentials)
    assert session.describe_workspace(workspaceId=created['workspaceId'])['workspace']['workspaceId']==created['workspaceId']
    iam.create_policy_version(PolicyArn=boundary,PolicyDocument=policy(grant('aps:ListWorkspaces')),SetAsDefault=True)
    denied(session.describe_workspace,workspaceId=created['workspaceId'])
    iam.update_access_key(UserName='caller',AccessKeyId=o['key']['AccessKeyId'],Status='Inactive')
    with pytest.raises(ClientError) as caught:user.list_workspaces()
    assert caught.value.response['Error']['Code']=='InvalidClientTokenId'


def test_independent_iam_outage_restarts_and_no_policy_or_secret_copy(owners,services):
    o=owners
    if not o['independent']:pytest.skip('Independent owner outage')
    root=o['root'];user=o['caller'];created=root.create_workspace();permission(o,grant('aps:DescribeWorkspace',created['arn']))
    assert user.describe_workspace(workspaceId=created['workspaceId'])['workspace']['workspaceId']==created['workspaceId']
    o['ip'].kill();o['ip'].wait(timeout=15)
    with pytest.raises(ClientError):user.describe_workspace(workspaceId=created['workspaceId'])
    assert root.describe_workspace(workspaceId=created['workspaceId'])['workspace']['workspaceId']==created['workspaceId']
    services('iam');o['ap'].kill();o['ap'].wait(timeout=15);services('aps')
    assert user.describe_workspace(workspaceId=created['workspaceId'])['workspace']['workspaceId']==created['workspaceId']
    permission(o,grant('aps:ListWorkspaces'))
    denied(user.describe_workspace,workspaceId=created['workspaceId'])
    with sqlite3.connect(o['adb']) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('iam_resources','local_credentials')").fetchall()
        assert db.execute('SELECT source FROM aps_iam_sources').fetchall()==[('iam',)]
    for path in [o['adb'],o['adb'].with_name(o['adb'].name+'-wal')]:
        if path.exists():assert o['key']['SecretAccessKey'].encode() not in path.read_bytes()


def test_local_policy_ownership_survives_removing_iam(emulator):
    combined=os.environ.get('AWS_MOCK_APS_COMBINED_BINARY');standalone=os.environ.get('AWS_MOCK_APS_BINARY')
    if not combined or not standalone:pytest.skip('Set AMP standalone and combined binaries')
    process,endpoint,_=emulator(executable=combined);iam=api('iam',endpoint);root=api('amp',endpoint)
    iam.create_user(UserName='local-reader');key=iam.create_access_key(UserName='local-reader')['AccessKey']
    workspace=root.create_workspace();iam.put_user_policy(UserName='local-reader',PolicyName='read',PolicyDocument=policy(grant('aps:DescribeWorkspace',workspace['arn'])))
    user=api('amp',endpoint,key)
    assert user.describe_workspace(workspaceId=workspace['workspaceId'])['workspace']['workspaceId']==workspace['workspaceId']
    process.terminate();assert process.wait(timeout=15)==0
    process,_,_=emulator(executable=standalone)
    assert user.describe_workspace(workspaceId=workspace['workspaceId'])['workspace']['workspaceId']==workspace['workspaceId']
    denied(user.delete_workspace,workspaceId=workspace['workspaceId'])
    process.terminate();assert process.wait(timeout=15)==0;emulator(executable=combined)
    iam.delete_user_policy(UserName='local-reader',PolicyName='read')
    denied(user.describe_workspace,workspaceId=workspace['workspaceId'])


def test_remote_policy_owner_survives_adding_local_iam(emulator,services,tmp_path):
    standalone=os.environ.get('AWS_MOCK_APS_BINARY');combined=os.environ.get('AWS_MOCK_APS_COMBINED_BINARY')
    if not standalone or not combined:pytest.skip('Set AMP standalone and combined binaries')
    source,endpoint,_=services('iam');iam=api('iam',endpoint)
    iam.create_user(UserName='remote-reader');key=iam.create_access_key(UserName='remote-reader')['AccessKey']
    process,target,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=standalone)
    root=api('amp',target);workspace=root.create_workspace()
    iam.put_user_policy(UserName='remote-reader',PolicyName='read',PolicyDocument=policy(grant('aps:DescribeWorkspace',workspace['arn'])))
    user=api('amp',target,key)
    assert user.describe_workspace(workspaceId=workspace['workspaceId'])['workspace']['workspaceId']==workspace['workspaceId']
    process.terminate();assert process.wait(timeout=15)==0;emulator(executable=combined)
    assert user.describe_workspace(workspaceId=workspace['workspaceId'])['workspace']['workspaceId']==workspace['workspaceId']
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT source FROM aps_iam_sources').fetchall()==[('iam',)]
        assert db.execute("SELECT count(*) FROM iam_resources WHERE kind='User'").fetchone()[0]==0
    iam.delete_user_policy(UserName='remote-reader',PolicyName='read')
    denied(user.describe_workspace,workspaceId=workspace['workspaceId'])
    source.kill();source.wait(timeout=15)
    with pytest.raises(ClientError):user.describe_workspace(workspaceId=workspace['workspaceId'])
    assert root.describe_workspace(workspaceId=workspace['workspaceId'])['workspace']['workspaceId']==workspace['workspaceId']
