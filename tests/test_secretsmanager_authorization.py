"""Direct Secrets Manager admission using live local/independent IAM policies."""
import json
import os
import sqlite3

import pytest
from botocore.exceptions import ClientError
from test_discovered_credentials import api, ACCOUNT
from test_discovered_logs import services
from test_iam_authorization import policy, grant


@pytest.fixture(params=[False,True],ids=['combined','independent'])
def owners(request,emulator,services,tmp_path):
    if request.param:
        ip,ie,idb=services('iam'); _,ste,_=services('sts'); services('kms')
        sp,se,sdb=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ['AWS_MOCK_SECRETSMANAGER_BINARY'])
        from test_service_discovery import publish
        services.endpoints['secretsmanager']=se;publish(tmp_path,services.endpoints)
    else:
        binary=os.environ.get('AWS_MOCK_SECRETSMANAGER_IAM_BINARY')
        if not binary:pytest.skip('Set AWS_MOCK_SECRETSMANAGER_IAM_BINARY to cli,secretsmanager,kms,iam,sts,ssm')
        sp,se,sdb=emulator(executable=binary);ip=sp;ie=ste=se;idb=sdb
    iam=api('iam',ie);user=iam.create_user(UserName='caller',Tags=[{'Key':'Team','Value':'app'}])['User']
    key=iam.create_access_key(UserName='caller')['AccessKey']
    root=api('secretsmanager',se)
    secret=root.create_secret(Name='application',SecretString='first-value',Tags=[{'Key':'Team','Value':'app'}])
    return dict(root=root,caller=api('secretsmanager',se,key),iam=iam,sts=api('sts',ste),user=user,key=key,secret=secret,sp=sp,ip=ip,idb=idb,sdb=sdb,endpoint=se,independent=request.param)


def permission(o,*statements):o['iam'].put_user_policy(UserName='caller',PolicyName='access',PolicyDocument=policy(*statements))


def denied(call,**fields):
    with pytest.raises(ClientError) as caught:call(**fields)
    assert caught.value.response['Error']['Code']=='AccessDeniedException',caught.value.response
    assert caught.value.response['ResponseMetadata']['HTTPStatusCode']==400


def test_default_deny_reads_writes_and_global_operations(owners):
    o=owners;user=o['caller'];arn=o['secret']['ARN']
    for call,args in [(user.get_secret_value,dict(SecretId=arn)),(user.describe_secret,dict(SecretId=arn)),
        (user.put_secret_value,dict(SecretId=arn,SecretString='forbidden')),(user.delete_secret,dict(SecretId=arn,ForceDeleteWithoutRecovery=True)),
        (user.create_secret,dict(Name='application',SecretString='rejected')),(user.create_secret,dict(Name='forbidden',SecretString='value')),(user.list_secrets,{}),(user.get_random_password,{})]:denied(call,**args)
    assert [v['Name'] for v in o['root'].list_secrets()['SecretList']]==['application']
    assert o['root'].get_secret_value(SecretId=arn)['SecretString']=='first-value'
    permission(o,grant('secretsmanager:GetSecretValue',arn))
    for identifier in [arn,'application',arn.rsplit('-',1)[0]]:
        assert user.get_secret_value(SecretId=identifier)['SecretString']=='first-value'
    denied(user.describe_secret,SecretId=arn)
    permission(o,grant('secretsmanager:*'),grant('secretsmanager:GetSecretValue',arn,effect='Deny'))
    denied(user.get_secret_value,SecretId=arn)
    assert user.describe_secret(SecretId=arn)['Name']=='application'


def test_batch_requires_global_and_per_secret_grants(owners):
    o=owners;user=o['caller'];arn=o['secret']['ARN']
    other=o['root'].create_secret(Name='other',SecretString='other-value')['ARN']
    permission(o,grant('secretsmanager:GetSecretValue',arn))
    denied(user.batch_get_secret_value,SecretIdList=[arn,other])
    permission(o,grant('secretsmanager:GetSecretValue',arn),grant('secretsmanager:BatchGetSecretValue'))
    result=user.batch_get_secret_value(SecretIdList=[arn,other])
    assert [v['ARN'] for v in result['SecretValues']]==[arn]
    assert [(e['SecretId'],e['ErrorCode']) for e in result['Errors']]==[(other,'AccessDeniedException')]
    denied(user.batch_get_secret_value,Filters=[])
    permission(o,grant('secretsmanager:GetSecretValue',arn),grant(['secretsmanager:BatchGetSecretValue','secretsmanager:ListSecrets']))
    result=user.batch_get_secret_value(Filters=[])
    assert [v['ARN'] for v in result['SecretValues']]==[arn]
    assert result['Errors'][0]['ErrorCode']=='AccessDeniedException'


def test_create_resource_scope_tags_and_dependencies(owners):
    o=owners;user=o['caller'];scope=f'arn:aws:secretsmanager:us-east-1:{ACCOUNT}:secret:allowed-??????'
    permission(o,grant('secretsmanager:CreateSecret',scope))
    denied(user.create_secret,Name='other',SecretString='x')
    denied(user.create_secret,Name='allowed',SecretString='x',Tags=[{'Key':'Team','Value':'app'}])
    conditions={'StringEquals':{'aws:RequestTag/Team':'${aws:PrincipalTag/Team}'},'ForAllValues:StringEquals':{'aws:TagKeys':['Team']}}
    permission(o,grant('secretsmanager:CreateSecret',scope),grant('secretsmanager:TagResource',scope,conditions))
    denied(user.create_secret,Name='allowed',SecretString='x',Tags=[{'Key':'Team','Value':'other'}])
    created=user.create_secret(Name='allowed',SecretString='x',Tags=[{'Key':'Team','Value':'app'}])
    assert o['root'].get_secret_value(SecretId=created['ARN'])['SecretString']=='x'
    permission(o,grant('secretsmanager:CreateSecret'))
    denied(user.create_secret,Name='replicated',SecretString='x',AddReplicaRegions=[{'Region':'us-west-2'}])


def test_resource_tags_version_conditions_and_tag_lockout(owners):
    o=owners;user=o['caller'];arn=o['secret']['ARN']
    condition={'StringEquals':{'secretsmanager:ResourceTag/Team':'${aws:PrincipalTag/Team}'}}
    permission(o,grant(['secretsmanager:GetSecretValue','secretsmanager:TagResource','secretsmanager:UntagResource'],arn,condition))
    assert user.get_secret_value(SecretId=arn)['SecretString']=='first-value'
    denied(user.tag_resource,SecretId=arn,Tags=[{'Key':'Team','Value':'other'}])
    denied(user.untag_resource,SecretId=arn,TagKeys=['Team'])
    user.tag_resource(SecretId=arn,Tags=[{'Key':'Extra','Value':'allowed'}])
    permission(o,grant('secretsmanager:GetSecretValue',arn,{'StringEquals':{'secretsmanager:VersionStage':'AWSCURRENT'}}))
    assert user.get_secret_value(SecretId=arn,VersionStage='AWSCURRENT')['SecretString']=='first-value'
    o['root'].put_secret_value(SecretId=arn,SecretString='new-value')
    denied(user.get_secret_value,SecretId=arn,VersionStage='AWSPREVIOUS')


def test_resource_grants_boundaries_and_explicit_denies(owners):
    o=owners;user=o['caller'];arn=o['secret']['ARN']
    resource=dict(Effect='Allow',Principal={'AWS':o['user']['Arn']},Action='secretsmanager:GetSecretValue',Resource=arn)
    o['root'].put_resource_policy(SecretId=arn,ResourcePolicy=policy(resource))
    assert user.get_secret_value(SecretId=arn)['SecretString']=='first-value'
    boundary=o['iam'].create_policy(PolicyName='empty-boundary',PolicyDocument=policy(grant('secretsmanager:ListSecrets')))['Policy']['Arn']
    o['iam'].put_user_permissions_boundary(UserName='caller',PermissionsBoundary=boundary)
    assert user.get_secret_value(SecretId=arn)['SecretString']=='first-value'
    permission(o,grant('secretsmanager:GetSecretValue',arn,effect='Deny'))
    denied(user.get_secret_value,SecretId=arn)
    o['iam'].delete_user_policy(UserName='caller',PolicyName='access')
    o['root'].put_resource_policy(SecretId=arn,ResourcePolicy=policy(resource,dict(resource,Effect='Deny')))
    denied(user.get_secret_value,SecretId=arn)


def test_mutations_obey_action_permissions_and_request_conditions(owners):
    o=owners;user=o['caller'];arn=o['secret']['ARN']
    permission(o,grant(['secretsmanager:PutSecretValue','secretsmanager:UpdateSecret'],arn))
    version=user.put_secret_value(SecretId=arn,SecretString='updated',VersionStages=['AWSPENDING'])['VersionId']
    user.update_secret(SecretId=arn,Description='allowed')
    denied(user.update_secret_version_stage,SecretId=arn,VersionStage='AWSCURRENT',MoveToVersionId=version,RemoveFromVersionId=o['secret']['VersionId'])
    denied(user.put_resource_policy,SecretId=arn,ResourcePolicy=policy(dict(Effect='Allow',Principal='*',Action='secretsmanager:GetSecretValue',Resource=arn)))
    permission(o,grant('secretsmanager:DeleteSecret',arn,{'Bool':{'secretsmanager:ForceDeleteWithoutRecovery':'false'},'NumericGreaterThanEquals':{'secretsmanager:RecoveryWindowInDays':10}}))
    denied(user.delete_secret,SecretId=arn,ForceDeleteWithoutRecovery=True)
    denied(user.delete_secret,SecretId=arn,RecoveryWindowInDays=7)
    user.delete_secret(SecretId=arn,RecoveryWindowInDays=10)
    denied(user.restore_secret,SecretId=arn)
    permission(o,grant('secretsmanager:RestoreSecret',arn))
    user.restore_secret(SecretId=arn)


def test_live_managed_group_policies_and_revoked_keys(owners):
    o=owners;user=o['caller'];iam=o['iam'];arn=o['secret']['ARN']
    iam.create_group(GroupName='readers');iam.add_user_to_group(GroupName='readers',UserName='caller')
    managed=iam.create_policy(PolicyName='read',PolicyDocument=policy(grant('secretsmanager:GetSecretValue',arn)))['Policy']['Arn']
    iam.attach_group_policy(GroupName='readers',PolicyArn=managed)
    assert user.get_secret_value(SecretId=arn)['SecretString']=='first-value'
    iam.create_policy_version(PolicyArn=managed,SetAsDefault=True,PolicyDocument=policy(grant('secretsmanager:GetSecretValue',arn,effect='Deny')))
    denied(user.get_secret_value,SecretId=arn)
    iam.set_default_policy_version(PolicyArn=managed,VersionId='v1')
    assert user.get_secret_value(SecretId=arn)['SecretString']=='first-value'
    iam.update_access_key(UserName='caller',AccessKeyId=o['key']['AccessKeyId'],Status='Inactive')
    with pytest.raises(ClientError) as caught:user.get_secret_value(SecretId=arn)
    assert caught.value.response['Error']['Code']=='InvalidClientTokenId'


def test_owner_outage_and_restart(owners,services,emulator):
    o=owners;arn=o['secret']['ARN'];user=o['caller'];iam=o['iam']
    permission(o,grant('secretsmanager:GetSecretValue',arn))
    assert user.get_secret_value(SecretId=arn)['SecretString']=='first-value'
    o['sp'].terminate();o['sp'].wait(timeout=10)
    binary=os.environ['AWS_MOCK_SECRETSMANAGER_IAM_BINARY' if o['independent'] else 'AWS_MOCK_SECRETS_KMS_BINARY']
    process,_,_=emulator(executable=binary)
    assert user.get_secret_value(SecretId=arn)['SecretString']=='first-value'
    if not o['independent']:
        process.terminate();process.wait(timeout=10)
        emulator(executable=os.environ['AWS_MOCK_SECRETSMANAGER_IAM_BINARY'])
    iam.delete_user_policy(UserName='caller',PolicyName='access')
    denied(user.get_secret_value,SecretId=arn)
    if o['independent']:
        with sqlite3.connect(o['sdb']) as db:assert db.execute('SELECT DISTINCT source FROM secretsmanager_iam_sources').fetchall()==[('iam',)]
        o['ip'].terminate();o['ip'].wait(timeout=10)
        with pytest.raises(ClientError):user.get_secret_value(SecretId=arn)
        services('iam');permission(o,grant('secretsmanager:GetSecretValue',arn))
        assert user.get_secret_value(SecretId=arn)['SecretString']=='first-value'


def test_assumed_roles_session_tags_and_boundary_resource_grants(owners):
    o=owners;iam=o['iam'];arn=o['secret']['ARN']
    boundary=iam.create_policy(PolicyName='limited',PolicyDocument=policy(grant('secretsmanager:ListSecrets')))['Policy']['Arn']
    trust=policy(dict(Effect='Allow',Principal={'AWS':f'arn:aws:iam::{ACCOUNT}:root'},Action=['sts:AssumeRole','sts:TagSession']))
    role=iam.create_role(RoleName='reader',AssumeRolePolicyDocument=trust,PermissionsBoundary=boundary)['Role']
    iam.put_role_policy(RoleName='reader',PolicyName='read',PolicyDocument=policy(grant('secretsmanager:GetSecretValue',arn)))
    assumed=o['sts'].assume_role(RoleArn=role['Arn'],RoleSessionName='secret-read',Tags=[{'Key':'Team','Value':'app'}])
    caller=api('secretsmanager',o['endpoint'],assumed['Credentials'])
    resource=dict(Effect='Allow',Principal={'AWS':role['Arn']},Action='secretsmanager:GetSecretValue',Resource=arn,Condition={'StringEquals':{'aws:PrincipalTag/Team':'app'}})
    o['root'].put_resource_policy(SecretId=arn,ResourcePolicy=policy(resource))
    denied(caller.get_secret_value,SecretId=arn)
    resource['Principal']={'AWS':assumed['AssumedRoleUser']['Arn']}
    o['root'].put_resource_policy(SecretId=arn,ResourcePolicy=policy(resource))
    assert caller.get_secret_value(SecretId=arn)['SecretString']=='first-value'
    iam.put_role_policy(RoleName='reader',PolicyName='read',PolicyDocument=policy(grant('secretsmanager:GetSecretValue',arn,effect='Deny')))
    denied(caller.get_secret_value,SecretId=arn)


def test_metadata_policy_and_replication_permissions(owners):
    o=owners;user=o['caller'];arn=o['secret']['ARN']
    resource=policy(dict(Effect='Allow',Principal={'AWS':o['user']['Arn']},Action='secretsmanager:GetSecretValue',Resource=arn))
    operations=[(user.list_secret_version_ids,{}),(user.get_resource_policy,{}),(user.delete_resource_policy,{}),
        (user.validate_resource_policy,dict(ResourcePolicy=resource)),(user.replicate_secret_to_regions,dict(AddReplicaRegions=[{'Region':'us-west-2'}])),
        (user.remove_regions_from_replication,dict(RemoveReplicaRegions=['us-west-2']))]
    for call,args in operations:denied(call,SecretId=arn,**args)
    permission(o,grant('secretsmanager:ValidateResourcePolicy',arn))
    denied(user.validate_resource_policy,SecretId=arn,ResourcePolicy=resource)
    permission(o,grant(['secretsmanager:ValidateResourcePolicy','secretsmanager:PutResourcePolicy','secretsmanager:GetResourcePolicy','secretsmanager:DeleteResourcePolicy','secretsmanager:ListSecretVersionIds','secretsmanager:ReplicateSecretToRegions','secretsmanager:RemoveRegionsFromReplication'],arn))
    assert user.validate_resource_policy(SecretId=arn,ResourcePolicy=resource)['PolicyValidationPassed']
    user.put_resource_policy(SecretId=arn,ResourcePolicy=resource)
    assert user.get_resource_policy(SecretId=arn)['ResourcePolicy']==resource
    assert user.list_secret_version_ids(SecretId=arn)['Versions']
    user.delete_resource_policy(SecretId=arn)
    assert 'ResourcePolicy' not in user.get_resource_policy(SecretId=arn)
    user.replicate_secret_to_regions(SecretId=arn,AddReplicaRegions=[{'Region':'us-west-2'}])
    user.remove_regions_from_replication(SecretId=arn,RemoveReplicaRegions=['us-west-2'])


def test_ssm_reference_requires_only_secret_read_permission(owners,services):
    o=owners;arn=o['secret']['ARN']
    if o['independent']: _,endpoint,_=services('ssm')
    else:endpoint=o['endpoint']
    user=api('ssm',endpoint,o['key'])
    name='/aws/reference/secretsmanager/application'
    with pytest.raises(ClientError) as caught:user.get_parameter(Name=name,WithDecryption=True)
    assert caught.value.response['Error']['Code']=='ValidationException'
    permission(o,grant('secretsmanager:GetSecretValue',arn))
    assert user.get_parameter(Name=name,WithDecryption=True)['Parameter']['Value']=='first-value'
    version=o['root'].put_secret_value(SecretId=arn,SecretString='current')['VersionId']
    assert user.get_parameter(Name=name+':AWSPREVIOUS',WithDecryption=True)['Parameter']['Value']=='first-value'
    assert user.get_parameter(Name=name+':'+version,WithDecryption=True)['Parameter']['Value']=='current'
    permission(o,grant('secretsmanager:GetSecretValue',arn,{'StringEquals':{'secretsmanager:VersionStage':'AWSCURRENT'}}))
    assert user.get_parameter(Name=name+':AWSCURRENT',WithDecryption=True)['Parameter']['Value']=='current'
    with pytest.raises(ClientError) as caught:user.get_parameter(Name=name+':AWSPREVIOUS',WithDecryption=True)
    assert caught.value.response['Error']['Code']=='ValidationException'


def test_encrypted_values_check_permissions_before_crypto_and_after_policy_changes(owners,services,emulator,tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from test_rds_discovered_credentials import intercepted
    from test_secretsmanager_discovered_writes import delayed_kms
    o=owners;root=o['root'];user=o['caller']
    if o['independent']: ke=services.endpoints['kms']
    else: _,ke,_=services('kms')
    kms=api('kms',ke)
    if not o['independent']:
        o['sp'].terminate();o['sp'].wait(timeout=10)
        emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ['AWS_MOCK_SECRETSMANAGER_REMOTE_KMS_BINARY'])
        from test_service_discovery import publish
        services.endpoints['iam']=o['iam'].meta.endpoint_url
        publish(tmp_path,services.endpoints)
    key=kms.create_key()['KeyMetadata']['Arn']
    arn=root.create_secret(Name='encrypted',SecretString='private-authorization-value',KmsKeyId=key,Tags=[{'Key':'Team','Value':'app'}])['ARN']
    with intercepted(services,tmp_path,'Decrypt',mode='observe',service='kms') as (decrypted,_):
        denied(user.get_secret_value,SecretId=arn)
        assert not decrypted.is_set()
        permission(o,grant(['secretsmanager:GetSecretValue','secretsmanager:PutSecretValue'],arn,{'StringEquals':{'aws:ResourceTag/Team':'app'}}),grant(['kms:Decrypt','kms:GenerateDataKey'],key))
        assert user.get_secret_value(SecretId=arn)['SecretString']=='private-authorization-value'
        assert decrypted.is_set()
    with sqlite3.connect(o['sdb']) as db:before=db.execute('SELECT id,document FROM secret_versions WHERE arn=? ORDER BY id',[arn]).fetchall()
    with delayed_kms(services,tmp_path,ke,action='Decrypt') as (accepted,release),ThreadPoolExecutor() as pool:
        pending=pool.submit(denied,user.get_secret_value,SecretId=arn)
        assert accepted.wait(5)
        root.tag_resource(SecretId=arn,Tags=[{'Key':'Team','Value':'other'}])
        release.set();pending.result(timeout=5)
    with sqlite3.connect(o['sdb']) as db:assert db.execute('SELECT id,document FROM secret_versions WHERE arn=? ORDER BY id',[arn]).fetchall()==before
    root.tag_resource(SecretId=arn,Tags=[{'Key':'Team','Value':'app'}])
    with delayed_kms(services,tmp_path,ke,action='GenerateDataKey') as (accepted,release),ThreadPoolExecutor() as pool:
        pending=pool.submit(denied,user.put_secret_value,SecretId=arn,SecretString='never-committed')
        assert accepted.wait(5)
        root.put_resource_policy(SecretId=arn,ResourcePolicy=policy(dict(Effect='Deny',Principal={'AWS':o['user']['Arn']},Action='secretsmanager:PutSecretValue',Resource=arn)))
        release.set();pending.result(timeout=5)
    with sqlite3.connect(o['sdb']) as db:assert db.execute('SELECT id,document FROM secret_versions WHERE arn=? ORDER BY id',[arn]).fetchall()==before
    for path in [o['sdb'],o['sdb'].with_name(o['sdb'].name+'-wal')]:
        if path.exists():assert b'private-authorization-value' not in path.read_bytes()
