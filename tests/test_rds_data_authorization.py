"""Data API IAM admission against native databases and current service-owned policies."""
import json
import os
import sqlite3

import pytest
from botocore.exceptions import ClientError

from test_discovered_logs import services
from test_discovered_credentials import api, ACCOUNT
from test_iam_authorization import policy, grant
from test_rds_instances import postgres
from test_rds_mysql import mysql, PASSWORD


@pytest.fixture(params=['independent-postgres', 'combined-postgres', 'independent-mysql', 'combined-mysql'])
def owners(request, services, emulator, tmp_path):
    independent, engine = request.param.split('-')
    independent = independent == 'independent'
    flag = 'AWS_MOCK_TEST_RDS' if engine == 'postgres' else 'AWS_MOCK_TEST_MYSQL'
    if os.environ.get(flag) != '1': pytest.skip('Set ' + flag + '=1')
    request.getfixturevalue(engine)
    if independent:
        services('kms')
        rp, re, _ = services('rds')
        _, se, sdb = services('secretsmanager')
        ip, ie, idb = services('iam')
        sp, ste, _ = services('sts')
        dp, de, ddb = emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ['AWS_MOCK_RDS_DATA_BINARY'])
    else:
        binary = os.environ.get('AWS_MOCK_RDS_DATA_IAM_BINARY')
        if not binary: pytest.skip('Set AWS_MOCK_RDS_DATA_IAM_BINARY to cli,rdsdata,rds,secretsmanager,kms,iam,sts')
        dp, de, ddb = emulator(executable=binary)
        rp = ip = sp = dp; re = se = ie = ste = de; idb = sdb = ddb
    rds, secrets, iam, sts = api('rds', re), api('secretsmanager', se), api('iam', ie), api('sts', ste)
    native = 'aurora-postgresql' if engine == 'postgres' else 'aurora-mysql'
    cluster = rds.create_db_cluster(DBClusterIdentifier='permissions', Engine=native,
        MasterUsername='developer', MasterUserPassword=PASSWORD, DatabaseName='app',
        EnableHttpEndpoint=True, BackupRetentionPeriod=0, Tags=[{'Key':'Team','Value':'app'}])['DBCluster']
    rds.create_db_instance(DBInstanceIdentifier='writer', DBClusterIdentifier='permissions', Engine=native, DBInstanceClass='db.r6g.large')
    secret = secrets.create_secret(Name='rds-db-credentials/native', SecretString=json.dumps(dict(username='developer', password=PASSWORD)), Tags=[{'Key':'Team','Value':'app'}])['ARN']
    user = iam.create_user(UserName='caller', Tags=[{'Key':'Team','Value':'app'}])['User']
    key = iam.create_access_key(UserName='caller')['AccessKey']
    root, caller = api('rds-data', de), api('rds-data', de, key)
    fields = dict(resourceArn=cluster['DBClusterArn'], secretArn=secret, database='app')
    root.execute_statement(**fields, sql='CREATE TABLE protected_rows(id INTEGER PRIMARY KEY)')
    return dict(root=root, caller=caller, fields=fields, iam=iam, sts=sts, rds=rds, secrets=secrets,
        user=user, key=key, ip=ip, sp=sp, dp=dp, idb=idb, ddb=ddb, sdb=sdb, endpoint=de, independent=independent, engine=engine)


def permission(o, *statements):
    o['iam'].put_user_policy(UserName='caller', PolicyName='access', PolicyDocument=policy(*statements))


def access(o, actions='rds-data:*'):
    return [grant(actions, o['fields']['resourceArn']), grant('secretsmanager:GetSecretValue', o['fields']['secretArn'])]


def denied(call, **kwargs):
    with pytest.raises(ClientError) as caught: call(**kwargs)
    assert caught.value.response['Error']['Code'] == 'AccessDeniedException', caught.value.response
    assert caught.value.response['ResponseMetadata']['HTTPStatusCode'] == 403
    return caught.value.response


def count(o):
    return o['root'].execute_statement(**o['fields'], sql='SELECT count(*) FROM protected_rows')['records'][0][0]['longValue']


def finish(o):
    return {k:v for k,v in o['fields'].items() if k != 'database'}


def test_default_deny_and_each_transaction_action(owners):
    o = owners; user = o['caller']; fields = o['fields']
    denied(user.begin_transaction, **fields)
    denied(user.execute_statement, **fields, sql='INSERT INTO protected_rows VALUES(1)')
    denied(user.batch_execute_statement, **fields, sql='INSERT INTO protected_rows VALUES(2)', parameterSets=[[]])
    assert count(o) == 0
    permission(o, grant('rds-data:*', fields['resourceArn']))
    denied(user.execute_statement, **fields, sql='SELECT 1')
    permission(o, *access(o))
    transaction = user.begin_transaction(**fields)['transactionId']
    user.execute_statement(**fields, sql='INSERT INTO protected_rows VALUES(1)', transactionId=transaction)
    user.batch_execute_statement(**fields, sql='INSERT INTO protected_rows VALUES(2)', parameterSets=[[]], transactionId=transaction)
    assert count(o) == 0
    permission(o, *access(o, ['rds-data:ExecuteStatement','rds-data:RollbackTransaction']))
    denied(user.commit_transaction, **finish(o), transactionId=transaction)
    denied(user.begin_transaction, **fields)
    denied(user.batch_execute_statement, **fields, sql='INSERT INTO protected_rows VALUES(3)', parameterSets=[[]], transactionId=transaction)
    permission(o, grant('rds-data:*', fields['resourceArn']))
    denied(user.rollback_transaction, **finish(o), transactionId=transaction)
    permission(o, *access(o))
    user.rollback_transaction(**finish(o), transactionId=transaction)
    assert count(o) == 0
    transaction = user.begin_transaction(**fields)['transactionId']
    user.execute_statement(**fields, sql='INSERT INTO protected_rows VALUES(3)', transactionId=transaction)
    user.commit_transaction(**finish(o), transactionId=transaction)
    assert count(o) == 1
    permission(o, *access(o), grant('rds-data:ExecuteStatement', fields['resourceArn'], effect='Deny'))
    denied(user.execute_statement, **fields, sql='INSERT INTO protected_rows VALUES(4)')
    assert count(o) == 1


def test_cluster_secret_scope_and_denial_precedence(owners):
    o = owners; user = o['caller']; fields = o['fields']
    permission(o, *access(o))
    unknown = dict(fields, resourceArn=f'arn:aws:rds:us-east-1:{ACCOUNT}:cluster:missing')
    denied(user.execute_statement, **unknown, sql='SELECT 1')
    other = o['secrets'].create_secret(Name='other', SecretString=json.dumps(dict(username='developer', password=PASSWORD)))['ARN']
    denied(user.execute_statement, **dict(fields, secretArn=other), sql='INSERT INTO protected_rows VALUES(1)')
    permission(o, *access(o, 'rds-data:*'), grant('secretsmanager:GetSecretValue', other))
    user.execute_statement(**dict(fields, secretArn=other), sql='SELECT 1')
    permission(o, *access(o), grant('secretsmanager:GetSecretValue', fields['secretArn'], effect='Deny'))
    denied(user.execute_statement, **fields, sql='INSERT INTO protected_rows VALUES(1)')
    assert count(o) == 0


def test_cluster_and_secret_tag_conditions_refresh(owners):
    o = owners; fields = o['fields']; user = o['caller']
    conditions = {'StringEquals': {'aws:ResourceTag/Team':'${aws:PrincipalTag/Team}'}, 'ForAllValues:StringEquals': {'aws:TagKeys':['Team']}}
    permission(o, grant('rds-data:*', fields['resourceArn'], conditions), grant('secretsmanager:GetSecretValue', fields['secretArn'], conditions))
    user.execute_statement(**fields, sql='SELECT 1')
    o['secrets'].tag_resource(SecretId=fields['secretArn'], Tags=[{'Key':'Team','Value':'other'}])
    denied(user.execute_statement, **fields, sql='INSERT INTO protected_rows VALUES(1)')
    o['secrets'].tag_resource(SecretId=fields['secretArn'], Tags=[{'Key':'Team','Value':'app'}])
    o['rds'].add_tags_to_resource(ResourceName=fields['resourceArn'], Tags=[{'Key':'Extra','Value':'not-allowed'}])
    denied(user.execute_statement, **fields, sql='SELECT 1')
    o['rds'].remove_tags_from_resource(ResourceName=fields['resourceArn'], TagKeys=['Extra'])
    o['rds'].stop_db_cluster(DBClusterIdentifier='permissions')
    with pytest.raises(ClientError) as caught: user.execute_statement(**fields, sql='SELECT 1')
    assert caught.value.response['Error']['Code'] == 'DatabaseUnavailableException'
    o['rds'].start_db_cluster(DBClusterIdentifier='permissions')
    user.execute_statement(**fields, sql='SELECT 1')
    assert count(o) == 0


def test_managed_groups_and_boundaries_are_current(owners):
    o = owners; iam = o['iam']; fields = o['fields']; user = o['caller']
    iam.create_group(GroupName='readers'); iam.add_user_to_group(GroupName='readers', UserName='caller')
    iam.attach_group_policy(GroupName='readers', PolicyArn='arn:aws:iam::aws:policy/AmazonRDSDataFullAccess')
    user.execute_statement(**fields, sql='SELECT 1')
    boundary = iam.create_policy(PolicyName='execute-only', PolicyDocument=policy(*access(o, 'rds-data:ExecuteStatement')))['Policy']['Arn']
    iam.put_user_permissions_boundary(UserName='caller', PermissionsBoundary=boundary)
    denied(user.begin_transaction, **fields)
    user.execute_statement(**fields, sql='SELECT 1')
    iam.create_policy_version(PolicyArn=boundary, SetAsDefault=True, PolicyDocument=policy(grant('rds-data:*', effect='Deny')))
    denied(user.execute_statement, **fields, sql='SELECT 1')
    iam.set_default_policy_version(PolicyArn=boundary, VersionId='v1')
    user.execute_statement(**fields, sql='SELECT 1')
    iam.remove_user_from_group(GroupName='readers', UserName='caller')
    denied(user.execute_statement, **fields, sql='SELECT 1')


def test_secret_resource_grants_and_explicit_denies(owners):
    o = owners; user = o['caller']; fields = o['fields']
    permission(o, grant('rds-data:ExecuteStatement', fields['resourceArn']))
    resource = dict(Effect='Allow', Principal={'AWS':o['user']['Arn']}, Action='secretsmanager:GetSecretValue', Resource=fields['secretArn'])
    o['secrets'].put_resource_policy(SecretId=fields['secretArn'], ResourcePolicy=policy(resource))
    user.execute_statement(**fields, sql='SELECT 1')
    boundary = o['iam'].create_policy(PolicyName='only-data', PolicyDocument=policy(grant('rds-data:ExecuteStatement', fields['resourceArn'])))['Policy']['Arn']
    o['iam'].put_user_permissions_boundary(UserName='caller', PermissionsBoundary=boundary)
    # Direct IAM-user resource grants aren't limited by a boundary's implicit deny.
    user.execute_statement(**fields, sql='SELECT 1')
    o['secrets'].put_resource_policy(SecretId=fields['secretArn'], ResourcePolicy=policy(resource, dict(resource, Effect='Deny')))
    denied(user.execute_statement, **fields, sql='SELECT 1')
    o['secrets'].put_resource_policy(SecretId=fields['secretArn'], ResourcePolicy=policy(resource))
    permission(o, grant('rds-data:ExecuteStatement', fields['resourceArn']), grant('secretsmanager:GetSecretValue', fields['secretArn'], effect='Deny'))
    denied(user.execute_statement, **fields, sql='SELECT 1')
    assert count(o) == 0


def test_roles_revocation_and_independent_iam_outage(owners, services):
    o = owners; fields = o['fields']; iam = o['iam']
    trust = policy({'Effect':'Allow','Principal':{'AWS':f'arn:aws:iam::{ACCOUNT}:root'},'Action':['sts:AssumeRole','sts:TagSession']})
    role = iam.create_role(RoleName='database-user', AssumeRolePolicyDocument=trust)['Role']
    document = policy(grant('rds-data:ExecuteStatement',fields['resourceArn'],{'StringEquals':{'aws:PrincipalTag/Team':'app'}}), grant('secretsmanager:GetSecretValue',fields['secretArn']))
    iam.put_role_policy(RoleName='database-user', PolicyName='access', PolicyDocument=document)
    session = o['sts'].assume_role(RoleArn=role['Arn'], RoleSessionName='native-data', Tags=[{'Key':'Team','Value':'app'}])['Credentials']
    caller = api('rds-data', o['endpoint'], session)
    caller.execute_statement(**fields, sql='SELECT 1')
    wrong = o['sts'].assume_role(RoleArn=role['Arn'],RoleSessionName='wrong-tag',Tags=[{'Key':'Team','Value':'other'}])['Credentials']
    denied(api('rds-data',o['endpoint'],wrong).execute_statement, **fields, sql='SELECT 1')
    iam.delete_role_policy(RoleName='database-user', PolicyName='access')
    denied(caller.execute_statement, **fields, sql='SELECT 1')
    iam.put_role_policy(RoleName='database-user', PolicyName='access', PolicyDocument=document)
    caller.execute_statement(**fields, sql='SELECT 1')
    if o['independent']:
        o['ip'].terminate(); o['ip'].wait(timeout=10)
        denied(caller.execute_statement, **fields, sql='INSERT INTO protected_rows VALUES(1)')
        assert count(o) == 0
        services('iam')
        caller.execute_statement(**fields, sql='SELECT 1')
        with sqlite3.connect(o['ddb']) as db:
            assert db.execute('SELECT DISTINCT source FROM rdsdata_iam_sources').fetchall() == [('iam',)]
        for path in [o['ddb'], o['ddb'].with_name(o['ddb'].name+'-wal')]:
            if path.exists(): assert session['SecretAccessKey'].encode() not in path.read_bytes()


def test_revoked_and_unknown_keys_do_not_become_bootstrap(owners):
    o = owners
    permission(o, *access(o))
    o['iam'].update_access_key(UserName='caller', AccessKeyId=o['key']['AccessKeyId'], Status='Inactive')
    for key in [o['key'], dict(AccessKeyId='AKIAUNKNOWN0000000000', SecretAccessKey='fake')]:
        with pytest.raises(ClientError) as caught: api('rds-data',o['endpoint'],key).execute_statement(**o['fields'],sql='SELECT 1')
        assert caught.value.response['Error']['Code'] == 'InvalidClientTokenId'
        assert caught.value.response['ResponseMetadata']['HTTPStatusCode'] == 403
    assert count(o) == 0


def test_role_and_session_secret_grants_respect_boundary_rules(owners):
    o = owners; iam = o['iam']; fields = o['fields']
    boundary = iam.create_policy(PolicyName='data-only', PolicyDocument=policy(grant('rds-data:ExecuteStatement', fields['resourceArn'])))['Policy']['Arn']
    trust = policy({'Effect':'Allow','Principal':{'AWS':f'arn:aws:iam::{ACCOUNT}:root'},'Action':'sts:AssumeRole'})
    role = iam.create_role(RoleName='bounded', AssumeRolePolicyDocument=trust, PermissionsBoundary=boundary)['Role']
    iam.put_role_policy(RoleName='bounded',PolicyName='all',PolicyDocument=policy(*access(o)))
    assumed = o['sts'].assume_role(RoleArn=role['Arn'],RoleSessionName='bounded-native')
    caller = api('rds-data',o['endpoint'],assumed['Credentials'])
    resource = dict(Effect='Allow',Principal={'AWS':role['Arn']},Action='secretsmanager:GetSecretValue',Resource=fields['secretArn'])
    o['secrets'].put_resource_policy(SecretId=fields['secretArn'],ResourcePolicy=policy(resource))
    denied(caller.execute_statement,**fields,sql='SELECT 1')
    resource['Principal'] = {'AWS':assumed['AssumedRoleUser']['Arn']}
    o['secrets'].put_resource_policy(SecretId=fields['secretArn'],ResourcePolicy=policy(resource))
    caller.execute_statement(**fields,sql='SELECT 1')
    iam.create_policy_version(PolicyArn=boundary,SetAsDefault=True,PolicyDocument=policy(grant('rds-data:ExecuteStatement',fields['resourceArn']),grant('secretsmanager:GetSecretValue','*',effect='Deny')))
    denied(caller.execute_statement,**fields,sql='SELECT 1')


def test_notprincipal_secret_denies_and_user_boundary(owners):
    o = owners; fields = o['fields']; user = o['caller']
    permission(o,*access(o))
    resource = dict(Effect='Deny',NotPrincipal={'AWS':o['user']['Arn']},Action='secretsmanager:GetSecretValue',Resource=fields['secretArn'])
    o['secrets'].put_resource_policy(SecretId=fields['secretArn'],ResourcePolicy=policy(resource))
    user.execute_statement(**fields,sql='SELECT 1')
    boundary = o['iam'].create_policy(PolicyName='all-data',PolicyDocument=policy(*access(o)))['Policy']['Arn']
    o['iam'].put_user_permissions_boundary(UserName='caller',PermissionsBoundary=boundary)
    denied(user.execute_statement,**fields,sql='SELECT 1')
    o['iam'].delete_user_permissions_boundary(UserName='caller')
    user.execute_statement(**fields,sql='SELECT 1')


def test_policy_owner_survives_module_changes(owners, emulator, services):
    o = owners; fields = o['fields']; user = o['caller']; iam = o['iam']
    permission(o,*access(o))
    user.execute_statement(**fields,sql='SELECT 1')
    o['dp'].terminate(); o['dp'].wait(timeout=20)
    binary = os.environ['AWS_MOCK_RDS_DATA_IAM_BINARY' if o['independent'] else 'AWS_MOCK_RDS_DATA_FULL_BINARY']
    process, _, _ = emulator(executable=binary)
    if o['independent']:
        user.execute_statement(**fields,sql='SELECT 1')
        iam.delete_user_policy(UserName='caller',PolicyName='access')
        denied(user.execute_statement,**fields,sql='SELECT 1')
        with sqlite3.connect(o['ddb']) as db:
            assert db.execute('SELECT DISTINCT source FROM rdsdata_iam_sources').fetchall() == [('iam',)]
            assert db.execute("SELECT count(*) FROM iam_resources WHERE kind='User'").fetchone()[0] == 0
    else:
        # The owned IAM catalog remains readable after removing its API module.
        user.execute_statement(**fields,sql='SELECT 1')
        with sqlite3.connect(o['ddb']) as db:
            assert db.execute('SELECT DISTINCT source FROM rdsdata_iam_sources').fetchall() == [('local',)]
        process.terminate(); process.wait(timeout=20)
        emulator(executable=os.environ['AWS_MOCK_RDS_DATA_IAM_BINARY'])
        user.execute_statement(**fields,sql='SELECT 1')
        iam.delete_user_policy(UserName='caller',PolicyName='access')
        denied(user.execute_statement,**fields,sql='SELECT 1')


def test_denied_calls_never_read_secret_values(owners, services, tmp_path):
    from test_rds_discovered_credentials import intercepted
    o = owners
    if not o['independent']: pytest.skip('Observes independent owner traffic')
    with sqlite3.connect(o['sdb']) as db:
        before = db.execute('SELECT document FROM secret_versions ORDER BY arn,id').fetchall()
    with intercepted(services,tmp_path,'GetSecretValue',mode='observe') as (read, _):
        denied(o['caller'].execute_statement,**o['fields'],sql='SELECT 1')
        assert not read.is_set()
        permission(o,grant('rds-data:*',o['fields']['resourceArn']))
        denied(o['caller'].execute_statement,**o['fields'],sql='SELECT 1')
        # Secret admission now happens at its owner; a rejected request must not read a value.
        with sqlite3.connect(o['sdb']) as db:
            assert db.execute('SELECT document FROM secret_versions ORDER BY arn,id').fetchall() == before
        permission(o,*access(o))
        o['caller'].execute_statement(**o['fields'],sql='SELECT 1')
        assert read.is_set()


def test_encrypted_credentials_require_current_kms_permission_even_in_transaction(owners, services):
    o = owners
    if o['independent']:
        endpoint = services.endpoints['kms']
    else:
        endpoint = o['endpoint']
    kms = api('kms', endpoint)
    key = kms.create_key()['KeyMetadata']['Arn']
    # AWS retains previous wrapping keys on rekey; only a new version requires the new key.
    value = o['secrets'].get_secret_value(SecretId=o['fields']['secretArn'])['SecretString']
    o['secrets'].update_secret(SecretId=o['fields']['secretArn'], KmsKeyId=key, SecretString=value)
    permission(o, *access(o))
    denied(o['caller'].execute_statement, **o['fields'], sql='SELECT 1')
    decrypt = grant('kms:Decrypt', key, {'StringEquals': {
        'kms:ViaService': 'secretsmanager.us-east-1.amazonaws.com',
        'kms:EncryptionContext:SecretARN': o['fields']['secretArn'],
    }})
    permission(o, *access(o), decrypt)
    transaction = o['caller'].begin_transaction(**o['fields'])['transactionId']
    o['caller'].execute_statement(**o['fields'], transactionId=transaction,
                                  sql='INSERT INTO protected_rows VALUES(1)')
    permission(o, *access(o))
    denied(o['caller'].execute_statement, **o['fields'], transactionId=transaction, sql='SELECT 1')
    denied(o['caller'].commit_transaction, **finish(o), transactionId=transaction)
    assert count(o) == 0
    permission(o, *access(o), decrypt)
    o['caller'].commit_transaction(**finish(o), transactionId=transaction)
    assert count(o) == 1
