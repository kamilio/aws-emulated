import json
import os
import sqlite3

from test_cognito import client, failure
from test_cognito_auth import setup, create, login, refresh, decode

ROLE = 'arn:aws:iam::123456789012:role/'


def claims(tokens, kind='IdToken'):
    return json.loads(decode(tokens[kind].split('.')[1]))


def test_group_membership_pagination_aliases_scope_and_cleanup(emulator):
    binary = os.environ.get('AWS_MOCK_COGNITO_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint)
    pool, _ = setup(api, secret=False, AliasAttributes=['email'], UsernameConfiguration={'CaseSensitive': False})
    create(api, pool, 'Developer', UserAttributes=[{'Name': 'email', 'Value': 'developer@example.com'}, {'Name': 'email_verified', 'Value': 'true'}])
    create(api, pool, 'Second')
    for name in ['developers', 'operators']:
        group = api.create_group(UserPoolId=pool, GroupName=name, Description='initial', Precedence=2, RoleArn=ROLE + name)['Group']
        assert group['GroupName'] == name and group['UserPoolId'] == pool
        assert group['CreationDate'] <= group['LastModifiedDate']
        api.admin_add_user_to_group(UserPoolId=pool, GroupName=name, Username='developer@EXAMPLE.com')
        api.admin_add_user_to_group(UserPoolId=pool, GroupName=name, Username='developer')
    api.admin_add_user_to_group(UserPoolId=pool, GroupName='developers', Username='Second')
    page = api.list_groups(UserPoolId=pool, Limit=1)
    second = api.list_groups(UserPoolId=pool, Limit=1, NextToken=page['NextToken'])
    assert {page['Groups'][0]['GroupName'], second['Groups'][0]['GroupName']} == {'developers', 'operators'}
    page = api.admin_list_groups_for_user(UserPoolId=pool, Username='Developer', Limit=1)
    assert len(page['Groups']) == 1
    assert len(api.admin_list_groups_for_user(UserPoolId=pool, Username='Developer', Limit=1, NextToken=page['NextToken'])['Groups']) == 1
    page = api.list_users_in_group(UserPoolId=pool, GroupName='developers', Limit=1)
    second = api.list_users_in_group(UserPoolId=pool, GroupName='developers', Limit=1, NextToken=page['NextToken'])
    assert {page['Users'][0]['Username'], second['Users'][0]['Username']} == {'Developer', 'Second'}
    for other in [client(endpoint, region='eu-west-1'), client(endpoint, account='999999999999')]:
        failure('ResourceNotFoundException', other.get_group, UserPoolId=pool, GroupName='developers')
    failure('GroupExistsException', api.create_group, UserPoolId=pool, GroupName='developers')
    before = api.get_group(UserPoolId=pool, GroupName='developers')['Group']
    for values in [{'Precedence': -1}, {'Precedence': 2**31}, {'RoleArn': 'not-an-arn'}, {'RoleArn': ROLE.replace('role/', 'user/') + 'developer'}]:
        failure('InvalidParameterException', api.update_group, UserPoolId=pool, GroupName='developers', Description='must not save', **values)
    assert api.get_group(UserPoolId=pool, GroupName='developers')['Group'] == before
    failure('UserNotFoundException', api.admin_add_user_to_group, UserPoolId=pool, GroupName='developers', Username='missing')
    api.update_group(UserPoolId=pool, GroupName='developers', Description='updated', Precedence=0)
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    assert api.get_group(UserPoolId=pool, GroupName='developers')['Group']['Precedence'] == 0
    assert len(api.list_users_in_group(UserPoolId=pool, GroupName='developers')['Users']) == 2
    for _ in range(2): api.admin_remove_user_from_group(UserPoolId=pool, GroupName='operators', Username='Developer')
    assert api.list_users_in_group(UserPoolId=pool, GroupName='operators')['Users'] == []
    api.admin_delete_user(UserPoolId=pool, Username='Developer')
    assert [u['Username'] for u in api.list_users_in_group(UserPoolId=pool, GroupName='developers')['Users']] == ['Second']
    api.delete_group(UserPoolId=pool, GroupName='developers')
    assert api.admin_list_groups_for_user(UserPoolId=pool, Username='Second')['Groups'] == []
    failure('ResourceNotFoundException', api.get_group, UserPoolId=pool, GroupName='developers')
    api.delete_user_pool(UserPoolId=pool)
    with sqlite3.connect(database) as db: assert db.execute('SELECT COUNT(*) FROM cognito_group_users').fetchone()[0] == 0


def test_group_token_claims_roles_precedence_and_refresh(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_COGNITO_BINARY'))
    api = client(endpoint)
    pool, app = setup(api, secret=False)
    create(api, pool)
    tokens = login(api, app)['AuthenticationResult']
    assert 'cognito:groups' not in claims(tokens)
    for name, role, precedence in [('no-role', None, 0), ('developers', 'developer', 5), ('operators', 'operator', 10), ('unranked', 'unranked', None)]:
        options = {}
        if role: options['RoleArn'] = ROLE + role
        if precedence is not None: options['Precedence'] = precedence
        api.create_group(UserPoolId=pool, GroupName=name, **options)
        api.admin_add_user_to_group(UserPoolId=pool, GroupName=name, Username='developer')
    updated = refresh(api, app, tokens['RefreshToken'])
    identity, access = claims(updated), claims(updated, 'AccessToken')
    assert identity['cognito:groups'] == access['cognito:groups'] == ['no-role', 'developers', 'operators', 'unranked']
    assert identity['cognito:roles'] == [ROLE + 'developer', ROLE + 'operator', ROLE + 'unranked']
    assert identity['cognito:preferred_role'] == ROLE + 'developer'
    assert 'cognito:roles' not in access and 'cognito:preferred_role' not in access
    api.update_group(UserPoolId=pool, GroupName='operators', Precedence=5)
    assert 'cognito:preferred_role' not in claims(refresh(api, app, tokens['RefreshToken']))
    api.update_group(UserPoolId=pool, GroupName='operators', RoleArn=ROLE + 'developer')
    identity = claims(refresh(api, app, tokens['RefreshToken']))
    assert identity['cognito:preferred_role'] == ROLE + 'developer'
    assert identity['cognito:roles'] == [ROLE + 'developer', ROLE + 'unranked']
    api.delete_group(UserPoolId=pool, GroupName='developers')
    api.admin_remove_user_from_group(UserPoolId=pool, GroupName='operators', Username='developer')
    identity = claims(refresh(api, app, tokens['RefreshToken']))
    assert identity['cognito:groups'] == ['no-role', 'unranked']
    assert identity['cognito:preferred_role'] == ROLE + 'unranked'
    api.delete_group(UserPoolId=pool, GroupName='unranked')
    identity = claims(refresh(api, app, tokens['RefreshToken']))
    assert identity['cognito:groups'] == ['no-role'] and 'cognito:roles' not in identity
    assert 'cognito:preferred_role' not in identity


def test_group_deletion_rolls_back_membership_on_failed_resource_write(emulator):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_COGNITO_BINARY'))
    api = client(endpoint)
    pool, _ = setup(api, secret=False)
    create(api, pool)
    api.create_group(UserPoolId=pool, GroupName='developers')
    api.admin_add_user_to_group(UserPoolId=pool, GroupName='developers', Username='developer')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_group_delete BEFORE DELETE ON cognito_resources WHEN OLD.kind='group' BEGIN SELECT RAISE(ABORT,'test failure'); END")
    failure('InternalError', api.delete_group, UserPoolId=pool, GroupName='developers')
    assert len(api.list_users_in_group(UserPoolId=pool, GroupName='developers')['Users']) == 1
    assert len(api.admin_list_groups_for_user(UserPoolId=pool, Username='developer')['Groups']) == 1
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_group_delete')
    api.delete_group(UserPoolId=pool, GroupName='developers')
    assert api.admin_list_groups_for_user(UserPoolId=pool, Username='developer')['Groups'] == []
