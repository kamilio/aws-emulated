import json
import os
import sqlite3

from test_cognito import client, failure
from test_cognito_auth import PASSWORD, TEMPORARY, setup, login, secret_hash
from test_ses import inbox, client as ses_client


def start(emulator, **options):
    process, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_COGNITO_BINARY'))
    api = client(endpoint, account='test')
    pool, app = setup(api, AdminCreateUserConfig={'AllowAdminCreateUserOnly': True, 'InviteMessageTemplate':{
        'EmailSubject':'Your local invitation', 'EmailMessage':'User: {username}\nPassword: {####}'}}, **options)
    return process, endpoint, database, api, pool, app


def invite(api, pool, **options):
    return api.admin_create_user(UserPoolId=pool, Username='developer', DesiredDeliveryMediums=['EMAIL'],
                                **options)['User']


def password(endpoint):
    return inbox(endpoint)[-1]['Body']['text_part'].split('Password: ',1)[1]


def test_real_invitation_password_resend_restart_and_challenge(emulator):
    process, endpoint, database, api, pool, app = start(emulator)
    user = invite(api, pool, UserAttributes=[{'Name':'email','Value':'developer@example.test'}])
    assert user['UserStatus'] == 'FORCE_CHANGE_PASSWORD'
    assert inbox(endpoint)[-1]['Subject'] == 'Your local invitation'
    original = password(endpoint)
    challenge = login(api, app, password=original)
    assert challenge['ChallengeName'] == 'NEW_PASSWORD_REQUIRED'
    with sqlite3.connect(database) as db:
        db.execute("UPDATE cognito_resources SET internal=json_set(internal,'$.passwordExpires',0) WHERE kind='user'")
    failure('NotAuthorizedException', login, api=api, app=app, password=original)
    resent = invite(api, pool, MessageAction='RESEND', TemporaryPassword=TEMPORARY)
    assert resent['Username'] == user['Username'] and password(endpoint) == TEMPORARY
    assert api.describe_user_pool(UserPoolId=pool)['UserPool']['EstimatedNumberOfUsers'] == 1
    failure('NotAuthorizedException', login, api=api, app=app, password=original)
    response = {'USERNAME':'developer','NEW_PASSWORD':PASSWORD,**secret_hash(app,'developer')}
    failure('NotAuthorizedException', api.respond_to_auth_challenge, ClientId=app['ClientId'],
            ChallengeName='NEW_PASSWORD_REQUIRED', Session=challenge['Session'], ChallengeResponses=response)
    challenge = login(api, app, password=TEMPORARY)
    process.kill(); process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_COGNITO_BINARY'))
    tokens = api.respond_to_auth_challenge(ClientId=app['ClientId'],ChallengeName='NEW_PASSWORD_REQUIRED',
            Session=challenge['Session'],ChallengeResponses=response)['AuthenticationResult']
    assert api.get_user(AccessToken=tokens['AccessToken'])['Username'] == 'developer'
    failure('UnsupportedUserStateException', invite, api=api, pool=pool, MessageAction='RESEND')
    assert len(inbox(endpoint)) == 2
    with sqlite3.connect(database) as db:
        saved = db.execute("SELECT internal FROM cognito_resources WHERE kind='user'").fetchone()[0]
        assert original not in saved and TEMPORARY not in saved and PASSWORD not in saved


def test_failed_capture_rolls_back_new_user_and_resend_password(emulator):
    _, endpoint, database, api, pool, app = start(emulator)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_invitation BEFORE INSERT ON ses_messages BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    attrs = [{'Name':'email','Value':'developer@example.test'}]
    failure('InternalError', invite, api=api, pool=pool, UserAttributes=attrs, TemporaryPassword=TEMPORARY)
    assert api.list_users(UserPoolId=pool)['Users'] == [] and not inbox(endpoint)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_invitation')
    invite(api, pool, UserAttributes=attrs, TemporaryPassword=TEMPORARY)
    challenge = login(api, app, password=TEMPORARY)
    ses = ses_client(endpoint)
    ses.update_account_sending_enabled(Enabled=False)
    failure('CodeDeliveryFailureException', invite, api=api, pool=pool, MessageAction='RESEND', TemporaryPassword=PASSWORD)
    assert len(inbox(endpoint)) == 1
    failure('NotAuthorizedException', login, api=api, app=app, password=PASSWORD)
    # A failed resend must not revoke the challenge issued before it.
    assert api.respond_to_auth_challenge(ClientId=app['ClientId'],ChallengeName='NEW_PASSWORD_REQUIRED',
        Session=challenge['Session'],ChallengeResponses={'USERNAME':'developer','NEW_PASSWORD':PASSWORD,**secret_hash(app,'developer')})['AuthenticationResult']


def test_delivery_selection_suppression_and_validation_are_atomic(emulator):
    _, endpoint, _, api, pool, _ = start(emulator)
    failure('UserNotFoundException', invite, api=api, pool=pool, MessageAction='RESEND')
    failure('InvalidParameterException', invite, api=api, pool=pool)
    failure('InvalidParameterException', invite, api=api, pool=pool, MessageAction='INVALID')
    failure('InvalidParameterException', api.admin_create_user,UserPoolId=pool,Username='invalid',DesiredDeliveryMediums=['FAX'])
    failure('NotImplemented', api.admin_create_user,UserPoolId=pool,Username='sms',DesiredDeliveryMediums=['SMS'],
            UserAttributes=[{'Name':'phone_number','Value':'+12025550123'}])
    assert api.list_users(UserPoolId=pool)['Users'] == []
    api.admin_create_user(UserPoolId=pool,Username='default',TemporaryPassword=TEMPORARY)
    api.admin_create_user(UserPoolId=pool,Username='suppressed',MessageAction='SUPPRESS',
                          DesiredDeliveryMediums=['EMAIL'],TemporaryPassword=TEMPORARY)
    assert not inbox(endpoint)
    assert api.describe_user_pool(UserPoolId=pool)['UserPool']['EstimatedNumberOfUsers'] == 2


def test_email_username_and_template_substitutions_preserve_literal_credentials(emulator):
    _, endpoint, _, api, pool, app = start(emulator, UsernameAttributes=['email'])
    username = 'local+{####}@example.test'
    literal_password = 'Literal-{username}-<Password123!>'
    user = api.admin_create_user(UserPoolId=pool,Username=username,DesiredDeliveryMediums=['EMAIL'],
                                TemporaryPassword=literal_password)['User']
    assert user['Username'] != username
    mail = inbox(endpoint)[-1]
    assert mail['Body']['text_part'] == f'User: {username}\nPassword: {literal_password}'
    assert '&lt;Password123!&gt;' in mail['Body']['html_part']
    assert login(api, app, username=username, password=literal_password)['ChallengeName'] == 'NEW_PASSWORD_REQUIRED'


def test_invitation_failure_without_ses_preserves_pending_password(emulator):
    import pytest
    binary = os.environ.get('AWS_MOCK_COGNITO_NO_SES_BINARY')
    if not binary:
        pytest.skip('A Cognito build without SES is required')
    process, endpoint, _, api, pool, app = start(emulator)
    invite(api, pool, UserAttributes=[{'Name':'email','Value':'developer@example.test'}], TemporaryPassword=TEMPORARY)
    process.kill(); process.wait(timeout=15)
    emulator(executable=binary)
    failure('NotImplemented', invite, api=api, pool=pool, MessageAction='RESEND', TemporaryPassword=PASSWORD)
    assert login(api, app, password=TEMPORARY)['ChallengeName'] == 'NEW_PASSWORD_REQUIRED'
    failure('NotImplemented', api.admin_create_user, UserPoolId=pool, Username='blocked', DesiredDeliveryMediums=['EMAIL'],
            UserAttributes=[{'Name':'email','Value':'blocked@example.test'}])
    api.admin_create_user(UserPoolId=pool, Username='suppressed', MessageAction='SUPPRESS')
    assert {u['Username'] for u in api.list_users(UserPoolId=pool)['Users']} == {'developer','suppressed'}
