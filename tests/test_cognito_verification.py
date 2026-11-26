import html
import json
import os
import re
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlparse, parse_qs

import requests

from test_cognito import client, failure
from test_cognito_auth import PASSWORD, TEMPORARY, setup, login, refresh, secret_hash, decode
from test_ses import inbox, client as ses_client


def params(app, username='developer'):
    proof = secret_hash(app, username)
    return dict(ClientId=app['ClientId'], Username=username,
                **({'SecretHash': proof['SECRET_HASH']} if proof else {}))


def signup(api, app, username='developer', email='developer@example.test'):
    return api.sign_up(**params(app, username), Password=PASSWORD,
                       UserAttributes=[{'Name': 'email', 'Value': email}])


def code(endpoint):
    return re.search(r'\b\d{6}\b', inbox(endpoint)[-1]['Body']['text_part'])[0]


def change_record(database, purpose, **changes):
    with sqlite3.connect(database) as db:
        identifier, raw = db.execute("SELECT id,internal FROM cognito_resources WHERE kind='user'").fetchone()
        saved = json.loads(raw)
        saved['verification'][purpose].update(changes)
        db.execute("UPDATE cognito_resources SET internal=? WHERE kind='user' AND id=?", (json.dumps(saved), identifier))


def start(emulator, **options):
    process, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_COGNITO_BINARY'))
    api = client(endpoint, account='test')
    pool, app = setup(api, AutoVerifiedAttributes=['email'], **options)
    return process, endpoint, database, api, pool, app


def test_signup_confirm_recovery_restart_and_revocation(emulator):
    process, endpoint, database, api, pool, app = start(emulator)
    # Public APIs find the client's owning account, independently of caller credentials.
    public = client(endpoint, account='999999999999', region='eu-west-1')
    failure('NotAuthorizedException', public.sign_up, ClientId=app['ClientId'], Username='developer', Password=PASSWORD)
    result = signup(public, app)
    assert not result['UserConfirmed'] and result['UserSub']
    assert result['CodeDeliveryDetails']['Destination'] == 'd***@example.test'
    original = code(endpoint)
    failure('UserNotConfirmedException', login, api=public, app=app)
    failure('CodeMismatchException', public.confirm_sign_up, **params(app), ConfirmationCode=original+'0')
    with sqlite3.connect(database) as db:
        saved = json.loads(db.execute("SELECT internal FROM cognito_resources WHERE kind='user'").fetchone()[0])
        assert saved['verification']['signup']['attempts'] == 1
        assert original not in json.dumps(saved)
    process.kill(); process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_COGNITO_BINARY'))
    public.confirm_sign_up(**params(app), ConfirmationCode=original)
    tokens = login(public, app)['AuthenticationResult']
    identity = json.loads(decode(tokens['IdToken'].split('.')[1]))
    assert identity['email_verified'] is True
    failure('InvalidParameterException', public.confirm_sign_up, **params(app), ConfirmationCode=original)
    public.forgot_password(**params(app))
    reset = code(endpoint)
    failure('InvalidPasswordException', public.confirm_forgot_password, **params(app), ConfirmationCode=reset, Password='short')
    public.confirm_forgot_password(**params(app), ConfirmationCode=reset, Password=TEMPORARY)
    failure('CodeMismatchException', public.confirm_forgot_password, **params(app), ConfirmationCode=reset, Password=PASSWORD)
    failure('NotAuthorizedException', login, api=public, app=app)
    failure('NotAuthorizedException', refresh, api=public, app=app, token=tokens['RefreshToken'])
    failure('NotAuthorizedException', api.get_user, AccessToken=tokens['AccessToken'])
    assert login(public, app, password=TEMPORARY)['AuthenticationResult']['AccessToken']
    assert api.describe_user_pool(UserPoolId=pool)['UserPool']['EstimatedNumberOfUsers'] == 1


def test_resend_expiry_attempt_limit_and_password_change_invalidate_codes(emulator):
    process, endpoint, database, api, pool, app = start(emulator)
    signup(api, app)
    first = code(endpoint)
    failure('LimitExceededException', api.resend_confirmation_code, **params(app))
    change_record(database, 'signup', issued=0)
    api.resend_confirmation_code(**params(app))
    second = code(endpoint)
    if first != second:
        failure('CodeMismatchException', api.confirm_sign_up, **params(app), ConfirmationCode=first)
    change_record(database, 'signup', expires=0)
    failure('ExpiredCodeException', api.confirm_sign_up, **params(app), ConfirmationCode=second)
    api.resend_confirmation_code(**params(app))
    third = code(endpoint)
    for _ in range(4):
        failure('CodeMismatchException', api.confirm_sign_up, **params(app), ConfirmationCode=third+'0')
    process.kill(); process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_COGNITO_BINARY'))
    failure('CodeMismatchException', api.confirm_sign_up, **params(app), ConfirmationCode=third+'0')
    failure('CodeMismatchException', api.confirm_sign_up, **params(app), ConfirmationCode=third)
    api.resend_confirmation_code(**params(app))
    api.confirm_sign_up(**params(app), ConfirmationCode=code(endpoint))
    api.forgot_password(**params(app))
    reset = code(endpoint)
    api.admin_set_user_password(UserPoolId=pool, Username='developer', Password=TEMPORARY, Permanent=True)
    failure('ExpiredCodeException', api.confirm_forgot_password, **params(app), ConfirmationCode=reset, Password=PASSWORD)
    assert login(api, app, password=TEMPORARY)['AuthenticationResult']


def test_required_attributes_admin_confirmation_and_hidden_users(emulator):
    _, endpoint, _, api, pool, app = start(emulator, Schema=[{'Name':'email', 'AttributeDataType':'String', 'Required':True, 'Mutable':True}])
    failure('InvalidParameterException', api.sign_up, **params(app), Password=PASSWORD)
    failure('InvalidParameterException', api.sign_up, **params(app), Password=PASSWORD,
            UserAttributes=[{'Name':'email_verified', 'Value':'true'}])
    assert not api.list_users(UserPoolId=pool)['Users'] and not inbox(endpoint)
    restricted = api.create_user_pool_client(UserPoolId=pool, ClientName='restricted', WriteAttributes=['name'])['UserPoolClient']
    failure('InvalidParameterException', signup, api=api, app=restricted)
    signup(api, app)
    api.admin_confirm_sign_up(UserPoolId=pool, Username='developer')
    assert login(api, app)['AuthenticationResult']
    failure('InvalidParameterException', api.forgot_password, **params(app))
    assert api.forgot_password(**params(app, 'absent@example.test'))['CodeDeliveryDetails']
    assert api.resend_confirmation_code(**params(app, 'absent@example.test'))['CodeDeliveryDetails']
    failure('CodeMismatchException', api.confirm_forgot_password, **params(app, 'absent'), ConfirmationCode='123456', Password=PASSWORD)
    restricted_pool, restricted_app = setup(api, AdminCreateUserConfig={'AllowAdminCreateUserOnly':True})
    failure('NotAuthorizedException', signup, api=api, app=restricted_app)
    assert not api.list_users(UserPoolId=restricted_pool)['Users']
    manual_pool, manual_app = setup(api)
    signup(api, manual_app, username='manual')
    api.admin_confirm_sign_up(UserPoolId=manual_pool, Username='manual')
    assert login(api, manual_app, username='manual')['AuthenticationResult']


def test_delivery_and_confirmation_failures_roll_back_atomically(emulator):
    _, endpoint, database, api, pool, app = start(emulator)
    ses = ses_client(endpoint)
    ses.update_account_sending_enabled(Enabled=False)
    failure('CodeDeliveryFailureException', signup, api=api, app=app)
    assert not api.list_users(UserPoolId=pool)['Users'] and not inbox(endpoint)
    ses.update_account_sending_enabled(Enabled=True)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_mail BEFORE INSERT ON ses_messages BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    failure('InternalError', signup, api=api, app=app)
    assert not api.list_users(UserPoolId=pool)['Users'] and not inbox(endpoint)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_mail')
    signup(api, app)
    original = code(endpoint)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_user BEFORE UPDATE OF document ON cognito_resources WHEN NEW.kind='user' BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    failure('InternalError', api.confirm_sign_up, **params(app), ConfirmationCode=original)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_user')
    assert api.admin_get_user(UserPoolId=pool, Username='developer')['UserStatus'] == 'UNCONFIRMED'
    # Exactly one concurrent request can consume the confirmation.
    from botocore.exceptions import ClientError
    def confirm(_):
        try:
            api.confirm_sign_up(**params(app), ConfirmationCode=original)
            return 'confirmed'
        except ClientError as error:
            return error.response['Error']['Code']
    with ThreadPoolExecutor(max_workers=2) as executor:
        assert sorted(executor.map(confirm, range(2))) == ['InvalidParameterException', 'confirmed']
    api.forgot_password(**params(app))
    reset = code(endpoint)
    api.admin_update_user_attributes(UserPoolId=pool, Username='developer', UserAttributes=[{'Name':'email', 'Value':'changed@example.test'}, {'Name':'email_verified','Value':'true'}])
    failure('ExpiredCodeException', api.confirm_forgot_password, **params(app), ConfirmationCode=reset, Password=TEMPORARY)


def test_confirmation_links_support_confidential_clients_and_email_usernames(emulator):
    _, endpoint, _, api, pool, app = start(emulator, UsernameAttributes=['email'], VerificationMessageTemplate={
        'DefaultEmailOption':'CONFIRM_WITH_LINK', 'EmailSubjectByLink':'Join locally', 'EmailMessageByLink':'Please {##confirm your email##} now.'})
    signup(api, app, username='developer+local@example.test')
    mail = inbox(endpoint)[-1]
    assert mail['Subject'] == 'Join locally'
    link = html.unescape(re.search(r'href="([^"]+)"', mail['Body']['html_part'])[1])
    assert app['ClientSecret'] not in link
    query = parse_qs(urlparse(link).query)
    assert query['user_name'][0] != 'developer+local@example.test'
    wrong = link.replace('/'+pool+'/', '/us-east-1_absent/')
    assert requests.get(wrong, timeout=5).status_code == 400
    result = requests.get(link, timeout=5)
    assert result.status_code == 200 and result.headers['cache-control'] == 'no-store'
    assert requests.get(link, timeout=5).status_code == 400
    assert login(api, app, username='developer+local@example.test')['AuthenticationResult']


def test_custom_ses_identity_configuration_and_region(emulator):
    from botocore.awsrequest import AWSRequest
    from botocore.auth import SigV4Auth
    from botocore.credentials import Credentials
    _, endpoint, _, api, pool, app = start(emulator, EmailConfiguration={
        'EmailSendingAccount':'DEVELOPER', 'SourceArn':'arn:aws:ses:eu-west-1:000000000000:identity/example.test',
        'From':'Local Identity <identity@example.test>', 'ReplyToEmailAddress':'support@example.test', 'ConfigurationSet':'identity'},
        VerificationMessageTemplate={'DefaultEmailOption':'CONFIRM_WITH_CODE', 'EmailSubject':'Local code', 'EmailMessage':'Enter {####} to confirm.'})
    ses = ses_client(endpoint, region='eu-west-1')
    failure('CodeDeliveryFailureException', signup, api=api, app=app)
    assert not api.list_users(UserPoolId=pool)['Users']
    ses.verify_domain_identity(Domain='example.test')
    ses.create_configuration_set(ConfigurationSet={'Name':'identity'})
    signup(api, app)
    assert not inbox(endpoint)
    request = AWSRequest(method='GET', url=endpoint+'/_aws/ses')
    SigV4Auth(Credentials('test', 'test'), 'ses', 'eu-west-1').add_auth(request)
    response = requests.get(request.url, headers=dict(request.headers), timeout=5)
    response.raise_for_status()
    mail = response.json()['messages'][0]
    assert mail['Source'] == 'Local Identity <identity@example.test>'
    assert mail['ReplyToAddresses'] == ['support@example.test'] and mail['ConfigurationSetName'] == 'identity'
    assert mail['Subject'] == 'Local code'
    confirmation = re.search(r'\b\d{6}\b', mail['Body']['text_part'])[0]
    api.confirm_sign_up(**params(app), ConfirmationCode=confirmation)
    assert login(api, app)['AuthenticationResult']


def test_pending_codes_survive_removing_and_restoring_ses(emulator):
    import pytest
    without_ses = os.environ.get('AWS_MOCK_COGNITO_NO_SES_BINARY')
    if not without_ses:
        pytest.skip('A Cognito build without SES is required')
    process, endpoint, _, api, pool, app = start(emulator)
    signup(api, app)
    original = code(endpoint)
    process.kill(); process.wait(timeout=15)
    process, _, _ = emulator(executable=without_ses)
    assert 'ses' not in requests.get(endpoint+'/health', timeout=5).json()['services']
    api.confirm_sign_up(**params(app), ConfirmationCode=original)
    assert login(api, app)['AuthenticationResult']
    failure('NotImplemented', api.forgot_password, **params(app))
    failure('NotImplemented', signup, api=api, app=app, username='another')
    assert api.describe_user_pool(UserPoolId=pool)['UserPool']['EstimatedNumberOfUsers'] == 1
    process.kill(); process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_COGNITO_BINARY'))
    api.forgot_password(**params(app))
    api.confirm_forgot_password(**params(app), ConfirmationCode=code(endpoint), Password=TEMPORARY)
    assert login(api, app, password=TEMPORARY)['AuthenticationResult']
