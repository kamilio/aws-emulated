"""Cognito verification and invitation mail delivered to independently owned SES."""
from concurrent.futures import ThreadPoolExecutor
import html
import json
import os
import re
import sqlite3
import time

import pytest
import requests
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials

from test_discovered_logs import services, until
from test_cognito import client, failure
from test_cognito_auth import setup, login, PASSWORD, TEMPORARY, secret_hash
from test_cognito_verification import signup, params, code, change_record
from test_cognito_invitations import invite, password
from test_ses import inbox, client as ses_client
from test_secretsmanager_discovered_writes import delayed_kms
from test_service_discovery import publish


@pytest.fixture
def owners(services):
    source=services('cognito-idp');destination=services('ses')
    return source,destination


def pending(database):
    with sqlite3.connect(database) as db:return db.execute('SELECT id,delivery_id,document FROM cognito_email_outbox ORDER BY id').fetchall()


def wake(database):
    with sqlite3.connect(database) as db:db.execute('UPDATE cognito_email_outbox SET next_attempt=0')


def scoped_mail(endpoint,account,region):
    request=AWSRequest(method='GET',url=endpoint+'/_aws/ses')
    SigV4Auth(Credentials(account,'test'),'ses',region).add_auth(request)
    response=requests.get(request.url,headers=dict(request.headers),timeout=5);response.raise_for_status()
    return response.json()['messages']


def test_signup_confirmation_recovery_invitation_and_independent_restart(owners,services):
    (source,endpoint,database),(destination,mail_endpoint,_)=owners
    api=client(endpoint,account='test');pool,app=setup(api,AutoVerifiedAttributes=['email'])
    signup(api,app);original=code(mail_endpoint)
    assert not pending(database)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT remote FROM cognito_email_backends').fetchall()==[(1,)]
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='ses_messages'").fetchone()
        assert original not in db.execute("SELECT internal FROM cognito_resources WHERE kind='user'").fetchone()[0]
    source.kill();source.wait(timeout=10);services('cognito-idp')
    destination.kill();destination.wait(timeout=10);services('ses')
    api.confirm_sign_up(**params(app),ConfirmationCode=original)
    tokens=login(api,app)['AuthenticationResult'];assert tokens['AccessToken']
    api.forgot_password(**params(app));reset=code(mail_endpoint)
    api.confirm_forgot_password(**params(app),ConfirmationCode=reset,Password=TEMPORARY)
    assert login(api,app,password=TEMPORARY)['AuthenticationResult']
    invitation_pool,invitation_app=setup(api,AdminCreateUserConfig={'AllowAdminCreateUserOnly':True,'InviteMessageTemplate':{'EmailSubject':'Your local invitation','EmailMessage':'User: {username}\nPassword: {####}'}})
    invite(api,invitation_pool,UserAttributes=[{'Name':'email','Value':'developer@example.test'}])
    temporary=password(mail_endpoint);challenge=login(api,invitation_app,password=temporary)
    assert challenge['ChallengeName']=='NEW_PASSWORD_REQUIRED'
    invite(api,invitation_pool,MessageAction='RESEND',TemporaryPassword=TEMPORARY)
    assert password(mail_endpoint)==TEMPORARY
    failure('NotAuthorizedException',login,api=api,app=invitation_app,password=temporary)
    assert not pending(database)


@pytest.mark.parametrize('region,partition',[('eu-west-1','aws'),('cn-north-1','aws-cn'),('us-gov-east-1','aws-us-gov')])
def test_sender_identity_config_and_account_region_scope(owners,region,partition):
    (_,endpoint,database),(_,mail_endpoint,_)=owners;account='111222333444'
    ses=ses_client(mail_endpoint,region=region,account=account)
    ses.verify_domain_identity(Domain='example.test');ses.create_configuration_set(ConfigurationSet={'Name':'identity'})
    api=client(endpoint,region=region,account=account)
    pool,app=setup(api,AutoVerifiedAttributes=['email'],EmailConfiguration={'EmailSendingAccount':'DEVELOPER','SourceArn':f'arn:{partition}:ses:{region}:{account}:identity/example.test','From':'Identity <identity@example.test>','ReplyToEmailAddress':'support@example.test','ConfigurationSet':'identity'})
    signup(api,app)
    mail=scoped_mail(mail_endpoint,account,region)
    assert len(mail)==1 and not inbox(mail_endpoint)
    assert mail[0]['Source']=='Identity <identity@example.test>' and mail[0]['ConfigurationSetName']=='identity'
    confirmation=re.search(r'\b\d{6}\b',mail[0]['Body']['text_part'])[0]
    api.confirm_sign_up(**params(app),ConfirmationCode=confirmation)
    assert login(api,app)['AuthenticationResult']
    assert not pending(database)


def test_browser_signup_confirmation_link_and_recovery(owners):
    (_,endpoint,_),(_,mail_endpoint,_)=owners
    api=client(endpoint,account='test');pool,app=setup(api,secret=False,AutoVerifiedAttributes=['email'],VerificationMessageTemplate={'DefaultEmailOption':'CONFIRM_WITH_LINK'})
    headers={'Origin':'http://localhost:3000','Content-Type':'application/x-amz-json-1.1','X-Amz-Target':'AWSCognitoIdentityProviderService.SignUp'}
    response=requests.post(endpoint,headers=headers,json={'ClientId':app['ClientId'],'Username':'developer','Password':PASSWORD,'UserAttributes':[{'Name':'email','Value':'developer@example.test'}]},timeout=10)
    assert response.status_code==200 and response.headers['access-control-allow-origin']=='*',response.text
    link=html.unescape(re.search(r'href="([^"]+)"',inbox(mail_endpoint)[-1]['Body']['html_part'])[1])
    assert link.startswith(endpoint+'/_aws/cognito/'+pool)
    assert requests.get(link,timeout=10).status_code==200
    response=requests.post(endpoint,headers=dict(headers,**{'X-Amz-Target':'AWSCognitoIdentityProviderService.ForgotPassword'}),json={'ClientId':app['ClientId'],'Username':'developer'},timeout=10)
    assert response.status_code==200,response.text
    api.confirm_forgot_password(**params(app),ConfirmationCode=code(mail_endpoint),Password=TEMPORARY)
    assert login(api,app,password=TEMPORARY)['AuthenticationResult']


def test_owner_outage_retains_delivery_across_restart_and_discovery_removal(owners,services,tmp_path):
    (source,endpoint,database),(destination,mail_endpoint,_)=owners
    api=client(endpoint,account='test');pool,app=setup(api,AutoVerifiedAttributes=['email'])
    destination.kill();destination.wait(timeout=10)
    failure('CodeDeliveryFailureException',signup,api=api,app=app)
    assert api.admin_get_user(UserPoolId=pool,Username='developer')['UserStatus']=='UNCONFIRMED'
    saved=pending(database);assert len(saved)==1
    source.kill();source.wait(timeout=10);source,_,_=services('cognito-idp',discovery=False)
    services('ses');wake(database);time.sleep(1.2)
    assert not inbox(mail_endpoint) and pending(database)==saved
    source.kill();source.wait(timeout=10);services('cognito-idp');wake(database)
    until(lambda:len(inbox(mail_endpoint))==1)
    until(lambda:not pending(database))
    api.confirm_sign_up(**params(app),ConfirmationCode=code(mail_endpoint))
    assert login(api,app)['AuthenticationResult']


@pytest.mark.parametrize('change',['expired','email','password','disabled','user','pool','client','confirmed','attempts'])
def test_invalidated_pending_codes_are_discarded(owners,services,change):
    (_,endpoint,database),(destination,mail_endpoint,_)=owners
    api=client(endpoint,account='test');pool,app=setup(api,AutoVerifiedAttributes=['email'])
    destination.kill();destination.wait(timeout=10)
    failure('CodeDeliveryFailureException',signup,api=api,app=app)
    if change=='expired':change_record(database,'signup',expires=0)
    elif change=='email':api.admin_update_user_attributes(UserPoolId=pool,Username='developer',UserAttributes=[{'Name':'email','Value':'changed@example.test'}])
    elif change=='password':api.admin_set_user_password(UserPoolId=pool,Username='developer',Password=TEMPORARY,Permanent=True)
    elif change=='disabled':api.admin_disable_user(UserPoolId=pool,Username='developer')
    elif change=='user':api.admin_delete_user(UserPoolId=pool,Username='developer')
    elif change=='pool':api.delete_user_pool(UserPoolId=pool)
    elif change=='client':api.delete_user_pool_client(UserPoolId=pool,ClientId=app['ClientId'])
    elif change=='confirmed':api.admin_confirm_sign_up(UserPoolId=pool,Username='developer')
    else:
        for _ in range(5):failure('CodeMismatchException',api.confirm_sign_up,**params(app),ConfirmationCode='invalid')
    services('ses');wake(database)
    until(lambda:not pending(database));assert not inbox(mail_endpoint)


def test_failed_source_commit_never_sends_mail(owners):
    (_,endpoint,database),(_,mail_endpoint,_)=owners
    api=client(endpoint,account='test');pool,app=setup(api,AutoVerifiedAttributes=['email'])
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER fail_email BEFORE INSERT ON cognito_email_outbox BEGIN SELECT RAISE(ABORT,'failure'); END")
    failure('InternalError',signup,api=api,app=app)
    assert not api.list_users(UserPoolId=pool)['Users'] and not inbox(mail_endpoint)
    with sqlite3.connect(database) as db:
        assert not db.execute('SELECT 1 FROM cognito_email_backends').fetchone()
        db.execute('DROP TRIGGER fail_email')
    signup(api,app);assert len(inbox(mail_endpoint))==1


def test_lost_ack_and_failed_destination_commit_do_not_duplicate_mail(owners,services):
    (source,endpoint,database),(_,mail_endpoint,mail_db)=owners
    api=client(endpoint,account='test');pool,app=setup(api,AutoVerifiedAttributes=['email'])
    with sqlite3.connect(mail_db) as db:db.execute("CREATE TRIGGER fail_receipt BEFORE INSERT ON ses_cognito_receipts BEGIN SELECT RAISE(ABORT,'receipt failure'); END")
    failure('CodeDeliveryFailureException',signup,api=api,app=app)
    assert not inbox(mail_endpoint) and len(pending(database))==1
    with sqlite3.connect(mail_db) as db:db.execute('DROP TRIGGER fail_receipt')
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER fail_ack BEFORE DELETE ON cognito_email_outbox BEGIN SELECT RAISE(ABORT,'ack failure'); END")
    wake(database);until(lambda:len(inbox(mail_endpoint))==1)
    first=inbox(mail_endpoint)[0]['Id']
    source.kill();source.wait(timeout=10);services('cognito-idp');wake(database);time.sleep(1.2)
    assert len(inbox(mail_endpoint))==1 and inbox(mail_endpoint)[0]['Id']==first
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_ack')
    wake(database);until(lambda:not pending(database))
    assert len(inbox(mail_endpoint))==1


def test_pending_replacement_uses_latest_code_and_invitation_password(owners,services):
    (_,endpoint,database),(destination,mail_endpoint,_)=owners
    api=client(endpoint,account='test');pool,app=setup(api,AutoVerifiedAttributes=['email'])
    destination.kill();destination.wait(timeout=10)
    failure('CodeDeliveryFailureException',signup,api=api,app=app);first=pending(database)[0][1]
    change_record(database,'signup',issued=0)
    failure('CodeDeliveryFailureException',api.resend_confirmation_code,**params(app));second=pending(database)[0][1];assert first!=second
    invitation_pool,invitation_app=setup(api)
    failure('CodeDeliveryFailureException',invite,api=api,pool=invitation_pool,TemporaryPassword=PASSWORD,UserAttributes=[{'Name':'email','Value':'invite@example.test'}])
    failure('CodeDeliveryFailureException',invite,api=api,pool=invitation_pool,MessageAction='RESEND',TemporaryPassword=TEMPORARY)
    assert len(pending(database))==2
    services('ses');wake(database);until(lambda:not pending(database))
    mail=inbox(mail_endpoint);assert len(mail)==2
    assert sum(TEMPORARY in item['Body']['text_part'] for item in mail)==1
    assert all(PASSWORD not in item['Body']['text_part'] for item in mail)
    assert login(api,invitation_app,password=TEMPORARY)['ChallengeName']=='NEW_PASSWORD_REQUIRED'


def test_mail_admission_does_not_hold_source_lock(owners,services,tmp_path):
    (_,endpoint,_),(_,mail_endpoint,_)=owners
    api=client(endpoint,account='test');pool,app=setup(api,AutoVerifiedAttributes=['email'])
    with delayed_kms(services,tmp_path,mail_endpoint,action='DeliverCognitoEmail',service='ses') as (accepted,release),ThreadPoolExecutor() as executor:
        pending_call=executor.submit(signup,api,app)
        try:
            assert accepted.wait(5)
            started=time.monotonic();api.describe_user_pool(UserPoolId=pool);assert time.monotonic()-started<1
        finally:release.set()
        assert pending_call.result(timeout=10)['UserSub']
    assert len(inbox(mail_endpoint))==1


@pytest.mark.parametrize('mode',['remote','local','legacy'])
def test_email_owner_survives_module_changes_and_legacy_upgrade(services,emulator,tmp_path,mode):
    names=['AWS_MOCK_COGNITO_IDP_BINARY','AWS_MOCK_COGNITO_BINARY']
    if mode=='legacy':names+=['AWS_MOCK_COGNITO_LEGACY_BINARY']
    if any(not os.environ.get(name) for name in names):pytest.skip('Set standalone, combined and legacy Cognito binaries')
    bare,combined=[os.environ[name] for name in names[:2]];local=mode!='remote'
    _,destination,_=services('ses')
    original=os.environ[names[-1]] if mode=='legacy' else combined if local else bare
    process,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=original)
    api=client(endpoint,account='test');pool,app=setup(api,AutoVerifiedAttributes=['email'])
    signup(api,app);assert len(inbox(endpoint if local else destination))==1
    process.kill();process.wait(timeout=10);process,_,_=emulator(executable=bare if local else combined)
    if local:
        failure('NotImplemented',signup,api=api,app=app,username='second')
        assert len(api.list_users(UserPoolId=pool)['Users'])==1
    else:
        signup(api,app,username='second');assert len(inbox(destination))==2 and not inbox(endpoint)
    process.kill();process.wait(timeout=10);process,_,_=emulator('--endpoint-file',str(tmp_path/'source.json'),executable=bare if local else combined)
    if not local:
        failure('CodeDeliveryFailureException',signup,api=api,app=app,username='pending')
        assert len(pending(database))==1 and not inbox(endpoint)
    process.kill();process.wait(timeout=10);emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=combined if local else bare)
    if local:signup(api,app,username='restored');assert len(inbox(endpoint))==2 and not inbox(destination)
    else:wake(database);until(lambda:not pending(database));assert len(inbox(destination))==3
    with sqlite3.connect(database) as db:assert db.execute('SELECT remote FROM cognito_email_backends').fetchall()==[(int(not local),)]


def test_disabled_sending_and_invalid_sender_failures_recover_without_duplicate_users(owners):
    (_,endpoint,database),(_,mail_endpoint,_)=owners
    api=client(endpoint,account='test');pool,app=setup(api,AutoVerifiedAttributes=['email'])
    ses=ses_client(mail_endpoint);ses.update_account_sending_enabled(Enabled=False)
    failure('CodeDeliveryFailureException',signup,api=api,app=app)
    assert len(api.list_users(UserPoolId=pool)['Users'])==1 and len(pending(database))==1
    ses.update_account_sending_enabled(Enabled=True);wake(database);until(lambda:not pending(database))
    api.confirm_sign_up(**params(app),ConfirmationCode=code(mail_endpoint))
    assert login(api,app)['AuthenticationResult']
    other,other_app=setup(api,AutoVerifiedAttributes=['email'],EmailConfiguration={'EmailSendingAccount':'DEVELOPER','SourceArn':'arn:aws:ses:us-east-1:111222333444:identity/example.test'})
    failure('InvalidParameterException',signup,api=api,app=other_app)
    assert not api.list_users(UserPoolId=other)['Users'] and not pending(database)


def test_receipt_replay_is_scoped_immutable_and_survives_ses_restart(owners,services):
    (_,endpoint,database),(destination,mail_endpoint,mail_db)=owners
    api=client(endpoint,account='test');pool,app=setup(api,AutoVerifiedAttributes=['email'])
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER retain_email BEFORE DELETE ON cognito_email_outbox BEGIN SELECT RAISE(ABORT,'retain'); END")
    failure('CodeDeliveryFailureException',signup,api=api,app=app)
    message=json.loads(pending(database)[0][2]);first=inbox(mail_endpoint)[0]['Id']
    headers={'X-Amz-Target':'AwsEmulatedSes.DeliverCognitoEmail','Authorization':'AWS4-HMAC-SHA256 Credential=000000000000/19700101/us-east-1/ses/aws4_request'}
    def send(value):return requests.post(mail_endpoint,json=value,headers=headers,timeout=5)
    response=send(message);assert response.status_code==200 and response.json()['MessageId']==first
    destination.kill();destination.wait(timeout=10);services('ses')
    assert send(message).json()['MessageId']==first
    changed=json.loads(json.dumps(message));changed['Message']['Message']['Subject']['Data']='changed'
    assert send(changed).status_code==400 and len(inbox(mail_endpoint))==1
    with sqlite3.connect(mail_db) as db:
        assert db.execute('SELECT account,region,count(*) FROM ses_cognito_receipts GROUP BY account,region').fetchall()==[('000000000000','us-east-1',1)]
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER retain_email')
    wake(database);until(lambda:not pending(database))


def test_unrelated_success_response_cannot_acknowledge_pending_email(owners,services,tmp_path):
    import threading
    from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
    (_,endpoint,database),(_,mail_endpoint,_)=owners
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_POST(self):
            self.rfile.read(int(self.headers['content-length']))
            body=b'{"MessageId":"unrelated","DeliveryId":"wrong"}'
            self.send_response(200);self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler);thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    try:
        publish(tmp_path,dict(services.endpoints,ses=f'http://127.0.0.1:{server.server_port}'))
        api=client(endpoint,account='test');pool,app=setup(api,AutoVerifiedAttributes=['email'])
        failure('CodeDeliveryFailureException',signup,api=api,app=app)
        assert len(pending(database))==1 and not inbox(mail_endpoint)
    finally:
        publish(tmp_path,services.endpoints);server.shutdown();server.server_close();thread.join(timeout=5)
    wake(database);until(lambda:not pending(database));assert len(inbox(mail_endpoint))==1
    api.confirm_sign_up(**params(app),ConfirmationCode=code(mail_endpoint))
