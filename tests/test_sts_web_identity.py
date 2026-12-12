import copy
import json
import os
import sqlite3
import time

import botocore
import pytest
from botocore.exceptions import ClientError
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ec, rsa
from cryptography.hazmat.primitives.asymmetric.utils import decode_dss_signature
from test_apigatewayv2_jwt import issuer, encoded, public_key
from test_sts import client, trust


def setup(endpoint, issuer, *, audience='application', account='111222333444', conditions=None):
    iam = client('iam',endpoint,account=account)
    provider = iam.create_open_id_connect_provider(Url=issuer,ClientIDList=[audience])['OpenIDConnectProviderArn']
    statement = {'Effect':'Allow','Principal':{'Federated':provider},'Action':'sts:AssumeRoleWithWebIdentity',
        'Condition':conditions or {'StringEquals':{issuer.split('://',1)[1]+':aud':audience,issuer.split('://',1)[1]+':sub':'developer'}}}
    policy = {'Version':'2012-10-17','Statement':[statement]}
    role = iam.create_role(RoleName='web-application',Path='/local/',AssumeRolePolicyDocument=json.dumps(policy),MaxSessionDuration=7200,Tags=[{'Key':'Owner','Value':'development'}])['Role']
    return iam,provider,role,policy


def assume(endpoint,role,token,**kwargs):
    return client('sts',endpoint,signature=botocore.UNSIGNED).assume_role_with_web_identity(RoleArn=role['Arn'],RoleSessionName='developer-session',WebIdentityToken=token,**kwargs)


def rejected(endpoint,role,token,code='InvalidIdentityToken',**kwargs):
    with pytest.raises(ClientError) as error: assume(endpoint,role,token,**kwargs)
    assert error.value.response['Error']['Code']==code,error.value.response


def test_web_identity_real_rsa_sessions_account_routing_restart_and_provider_removal(emulator,issuer):
    process,endpoint,database=emulator()
    iam,provider,role,_=setup(endpoint,issuer.url)
    iam.put_role_policy(RoleName=role['RoleName'],PolicyName='queue-test',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':['sqs:CreateQueue','sqs:GetQueueAttributes','sqs:SendMessage','sqs:ReceiveMessage'],'Resource':'arn:aws:sqs:us-east-1:111222333444:web-identity'}]}))
    for algorithm in ('RS256','RS384','RS512'):
        result=assume(endpoint,role,issuer.token(header={'alg':algorithm}),DurationSeconds=7200)
        assert result['SubjectFromWebIdentityToken']=='developer'
        assert result['Provider']==issuer.url and result['Audience']=='application'
        credentials=result['Credentials']
        identity=client('sts',endpoint,credentials).get_caller_identity()
        assert identity['Account']=='111222333444'
        assert identity['Arn']=='arn:aws:sts::111222333444:assumed-role/web-application/developer-session'
    queue=client('sqs',endpoint,credentials).create_queue(QueueName='web-identity')['QueueUrl']
    assert '/111222333444/' in queue
    with sqlite3.connect(database) as db:
        doc=json.loads(db.execute('SELECT document FROM local_credentials WHERE id=?',[credentials['AccessKeyId']]).fetchone()[0])
    assert doc['PrincipalTags']=={'Owner':'development'}
    process.kill();process.wait(timeout=10);emulator()
    assert client('sts',endpoint,credentials).get_caller_identity()['Arn']==identity['Arn']
    assume(endpoint,role,issuer.token())
    iam.remove_client_id_from_open_id_connect_provider(OpenIDConnectProviderArn=provider,ClientID='application')
    rejected(endpoint,role,issuer.token())
    iam.add_client_id_to_open_id_connect_provider(OpenIDConnectProviderArn=provider,ClientID='application')
    assume(endpoint,role,issuer.token())
    iam.delete_open_id_connect_provider(OpenIDConnectProviderArn=provider)
    rejected(endpoint,role,issuer.token())
    assert client('sqs',endpoint,credentials).get_queue_attributes(QueueUrl=queue,AttributeNames=['QueueArn'])['Attributes']['QueueArn'].endswith(':web-identity')


@pytest.mark.parametrize('curve,algorithm,hash_type,size',[(ec.SECP256R1,'ES256',hashes.SHA256,32),(ec.SECP384R1,'ES384',hashes.SHA384,48),(ec.SECP521R1,'ES512',hashes.SHA512,66)])
def test_web_identity_real_ecdsa_and_rotated_keys(emulator,issuer,curve,algorithm,hash_type,size):
    _,endpoint,_=emulator();_,_,role,_=setup(endpoint,issuer.url)
    key=ec.generate_private_key(curve()); numbers=key.public_key().public_numbers()
    issuer.keys=[{'kty':'EC','kid':'elliptic','crv':{'ES256':'P-256','ES384':'P-384','ES512':'P-521'}[algorithm], 'x':encoded(numbers.x.to_bytes(size,'big')),'y':encoded(numbers.y.to_bytes(size,'big')),'alg':algorithm,'use':'sig'}]
    body=encoded({'alg':algorithm,'kid':'elliptic'})+'.'+encoded({'iss':issuer.url,'aud':'application','sub':'developer','exp':time.time()+600})
    r,s=decode_dss_signature(key.sign(body.encode(),ec.ECDSA(hash_type())))
    token=body+'.'+encoded(r.to_bytes(size,'big')+s.to_bytes(size,'big'))
    assert assume(endpoint,role,token)['Audience']=='application'
    rejected(endpoint,role,body+'.'+encoded(b'\x00'*(size*2)))
    replacement=rsa.generate_private_key(public_exponent=65537,key_size=2048)
    issuer.keys=[public_key(replacement,'rotated')]
    rejected(endpoint,role,token)
    assert assume(endpoint,role,issuer.token(signing_key=replacement,header={'kid':'rotated'}))['Audience']=='application'


def test_invalid_signatures_claims_discovery_and_unsupported_options_never_issue_credentials(emulator,issuer):
    _,endpoint,database=emulator();_,_,role,_=setup(endpoint,issuer.url)
    wrong=rsa.generate_private_key(public_exponent=65537,key_size=2048)
    tokens=[issuer.token(signing_key=wrong),issuer.token({'aud':'wrong'}),issuer.token({'iss':issuer.url+'/wrong'}),issuer.token({'aud':None}),issuer.token({'sub':None}),issuer.token({'exp':None}),issuer.token({'iat':time.time()+600}),issuer.token({'nbf':time.time()+600}),issuer.token({'exp':'invalid'}),issuer.token({'aud':['application','other']}),issuer.token(header={'alg':'none'}),issuer.token(header={'alg':'HS256'}),issuer.token(header={'crit':['unrecognized']}),issuer.token(header={'kid':'unknown'}),'invalid.token.parts']
    for token in tokens: rejected(endpoint,role,token)
    rejected(endpoint,role,issuer.token({'exp':time.time()-10}),code='ExpiredToken')
    rejected(endpoint,role,issuer.token(),code='ValidationError',DurationSeconds=7201)
    rejected(endpoint,role,issuer.token(),code='MalformedPolicyDocument',Policy='{}')
    rejected(endpoint,role,issuer.token({'https://aws.amazon.com/tags':{'principal_tags':{'team':['dev']}}}),code='NotImplemented')
    issuer.discovery_issuer=issuer.url+'/wrong';rejected(endpoint,role,issuer.token());issuer.discovery_issuer=None
    issuer.available=False;rejected(endpoint,role,issuer.token(),code='IDPCommunicationError');issuer.available=True
    original=copy.deepcopy(issuer.keys)
    for changes in ({'use':'enc'},{'key_ops':['encrypt']},{'alg':'RS512'},{'kty':'oct'}):
        issuer.keys=[original[0]|changes];rejected(endpoint,role,issuer.token())
    with sqlite3.connect(database) as db: assert db.execute('SELECT COUNT(*) FROM local_credentials').fetchone()[0]==0
    issuer.keys=original;assume(endpoint,role,issuer.token())


def test_federated_trust_conditions_explicit_deny_source_identity_and_role_chaining(emulator,issuer):
    _,endpoint,database=emulator();iam,provider,role,policy=setup(endpoint,issuer.url)
    prefix=issuer.url.split('://',1)[1]
    policy['Statement'][0]['Action']=['sts:AssumeRoleWithWebIdentity','sts:SetSourceIdentity']
    policy['Statement'][0]['Condition']={'StringEquals':{prefix+':aud':'application',prefix+':oaud':'original','sts:SourceIdentity':'source-user'},'StringLike':{prefix+':sub':'developer*'},'ForAnyValue:StringEquals':{prefix+':amr':'authenticated'}}
    policy['Statement'].append({'Effect':'Deny','Principal':{'Federated':provider},'Action':'sts:AssumeRoleWithWebIdentity','Condition':{'StringEquals':{prefix+':sub':'developer-denied'}}})
    iam.update_assume_role_policy(RoleName=role['RoleName'],PolicyDocument=json.dumps(policy))
    changes={'aud':'original','azp':'application','amr':['password','authenticated'],'https://aws.amazon.com/source_identity':'source-user'}
    result=assume(endpoint,role,issuer.token(changes));assert result['SourceIdentity']=='source-user'
    for change in ({'sub':'developer-denied'},{'amr':['password']},{'https://aws.amazon.com/source_identity':None},{'aud':'different'}):
        rejected(endpoint,role,issuer.token(changes|change),code='AccessDenied')
    destination=iam.create_role(RoleName='next-role',AssumeRolePolicyDocument=json.dumps(trust(role['Arn'])))['Role']
    chained=client('sts',endpoint,result['Credentials']).assume_role(RoleArn=destination['Arn'],RoleSessionName='next-session')
    assert chained['SourceIdentity']=='source-user'
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_web_credentials BEFORE INSERT ON local_credentials BEGIN SELECT RAISE(ABORT,'injected failure'); END")
        before=db.execute('SELECT COUNT(*) FROM local_credentials').fetchone()[0]
    with pytest.raises(ClientError): assume(endpoint,role,issuer.token(changes))
    with sqlite3.connect(database) as db: assert db.execute('SELECT COUNT(*) FROM local_credentials').fetchone()[0]==before
    # An AWS principal is not interchangeable with a federated principal.
    policy['Statement'][0]['Principal']={'AWS':'arn:aws:iam::000000000000:root'}
    iam.update_assume_role_policy(RoleName=role['RoleName'],PolicyDocument=json.dumps(policy))
    rejected(endpoint,role,issuer.token(changes),code='AccessDenied')


def test_cognito_id_tokens_and_key_catalog_survive_iam_and_cognito_module_removal(emulator):
    from test_cognito_auth import setup as pool_setup, create, login
    process,endpoint,_=emulator();cognito=client('cognito-idp',endpoint)
    pool,app=pool_setup(cognito,secret=False);create(cognito,pool)
    issuer_url='https://cognito-idp.us-east-1.amazonaws.com/'+pool
    iam,provider,role,_=setup(endpoint,issuer_url,audience=app['ClientId'],conditions={'StringEquals':{issuer_url.removeprefix('https://')+':aud':app['ClientId']}})
    tokens=login(cognito,app)['AuthenticationResult']
    result=assume(endpoint,role,tokens['IdToken']);assert result['Audience']==app['ClientId']
    rejected(endpoint,role,tokens['AccessToken']) # STS requires aud, not API Gateway's client_id fallback.
    process.kill();process.wait(timeout=10)
    if binary:=os.environ.get('AWS_MOCK_STS_ONLY_BINARY'):
        reduced,_,_=emulator(executable=binary)
        assert assume(endpoint,role,tokens['IdToken'])['SubjectFromWebIdentityToken']==result['SubjectFromWebIdentityToken']
        reduced.kill();reduced.wait(timeout=10)
    emulator()
    assert assume(endpoint,role,tokens['IdToken'])['SubjectFromWebIdentityToken']==result['SubjectFromWebIdentityToken']
    cognito.delete_user_pool(UserPoolId=pool)
    rejected(endpoint,role,tokens['IdToken'])


@pytest.mark.parametrize('mutation',['remove-audience','deny-trust','delete-role'])
def test_web_identity_rechecks_provider_and_role_after_network_io(emulator,issuer,mutation):
    from concurrent.futures import ThreadPoolExecutor
    from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
    import threading
    _,endpoint,database=emulator()
    fetched=threading.Event();release=threading.Event()
    original_url=issuer.url
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args): pass
        def do_GET(self):
            if self.path.endswith('openid-configuration'):
                value={'issuer':issuer.url,'jwks_uri':issuer.url+'/keys'}
            else:
                fetched.set()
                if not release.wait(timeout=4): self.send_response(503);self.end_headers();return
                value={'keys':issuer.keys}
            body=json.dumps(value).encode();self.send_response(200);self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler);thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    issuer.url=f'http://127.0.0.1:{server.server_port}/issuer'
    try:
        iam,provider,role,policy=setup(endpoint,issuer.url)
        with ThreadPoolExecutor(max_workers=1) as executor:
            request=executor.submit(assume,endpoint,role,issuer.token())
            assert fetched.wait(timeout=3)
            if mutation=='remove-audience': iam.remove_client_id_from_open_id_connect_provider(OpenIDConnectProviderArn=provider,ClientID='application')
            elif mutation=='deny-trust':
                policy['Statement'][0]['Effect']='Deny'
                iam.update_assume_role_policy(RoleName=role['RoleName'],PolicyDocument=json.dumps(policy))
            else: iam.delete_role(RoleName=role['RoleName'])
            release.set()
            with pytest.raises(ClientError) as error: request.result(timeout=10)
            assert error.value.response['Error']['Code']==('InvalidIdentityToken' if mutation=='remove-audience' else 'AccessDenied')
        with sqlite3.connect(database) as db: assert db.execute('SELECT COUNT(*) FROM local_credentials').fetchone()[0]==0
    finally:
        release.set();server.shutdown();server.server_close();thread.join(timeout=5);issuer.url=original_url


@pytest.mark.parametrize('region,partition',[('cn-north-1','aws-cn'),('us-gov-west-1','aws-us-gov')])
def test_unsigned_web_identity_uses_role_partition_and_scopes_issued_credentials(emulator,issuer,region,partition):
    import boto3
    from botocore.config import Config
    _,endpoint,_=emulator()
    def regional(service,credentials=None,region=region):
        args={'aws_access_key_id':'111222333444','aws_secret_access_key':'test'}
        if credentials: args={'aws_access_key_id':credentials['AccessKeyId'],'aws_secret_access_key':credentials['SecretAccessKey'],'aws_session_token':credentials['SessionToken']}
        return boto3.client(service,region_name=region,endpoint_url=endpoint,config=Config(retries={'max_attempts':0}),**args)
    iam=regional('iam')
    provider=iam.create_open_id_connect_provider(Url=issuer.url,ClientIDList=['application'])['OpenIDConnectProviderArn']
    assert provider.startswith('arn:'+partition+':')
    policy={'Version':'2012-10-17','Statement':[{'Effect':'Allow','Principal':{'Federated':provider},'Action':'sts:AssumeRoleWithWebIdentity','Condition':{'StringEquals':{issuer.url.split('://',1)[1]+':aud':'application'}}}]}
    role=iam.create_role(RoleName='partition-role',AssumeRolePolicyDocument=json.dumps(policy))['Role']
    result=assume(endpoint,role,issuer.token());credentials=result['Credentials']
    assert regional('sts',credentials).get_caller_identity()['Arn']==f'arn:{partition}:sts::111222333444:assumed-role/partition-role/developer-session'
    with pytest.raises(ClientError) as error: regional('sts',credentials,region='us-east-1').get_caller_identity()
    assert error.value.response['Error']['Code']=='InvalidClientTokenId'


def test_web_identity_small_issuer_clock_skew_does_not_extend_expiration(emulator,issuer):
    _,endpoint,_=emulator();_,_,role,_=setup(endpoint,issuer.url)
    assert assume(endpoint,role,issuer.token({'iat':time.time()+2,'nbf':time.time()+2}))['Audience']=='application'
    for field in ['iat','nbf']:
        rejected(endpoint,role,issuer.token({field:time.time()+60}))
    rejected(endpoint,role,issuer.token({'exp':time.time()-1}),code='ExpiredToken')
