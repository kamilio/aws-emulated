import datetime
import json
import os
from unittest.mock import patch

import pytest
from botocore.auth import SigV4QueryAuth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
from test_elasticache import runtime
from test_elasticache_replication import ready as group_ready
from test_elasticache_serverless import ready as serverless_ready
from test_elasticache_tls import connect, command
from test_elasticache_rbac import active
from test_elasticache_optional_auth import frame, reply
from test_sns import client
from test_discovered_logs import services
from test_discovered_credentials import api as identity_api


def token(host, user='application', serverless=False, key='test', secret='test', session=None, region='us-east-1', age=0):
    query=f'Action=connect&User={user}'
    if serverless: query+='&ResourceType=ServerlessCache'
    request=AWSRequest(method='GET',url=f'http://{host}/?{query}')
    signed=datetime.datetime.now(datetime.timezone.utc)-datetime.timedelta(seconds=age)
    with patch('botocore.auth.get_current_datetime',return_value=signed):
        SigV4QueryAuth(Credentials(key,secret,session),'elasticache',region,expires=900).add_auth(request)
    return request.url.removeprefix('http://')


@pytest.mark.parametrize('engine,serverless',[('redis',False),('valkey',True)])
def test_iam_signatures_policies_acl_revocation_and_restart(emulator,engine,serverless):
    args=['--redis-server',str(runtime())]
    if engine=='valkey':
        executable=os.environ.get('AWS_MOCK_VALKEY_SERVER')
        if not executable: pytest.skip('Set AWS_MOCK_VALKEY_SERVER')
        args+=['--cache-runtime',executable]
    if serverless:
        cryptfs=os.environ.get('AWS_MOCK_CACHE_CRYPTFS')
        if not cryptfs: pytest.skip('Set AWS_MOCK_CACHE_CRYPTFS')
        args+=['--cache-cryptfs',cryptfs]
    process,endpoint,database=emulator(*args)
    api=client(endpoint,'elasticache')
    api.create_user(UserId='disabled',UserName='default',Engine=engine,AccessString='off -@all',NoPasswordRequired=True)
    user=api.create_user(UserId='application',UserName='application',Engine=engine,AccessString='on ~app:* &app:* +@all',AuthenticationMode={'Type':'iam'})
    assert user['Authentication']=={'Type':'iam'}
    api.create_user_group(UserGroupId='applications',Engine=engine,UserIds=['disabled','application'])
    host='serverless' if serverless else 'replicated'
    if serverless:
        api.create_serverless_cache(ServerlessCacheName=host,Engine=engine,UserGroupId='applications')
        cache=serverless_ready(api); writer=cache['Endpoint']
    else:
        api.create_replication_group(ReplicationGroupId=host,ReplicationGroupDescription='IAM cache',Engine=engine,CacheNodeType='cache.t3.micro',TransitEncryptionEnabled=True,UserGroupIds=['applications'],NumCacheClusters=2,AutomaticFailoverEnabled=True)
        cache=group_ready(api); writer=cache['NodeGroups'][0]['PrimaryEndpoint']
    ca=database.with_suffix('.elasticache')/'tls'/'ca.crt'
    good=token(host,serverless=serverless)
    for bad in [token(host,serverless=serverless,secret='wrong'),token(host,serverless=serverless,region='eu-west-1'),token('another-cache',serverless=serverless),token(host,user='disabled',serverless=serverless),token(host,serverless=not serverless),token(host,serverless=serverless,age=901),good+'&User=application']:
        with connect(writer,ca) as conn:
            assert command(conn,'AUTH','application',bad).startswith(b'-WRONGPASS')
            assert command(conn,'GET','app:key').startswith(b'-NOAUTH')
    with connect(writer,ca) as conn, conn.makefile('rb') as stream:
        conn.sendall(frame('HELLO','3','AUTH','application',good))
        response=reply(stream)
        assert b'proto' in response and b':3' in response
        conn.sendall(frame('PING'))
        assert reply(stream)==b'+PONG'
    with connect(writer,ca) as conn, conn.makefile('rb') as stream:
        conn.sendall(frame('AUTH','application',good)+frame('MULTI')+frame('AUTH','application',good)+frame('EXEC'))
        assert reply(stream)==b'+OK'
        assert reply(stream)==b'+OK'
        assert reply(stream)==b'+QUEUED'
        assert reply(stream)[0].startswith(b'-WRONGPASS')
    with connect(writer,ca) as conn:
        assert command(conn,'AUTH','application',good)==b'+OK'
        assert command(conn,'SET','app:key','iam-data')==b'+OK'
        assert command(conn,'GET','other:key').startswith(b'-NOPERM')
        with connect(writer,ca) as subscriber, subscriber.makefile('rb') as stream:
            assert command(subscriber,'AUTH','application',good)==b'+OK'
            subscriber.sendall(frame('SUBSCRIBE','app:events'))
            assert reply(stream)==[b'subscribe',b'app:events',b':1']
            assert command(conn,'PUBLISH','app:events','iam-event')==b':1'
            assert reply(stream)==[b'message',b'app:events',b'iam-event']
        assert command(conn,'AUTH','application','wrong').startswith(b'-WRONGPASS')
        # A failed reauthentication does not grant access or erase native session state.
        assert command(conn,'GET','app:key')==b'iam-data'
        api.modify_user(UserId='application',AccessString='on ~app:* &app:* -@all +get +ping')
        active(api,'application')
        assert command(conn,'SET','app:key','forbidden').startswith(b'-NOPERM')
        assert command(conn,'GET','app:key')==b'iam-data'
    iam=client(endpoint,'iam')
    iam.create_user(UserName='cache-client')
    credentials=iam.create_access_key(UserName='cache-client')['AccessKey']
    signed=token(host,serverless=serverless,key=credentials['AccessKeyId'],secret=credentials['SecretAccessKey'])
    def auth():
        with connect(writer,ca) as conn: return command(conn,'AUTH','application',signed)
    assert auth().startswith(b'-WRONGPASS')
    policy={'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':'elasticache:Connect','Resource':[cache['ARN']]},
        {'Effect':'Allow','Action':'sts:GetFederationToken','Resource':'*'}]}
    iam.put_user_policy(UserName='cache-client',PolicyName='connect',PolicyDocument=json.dumps(policy))
    assert auth().startswith(b'-WRONGPASS')
    policy['Statement'][0]['Resource'].append(user['ARN'])
    iam.put_user_policy(UserName='cache-client',PolicyName='connect',PolicyDocument=json.dumps(policy))
    assert auth()==b'+OK'
    for sts in [client(endpoint,'sts'), identity_api('sts',endpoint,credentials)]:
        federation=sts.get_federation_token(Name='no-session-policy')['Credentials']
        restricted=token(host,serverless=serverless,key=federation['AccessKeyId'],
                         secret=federation['SecretAccessKey'],session=federation['SessionToken'])
        with connect(writer,ca) as conn:
            assert command(conn,'AUTH','application',restricted).startswith(b'-WRONGPASS')
    policy['Statement'].append({'Effect':'Deny','Action':'elasticache:Connect','Resource':user['ARN']})
    iam.put_user_policy(UserName='cache-client',PolicyName='connect',PolicyDocument=json.dumps(policy))
    assert auth().startswith(b'-WRONGPASS')
    policy['Statement'].pop()
    iam.put_user_policy(UserName='cache-client',PolicyName='connect',PolicyDocument=json.dumps(policy))
    iam.update_access_key(UserName='cache-client',AccessKeyId=credentials['AccessKeyId'],Status='Inactive')
    assert auth().startswith(b'-WRONGPASS')
    session=client(endpoint,'sts').get_session_token()['Credentials']
    temporary=token(host,serverless=serverless,key=session['AccessKeyId'],secret=session['SecretAccessKey'],session=session['SessionToken'])
    with connect(writer,ca) as conn:
        assert command(conn,'AUTH','application',temporary)==b'+OK'
        assert command(conn,'GET','app:key')==b'iam-data'
    process.kill();process.wait(timeout=15);emulator()
    (serverless_ready if serverless else group_ready)(api)
    with connect(writer,ca) as conn:
        assert command(conn,'AUTH','application',token(host,serverless=serverless))==b'+OK'
        assert command(conn,'GET','app:key')==b'iam-data'
        api.delete_user(UserId='application')
        (serverless_ready if serverless else group_ready)(api)
        try: assert command(conn,'GET','app:key')!=b'iam-data'
        except (OSError,ConnectionError): pass
    with connect(writer,ca) as conn:
        assert command(conn,'AUTH','application',good).startswith(b'-WRONGPASS')


def test_independent_iam_owner_is_checked_on_each_authentication(services):
    _,endpoint,_=services('iam')
    iam=client(endpoint,'iam')
    _,sts_endpoint,_=services('sts')
    _,endpoint,database=services('elasticache','--redis-server',str(runtime()))
    api=client(endpoint,'elasticache')
    api.create_user(UserId='disabled',UserName='default',Engine='redis',AccessString='off -@all',NoPasswordRequired=True)
    user=api.create_user(UserId='application',UserName='application',Engine='redis',AccessString='on ~* &* +@all',AuthenticationMode={'Type':'iam'})
    api.create_user_group(UserGroupId='applications',Engine='redis',UserIds=['disabled','application'])
    api.create_replication_group(ReplicationGroupId='replicated',ReplicationGroupDescription='Independent IAM',Engine='redis',CacheNodeType='cache.t3.micro',TransitEncryptionEnabled=True,UserGroupIds=['applications'])
    group=group_ready(api)
    writer=group['NodeGroups'][0]['PrimaryEndpoint']
    iam.create_user(UserName='client')
    credentials=iam.create_access_key(UserName='client')['AccessKey']
    policy={'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':'elasticache:Connect','Resource':[group['ARN'],user['ARN']]},
        {'Effect':'Allow','Action':'sts:GetFederationToken','Resource':'*'}]}
    iam.put_user_policy(UserName='client',PolicyName='cache',PolicyDocument=json.dumps(policy))
    signed=token('replicated',key=credentials['AccessKeyId'],secret=credentials['SecretAccessKey'])
    ca=database.with_suffix('.elasticache')/'tls'/'ca.crt'
    def authenticate():
        with connect(writer,ca) as conn: return command(conn,'AUTH','application',signed)
    assert authenticate()==b'+OK'
    federation=identity_api('sts',sts_endpoint,credentials).get_federation_token(Name='no-session-policy')['Credentials']
    restricted=token('replicated',key=federation['AccessKeyId'],secret=federation['SecretAccessKey'],session=federation['SessionToken'])
    with connect(writer,ca) as conn:
        assert command(conn,'AUTH','application',restricted).startswith(b'-WRONGPASS')
    iam.delete_user_policy(UserName='client',PolicyName='cache')
    assert authenticate().startswith(b'-WRONGPASS')
    iam.put_user_policy(UserName='client',PolicyName='cache',PolicyDocument=json.dumps(policy))
    assert authenticate()==b'+OK'
    iam.update_access_key(UserName='client',AccessKeyId=credentials['AccessKeyId'],Status='Inactive')
    assert authenticate().startswith(b'-WRONGPASS')
