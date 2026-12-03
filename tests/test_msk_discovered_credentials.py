"""Kafka authenticates at independent IAM/STS owners without copying their secrets."""
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
import time

import pytest

from test_discovered_logs import services
from test_msk_discovered_logs import start
from test_msk_iam import LocalCredentials, create, connection, authenticate, signed_payload, oauth_config, request
from test_msk_tls import active, kafka_roundtrip
from test_sns import client
from test_scheduler import records, execute
from test_service_discovery import publish
from test_secretsmanager_discovered_writes import delayed_kms
from kafka.protocol.metadata import MetadataRequest


@pytest.fixture
def cluster(services):
    ip,ie,idb=services('iam');sp,se,sdb=services('sts')
    source,endpoint,database=start(services)
    iam=client(ie,'iam');iam.create_user(UserName='kafka-user')
    key=iam.create_access_key(UserName='kafka-user')['AccessKey']
    session=client(se,'sts').get_session_token()['Credentials']
    api,arn=create(endpoint,ec2_endpoint=services.endpoints['ec2'])
    endpoints,_=active(api,arn)
    state=SimpleNamespace(source=source,endpoint=endpoint,database=database,iam=iam,ip=ip,ie=ie,idb=idb,sp=sp,se=se,sdb=sdb,key=key,session=session,api=api,arn=arn,endpoints=endpoints,
        user=LocalCredentials(key['AccessKeyId'],key['SecretAccessKey']),temporary=LocalCredentials(session['AccessKeyId'],session['SecretAccessKey'],session['SessionToken']))
    try:yield state
    finally:api.delete_cluster(ClusterArn=arn)


def check(s,credentials,mechanism='OAUTHBEARER',code=0,**kwargs):
    with connection(s.endpoints,s.database) as sock:
        response=authenticate(sock,mechanism,signed_payload(mechanism,credentials,**kwargs))
        assert response.error_code==code,response
        if code==0:assert len(request(sock,MetadataRequest[0]([])).brokers)==2
        return response


def test_native_kafka_issued_keys_sessions_and_independent_restarts(cluster,services):
    s=cluster
    before=s.iam.get_access_key_last_used(AccessKeyId=s.key['AccessKeyId'])['AccessKeyLastUsed']
    check(s,LocalCredentials(s.key['AccessKeyId'],'wrong'),code=58)
    assert s.iam.get_access_key_last_used(AccessKeyId=s.key['AccessKeyId'])['AccessKeyLastUsed']==before
    for mechanism in ['OAUTHBEARER','AWS_MSK_IAM']:
        check(s,s.user,mechanism);check(s,s.temporary,mechanism)
    used=s.iam.get_access_key_last_used(AccessKeyId=s.key['AccessKeyId'])['AccessKeyLastUsed']
    assert used['ServiceName']=='kafka-cluster' and used['Region']=='us-east-1'
    kafka_roundtrip(oauth_config(s.endpoints,s.database,s.user),'independent-user',b'Owned by IAM')
    kafka_roundtrip(oauth_config(s.endpoints,s.database,s.temporary),'independent-session',b'Owned by STS')
    assert not records(s.database,"SELECT name FROM sqlite_master WHERE name IN ('local_credentials','iam_resources')")
    assert set(row[0] for row in records(s.database,'SELECT id FROM discovered_credentials'))=={s.key['AccessKeyId'],s.session['AccessKeyId']}
    for path in [s.database,*s.database.parent.glob(s.database.name+'-*'),s.database.parent/'server.log']:
        data=path.read_bytes()
        for secret in [s.key['SecretAccessKey'],s.session['SecretAccessKey'],s.session['SessionToken']]:assert secret.encode() not in data
    for service,process in [('iam',s.ip),('sts',s.sp),('kafka',s.source)]:
        process.kill();process.wait(timeout=15)
        if service=='kafka':s.source,_,_=start(services)
        else:services(service)
        assert active(s.api,s.arn)[0]['BootstrapBrokerStringSaslIam']==s.endpoints['BootstrapBrokerStringSaslIam']
        check(s,s.user);check(s,s.temporary)
    kafka_roundtrip(oauth_config(s.endpoints,s.database,s.temporary),'after-independent-restarts',b'No shared credential database')


def test_revocation_expiration_scope_and_owner_outages(cluster,services,tmp_path):
    s=cluster
    for provider in [s.user,s.temporary]:
        check(s,provider,region='eu-west-1',code=58)
        check(s,provider,host='wrong.example.com',code=58)
        check(s,provider,offset=-901,code=58)
    for token in [None,'wrong']:
        check(s,LocalCredentials(s.session['AccessKeyId'],s.session['SecretAccessKey'],token),code=58)
    s.iam.update_access_key(UserName='kafka-user',AccessKeyId=s.key['AccessKeyId'],Status='Inactive')
    check(s,s.user,code=58)
    s.iam.update_access_key(UserName='kafka-user',AccessKeyId=s.key['AccessKeyId'],Status='Active')
    check(s,s.user)
    execute(s.sdb,"UPDATE local_credentials SET document=json_set(document,'$.Expiration',?) WHERE id=?",[int(time.time())+3,s.session['AccessKeyId']])
    assert 0<check(s,s.temporary).session_lifetime_ms<=3000
    execute(s.sdb,"UPDATE local_credentials SET document=json_set(document,'$.Expiration',?) WHERE id=?",[int(time.time())-1,s.session['AccessKeyId']])
    check(s,s.temporary,code=58)
    s.ip.kill();s.ip.wait(timeout=15);check(s,s.user,code=58)
    services('iam');check(s,s.user)
    publish(tmp_path,{k:v for k,v in services.endpoints.items() if k!='iam'})
    check(s,s.user,code=58)
    publish(tmp_path,services.endpoints);check(s,s.user)
    s.iam.delete_access_key(UserName='kafka-user',AccessKeyId=s.key['AccessKeyId'])
    check(s,s.user,code=58)


def test_remote_checkpoint_failure_and_expiring_delayed_reply(cluster,services,tmp_path):
    s=cluster
    execute(s.database,"CREATE TRIGGER fail_binding BEFORE INSERT ON discovered_credentials BEGIN SELECT RAISE(FAIL,'binding checkpoint'); END")
    check(s,s.user,code=58)
    assert records(s.database,'SELECT * FROM discovered_credentials')==[]
    execute(s.database,'DROP TRIGGER fail_binding');check(s,s.user)
    with delayed_kms(services,tmp_path,s.ie,action='VerifyMskToken',service='iam') as (entered,resume):
        with ThreadPoolExecutor(1) as pool:
            pending=pool.submit(check,s,s.user,code=58,expires=2)
            assert entered.wait(10)
            # Source APIs remain responsive while the signature owner is delayed.
            s.api.tag_resource(ResourceArn=s.arn,Tags={'during-auth':'available'})
            assert s.api.list_tags_for_resource(ResourceArn=s.arn)['Tags']['during-auth']=='available'
            time.sleep(2.1);resume.set();pending.result(timeout=10)
    check(s,s.user)


@pytest.mark.parametrize('region',['us-east-1','cn-north-1','us-gov-west-1'])
def test_signature_owner_scope_and_no_forwarding(services,region):
    import requests
    account='111122223333'
    _,ie,_=services('iam');_,se,_=services('sts')
    iam=client(ie,'iam',account=account,region=region)
    iam.create_user(UserName='signed-user');key=iam.create_access_key(UserName='signed-user')['AccessKey']
    session=client(se,'sts',account=account,region=region).get_session_token()['Credentials']
    def verify(endpoint,provider,mechanism,expected=200,scope=account,signing_region=region):
        payload=signed_payload(mechanism,provider,region=signing_region)
        response=requests.post(endpoint,json={'Host':'127.0.0.1','Mechanism':mechanism,'Payload':payload.decode()},headers={
            'content-type':'application/x-amz-json-1.0','x-amz-target':'AwsEmulatedCredentials.VerifyMskToken',
            'authorization':f'AWS4-HMAC-SHA256 Credential={scope}/20261203/{region}/sts/aws4_request'},timeout=10)
        assert response.status_code==expected,response.text
        if expected==200:
            value=response.json();assert set(value)=={'Principal','Expiration','Account','AccessKeyId'}
            assert value['Account']==account and value['AccessKeyId']==provider.load().access_key
            assert time.time()<value['Expiration']<=time.time()+900
    user=LocalCredentials(key['AccessKeyId'],key['SecretAccessKey'])
    temporary=LocalCredentials(session['AccessKeyId'],session['SecretAccessKey'],session['SessionToken'])
    for mechanism in ['OAUTHBEARER','AWS_MSK_IAM']:
        verify(ie,user,mechanism);verify(se,temporary,mechanism)
        verify(ie,user,mechanism,403,scope='999900001111')
        verify(ie,user,mechanism,403,signing_region='eu-west-1')
        verify(se,user,mechanism,403)  # The STS callback cannot forward to IAM.
        verify(ie,temporary,mechanism,403)


def test_module_changes_preserve_remote_and_existing_local_keys(services,emulator,tmp_path):
    import os
    source=os.environ.get('AWS_MOCK_KAFKA_BINARY');full=os.environ.get('AWS_MOCK_MSK_CREDENTIALS_FULL_BINARY')
    if not source or not full:pytest.skip('Standalone and full Kafka credential builds are required')
    ip,ie,_=services('iam');_,ee,_=services('ec2')
    iam=client(ie,'iam');iam.create_user(UserName='remote')
    key=iam.create_access_key(UserName='remote')['AccessKey'];remote=LocalCredentials(key['AccessKeyId'],key['SecretAccessKey'])
    args=('--service-endpoints',str(tmp_path/'endpoints.json'))
    process,endpoint,database=emulator(*args,executable=source)
    api,arn=create(endpoint,ec2_endpoint=ee);endpoints,_=active(api,arn)
    s=SimpleNamespace(endpoints=endpoints,database=database)
    try:
        check(s,remote)
        process.kill();process.wait(timeout=15);process,_,_=emulator(*args,executable=full)
        assert active(api,arn)[0]['BootstrapBrokerStringSaslIam']==endpoints['BootstrapBrokerStringSaslIam'];check(s,remote)
        local_iam=client(endpoint,'iam');local_iam.create_user(UserName='local')
        local_key=local_iam.create_access_key(UserName='local')['AccessKey']
        local=LocalCredentials(local_key['AccessKeyId'],local_key['SecretAccessKey']);check(s,local)
        process.kill();process.wait(timeout=15);process,_,_=emulator(*args,executable=source)
        assert active(api,arn)[0]['BootstrapBrokerStringSaslIam']==endpoints['BootstrapBrokerStringSaslIam'];check(s,remote);check(s,local)
        ip.kill();ip.wait(timeout=15);check(s,remote,code=58);check(s,local)
        services('iam');iam.delete_access_key(UserName='remote',AccessKeyId=key['AccessKeyId'])
        check(s,remote,code=58);check(s,local)
    finally:api.delete_cluster(ClusterArn=arn)
