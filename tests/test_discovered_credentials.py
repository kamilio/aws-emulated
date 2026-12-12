"""Issued identities retain scope and revocation across independent service databases."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
import sqlite3
import time

import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError

from test_discovered_logs import services
from test_service_discovery import publish
from test_secretsmanager_discovered_writes import delayed_kms
from test_firehose_discovered_s3 import rows

ACCOUNT='111122223333'


def api(service,endpoint,credentials=None,account=ACCOUNT,region='us-east-1',signature=None):
    credentials=credentials or {'AccessKeyId':account,'SecretAccessKey':'local'}
    config={'retries':{'max_attempts':0},'connect_timeout':5,'read_timeout':15}
    if service=='stepfunctions':config['inject_host_prefix']=False
    if signature:config['signature_version']=signature
    return boto3.client(service,endpoint_url=endpoint,region_name=region,aws_access_key_id=credentials['AccessKeyId'],aws_secret_access_key=credentials['SecretAccessKey'],aws_session_token=credentials.get('SessionToken'),config=Config(**config))


def issuer(services,region='us-east-1'):
    process,endpoint,db=services('iam');iam=api('iam',endpoint,region=region)
    user=iam.create_user(UserName='developer',Path='/local/')['User']
    key=iam.create_access_key(UserName='developer')['AccessKey']
    iam.put_user_policy(UserName='developer',PolicyName='queues',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':'sqs:*','Resource':'*'}]}))
    return process,iam,db,user,key


def error(code,call,**kwargs):
    with pytest.raises(ClientError) as caught:call(**kwargs)
    assert caught.value.response['Error']['Code']==code,caught.value.response
    return caught.value.response


def test_user_keys_scope_s3_sqs_logs_and_last_used_metadata(services):
    _,iam,_,user,key=issuer(services)
    iam.put_user_policy(UserName='developer',PolicyName='logs',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':'logs:*','Resource':'*'}]}))
    _,endpoint,s3db=services('s3');s3=api('s3',endpoint,key)
    s3.create_bucket(Bucket='issued-key-bucket');s3.put_object(Bucket='issued-key-bucket',Key='hello',Body=b'correct account')
    assert api('s3',endpoint).get_object(Bucket='issued-key-bucket',Key='hello')['Body'].read()==b'correct account'
    assert api('s3',endpoint,account='000000000000').list_buckets()['Buckets']==[]
    _,endpoint,qdb=services('sqs');sqs=api('sqs',endpoint,key)
    url=sqs.create_queue(QueueName='issued-key-queue')['QueueUrl']
    assert ACCOUNT in url
    sqs.send_message(QueueUrl=url,MessageBody='scoped');assert sqs.receive_message(QueueUrl=url)['Messages'][0]['Body']=='scoped'
    assert not api('sqs',endpoint,account='000000000000').list_queues().get('QueueUrls')
    _,endpoint,ldb=services('logs');logs=api('logs',endpoint,key)
    logs.create_log_group(logGroupName='issued-key-group')
    assert ACCOUNT in logs.describe_log_groups()['logGroups'][0]['arn']
    used=iam.get_access_key_last_used(AccessKeyId=key['AccessKeyId'])
    assert used['AccessKeyLastUsed']['ServiceName']=='logs' and used['AccessKeyLastUsed']['Region']=='us-east-1'
    for db in [s3db,qdb,ldb]:
        assert rows(db,'SELECT id FROM discovered_credentials')==[(key['AccessKeyId'],)]
        assert not rows(db,"SELECT 1 FROM sqlite_master WHERE name='local_credentials'")
        for path in [db,db.with_name(db.name+'-wal'),db.parent/'server.log']:
            if path.exists():assert key['SecretAccessKey'].encode() not in path.read_bytes()


def test_revocation_deletion_rename_and_independent_restarts(services):
    source,iam,_,user,key=issuer(services)
    consumer,endpoint,_=services('sqs');sqs=api('sqs',endpoint,key)
    sqs.create_queue(QueueName='original')
    iam.update_access_key(UserName='developer',AccessKeyId=key['AccessKeyId'],Status='Inactive')
    error('InvalidClientTokenId',sqs.create_queue,QueueName='inactive')
    source.kill();source.wait(timeout=10);consumer.kill();consumer.wait(timeout=10)
    services('iam');services('sqs');error('InvalidClientTokenId',sqs.list_queues)
    iam.update_access_key(UserName='developer',AccessKeyId=key['AccessKeyId'],Status='Active')
    _,endpoint,_=services('sts');sts=api('sts',endpoint,key)
    assert sts.get_caller_identity()['Arn']==user['Arn']
    iam.update_user(UserName='developer',NewUserName='renamed',NewPath='/updated/')
    assert sts.get_caller_identity()['Arn']==f'arn:aws:iam::{ACCOUNT}:user/updated/renamed'
    assert sts.get_caller_identity()['UserId']==user['UserId']
    iam.delete_access_key(UserName='renamed',AccessKeyId=key['AccessKeyId'])
    error('InvalidClientTokenId',sqs.create_queue,QueueName='deleted')
    assert len(api('sqs',sqs.meta.endpoint_url).list_queues()['QueueUrls'])==1


@pytest.mark.parametrize('signature',['s3v4','s3'])
def test_sts_user_sessions_tokens_presigned_urls_expiration_and_iam_restrictions(services,signature):
    _,iam,_,user,key=issuer(services)
    authority,endpoint,db=services('sts');sts=api('sts',endpoint,key)
    credentials=sts.get_session_token(DurationSeconds=900)['Credentials']
    assert api('sts',endpoint,credentials).get_caller_identity()['Arn']==user['Arn']
    _,endpoint,consumerdb=services('s3');s3=api('s3',endpoint,credentials,signature=signature)
    s3.create_bucket(Bucket='session-presigned');s3.put_object(Bucket='session-presigned',Key='value',Body=b'session data')
    url=s3.generate_presigned_url('get_object',Params={'Bucket':'session-presigned','Key':'value'})
    response=requests.get(url,timeout=5);assert response.status_code==200 and response.content==b'session data'
    for token in [None,'wrong']:
        error('InvalidClientTokenId',api('s3',endpoint,dict(credentials,SessionToken=token)).list_buckets)
    error('InvalidClientTokenId',api('iam',iam.meta.endpoint_url,credentials).list_users)
    authority.kill();authority.wait(timeout=10);services('sts')
    assert s3.get_object(Bucket='session-presigned',Key='value')['Body'].read()==b'session data'
    with sqlite3.connect(db) as sql:sql.execute("UPDATE local_credentials SET document=json_set(document,'$.Expiration',?) WHERE id=?",[time.time()-1,credentials['AccessKeyId']])
    error('ExpiredToken',api('s3',endpoint,credentials).list_buckets)
    assert requests.get(url,timeout=5).status_code==403
    assert not rows(consumerdb,"SELECT 1 FROM sqlite_master WHERE name='local_credentials'")
    for path in [consumerdb,consumerdb.with_name(consumerdb.name+'-wal'),consumerdb.parent/'server.log']:
        if path.exists():
            data=path.read_bytes();assert credentials['SecretAccessKey'].encode() not in data and credentials['SessionToken'].encode() not in data


def test_missing_authority_discovery_removal_and_unknown_keys_fail_closed(services,tmp_path):
    source,iam,_,_,key=issuer(services)
    consumer,endpoint,db=services('sqs');sqs=api('sqs',endpoint,key)
    sqs.create_queue(QueueName='accepted')
    source.kill();source.wait(timeout=10);error('InternalError',sqs.create_queue,QueueName='outage')
    assert len(api('sqs',endpoint).list_queues()['QueueUrls'])==1
    services('iam');assert sqs.list_queues()['QueueUrls']
    publish(tmp_path,{});error('ServiceDisabled',sqs.create_queue,QueueName='undiscovered')
    consumer.kill();consumer.wait(timeout=10);consumer,_,_=services('sqs',discovery=False)
    error('ServiceDisabled',sqs.list_queues)
    assert api('sqs',endpoint).list_queues()['QueueUrls']
    consumer.kill();consumer.wait(timeout=10);services('sqs')
    assert sqs.list_queues()['QueueUrls']
    unknown={'AccessKeyId':'AKIA0000000000000000','SecretAccessKey':'not-issued'}
    error('InvalidClientTokenId',api('sqs',endpoint,unknown).create_queue,QueueName='unknown')
    assert not api('sqs',endpoint,account='000000000000').list_queues().get('QueueUrls')


def test_binding_and_authority_write_failures_do_not_admit_resource_changes(services):
    _,iam,idb,_,key=issuer(services)
    _,endpoint,db=services('sqs');sqs=api('sqs',endpoint,key)
    with sqlite3.connect(db) as sql:sql.execute("CREATE TRIGGER refuse BEFORE INSERT ON discovered_credentials BEGIN SELECT RAISE(ABORT,'binding unavailable'); END")
    error('InternalError',sqs.create_queue,QueueName='unbound')
    assert not api('sqs',endpoint).list_queues().get('QueueUrls')
    with sqlite3.connect(db) as sql:sql.execute('DROP TRIGGER refuse')
    with sqlite3.connect(idb) as sql:sql.execute("CREATE TRIGGER refuse BEFORE UPDATE ON local_credentials BEGIN SELECT RAISE(ABORT,'issuer write unavailable'); END")
    error('InternalError',sqs.create_queue,QueueName='issuer-failure')
    assert not api('sqs',endpoint).list_queues().get('QueueUrls')
    with sqlite3.connect(idb) as sql:sql.execute('DROP TRIGGER refuse')
    sqs.create_queue(QueueName='recovered');assert len(sqs.list_queues()['QueueUrls'])==1


def test_network_lookup_releases_consumer_database_and_next_request_sees_revocation(services,tmp_path):
    _,iam,_,_,key=issuer(services)
    _,endpoint,_=services('sqs');sqs=api('sqs',endpoint,key)
    with delayed_kms(services,tmp_path,iam.meta.endpoint_url,action='Resolve',service='iam') as (accepted,release),ThreadPoolExecutor() as pool:
        pending=pool.submit(sqs.create_queue,QueueName='validated-before-revocation')
        assert accepted.wait(5)
        api('sqs',endpoint).create_queue(QueueName='concurrent')
        iam.update_access_key(UserName='developer',AccessKeyId=key['AccessKeyId'],Status='Inactive')
        release.set();assert pending.result(timeout=5)['QueueUrl']
    error('InvalidClientTokenId',sqs.list_queues)


def test_private_resolution_returns_identity_only_and_never_forwards_unknown_keys(services):
    _,iam,_,user,key=issuer(services)
    headers={'x-amz-target':'AwsEmulatedCredentials.Resolve','authorization':f'AWS4-HMAC-SHA256 Credential={ACCOUNT}/19700101/us-east-1/iam/aws4_request'}
    request={'AccessKeyId':key['AccessKeyId'],'SigningService':'s3'}
    response=requests.post(iam.meta.endpoint_url,headers=headers,json=request,timeout=5)
    assert response.status_code==200
    assert response.json()=={'Account':ACCOUNT,'Arn':user['Arn'],'UserId':user['UserId']}
    response=requests.post(iam.meta.endpoint_url,headers=headers,json=dict(request,AccessKeyId='AKIA0000000000000000'),timeout=5)
    assert response.status_code==403 and response.json()['__type']=='InvalidClientTokenId'


@pytest.mark.parametrize('region,partition',[('us-east-1','aws'),('cn-north-1','aws-cn'),('us-gov-west-1','aws-us-gov')])
def test_partition_and_region_scope_and_full_build_wire_formats(emulator,services,tmp_path,region,partition):
    full=os.environ.get('AWS_MOCK_CREDENTIAL_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_CREDENTIAL_FULL_BINARY')
    _,iam,_,_,key=issuer(services,region=region)
    _,endpoint,_=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=full)
    clients={name:api(name,endpoint,key,region=region) for name in ['cloudwatch','servicediscovery','route53','ses','sesv2','lambda']}
    clients['cloudwatch'].put_metric_data(Namespace='Identity',MetricData=[{'MetricName':'Remote','Value':1}])
    assert api('cloudwatch',endpoint,region=region).list_metrics()['Metrics'][0]['MetricName']=='Remote'
    clients['servicediscovery'].create_http_namespace(Name='remote-identity')
    assert clients['servicediscovery'].list_namespaces()['Namespaces'][0]['Arn'].startswith(f'arn:{partition}:servicediscovery:{region}:{ACCOUNT}:')
    clients['route53'].create_hosted_zone(Name='identity.test',CallerReference='identity')
    clients['ses'].verify_email_identity(EmailAddress='dev@identity.test')
    assert clients['sesv2'].list_email_identities()['EmailIdentities'][0]['IdentityName']=='dev@identity.test'
    assert not api('sesv2',endpoint,account='000000000000',region=region).list_email_identities()['EmailIdentities']
    assert not api('route53',endpoint,account='000000000000',region=region).list_hosted_zones()['HostedZones']
    from test_kinesis_cbor import call
    status,value=call(endpoint,'ListStreams',account=key['AccessKeyId'])
    # Legacy CBOR supplies us-east-1 explicitly, so this probe uses the AWS partition.
    if partition=='aws':assert status==200
    else:assert status==403
    iam.update_access_key(UserName='developer',AccessKeyId=key['AccessKeyId'],Status='Inactive')
    status,value=call(endpoint,'ListStreams',account=key['AccessKeyId'])
    assert status==403 and value['__type']=='InvalidClientTokenId'
    for name,method in [('cloudwatch','list_metrics'),('servicediscovery','list_namespaces'),('route53','list_hosted_zones'),('ses','list_identities'),('sesv2','list_email_identities'),('lambda','list_functions')]:
        error('InvalidClientTokenId',getattr(clients[name],method))
    iam.update_access_key(UserName='developer',AccessKeyId=key['AccessKeyId'],Status='Active')
    foreign='cn-north-1' if partition=='aws' else 'us-east-1'
    error('InvalidClientTokenId',api('sqs',endpoint,key,region=foreign).list_queues)


def test_remote_binding_survives_adding_local_iam(emulator,services,tmp_path):
    full=os.environ.get('AWS_MOCK_CREDENTIAL_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_CREDENTIAL_FULL_BINARY')
    _,iam,_,_,key=issuer(services)
    process,endpoint,db=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ['AWS_MOCK_S3_BINARY'])
    s3=api('s3',endpoint,key);s3.create_bucket(Bucket='remote-binding')
    process.kill();process.wait(timeout=10);emulator(executable=full)
    assert s3.list_buckets()['Buckets'][0]['Name']=='remote-binding'
    assert rows(db,'SELECT count(*) FROM local_credentials')==[(0,)]
    iam.update_access_key(UserName='developer',AccessKeyId=key['AccessKeyId'],Status='Inactive')
    error('InvalidClientTokenId',s3.list_buckets)


def test_legacy_local_credentials_remain_authoritative_after_module_removal(emulator,services,tmp_path):
    legacy=os.environ.get('AWS_MOCK_CREDENTIAL_LEGACY_BINARY')
    if not legacy:pytest.skip('Set AWS_MOCK_CREDENTIAL_LEGACY_BINARY')
    _,endpoint,_=services('iam');remote=api('iam',endpoint)
    process,endpoint,db=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=legacy)
    iam=api('iam',endpoint);iam.create_user(UserName='legacy')
    key=iam.create_access_key(UserName='legacy')['AccessKey']
    s3=api('s3',endpoint,key);s3.create_bucket(Bucket='legacy-identity')
    process.kill();process.wait(timeout=10);emulator(executable=os.environ['AWS_MOCK_S3_BINARY'])
    assert s3.list_buckets()['Buckets'][0]['Name']=='legacy-identity'
    assert not rows(db,'SELECT id FROM discovered_credentials')
    with sqlite3.connect(db) as sql:sql.execute("UPDATE local_credentials SET document=json_set(document,'$.Status','Inactive') WHERE id=?",[key['AccessKeyId']])
    error('InvalidClientTokenId',s3.list_buckets)


def test_aws_cli_reads_logs_with_independently_issued_credentials(services):
    import shutil
    import subprocess
    cli=shutil.which('aws')
    if not cli:pytest.skip('AWS CLI is required')
    _,iam,_,_,key=issuer(services)
    iam.put_user_policy(UserName='developer',PolicyName='logs',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':'logs:*','Resource':'*'}]}))
    _,endpoint,_=services('logs');logs=api('logs',endpoint,key)
    logs.create_log_group(logGroupName='/issued-cli');logs.create_log_stream(logGroupName='/issued-cli',logStreamName='app')
    logs.put_log_events(logGroupName='/issued-cli',logStreamName='app',logEvents=[{'timestamp':int(time.time()*1000),'message':'visible through AWS CLI'}])
    env=dict(os.environ,AWS_ACCESS_KEY_ID=key['AccessKeyId'],AWS_SECRET_ACCESS_KEY=key['SecretAccessKey'],AWS_DEFAULT_REGION='us-east-1',AWS_EC2_METADATA_DISABLED='true',AWS_PAGER='')
    env.pop('AWS_SESSION_TOKEN',None);env.pop('AWS_PROFILE',None)
    result=subprocess.run([cli,'--endpoint-url',endpoint,'logs','filter-log-events','--log-group-name','/issued-cli'],env=env,capture_output=True,text=True,timeout=30)
    assert result.returncode==0,result.stderr
    assert json.loads(result.stdout)['events'][0]['message']=='visible through AWS CLI'


def test_federation_session_identity_reaches_independent_consumers(services):
    _,endpoint,_=services('sts');sts=api('sts',endpoint)
    issued=sts.get_federation_token(Name='developer',DurationSeconds=900)
    credentials=issued['Credentials'];identity=api('sts',endpoint,credentials).get_caller_identity()
    assert identity['Arn']==issued['FederatedUser']['Arn'] and identity['Account']==ACCOUNT
    _,endpoint,_=services('sqs');sqs=api('sqs',endpoint,credentials)
    error('AccessDenied',sqs.create_queue,QueueName='federation')
    assert not api('sqs',endpoint).list_queues().get('QueueUrls')
    _,endpoint,_=services('iam')
    error('InvalidClientTokenId',api('iam',endpoint,credentials).list_users)
