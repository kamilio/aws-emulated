import copy
import json
import os
import sqlite3

import boto3
import pytest
import requests
from botocore.config import Config

from test_cloudfront import client, config, failure
from test_discovered_logs import services
from test_service_discovery import publish


def s3(endpoint, key='test', region='us-east-1'):
    return boto3.client('s3', endpoint_url=endpoint, region_name=region, aws_access_key_id=key, aws_secret_access_key='test', config=Config(signature_version='s3v4', s3={'addressing_style':'path'}, retries={'max_attempts':0}))


def oac(api, name='origin', mode='always'):
    return api.create_origin_access_control(OriginAccessControlConfig={'Name':name,'Description':'local','SigningProtocol':'sigv4','SigningBehavior':mode,'OriginAccessControlOriginType':'s3'})


def distribution(api, bucket, access='', identity='', reference='s3-origin'):
    c = config(reference)
    c['DefaultRootObject'] = 'index.html'
    c['Origins'] = {'Quantity':1,'Items':[{'Id':'app','DomainName':bucket+'.s3.amazonaws.com','S3OriginConfig':{'OriginAccessIdentity':identity},'OriginAccessControlId':access}]}
    return api.create_distribution(DistributionConfig=c)


def grant(bucket, principal, arn=None, effect='Allow', resource=None):
    statement = {'Effect':effect,'Principal':principal,'Action':['s3:GetObject','s3:GetObjectVersion'],'Resource':resource or 'arn:aws:s3:::'+bucket+'/*'}
    if arn: statement['Condition'] = {'StringEquals':{'AWS:SourceArn':arn}}
    return statement


def policy(api, bucket, *statements):
    api.put_bucket_policy(Bucket=bucket, Policy=json.dumps({'Version':'2012-10-17','Statement':list(statements)}))


def url(endpoint, created, path='/'):
    return endpoint + '/_cloudfront/' + created['Distribution']['Id'] + path


def test_origin_access_resources_etags_references_scope_and_restart(emulator):
    process, endpoint, _ = emulator(); api = client(endpoint)
    access = oac(api); aid = access['OriginAccessControl']['Id']
    identity = api.create_cloud_front_origin_access_identity(CloudFrontOriginAccessIdentityConfig={'CallerReference':'first','Comment':'local & identity'})
    iid = identity['CloudFrontOriginAccessIdentity']['Id']; canonical = identity['CloudFrontOriginAccessIdentity']['S3CanonicalUserId']
    assert len(canonical) == 64 and int(canonical, 16)
    assert api.get_origin_access_control_config(Id=aid)['OriginAccessControlConfig'] == access['OriginAccessControl']['OriginAccessControlConfig']
    assert api.list_origin_access_controls()['OriginAccessControlList']['Items'][0]['Id'] == aid
    assert api.list_cloud_front_origin_access_identities()['CloudFrontOriginAccessIdentityList']['Items'][0]['S3CanonicalUserId'] == canonical
    failure('OriginAccessControlAlreadyExists', oac, api=api)
    failure('CloudFrontOriginAccessIdentityAlreadyExists', api.create_cloud_front_origin_access_identity, CloudFrontOriginAccessIdentityConfig={'CallerReference':'first','Comment':'duplicate'})
    failure('NoSuchOriginAccessControl', client(endpoint,key='222222222222').get_origin_access_control, Id=aid)
    failure('InvalidIfMatchVersion', api.update_origin_access_control, Id=aid, IfMatch='stale', OriginAccessControlConfig=access['OriginAccessControl']['OriginAccessControlConfig'])
    created = distribution(api,'private-assets',access=aid)
    failure('OriginAccessControlInUse', api.delete_origin_access_control, Id=aid, IfMatch=access['ETag'])
    incompatible = {**access['OriginAccessControl']['OriginAccessControlConfig'],'OriginAccessControlOriginType':'lambda'}
    failure('IllegalUpdate', api.update_origin_access_control, Id=aid, IfMatch=access['ETag'], OriginAccessControlConfig=incompatible)
    changed = api.update_cloud_front_origin_access_identity(Id=iid, IfMatch=identity['ETag'], CloudFrontOriginAccessIdentityConfig={'CallerReference':'first','Comment':'changed'})
    assert changed['CloudFrontOriginAccessIdentity']['S3CanonicalUserId'] == canonical
    bad = copy.deepcopy(created['Distribution']['DistributionConfig']); bad['Origins']['Items'][0]['S3OriginConfig']['OriginAccessIdentity'] = 'origin-access-identity/cloudfront/' + iid
    failure('IllegalOriginAccessConfiguration', api.update_distribution, Id=created['Distribution']['Id'], IfMatch=created['ETag'], DistributionConfig=bad)
    process.kill(); process.wait(timeout=10); emulator()
    assert api.get_cloud_front_origin_access_identity(Id=iid)['ETag'] == changed['ETag']
    bad['Origins']['Items'][0]['OriginAccessControlId'] = ''
    modified = api.update_distribution(Id=created['Distribution']['Id'], IfMatch=created['ETag'], DistributionConfig=bad)
    failure('CloudFrontOriginAccessIdentityInUse', api.delete_cloud_front_origin_access_identity, Id=iid, IfMatch=changed['ETag'])
    api.delete_origin_access_control(Id=aid, IfMatch=access['ETag'])
    bad['Enabled'] = False
    modified = api.update_distribution(Id=created['Distribution']['Id'], IfMatch=modified['ETag'], DistributionConfig=bad)
    api.delete_distribution(Id=created['Distribution']['Id'], IfMatch=modified['ETag'])
    api.delete_cloud_front_origin_access_identity(Id=iid, IfMatch=changed['ETag'])
    failure('NoSuchCloudFrontOriginAccessIdentity', api.get_cloud_front_origin_access_identity, Id=iid)


def test_s3_oac_policy_conditions_denies_ranges_cors_and_restart(emulator):
    process, endpoint, _ = emulator(); api = client(endpoint); objects = s3(endpoint)
    bucket = 'private-assets'; objects.create_bucket(Bucket=bucket)
    objects.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={'Status':'Enabled'})
    old = objects.put_object(Bucket=bucket,Key='index.html',Body=b'old\x00\xff',ContentType='application/octet-stream')['VersionId']
    current = objects.put_object(Bucket=bucket,Key='index.html',Body=b'current\x00\xff',ContentType='application/octet-stream')
    access = oac(api); created = distribution(api,bucket,access=access['OriginAccessControl']['Id']); target = url(endpoint,created)
    assert requests.get(target,timeout=10).status_code == 403
    allow = grant(bucket,{'Service':'cloudfront.amazonaws.com'},created['Distribution']['ARN'])
    wrong = copy.deepcopy(allow); wrong['Condition']['StringEquals']['AWS:SourceArn'] += 'wrong'
    policy(objects,bucket,wrong); assert requests.get(target,timeout=10).status_code == 403
    allow['Condition']['StringEquals']['AWS:SourceAccount'] = '000000000000'
    policy(objects,bucket,allow)
    response = requests.get(target,timeout=10); assert response.content == b'current\x00\xff' and response.headers['ETag'] == current['ETag']
    response = requests.get(target,headers={'Range':'bytes=1-4'},timeout=10); assert response.status_code == 206 and response.content == b'urre'
    response = requests.head(target,headers={'Range':'bytes=-2'},timeout=10); assert response.status_code == 206 and response.headers['Content-Length'] == '2' and response.content == b''
    assert requests.get(target,headers={'If-None-Match':current['ETag']},timeout=10).status_code == 304
    assert requests.get(target,headers={'Range':'bytes=1-3','If-Range':'"old"'},timeout=10).content == b'current\x00\xff'
    assert requests.get(target,headers={'Range':'bytes=1-2,4-5'},timeout=10).content == b'current\x00\xff'
    assert requests.get(target,headers={'Range':'bytes=999-'},timeout=10).status_code == 416
    assert requests.get(target+'?versionId='+old,timeout=10).content == b'old\x00\xff'
    policy(objects,bucket,allow,grant(bucket,'*',effect='Deny'))
    assert requests.get(target,timeout=10).status_code == 403
    policy(objects,bucket,allow)
    objects.put_bucket_cors(Bucket=bucket,CORSConfiguration={'CORSRules':[{'AllowedOrigins':['https://app.test'],'AllowedMethods':['GET','HEAD'],'AllowedHeaders':['range'],'ExposeHeaders':['ETag']}]})
    assert requests.get(target,headers={'Origin':'https://app.test'},timeout=10).headers['Access-Control-Allow-Origin'] == 'https://app.test'
    process.kill(); process.wait(timeout=10); emulator()
    assert requests.get(target,timeout=10).content == b'current\x00\xff'
    objects.delete_object(Bucket=bucket,Key='index.html')
    assert requests.get(target,timeout=10).status_code == 404


def test_origin_access_signing_modes_oai_canonical_and_anonymous(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint); objects = s3(endpoint)
    bucket='mode-assets';objects.create_bucket(Bucket=bucket);objects.put_object(Bucket=bucket,Key='index.html',Body=b'private')
    access=oac(api);aid=access['OriginAccessControl']['Id'];created=distribution(api,bucket,access=aid);target=url(endpoint,created)
    allow=grant(bucket,{'Service':'cloudfront.amazonaws.com'},created['Distribution']['ARN']);policy(objects,bucket,allow)
    def mode(name):
        existing=api.get_origin_access_control(Id=aid)
        c=existing['OriginAccessControl']['OriginAccessControlConfig'];c['SigningBehavior']=name
        api.update_origin_access_control(Id=aid,IfMatch=existing['ETag'],OriginAccessControlConfig=c)
    mode('never');assert requests.get(target,timeout=10).status_code==403
    policy(objects,bucket,grant(bucket,'*'));assert requests.get(target,timeout=10).content==b'private'
    objects.put_public_access_block(Bucket=bucket,PublicAccessBlockConfiguration={'RestrictPublicBuckets':True})
    assert requests.get(target,timeout=10).status_code==403
    policy(objects,bucket,allow);mode('no-override');assert requests.get(target,timeout=10).content==b'private'
    assert requests.get(target,headers={'Authorization':'Bearer invalid-viewer'},timeout=10).status_code==403
    signed='AWS4-HMAC-SHA256 Credential=000000000000/20261203/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=local'
    objects.delete_bucket_policy(Bucket=bucket)
    assert requests.get(target,headers={'Authorization':signed},timeout=10).content==b'private'
    assert requests.get(target,headers={'Authorization':signed.replace('000000000000','222222222222')},timeout=10).status_code==403
    identity=api.create_cloud_front_origin_access_identity(CloudFrontOriginAccessIdentityConfig={'CallerReference':'mode-oai','Comment':'oai'})['CloudFrontOriginAccessIdentity']
    oai_dist=distribution(api,bucket,identity='origin-access-identity/cloudfront/'+identity['Id'],reference='oai')
    policy(objects,bucket,grant(bucket,{'CanonicalUser':identity['S3CanonicalUserId']}))
    assert requests.get(url(endpoint,oai_dist),timeout=10).content==b'private'
    policy(objects,bucket,grant(bucket,{'AWS':'arn:aws:iam::cloudfront:user/CloudFront Origin Access Identity '+identity['Id']}))
    assert requests.get(url(endpoint,oai_dist),timeout=10).content==b'private'
    policy(objects,bucket,grant(bucket,{'CanonicalUser':identity['S3CanonicalUserId']}),grant(bucket,'*',effect='Deny'))
    assert requests.get(url(endpoint,oai_dist),timeout=10).status_code==403


def test_independent_s3_origin_outage_discovery_and_restarts(services,tmp_path):
    sp,se,sd=services('s3');cp,ce,cd=services('cloudfront');api=client(ce);objects=s3(se)
    objects.create_bucket(Bucket='independent-assets');objects.put_object(Bucket='independent-assets',Key='index.html',Body=b'independent\x00\xff')
    access=oac(api);created=distribution(api,'independent-assets',access=access['OriginAccessControl']['Id']);target=url(ce,created)
    policy(objects,'independent-assets',grant('independent-assets',{'Service':'cloudfront.amazonaws.com'},created['Distribution']['ARN']))
    assert requests.get(target,timeout=10).content==b'independent\x00\xff'
    with sqlite3.connect(cd) as db:
        assert db.execute('SELECT owner FROM cloudfront_s3_origins').fetchall()==[('remote',)]
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='s3_buckets'").fetchall()
    sp.kill();sp.wait(timeout=10);assert requests.get(target,timeout=10).status_code==502
    services('s3');assert requests.get(target,timeout=10).content==b'independent\x00\xff'
    publish(tmp_path,{'cloudfront':ce});assert requests.get(target,timeout=10).status_code==400
    publish(tmp_path,services.endpoints)
    cp.kill();cp.wait(timeout=10);services('cloudfront');assert requests.get(target,timeout=10).content==b'independent\x00\xff'
    objects.delete_bucket_policy(Bucket='independent-assets');assert requests.get(target,timeout=10).status_code==403


def test_s3_origin_cross_account_requires_explicit_policy(emulator):
    _,endpoint,_=emulator();api=client(endpoint);objects=s3(endpoint,key='222222222222')
    objects.create_bucket(Bucket='shared-assets');objects.put_object(Bucket='shared-assets',Key='index.html',Body=b'shared')
    access=oac(api);created=distribution(api,'shared-assets',access=access['OriginAccessControl']['Id']);target=url(endpoint,created)
    assert requests.get(target,timeout=10).status_code==403
    policy(objects,'shared-assets',grant('shared-assets',{'Service':'cloudfront.amazonaws.com'},created['Distribution']['ARN']))
    assert requests.get(target,timeout=10).content==b'shared'
    other=distribution(client(endpoint,key='333333333333'),'shared-assets',reference='other')
    assert requests.get(url(endpoint,other),timeout=10).status_code==403
