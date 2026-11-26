import json
import os
import sqlite3

import pytest
import requests
from botocore.exceptions import ClientError
from test_sts import client


def policy(bucket,*,deny=None):
    doc={'Version':'2012-10-17','Statement':[{'Effect':'Allow','Principal':'*','Action':'s3:GetObject','Resource':f'arn:aws:s3:::{bucket}/*'}]}
    if deny:doc['Statement'].append({'Effect':'Deny','Principal':'*','Action':'s3:GetObject','Resource':f'arn:aws:s3:::{bucket}/{deny}'})
    return doc


def setup(endpoint,bucket='local-website',*,account='test'):
    s3=client('s3',endpoint,account=account)
    s3.create_bucket(Bucket=bucket)
    s3.put_bucket_website(Bucket=bucket,WebsiteConfiguration={'IndexDocument':{'Suffix':'index.html'},'ErrorDocument':{'Key':'error.html'}})
    s3.put_bucket_policy(Bucket=bucket,Policy=json.dumps(policy(bucket)))
    s3.put_object(Bucket=bucket,Key='index.html',Body=b'<h1>Local website</h1>',ContentType='text/html',CacheControl='max-age=60')
    s3.put_object(Bucket=bucket,Key='error.html',Body=b'<h1>Missing page</h1>',ContentType='text/html')
    return s3


def browser(endpoint,path='/',*,bucket='local-website',method='GET',**kwargs):
    headers=kwargs.pop('headers',{})
    return requests.request(method,endpoint+path,headers={'Host':bucket+'.s3-website-us-east-1.localhost:'+endpoint.rsplit(':',1)[1],**headers},allow_redirects=False,timeout=10,**kwargs)


def test_website_index_directories_errors_conditions_ranges_versions_and_restart(emulator):
    process,endpoint,_=emulator();s3=setup(endpoint)
    home=browser(endpoint);assert home.status_code==200 and home.text=='<h1>Local website</h1>'
    assert home.headers['Content-Type']=='text/html' and home.headers['Cache-Control']=='max-age=60'
    head=browser(endpoint,method='HEAD');assert head.status_code==200 and head.content==b'' and head.headers['Content-Length']==str(len(home.content))
    assert browser(endpoint,headers={'If-None-Match':home.headers['ETag']}).status_code==304
    assert browser(endpoint,headers={'Range':'bytes=4-8'}).content==home.content[4:9]
    s3.put_object(Bucket='local-website',Key='docs/index.html',Body=b'nested index')
    directory=browser(endpoint,'/docs?query=kept');assert directory.status_code==302 and directory.headers['Location'].endswith('/docs/?query=kept')
    assert browser(endpoint,'/docs/').text=='nested index'
    s3.put_object(Bucket='local-website',Key='docs',Body=b'exact object')
    assert browser(endpoint,'/docs').text=='exact object'
    missing=browser(endpoint,'/missing');assert missing.status_code==404 and missing.text=='<h1>Missing page</h1>'
    assert browser(endpoint,'/missing',method='HEAD').status_code==404 and browser(endpoint,'/missing',method='HEAD').content==b''
    s3.put_bucket_versioning(Bucket='local-website',VersioningConfiguration={'Status':'Enabled'})
    s3.put_object(Bucket='local-website',Key='index.html',Body=b'new homepage')
    marker=s3.delete_object(Bucket='local-website',Key='index.html')['VersionId']
    assert browser(endpoint).status_code==404
    s3.delete_object(Bucket='local-website',Key='index.html',VersionId=marker)
    process.kill();process.wait(timeout=10);emulator()
    assert browser(endpoint).text=='new homepage'
    s3.delete_bucket_website(Bucket='local-website')
    assert 'NoSuchWebsiteConfiguration' in browser(endpoint).text
    assert s3.get_object(Bucket='local-website',Key='index.html')['Body'].read()==b'new homepage'


def test_website_host_is_read_only_and_does_not_intercept_rest_or_service_paths(emulator):
    _,endpoint,_=emulator();s3=setup(endpoint)
    for key in ('health','v2/','2015-03-31/functions','_aws/cognito/pool/oauth2/authorize','api/v2/cluster','space here/é.html'):
        s3.put_object(Bucket='local-website',Key=key+('index.html' if key.endswith('/') else ''),Body=('object '+key).encode())
        from urllib.parse import quote
        result=browser(endpoint,'/'+quote(key)+'?Action=GetCallerIdentity&Version=2011-06-15')
        assert result.status_code==200 and result.text=='object '+key,(key,result.status_code,result.text)
    for method in ('PUT','POST','DELETE','OPTIONS'):
        assert browser(endpoint,'/index.html',method=method,data=b'must not write').status_code==405
    assert s3.get_object(Bucket='local-website',Key='index.html')['Body'].read()==b'<h1>Local website</h1>'
    assert requests.get(endpoint+'/health',timeout=5).json()['status']=='running'
    assert requests.get(endpoint+'/local-website?list-type=2',timeout=5).status_code==200


def test_website_anonymous_policy_deny_public_block_and_cross_account_owner(emulator):
    _,endpoint,_=emulator();s3=setup(endpoint,account='111222333444')
    assert browser(endpoint).status_code==200
    s3.delete_bucket_policy(Bucket='local-website');assert browser(endpoint).status_code==403
    doc=policy('local-website');doc['Statement'][0]['Principal']={'AWS':'arn:aws:iam::111222333444:root'}
    s3.put_bucket_policy(Bucket='local-website',Policy=json.dumps(doc));assert browser(endpoint).status_code==403
    doc=policy('local-website');doc['Statement'][0]['Condition']={'StringEquals':{'aws:Referer':'allowed'}}
    s3.put_bucket_policy(Bucket='local-website',Policy=json.dumps(doc));assert browser(endpoint).status_code==403
    s3.put_bucket_policy(Bucket='local-website',Policy=json.dumps(policy('local-website',deny='index.html')))
    denied=browser(endpoint);assert denied.status_code==403 and denied.text=='<h1>Missing page</h1>'
    s3.put_bucket_policy(Bucket='local-website',Policy=json.dumps(policy('local-website')))
    s3.put_public_access_block(Bucket='local-website',PublicAccessBlockConfiguration={'BlockPublicAcls':False,'IgnorePublicAcls':False,'BlockPublicPolicy':False,'RestrictPublicBuckets':True})
    denied=browser(endpoint);assert denied.status_code==403 and 'AccessDenied' in denied.text
    s3.delete_public_access_block(Bucket='local-website');assert browser(endpoint).status_code==200


def test_website_redirect_rules_object_metadata_and_redirect_all(emulator):
    _,endpoint,_=emulator();s3=setup(endpoint)
    config={'IndexDocument':{'Suffix':'index.html'},'RoutingRules':[
        {'Condition':{'KeyPrefixEquals':'empty/'},'Redirect':{'ReplaceKeyWith':''}},
        {'Condition':{'KeyPrefixEquals':'old/'},'Redirect':{'ReplaceKeyPrefixWith':'new/','HttpRedirectCode':'307'}},
        {'Condition':{'HttpErrorCodeReturnedEquals':'404','KeyPrefixEquals':'missing/'},'Redirect':{'HostName':'example.org','Protocol':'https','ReplaceKeyWith':'fallback.html','HttpRedirectCode':'302'}},
    ]}
    s3.put_bucket_website(Bucket='local-website',WebsiteConfiguration=config)
    assert s3.get_bucket_website(Bucket='local-website')['RoutingRules']==config['RoutingRules']
    result=browser(endpoint,'/old/space%20here?x=1');assert result.status_code==307 and result.headers['Location'].endswith('/new/space%20here?x=1')
    result=browser(endpoint,'/missing/item');assert result.status_code==302 and result.headers['Location']=='https://example.org/fallback.html'
    assert browser(endpoint,'/another-missing').status_code==404
    assert browser(endpoint,'/empty/item').headers['Location'].endswith('/')
    s3.put_object(Bucket='local-website',Key='redirect',Body=b'original',WebsiteRedirectLocation='/destination?name=local')
    assert s3.get_object(Bucket='local-website',Key='redirect')['Body'].read()==b'original'
    assert s3.head_object(Bucket='local-website',Key='redirect')['WebsiteRedirectLocation']=='/destination?name=local'
    result=browser(endpoint,'/redirect');assert result.status_code==301 and result.headers['Location'].endswith('/destination?name=local')
    s3.copy_object(Bucket='local-website',Key='copied',CopySource='local-website/redirect')
    assert browser(endpoint,'/copied').text=='original'
    s3.copy_object(Bucket='local-website',Key='copied',CopySource='local-website/redirect',WebsiteRedirectLocation='/explicit')
    assert browser(endpoint,'/copied').headers['Location'].endswith('/explicit')
    s3.copy_object(Bucket='local-website',Key='copied',CopySource='local-website/redirect',MetadataDirective='REPLACE')
    assert browser(endpoint,'/copied').text=='original'
    upload=s3.create_multipart_upload(Bucket='local-website',Key='multipart-redirect',WebsiteRedirectLocation='/multipart-destination')['UploadId']
    part=s3.upload_part(Bucket='local-website',Key='multipart-redirect',UploadId=upload,PartNumber=1,Body=b'multipart redirect')['ETag']
    s3.complete_multipart_upload(Bucket='local-website',Key='multipart-redirect',UploadId=upload,MultipartUpload={'Parts':[{'ETag':part,'PartNumber':1}]})
    assert browser(endpoint,'/multipart-redirect').headers['Location'].endswith('/multipart-destination')
    s3.put_bucket_website(Bucket='local-website',WebsiteConfiguration={'RedirectAllRequestsTo':{'HostName':'example.com','Protocol':'https'}})
    s3.delete_bucket_policy(Bucket='local-website')
    result=browser(endpoint,'/anything?original=query');assert result.status_code==301 and result.headers['Location']=='https://example.com/anything?original=query'


@pytest.mark.parametrize('config',[
    {'IndexDocument':{'Suffix':'folder/index.html'}},
    {'RedirectAllRequestsTo':{'HostName':'example.com'},'IndexDocument':{'Suffix':'index.html'}},
    {'IndexDocument':{'Suffix':'index.html'},'RoutingRules':[{'Redirect':{'ReplaceKeyWith':'one','ReplaceKeyPrefixWith':'two'}}]},
    {'IndexDocument':{'Suffix':'index.html'},'RoutingRules':[{'Redirect':{'HostName':'evil.example/path'}}]},
    {'IndexDocument':{'Suffix':'index.html'},'RoutingRules':[{'Redirect':{'Protocol':'javascript'}}]},
])
def test_invalid_website_update_preserves_saved_configuration(emulator,config):
    _,endpoint,_=emulator();s3=setup(endpoint)
    with pytest.raises(ClientError):s3.put_bucket_website(Bucket='local-website',WebsiteConfiguration=config)
    assert s3.get_bucket_website(Bucket='local-website')['IndexDocument']=={'Suffix':'index.html'}
    assert browser(endpoint).status_code==200


def test_website_failed_configuration_write_rolls_back_and_redirect_validation(emulator):
    _,endpoint,database=emulator();s3=setup(endpoint)
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER reject_website BEFORE UPDATE ON s3_buckets BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    with pytest.raises(ClientError):s3.put_bucket_website(Bucket='local-website',WebsiteConfiguration={'RedirectAllRequestsTo':{'HostName':'example.com'}})
    assert browser(endpoint).status_code==200
    for location in ('javascript:alert(1)','//example.com/path','relative-path'):
        with pytest.raises(ClientError):s3.put_object(Bucket='local-website',Key='invalid',Body=b'bad',WebsiteRedirectLocation=location)
    with pytest.raises(ClientError):s3.head_object(Bucket='local-website',Key='invalid')


@pytest.mark.skipif(not os.environ.get('AWS_MOCK_TEST_WEBSITE_KMS'),reason='Requires KMS module')
def test_website_rejects_kms_encrypted_public_objects(emulator):
    _,endpoint,_=emulator();s3=setup(endpoint)
    key=client('kms',endpoint).create_key()['KeyMetadata']['KeyId']
    s3.put_object(Bucket='local-website',Key='index.html',Body=b'encrypted',ServerSideEncryption='aws:kms',SSEKMSKeyId=key)
    assert s3.get_object(Bucket='local-website',Key='index.html')['Body'].read()==b'encrypted'
    assert browser(endpoint).status_code==403


@pytest.mark.skipif(not os.environ.get('AWS_MOCK_TEST_WEBSITE_HTTP2'),reason='Requires HTTP/2-enabled build')
def test_website_http2_authority_routes_without_host_header(emulator):
    import socket
    from urllib.parse import urlsplit
    h2connection=pytest.importorskip('h2.connection')
    h2config=pytest.importorskip('h2.config')
    h2events=pytest.importorskip('h2.events')
    _,endpoint,_=emulator();setup(endpoint)
    address=urlsplit(endpoint)
    connection=h2connection.H2Connection(config=h2config.H2Configuration(client_side=True,header_encoding='utf-8'))
    connection.initiate_connection()
    connection.send_headers(1,[(':method','GET'),(':scheme','http'),(':authority','local-website.s3-website-us-east-1.localhost'),(':path','/')],end_stream=True)
    data=bytearray();headers={}
    with socket.create_connection((address.hostname,address.port),timeout=5) as socket:
        socket.sendall(connection.data_to_send())
        complete=False
        while not complete:
            incoming=socket.recv(65536);assert incoming
            for event in connection.receive_data(incoming):
                if isinstance(event,h2events.ResponseReceived):headers=dict(event.headers)
                if isinstance(event,h2events.DataReceived):
                    data.extend(event.data);connection.acknowledge_received_data(event.flow_controlled_length,event.stream_id)
                if isinstance(event,h2events.StreamEnded):complete=True
            socket.sendall(connection.data_to_send())
    assert headers[':status']=='200' and data==b'<h1>Local website</h1>'
