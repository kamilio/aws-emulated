import os
import sqlite3

import pytest
import requests
from botocore.exceptions import ClientError
from test_sns import client


def rule(origin='https://app.example.com',methods=None,headers=None,**options):
    return {'AllowedOrigins':[origin],'AllowedMethods':methods or ['GET','PUT','HEAD','DELETE'],'AllowedHeaders':headers or ['content-type','x-amz-*'],**options}


def setup(endpoint,name,*rules):
    s3=client(endpoint,'s3');s3.create_bucket(Bucket=name)
    if rules:s3.put_bucket_cors(Bucket=name,CORSConfiguration={'CORSRules':list(rules)})
    return s3


def preflight(endpoint,name,origin='https://app.example.com',method='GET',headers=None,**extra):
    values={'Origin':origin,'Access-Control-Request-Method':method,**extra}
    if headers is not None:values['Access-Control-Request-Headers']=headers
    return requests.options(endpoint+'/'+name+'/not-created',headers=values,timeout=5)


def test_s3_cors_configuration_import_shape_scope_restart_and_removal(emulator,name):
    process,endpoint,_=emulator();rules=[rule(ID='browser',ExposeHeaders=['ETag','x-amz-version-id'],MaxAgeSeconds=0),rule('http://*.example.com',['GET'],['*'],MaxAgeSeconds=600)]
    s3=setup(endpoint,name,*rules)
    assert s3.get_bucket_cors(Bucket=name)['CORSRules']==rules
    process.kill();process.wait(timeout=10);emulator()
    assert s3.get_bucket_cors(Bucket=name)['CORSRules']==rules
    with pytest.raises(ClientError,match='AccessDenied'):client(endpoint,'s3',account='111111111111').get_bucket_cors(Bucket=name)
    s3.delete_bucket_cors(Bucket=name);s3.delete_bucket_cors(Bucket=name)
    with pytest.raises(ClientError,match='NoSuchCORSConfiguration'):s3.get_bucket_cors(Bucket=name)
    assert preflight(endpoint,name).status_code==403


def test_s3_cors_preflight_matches_all_requested_headers_and_first_matching_rule(emulator,name):
    _,endpoint,_=emulator();s3=setup(endpoint,name,rule(ExposeHeaders=['ETag'],MaxAgeSeconds=0),rule(headers=['*'],ExposeHeaders=['x-amz-version-id'],MaxAgeSeconds=300))
    first=preflight(endpoint,name,method='PUT',headers='Content-Type, X-Amz-Meta-Example')
    assert first.status_code==200,first.text
    assert first.headers['access-control-allow-origin']=='https://app.example.com'
    assert first.headers['access-control-allow-credentials']=='true'
    assert first.headers['access-control-expose-headers']=='ETag'
    assert first.headers['access-control-max-age']=='0'
    assert first.headers['access-control-allow-headers']=='Content-Type, X-Amz-Meta-Example'
    assert set(first.headers['vary'].lower().replace(' ','').split(','))=={'origin','access-control-request-headers','access-control-request-method'}
    fallback=preflight(endpoint,name,headers='X-Custom')
    assert fallback.status_code==200 and fallback.headers['access-control-expose-headers']=='x-amz-version-id'
    assert fallback.headers['access-control-allow-headers']=='X-Custom'
    empty=preflight(endpoint,name)
    assert 'access-control-allow-headers' not in empty.headers
    s3.put_bucket_cors(Bucket=name,CORSConfiguration={'CORSRules':[rule()]})
    assert preflight(endpoint,name,headers='Content-Type, X-Unknown').status_code==403
    assert preflight(endpoint,name,origin='https://attacker.example.com').status_code==403
    assert preflight(endpoint,name,method='POST').status_code==403


def test_s3_cors_wildcard_origins_and_literal_glob_punctuation(emulator,name):
    _,endpoint,_=emulator();setup(endpoint,name,rule('https://app-*.example.com:8443'))
    assert preflight(endpoint,name,origin='https://app-blue.example.com:8443').status_code==200
    for origin in ['http://app-blue.example.com:8443','https://app-blue.example.com','https://app-blue.example.com:8443.evil','https://APP-blue.example.com:8443']:
        assert preflight(endpoint,name,origin=origin).status_code==403
    client(endpoint,'s3').put_bucket_cors(Bucket=name,CORSConfiguration={'CORSRules':[rule('*',headers=['*'])]})
    assert preflight(endpoint,name,origin='null').headers['access-control-allow-origin']=='*'


def test_s3_cors_actual_reads_writes_errors_and_vary_preserve_http_semantics(emulator,name):
    _,endpoint,database=emulator();s3=setup(endpoint,name,rule(ExposeHeaders=['ETag']))
    origin={'Origin':'https://app.example.com'}
    created=requests.put(endpoint+'/'+name+'/object',headers=origin,data=b'initial',timeout=5)
    assert created.status_code==200 and created.headers['access-control-allow-origin']==origin['Origin']
    response=requests.get(endpoint+'/'+name+'/object',headers=origin,timeout=5)
    assert response.content==b'initial' and response.headers['access-control-expose-headers']=='ETag'
    conditional=requests.get(endpoint+'/'+name+'/object',headers={**origin,'If-None-Match':created.headers['ETag']},timeout=5)
    assert conditional.status_code==304 and conditional.headers['access-control-allow-origin']==origin['Origin']
    absent=requests.get(endpoint+'/'+name+'/absent',headers=origin,timeout=5)
    assert absent.status_code==404 and absent.headers['access-control-allow-origin']==origin['Origin']
    head=requests.head(endpoint+'/'+name+'/absent',headers=origin,timeout=5)
    assert head.status_code==404 and head.content==b'' and head.headers['access-control-allow-origin']==origin['Origin']
    for headers in [{},{'Origin':'https://unlisted.example.com'}]:
        response=requests.get(endpoint+'/'+name+'/object',headers=headers,timeout=5)
        assert response.status_code==200 and 'access-control-allow-origin' not in response.headers
        assert 'origin' in response.headers['vary'].lower()
    # CORS decoration must not turn a failed mutation into a committed transaction.
    s3.put_bucket_versioning(Bucket=name,VersioningConfiguration={'Status':'Enabled'})
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_cors_write BEFORE INSERT ON s3_objects BEGIN SELECT RAISE(ABORT,'injected CORS write failure'); END")
    failed=requests.put(endpoint+'/'+name+'/object',headers=origin,data=b'failed',timeout=5)
    assert failed.status_code>=400 and failed.headers['access-control-allow-origin']==origin['Origin']
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT body,noncurrent_at FROM s3_objects').fetchall()==[(b'initial',None)]
        db.execute('DROP TRIGGER fail_cors_write')
    assert s3.get_object(Bucket=name,Key='object')['Body'].read()==b'initial'


@pytest.mark.parametrize('bad',[
    rule(methods=['OPTIONS']),rule(methods=['get']),rule('https://*.*.example.com'),rule(headers=['x-*-*']),
    rule(ExposeHeaders=['*']),rule(MaxAgeSeconds=-1),rule(ID='x'*256),
    {'AllowedOrigins':['*'],'AllowedMethods':[]},{'AllowedOrigins':[],'AllowedMethods':['GET']},
    rule(headers=['x-invalid header']),rule('https://a.example.com\r\ninjected: value'),
])
def test_s3_cors_invalid_rules_are_atomic(emulator,name,bad):
    _,endpoint,_=emulator();s3=setup(endpoint,name,rule())
    with pytest.raises(ClientError):s3.put_bucket_cors(Bucket=name,CORSConfiguration={'CORSRules':[bad]})
    assert s3.get_bucket_cors(Bucket=name)['CORSRules']==[rule()]


def test_s3_cors_document_limits_and_missing_preflight_fields(emulator,name):
    _,endpoint,_=emulator();s3=setup(endpoint,name)
    assert preflight(endpoint,name).status_code==403
    assert requests.options(endpoint+'/'+name+'/object',timeout=5).status_code==400
    with pytest.raises(ClientError):s3.put_bucket_cors(Bucket=name,CORSConfiguration={'CORSRules':[rule()]*101})
    with pytest.raises(ClientError):s3.put_bucket_cors(Bucket=name,CORSConfiguration={'CORSRules':[rule('x'*65536)]})
    malformed='<CORSConfiguration><CORSRule><AllowedOrigin><Any>*</Any></AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>'
    assert requests.put(endpoint+'/'+name+'?cors',data=malformed,timeout=5).status_code==400
    s3.put_bucket_cors(Bucket=name,CORSConfiguration={'CORSRules':[rule()]*100})
    assert len(s3.get_bucket_cors(Bucket=name)['CORSRules'])==100
    response=requests.options(endpoint+'/'+name+'/object',headers={'Origin':'https://app.example.com'},timeout=5)
    assert response.status_code==403 and 'access-control-allow-origin' not in response.headers


def test_s3_cors_virtual_host_presigned_requests_and_independent_build(emulator,name):
    binary=os.environ.get('AWS_MOCK_S3_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_S3_BINARY')
    process,endpoint,database=emulator(executable=binary);s3=setup(endpoint,name,rule())
    s3.put_object(Bucket=name,Key='object',Body=b'data')
    host=name+'.'+endpoint.removeprefix('http://')
    headers={'Host':host,'Origin':'https://app.example.com','Access-Control-Request-Method':'GET'}
    assert requests.options(endpoint+'/object',headers=headers,timeout=5).status_code==200
    assert requests.get(endpoint+'/object',headers=headers,timeout=5).headers['access-control-allow-origin']==headers['Origin']
    url=s3.generate_presigned_url('get_object',Params={'Bucket':name,'Key':'object'},ExpiresIn=60)
    assert requests.get(url,headers={'Origin':headers['Origin']},timeout=5).headers['access-control-allow-origin']==headers['Origin']
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    assert preflight(endpoint,name).status_code==200
    with sqlite3.connect(database) as db:
        tables={r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        # S3 owns the shared metric outbox; CLI discovery tracks credential identities.
        assert all(table.startswith(('s3_','sqlite_')) or table in {'discovered_credentials','service_metric_owners','service_metric_pending'} for table in tables)
        assert db.execute('SELECT count(*) FROM discovered_credentials').fetchone()[0]==0


def test_s3_cors_embedded_router_preflight_and_object_errors(tmp_path,name):
    import subprocess
    binary=os.environ.get('AWS_MOCK_S3_EMBEDDED')
    if not binary:pytest.skip('Set AWS_MOCK_S3_EMBEDDED to the S3-only example')
    database=tmp_path/'embedded.sqlite'
    process=subprocess.Popen([binary],env={**os.environ,'AWS_MOCK_BIND':'127.0.0.1:0','AWS_MOCK_DATA':str(database)},stdout=subprocess.PIPE,text=True)
    try:
        line=process.stdout.readline().strip();assert 'address=' in line,line
        endpoint='http://'+line.split('address=')[1]
        setup(endpoint,name,rule())
        assert preflight(endpoint,name,headers='X-Amz-Meta-Test').status_code==200
        response=requests.get(endpoint+'/'+name+'/absent',headers={'Origin':'https://app.example.com'},timeout=5)
        assert response.status_code==404 and response.headers['access-control-allow-origin']=='https://app.example.com'
        with sqlite3.connect(database) as db:
            assert all(r[0].startswith(('s3_','sqlite_')) or r[0] in {'service_metric_owners','service_metric_pending'} for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'"))
    finally:
        process.terminate();process.wait(timeout=10)
