"""Configured W3C logs through real viewer traffic and independent S3 ownership."""
import concurrent.futures
import copy
import gzip
import http.client
import json
import os
import sqlite3
import time
from urllib.parse import unquote, urlsplit

import pytest
import requests
from botocore.exceptions import ClientError

from test_cloudfront import client, config, failure
from test_cloudfront_failover import backend, request, update
from test_discovered_logs import services, until
from test_s3_bucket_acl import acl, DELIVERY
from test_sns import client as aws


def logging(bucket='edge-logs', prefix='access', cookies=False):
    return {'Enabled': True, 'Bucket': bucket + '.s3.amazonaws.com', 'Prefix': prefix, 'IncludeCookies': cookies}


def setup(services, region='us-east-1', account='000000000000'):
    owner, s3_endpoint, s3_db = services('s3')
    s3 = aws(s3_endpoint, 's3', account=account, region=region)
    kwargs = {'CreateBucketConfiguration': {'LocationConstraint': region}} if region != 'us-east-1' else {}
    s3.create_bucket(Bucket='edge-logs', ObjectOwnership='BucketOwnerPreferred', **kwargs)
    source, endpoint, database = services('cloudfront'); api = client(endpoint, key=account, region=region)
    if region.startswith(('cn-', 'us-gov-')):
        api.meta.events.register('before-sign.cloudfront', lambda request, **kw: request.context.update(signing={'region':region}))
    return owner, s3, s3_db, source, api, endpoint, database


def configured(api, port, **options):
    cfg = config(port=port); cfg['Logging'] = logging(**options)
    return api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']


def pending(database):
    with sqlite3.connect(database) as db: return db.execute('SELECT count(*) FROM cloudfront_log_deliveries').fetchone()[0]


def files(s3, bucket='edge-logs'):
    result = []
    for item in s3.list_objects_v2(Bucket=bucket).get('Contents', []):
        obj = s3.get_object(Bucket=bucket, Key=item['Key'])
        assert obj['ContentType'] == 'application/gzip' and 'ContentEncoding' not in obj
        lines = gzip.decompress(obj['Body'].read()).decode().splitlines()
        assert lines[0] == '#Version: 1.0'
        keys = lines[1].removeprefix('#Fields: ').split(' '); values = lines[2].split('\t')
        assert len(keys) == len(values) == 33 and len(lines) == 3
        result.append((item['Key'], dict(zip(keys, map(unquote, values)))))
    return result


def granted(s3):
    return any(g['Grantee'].get('ID') == DELIVERY and g['Permission'] == 'FULL_CONTROL' for g in acl(s3, 'edge-logs')['Grants'])


@pytest.mark.parametrize('region', ['eu-west-1', 'cn-north-1', 'us-gov-west-1'])
def test_scoped_w3c_fields_and_acl_preservation(services, region):
    _, s3, _, _, api, endpoint, database = setup(services, region, '111122223333')
    initial = acl(s3, 'edge-logs'); initial['Grants'].append({'Grantee': {'Type':'CanonicalUser','ID':'extra-reader'},'Permission':'READ'})
    s3.put_bucket_acl(Bucket='edge-logs',AccessControlPolicy=initial)
    with backend('origin') as (port, _, _, _):
        dist = configured(api, port, cookies=True)
        until(lambda: granted(s3)); assert acl(s3,'edge-logs')['Grants'][:-1] == initial['Grants']
        status, headers, payload = request(endpoint, dist, '/raw%2Fpath?query=a%20b', headers={
            'Cookie':'session=opaque; other=two', 'User-Agent':'a user agent', 'Referer':'https://local/a?q=b',
            'X-Forwarded-For':'192.0.2.5', 'Authorization':'Bearer never-log-this'})
        assert status == 200
        key, row = until(lambda: files(s3))[0]
        assert key.startswith('access/' + dist + '.') and key.endswith('.gz')
        assert row['cs-uri-stem'] == '/raw%2Fpath' and row['cs-uri-query'] == 'query=a%20b'
        assert row['cs(Cookie)'] == 'session=opaque; other=two' and row['cs(User-Agent)'] == 'a user agent'
        assert row['cs(Referer)'] == 'https://local/a?q=b' and row['x-forwarded-for'] == '192.0.2.5'
        assert row['c-ip'] == '127.0.0.1' and row['c-port'].isdigit()
        assert row['x-edge-request-id'] == headers['x-amz-cf-id'] and row['sc-status'] == '200'
        assert row['cs(Host)'] == dist.lower() + ('.cloudfront.cn' if region.startswith('cn-') else '.cloudfront.net')
        assert row['sc-bytes'] == str(len(payload)) and row['x-edge-result-type'] == 'Miss'
        assert float(row['time-taken']) >= float(row['time-to-first-byte']) >= 0
        assert row['cs-protocol-version'] == 'HTTP/1.1' and row['sc-content-type'] == 'text/plain'
        assert 'never-log-this' not in str(row)
        until(lambda: pending(database) == 0)
        with sqlite3.connect(database) as db:
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='s3_buckets'").fetchone()
            default = db.execute('SELECT * FROM native_log_deliveries').fetchall()
            assert 'session=opaque' not in str(default) and 'query=a' not in str(default)


def test_rejected_configuration_never_grants_or_changes_distribution(services):
    _, s3, _, _, api, endpoint, database = setup(services)
    original = acl(s3, 'edge-logs')
    base = config(); base['Logging'] = logging()
    api.create_distribution(DistributionConfig=config())
    failure('DistributionAlreadyExists', api.create_distribution, DistributionConfig=base)
    for host in ['missing.s3.amazonaws.com','edge-logs.s3.eu-west-1.amazonaws.com','https://edge-logs.s3.amazonaws.com','edge-logs.s3-website-us-east-1.amazonaws.com']:
        bad = copy.deepcopy(base); bad['CallerReference'] = host; bad['Logging']['Bucket'] = host
        with pytest.raises(ClientError): api.create_distribution(DistributionConfig=bad)
    s3.create_bucket(Bucket='enforced-logs')
    bad = copy.deepcopy(base); bad['CallerReference'] = 'enforced'; bad['Logging'] = logging('enforced-logs')
    failure('InvalidArgument', api.create_distribution, DistributionConfig=bad)
    foreign = client(endpoint,key='111122223333'); base['CallerReference'] = 'foreign'
    failure('AccessDenied', foreign.create_distribution, DistributionConfig=base)
    assert acl(s3,'edge-logs') == original and pending(database) == 0
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_distribution BEFORE INSERT ON cloudfront_distributions BEGIN SELECT RAISE(FAIL,'distribution failed'); END")
    base['CallerReference']='failed-write'
    failure('InternalError',api.create_distribution,DistributionConfig=base)
    assert acl(s3,'edge-logs') == original and pending(database) == 0
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_distribution')


def test_outage_restart_deletion_and_missing_discovery(services):
    owner, s3, _, source, api, endpoint, database = setup(services)
    with backend('origin') as (port, _, _, _):
        dist = configured(api,port); until(lambda: granted(s3) and pending(database)==0)
        owner.kill();owner.wait(timeout=10)
        before=time.monotonic(); assert request(endpoint,dist,'/queued')[0]==200
        assert time.monotonic()-before<2 and pending(database)==1
        source.kill();source.wait(timeout=10);source,_,_=services('cloudfront',discovery=False)
        assert request(endpoint,dist,'/no-discovery')[0]==200
        changed=update(api,dist,Enabled=False,Logging={**logging(), 'Enabled':False})
        api.delete_distribution(Id=dist,IfMatch=changed['ETag'])
        services('s3');time.sleep(.2);assert not files(s3) and pending(database)==2
        source.kill();source.wait(timeout=10);services('cloudfront')
        until(lambda: len(files(s3))==2 and pending(database)==0)
        assert {r['cs-uri-stem'] for _,r in files(s3)}=={'/queued','/no-discovery'}
        assert granted(s3)


def test_destination_snapshot_and_cookie_updates(services):
    owner,s3,_,_,api,endpoint,database=setup(services)
    s3.create_bucket(Bucket='new-logs',ObjectOwnership='ObjectWriter')
    with backend('origin') as (port,routes,_,_):
        routes['/slow']={'chunks':[(.4,b'first'),(1.5,b'second')]}
        dist=configured(api,port,cookies=True);until(lambda:granted(s3))
        with concurrent.futures.ThreadPoolExecutor() as pool:
            future=pool.submit(request,endpoint,dist,'/slow',headers={'Cookie':'original-cookie'})
            until(lambda:pending(database)>0)
            update(api,dist,Logging=logging('new-logs',prefix='new-prefix',cookies=False))
            assert future.result()[0]==200
        assert request(endpoint,dist,'/new',headers={'Cookie':'excluded'})[0]==200
        old=until(lambda:files(s3))[0];new=until(lambda:files(s3,'new-logs'))[0]
        assert old[0].startswith('access/') and old[1]['cs(Cookie)']=='original-cookie'
        assert old[1]['sc-bytes']=='11' and float(old[1]['time-taken'])>=1.8
        assert new[0].startswith('new-prefix/') and new[1]['cs(Cookie)']=='-'


def test_lost_ack_reuses_key_and_acl_revocation_pauses_delivery(services):
    _,s3,_,source,api,endpoint,database=setup(services)
    s3.put_bucket_versioning(Bucket='edge-logs',VersioningConfiguration={'Status':'Enabled'})
    with backend('origin') as (port,_,_,_):
        dist=configured(api,port);until(lambda:granted(s3) and pending(database)==0)
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER fail_ack BEFORE DELETE ON cloudfront_log_deliveries BEGIN SELECT RAISE(FAIL,'lost ack'); END")
        assert request(endpoint,dist,'/replayed')[0]==200
        until(lambda:len(s3.list_object_versions(Bucket='edge-logs').get('Versions',[]))>=2)
        with sqlite3.connect(database) as db:
            persisted=json.loads(db.execute('SELECT input FROM cloudfront_log_deliveries').fetchone()[0])
            assert persisted['Data'] and db.execute('SELECT fields FROM cloudfront_log_deliveries').fetchone()[0] is None
            db.execute('DROP TRIGGER fail_ack')
        source.kill();source.wait(timeout=10);services('cloudfront')
        until(lambda:pending(database)==0)
        versions=s3.list_object_versions(Bucket='edge-logs')['Versions'];assert len({v['Key'] for v in versions})==1
        bodies=[s3.get_object(Bucket='edge-logs',Key=v['Key'],VersionId=v['VersionId'])['Body'].read() for v in versions]
        assert len(set(bodies))==1
        import base64
        assert base64.b64decode(persisted['Data'])==bodies[0]
        saved=acl(s3,'edge-logs');s3.put_bucket_acl(Bucket='edge-logs',ACL='private')
        assert request(endpoint,dist,'/revoked')[0]==200
        time.sleep(1.2);assert pending(database)==1 and len(files(s3))==1
        s3.put_bucket_acl(Bucket='edge-logs',AccessControlPolicy=saved)
        until(lambda:len(files(s3))==2 and pending(database)==0)


def test_replaced_bucket_does_not_receive_old_logs(services):
    owner,s3,_,_,api,endpoint,database=setup(services)
    with backend('origin') as (port,_,_,_):
        dist=configured(api,port);until(lambda:granted(s3) and pending(database)==0)
        owner.kill();owner.wait(timeout=10);request(endpoint,dist,'/old-bucket')
        services('s3');s3.delete_bucket(Bucket='edge-logs')
        s3.create_bucket(Bucket='edge-logs',ObjectOwnership='ObjectWriter')
        update(api,dist,Logging=logging(prefix='replacement'))
        until(lambda:granted(s3));request(endpoint,dist,'/new-bucket')
        until(lambda:files(s3));time.sleep(1.2)
        assert [r['cs-uri-stem'] for _,r in files(s3)]==['/new-bucket'] and pending(database)==1


def test_stream_abort_crash_head_and_error_records(services):
    _,s3,_,source,api,endpoint,database=setup(services)
    with backend('origin') as (port,routes,_,closed):
        routes['/incomplete']={'length':100000,'chunks':[(0,b'partial')], 'headers':{'Connection':'close'}}
        routes['/crashed']={'length':100000,'chunks':[(0,b'first'),(2,b'later')]}
        dist=configured(api,port);until(lambda:granted(s3) and pending(database)==0)
        with pytest.raises((http.client.IncompleteRead, ConnectionError)):
            request(endpoint,dist,'/incomplete')
        row=until(lambda:files(s3))[0][1]
        assert row['x-edge-result-type']=='Error' and row['sc-bytes']=='7'
        response=requests.get(endpoint+'/_cloudfront/'+dist+'/crashed',stream=True,timeout=5)
        until(lambda:pending(database)>0)
        source.kill();source.wait(timeout=10);response.close();services('cloudfront')
        until(lambda:len(files(s3))==2)
        row=next(r for _,r in files(s3) if r['cs-uri-stem']=='/crashed')
        assert row['x-edge-detailed-result-type']=='ProcessInterrupted' and row['sc-bytes']=='-' and row['time-taken']=='-'
        request(endpoint,dist,'/head',method='HEAD')
        update(api,dist,Enabled=False);request(endpoint,dist,'/disabled')
        until(lambda:len(files(s3))==4)
        rows={r['cs-uri-stem']:r for _,r in files(s3)}
        assert rows['/head']['sc-bytes']=='0' and rows['/head']['cs-method']=='HEAD'
        assert rows['/disabled']['sc-status']=='403'


def test_legacy_configuration_recovers_and_retries_grant(services):
    with backend('legacy-origin') as (port,routes,_,_):
        routes['*']={'status':503}
        owner,s3,s3_db,source,api,endpoint,database=setup(services)
        dist=api.create_distribution(DistributionConfig=config(port=port))['Distribution']['Id']
        source.kill();source.wait(timeout=10)
        # State from the previous version: Logging was accepted but had no runtime effect.
        with sqlite3.connect(database) as db:
            db.execute("UPDATE cloudfront_distributions SET document=json_set(document,'$.DistributionConfig.Logging',json(?))",(json.dumps(logging()),))
            for table in ['cloudfront_log_targets','cloudfront_log_buckets','cloudfront_log_deliveries']:db.execute('DROP TABLE '+table)
        owner.kill();owner.wait(timeout=10)
        with sqlite3.connect(s3_db) as db:
            db.execute("UPDATE s3_buckets SET configuration=json_remove(configuration,'$.identity')")
        services('s3')
        with sqlite3.connect(s3_db) as db:
            assert db.execute("SELECT json_extract(configuration,'$.identity') FROM s3_buckets").fetchone()[0]
            db.execute("CREATE TRIGGER fail_grant BEFORE UPDATE OF configuration ON s3_buckets BEGIN SELECT RAISE(FAIL,'failed grant'); END")
        services('cloudfront')
        time.sleep(1.2);assert not granted(s3) and pending(database)==1
        with sqlite3.connect(s3_db) as db:db.execute('DROP TRIGGER fail_grant')
        until(lambda:granted(s3) and pending(database)==0)
        assert api.get_distribution(Id=dist)['Distribution']['DistributionConfig']['Logging']==logging()
        assert request(endpoint,dist,'/unavailable-origin')[0]==503
        until(lambda:files(s3))
        assert files(s3)[0][1]['sc-status']=='503'


def test_capture_failure_preserves_viewer_and_recovers_incomplete_record(services):
    _,s3,_,source,api,endpoint,database=setup(services)
    with backend('origin') as (port,_,_,_):
        dist=configured(api,port);until(lambda:granted(s3) and pending(database)==0)
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER fail_capture BEFORE INSERT ON cloudfront_log_deliveries BEGIN SELECT RAISE(FAIL,'failed capture'); END")
        assert request(endpoint,dist,'/not-stored')[0]==200
        with sqlite3.connect(database) as db:
            db.execute('DROP TRIGGER fail_capture')
            db.execute("CREATE TRIGGER fail_completion BEFORE UPDATE OF ready ON cloudfront_log_deliveries BEGIN SELECT RAISE(FAIL,'failed completion'); END")
        assert request(endpoint,dist,'/provisional')[0]==200
        with sqlite3.connect(database) as db:
            assert db.execute('SELECT ready FROM cloudfront_log_deliveries').fetchall()==[(0,)]
            db.execute('DROP TRIGGER fail_completion')
        source.kill();source.wait(timeout=10);services('cloudfront')
        rows=until(lambda:files(s3));assert len(rows)==1
        assert rows[0][1]['cs-uri-stem']=='/provisional' and rows[0][1]['x-edge-result-type']=='Error'
        assert 'standard log capture failed' in database.with_name('server.log').read_text()


def test_full_acl_capacity_is_rejected_without_discarding_grants(services):
    _,s3,_,_,api,_,database=setup(services)
    policy=acl(s3,'edge-logs')
    policy['Grants'] += [{'Grantee':{'Type':'CanonicalUser','ID':f'user-{n}'},'Permission':'READ'} for n in range(99)]
    s3.put_bucket_acl(Bucket='edge-logs',AccessControlPolicy=policy)
    cfg=config();cfg['Logging']=logging()
    failure('InvalidArgument',api.create_distribution,DistributionConfig=cfg)
    assert acl(s3,'edge-logs')==policy and pending(database)==0
    policy['Grants'][-1]={'Grantee':{'Type':'CanonicalUser','ID':DELIVERY},'Permission':'FULL_CONTROL'}
    s3.put_bucket_acl(Bucket='edge-logs',AccessControlPolicy=policy)
    api.create_distribution(DistributionConfig=cfg)
    until(lambda:pending(database)==0)
    assert acl(s3,'edge-logs')==policy


def test_local_grant_and_object_checkpoint_are_atomic(emulator):
    combined=os.environ.get('AWS_MOCK_CLOUDFRONT_S3_BINARY')
    assert combined, 'Set AWS_MOCK_CLOUDFRONT_S3_BINARY'
    _,endpoint,database=emulator(executable=combined);s3=aws(endpoint,'s3');api=client(endpoint)
    s3.create_bucket(Bucket='edge-logs',ObjectOwnership='ObjectWriter')
    initial=acl(s3,'edge-logs')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_distribution BEFORE INSERT ON cloudfront_distributions BEGIN SELECT RAISE(FAIL,'failed distribution'); END")
    cfg=config();cfg['Logging']=logging()
    failure('InternalError',api.create_distribution,DistributionConfig=cfg)
    assert acl(s3,'edge-logs')==initial
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_distribution')
    with backend('origin') as (port,_,_,_):
        dist=configured(api,port);assert granted(s3)
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER fail_ack BEFORE DELETE ON cloudfront_log_deliveries BEGIN SELECT RAISE(FAIL,'failed ack'); END")
        request(endpoint,dist,'/local')
        time.sleep(1.2);assert not files(s3) and pending(database)==1
        with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_ack')
        until(lambda:files(s3) and pending(database)==0)
        assert len(files(s3))==1 and files(s3)[0][1]['cs-uri-stem']=='/local'


def test_remote_owner_survives_adding_local_s3(services,emulator,tmp_path):
    _,s3_endpoint,_=services('s3');remote=aws(s3_endpoint,'s3')
    remote.create_bucket(Bucket='edge-logs',ObjectOwnership='ObjectWriter')
    standalone=os.environ['AWS_MOCK_CLOUDFRONT_BINARY'];combined=os.environ['AWS_MOCK_CLOUDFRONT_S3_BINARY']
    process,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=standalone)
    api=client(endpoint)
    with backend('origin') as (port,_,_,_):
        dist=configured(api,port);until(lambda:granted(remote))
        process.kill();process.wait(timeout=10);emulator(executable=combined)
        local=aws(endpoint,'s3');local.create_bucket(Bucket='edge-logs',ObjectOwnership='ObjectWriter')
        update(api,dist,Logging=logging(prefix='still-remote'))
        request(endpoint,dist,'/remote')
        rows=until(lambda:files(remote));assert len(rows)==1 and rows[0][0].startswith('still-remote/')
        assert not files(local) and not granted(local)


def test_local_owner_survives_removing_s3(services,emulator,tmp_path):
    _,s3_endpoint,_=services('s3');remote=aws(s3_endpoint,'s3')
    remote.create_bucket(Bucket='edge-logs',ObjectOwnership='ObjectWriter')
    standalone=os.environ['AWS_MOCK_CLOUDFRONT_BINARY'];combined=os.environ['AWS_MOCK_CLOUDFRONT_S3_BINARY']
    process,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=combined)
    local=aws(endpoint,'s3');local.create_bucket(Bucket='edge-logs',ObjectOwnership='ObjectWriter');api=client(endpoint)
    with backend('origin') as (port,_,_,_):
        dist=configured(api,port);assert granted(local)
        process.kill();process.wait(timeout=10);process,_,_=emulator(executable=standalone)
        request(endpoint,dist,'/waiting')
        time.sleep(1.2);assert pending(database)==1 and not files(remote)
        with pytest.raises(ClientError):update(api,dist,Comment='cannot-validate-without-owner')
        process.kill();process.wait(timeout=10);emulator(executable=combined)
        until(lambda:files(local) and pending(database)==0)
        assert not files(remote)


@pytest.mark.parametrize('colocated', [False, True])
def test_independent_kms_encryption_and_outage_recovery(services,emulator,tmp_path,colocated):
    _,kms_endpoint,_=services('kms');kms=aws(kms_endpoint,'kms')
    key=kms.create_key()['KeyMetadata']['Arn']
    if colocated:
        process,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ['AWS_MOCK_CLOUDFRONT_S3_BINARY'])
        s3=aws(endpoint,'s3');s3_db=database
    else:
        _,s3_endpoint,s3_db=services('s3');s3=aws(s3_endpoint,'s3')
        process,endpoint,database=services('cloudfront')
    api=client(endpoint)
    s3.create_bucket(Bucket='edge-logs',ObjectOwnership='ObjectWriter')
    s3.put_bucket_encryption(Bucket='edge-logs',ServerSideEncryptionConfiguration={'Rules':[{'ApplyServerSideEncryptionByDefault':{'SSEAlgorithm':'aws:kms','KMSMasterKeyID':key}}]})
    with backend('encrypted-origin') as (port,_,_,_):
        dist=configured(api,port);until(lambda:granted(s3) and pending(database)==0)
        request(endpoint,dist,'/encrypted')
        rows=until(lambda:files(s3));obj=s3.head_object(Bucket='edge-logs',Key=rows[0][0])
        assert obj['ServerSideEncryption']=='aws:kms' and obj['SSEKMSKeyId']==key
        until(lambda:pending(database)==0)
        kms.disable_key(KeyId=key);request(endpoint,dist,'/waiting-for-key')
        time.sleep(1.3);assert pending(database)==1
        assert len(s3.list_objects_v2(Bucket='edge-logs').get('Contents',[]))==1
        kms.enable_key(KeyId=key)
        until(lambda:len(files(s3))==2 and pending(database)==0)
        with sqlite3.connect(s3_db) as db:
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='kms_keys'").fetchone()


def test_concurrent_update_after_validation_cannot_grant_stale_config(services,tmp_path):
    import threading
    from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
    from test_service_discovery import publish
    _,s3,_,_,api,endpoint,database=setup(services)
    created=api.create_distribution(DistributionConfig=config())
    dist=created['Distribution']['Id'];initial=acl(s3,'edge-logs')
    accepted,release=threading.Event(),threading.Event()
    class Proxy(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_POST(self):
            body=self.rfile.read(int(self.headers['content-length']))
            result=requests.post(s3.meta.endpoint_url,data=body,headers={k:v for k,v in self.headers.items() if k.lower() not in ['host','content-length']},timeout=5)
            if json.loads(body).get('Operation')=='Validate':accepted.set();release.wait(4)
            self.send_response(result.status_code);self.send_header('Content-Length',str(len(result.content)));self.end_headers();self.wfile.write(result.content)
    server=ThreadingHTTPServer(('127.0.0.1',0),Proxy)
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    publish(tmp_path,{**services.endpoints,'s3':f'http://127.0.0.1:{server.server_port}'})
    try:
        with concurrent.futures.ThreadPoolExecutor() as pool:
            cfg=created['Distribution']['DistributionConfig'];cfg['Logging']=logging()
            future=pool.submit(api.update_distribution,Id=dist,IfMatch=created['ETag'],DistributionConfig=cfg)
            assert accepted.wait(3)
            changed=update(api,dist,Comment='concurrent winner')
            release.set()
            with pytest.raises(ClientError) as caught:future.result()
            assert caught.value.response['Error']['Code']=='InvalidIfMatchVersion'
            assert api.get_distribution(Id=dist)['Distribution']==changed['Distribution']
            assert acl(s3,'edge-logs')==initial and pending(database)==0
    finally:
        release.set();server.shutdown();server.server_close();thread.join(timeout=5);publish(tmp_path,services.endpoints)


def test_https_websocket_and_encoded_fields(services):
    from test_cloudfront_https import details,fetch
    from test_elbv2_websocket import backend as ws_backend,ws
    _,s3,_,_,api,endpoint,database=setup(services)
    with ws_backend('origin') as (port,_):
        dist=configured(api,port);until(lambda:granted(s3))
        tls_port,root=details(endpoint)
        assert fetch(tls_port,dist.lower()+'.cloudfront.localhost',root,'/secure?query=one')[0]==200
        with ws(endpoint+'/_cloudfront/'+dist,'/socket') as connection:
            connection.recv(timeout=5);connection.send('frames-still-work');assert connection.recv(timeout=5)=='frames-still-work'
        request(endpoint,dist,'/escaped?text=%0A%09',headers={'User-Agent':'tab\tspace %25'})
        until(lambda:len(files(s3))==3 and pending(database)==0)
        rows={r['cs-uri-stem']:r for _,r in files(s3)}
        assert rows['/secure']['cs-protocol']=='https'
        assert rows['/socket']['sc-status']=='101' and rows['/socket']['sc-bytes']=='0'
        assert rows['/escaped']['cs(User-Agent)']=='tab\tspace %25' and rows['/escaped']['cs-uri-query']=='text=%0A%09'


def test_client_disconnect_finishes_a_partial_record(services):
    _,s3,_,_,api,endpoint,database=setup(services)
    with backend('origin') as (port,routes,_,_):
        routes['/cancel']={'chunks':[(.1,b'x'*1024*1024)]*8}
        dist=configured(api,port);until(lambda:granted(s3) and pending(database)==0)
        address=urlsplit(endpoint);connection=http.client.HTTPConnection(address.hostname,address.port,timeout=5)
        connection.request('GET','/_cloudfront/'+dist+'/cancel');response=connection.getresponse()
        assert response.read(100)==b'x'*100
        response.close();connection.close()
        row=until(lambda:files(s3))[0][1]
        assert row['x-edge-result-type']=='Error' and row['x-edge-detailed-result-type']=='ClientCommError'
        assert 100<=int(row['sc-bytes'])<8*1024*1024


def test_failed_destination_backlog_does_not_block_healthy_bucket(services):
    _,s3,_,_,api,endpoint,database=setup(services)
    s3.create_bucket(Bucket='healthy-logs',ObjectOwnership='ObjectWriter')
    with backend('origin') as (port,_,_,_):
        bad=configured(api,port);cfg=config(reference='healthy',port=port);cfg['Logging']=logging('healthy-logs')
        good=api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
        until(lambda:pending(database)==0)
        s3.put_bucket_acl(Bucket='edge-logs',ACL='private')
        with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:
            result=list(pool.map(lambda n:request(endpoint,bad,'/queued/'+str(n)),range(150)))
        assert all(r[0]==200 for r in result)
        request(endpoint,good,'/healthy')
        assert until(lambda:files(s3,'healthy-logs'),timeout=6)[0][1]['cs-uri-stem']=='/healthy'
        assert not files(s3) and pending(database)==150
        # Reconfiguring the same destination must still be able to repair its grant.
        update(api,bad,Comment='repair-grant')
        until(lambda:granted(s3))
        until(lambda:len(files(s3))==150 and pending(database)==0,timeout=25)


def test_cache_hit_logged_for_second_viewer_request(services):
    _, s3, _, _, api, endpoint, _ = setup(services)
    with backend('origin') as (port, _, seen, _):
        cfg = config(port=port)
        cfg['Logging'] = logging()
        cfg['DefaultCacheBehavior'].update(DefaultTTL=60, MaxTTL=120)
        dist = api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
        for _ in range(2):
            assert request(endpoint, dist, '/cached')[0] == 200
        assert len(seen) == 1
        until(lambda: len(files(s3)) == 2)
        assert sorted(row['x-edge-result-type'] for _, row in files(s3)) == ['Hit', 'Miss']
