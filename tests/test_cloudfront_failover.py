"""Origin groups and nonrecursive error pages over actual HTTP connections."""
import copy
import http.client
import json
import socket
import threading
import time
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

import pytest

from test_cloudfront import client, config, failure
from test_discovered_logs import services


@contextmanager
def backend(label):
    seen = []; routes = {}; closed = threading.Event()
    class Handler(BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'
        def do_GET(self):
            body = self.rfile.read(int(self.headers.get('Content-Length', 0)))
            seen.append((self.command, self.path, {k.lower(): v for k, v in self.headers.items()}, body))
            route = routes.get(self.path, routes.get('*', {}))
            delay = route.get('delay', 0)
            if delay: time.sleep(delay)
            payload = route.get('body', label.encode() + self.path.encode())
            if 'chunks' in route: payload = b''.join(part for _, part in route['chunks'])
            try:
                if 'Date' in route.get('headers', {}):
                    self.send_response_only(route.get('status', 200))
                else:
                    self.send_response(route.get('status', 200))
                self.send_header('Content-Length', str(route.get('length', len(payload))))
                self.send_header('Content-Type', 'text/plain')
                self.send_header('X-Origin', label)
                for name, value in route.get('headers', {}).items(): self.send_header(name, value)
                self.end_headers()
                if route.get('stall'):
                    self.connection.settimeout(5)
                    try:
                        if self.connection.recv(1) == b'': closed.set()
                    except ConnectionResetError: closed.set()
                    except OSError: pass
                    return
                if self.command != 'HEAD':
                    if 'chunks' in route:
                        for delay, part in route['chunks']:
                            time.sleep(delay); self.wfile.write(part); self.wfile.flush()
                    else: self.wfile.write(payload)
            except (BrokenPipeError, ConnectionResetError): pass
        do_HEAD = do_OPTIONS = do_POST = do_PUT = do_PATCH = do_DELETE = do_GET
        def log_message(self, *args): pass
    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
    try: yield server.server_port, routes, seen, closed
    finally: server.shutdown(); server.server_close(); thread.join(timeout=5)


@pytest.fixture
def backends():
    with backend('primary') as primary, backend('secondary') as secondary:
        yield primary, secondary


def configuration(primary, secondary, statuses=(500, 502, 503, 504)):
    cfg = config(port=primary)
    cfg['Origins']['Items'][0]['Id'] = 'primary'
    other = copy.deepcopy(cfg['Origins']['Items'][0]); other['Id'] = 'secondary'
    other['CustomOriginConfig']['HTTPPort'] = secondary
    cfg['Origins'] = {'Quantity': 2, 'Items': [cfg['Origins']['Items'][0], other]}
    cfg['OriginGroups'] = {'Quantity': 1, 'Items': [{'Id': 'available', 'FailoverCriteria': {'StatusCodes': {'Quantity': len(statuses), 'Items': list(statuses)}}, 'Members': {'Quantity': 2, 'Items': [{'OriginId': 'primary'}, {'OriginId': 'secondary'}]}}]}
    cfg['DefaultCacheBehavior'].update(TargetOriginId='available', AllowedMethods={'Quantity': 7, 'Items': ['GET','HEAD','OPTIONS','POST','PUT','PATCH','DELETE']})
    cfg['DefaultCacheBehavior']['ForwardedValues']['Headers'] = {'Quantity': 1, 'Items': ['*']}
    return cfg


def request(endpoint, dist, path='/asset?keep=one%2Ftwo', method='GET', headers=None, body=None):
    parsed = urlsplit(endpoint); conn = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=10)
    conn.request(method,'/_cloudfront/' + dist + path,body=body,headers=headers or {})
    response = conn.getresponse(); result = response.status, dict(response.getheaders()), response.read()
    conn.close(); return result


def update(api, dist, **changes):
    current = api.get_distribution_config(Id=dist); cfg = current['DistributionConfig']; cfg.update(changes)
    return api.update_distribution(Id=dist,IfMatch=current['ETag'],DistributionConfig=cfg)


def test_status_failover_methods_headers_recovery_and_restart(emulator, backends):
    process, endpoint, _ = emulator(); api = client(endpoint)
    primary, secondary = backends
    cfg = configuration(primary[0],secondary[0]); cfg['Origins']['Items'][0]['OriginPath'] = '/first'; cfg['Origins']['Items'][1]['OriginPath'] = '/second'
    for origin in cfg['Origins']['Items']:
        origin['CustomHeaders'] = {'Quantity': 1, 'Items': [{'HeaderName':'X-Selected','HeaderValue':origin['Id']}]}
    created = api.create_distribution(DistributionConfig=cfg); dist = created['Distribution']['Id']
    primary[1]['*'] = {'status': 503}
    for method in ['GET','HEAD','OPTIONS','POST','PUT','PATCH','DELETE']:
        first, second = len(primary[2]), len(secondary[2])
        status, headers, body = request(endpoint,dist,method=method,headers={'X-Selected':'viewer','Authorization':'Bearer application'},body=b'payload')
        safe = method in ['GET','HEAD','OPTIONS']
        assert status == (200 if safe else 503)
        assert len(primary[2]) == first+1 and len(secondary[2]) == second+int(safe)
        assert primary[2][-1][1] == '/first/asset?keep=one%2Ftwo'
        assert primary[2][-1][2]['x-selected'] == 'primary'
        if safe:
            assert secondary[2][-1][1] == '/second/asset?keep=one%2Ftwo'
            assert secondary[2][-1][2]['x-selected'] == 'secondary' and secondary[2][-1][3] == b'payload'
        if method == 'HEAD': assert body == b''
    for code in [200, 404, 500, 502, 503, 504]:
        primary[1]['*'] = {'status': code}; before = len(secondary[2])
        status, _, _ = request(endpoint,dist)
        assert status == (200 if code >= 500 else code)
        assert len(secondary[2]) == before + int(code >= 500)
    # A failed secondary is returned once, without cycling back to the primary.
    primary[1]['*'] = {'status': 503}; secondary[1]['*'] = {'status': 502}; before = len(primary[2])
    assert request(endpoint,dist)[0] == 502 and len(primary[2]) == before+1
    primary[1]['*'] = {'status': 200}; assert request(endpoint,dist)[2].startswith(b'primary')
    process.kill(); process.wait(timeout=10); emulator()
    assert api.get_distribution_config(Id=dist)['DistributionConfig']['OriginGroups'] == cfg['OriginGroups']
    assert request(endpoint,dist)[2].startswith(b'primary')


def test_connection_failure_and_discarded_streams(emulator, backends):
    _, endpoint, _ = emulator(); api = client(endpoint); primary, secondary = backends
    cfg = configuration(primary[0],secondary[0]); dist = api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
    primary[1]['*'] = {'status': 503, 'stall': True, 'length': 1000000}
    start = time.monotonic(); assert request(endpoint,dist)[2].startswith(b'secondary')
    assert time.monotonic()-start < 3 and primary[3].wait(3)
    # Reserve an unlistened port, so no other process can claim the refused address.
    with socket.socket() as refused:
        refused.bind(('127.0.0.1',0)); cfg['Origins']['Items'][0]['CustomOriginConfig']['HTTPPort'] = refused.getsockname()[1]
        update(api,dist,Origins=cfg['Origins'])
        assert request(endpoint,dist)[2].startswith(b'secondary')
        assert request(endpoint,dist,method='POST',body=b'write')[0] == 502
        cfg['OriginGroups']['Items'][0]['FailoverCriteria']['StatusCodes'] = {'Quantity':1,'Items':[503]}
        update(api,dist,OriginGroups=cfg['OriginGroups'])
        assert request(endpoint,dist)[0] == 502


def test_custom_page_routing_status_only_and_nonrecursive_failure(emulator, backends):
    process, endpoint, _ = emulator(); api = client(endpoint); primary, secondary = backends
    cfg = configuration(primary[0],secondary[0]); cfg['DefaultCacheBehavior']['TargetOriginId'] = 'primary'
    page = copy.deepcopy(cfg['DefaultCacheBehavior']); page.update(PathPattern='/errors/*',TargetOriginId='secondary')
    cfg['CacheBehaviors'] = {'Quantity':1,'Items':[page]}
    original_policy = api.create_response_headers_policy(ResponseHeadersPolicyConfig={'Name':'original','CustomHeadersConfig':{'Quantity':1,'Items':[{'Header':'X-Page-Policy','Value':'original','Override':True}]}})['ResponseHeadersPolicy']['Id']
    page_policy = api.create_response_headers_policy(ResponseHeadersPolicyConfig={'Name':'page','CustomHeadersConfig':{'Quantity':1,'Items':[{'Header':'X-Page-Policy','Value':'page','Override':True}]}})['ResponseHeadersPolicy']['Id']
    cfg['DefaultCacheBehavior']['ResponseHeadersPolicyId'] = original_policy; page['ResponseHeadersPolicyId'] = page_policy
    cfg['CustomErrorResponses'] = {'Quantity':2,'Items':[{'ErrorCode':404,'ResponseCode':'200','ResponsePagePath':'/errors/not-found','ErrorCachingMinTTL':0},{'ErrorCode':500,'ResponseCode':'503'}]}
    dist = api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']; primary[1]['*'] = {'status':404}
    for method in ['GET','HEAD','POST']:
        status, headers, body = request(endpoint,dist,'/private?secret=query',method=method,headers={'Authorization':'Bearer secret','Cookie':'session=secret','Range':'bytes=0-1','If-Range':'old','X-Private':'secret'},body=b'private body')
        assert status == 200 and {k.lower():v for k,v in headers.items()}['x-page-policy'] == 'original'
        forwarded = secondary[2][-1]
        assert forwarded[0] == ('HEAD' if method == 'HEAD' else 'GET') and forwarded[1] == '/errors/not-found'
        assert not {'authorization','cookie','range','if-range','x-private'} & forwarded[2].keys() and forwarded[3] == b''
        assert body == (b'' if method == 'HEAD' else b'secondary/errors/not-found')
    primary[1]['*'] = {'status':500,'body':b'keep original'}; before = len(secondary[2])
    assert request(endpoint,dist)[::2] == (503,b'keep original') and len(secondary[2]) == before
    primary[1]['*'] = {'status':404}; secondary[1]['*'] = {'status':500,'body':b'page unavailable'}
    assert request(endpoint,dist)[::2] == (500,b'page unavailable')
    # The 500 error-page failure must not be remapped by the configured 500 -> 503 rule.
    process.kill(); process.wait(timeout=10); emulator()
    assert request(endpoint,dist)[0] == 500
    secondary[1]['*'] = {'status':200}; assert request(endpoint,dist)[0] == 200
    update(api,dist,Enabled=False); before = len(primary[2])+len(secondary[2])
    assert request(endpoint,dist)[0] == 403 and len(primary[2])+len(secondary[2]) == before


def test_failover_precedes_custom_errors_and_authorization(emulator, backends):
    from test_cloudfront_signed import private_key, public, group, signed
    from urllib.parse import urlencode
    _, endpoint, _ = emulator(); api = client(endpoint); primary, secondary = backends
    cfg = configuration(primary[0],secondary[0],statuses=[404])
    cfg['CustomErrorResponses'] = {'Quantity':1,'Items':[{'ErrorCode':404,'ResponseCode':'200','ResponsePagePath':'/errors/index'}]}
    signer = private_key(); key = public(api,signer)['PublicKey']['Id']; trusted = group(api,key)['KeyGroup']['Id']
    cfg['DefaultCacheBehavior']['TrustedKeyGroups'] = {'Enabled':True,'Quantity':1,'Items':[trusted]}
    dist = api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
    primary[1]['*'] = {'status':404}; secondary[1]['*'] = {'status':200}
    assert request(endpoint,dist)[0] == 403 and not primary[2] and not secondary[2]
    values = signed(signer,key,endpoint+'/private'); path = '/private?' + urlencode(values)
    assert request(endpoint,dist,path)[2] == b'secondary/private'
    assert len(primary[2]) == len(secondary[2]) == 1
    secondary[1]['*'] = {'status':404}; secondary[1]['/errors/index'] = {'status':200}
    assert request(endpoint,dist,path)[::2] == (200,b'secondary/errors/index')
    assert [r[1] for r in primary[2]] == ['/private','/private','/errors/index']
    # Internal error-page fetches do not require a second viewer signature.
    assert secondary[2][-1][1] == '/errors/index'


def test_invalid_groups_and_error_paths_leave_distribution_unchanged(emulator, backends):
    import boto3
    from botocore.config import Config
    _, endpoint, database = emulator(); api = boto3.client('cloudfront', endpoint_url=endpoint, region_name='us-east-1', aws_access_key_id='test', aws_secret_access_key='test', config=Config(parameter_validation=False,retries={'max_attempts':0})); primary, secondary = backends
    cfg = configuration(primary[0],secondary[0]); created = api.create_distribution(DistributionConfig=cfg); dist = created['Distribution']['Id']
    for modify in [lambda g:g['Members'].update(Quantity=1,Items=[{'OriginId':'primary'}]), lambda g:g['Members']['Items'][1].update(OriginId='primary'), lambda g:g['Members']['Items'][1].update(OriginId='available'), lambda g:g['FailoverCriteria']['StatusCodes'].update(Quantity=1,Items=[201]), lambda g:g['FailoverCriteria']['StatusCodes'].update(Quantity=2,Items=[503,503]), lambda g:g.update(SelectionCriteria='media-quality-based')]:
        changed = copy.deepcopy(cfg); modify(changed['OriginGroups']['Items'][0])
        failure('InvalidArgument',api.update_distribution,Id=dist,IfMatch=created['ETag'],DistributionConfig=changed)
        assert api.get_distribution(Id=dist)['ETag'] == created['ETag']
    for page in ['http://elsewhere.test/error','/error?secret=query','/error#fragment','/bad path']:
        changed = copy.deepcopy(cfg); changed['CustomErrorResponses'] = {'Quantity':1,'Items':[{'ErrorCode':404,'ResponseCode':'200','ResponsePagePath':page}]}
        failure('InvalidArgument',api.update_distribution,Id=dist,IfMatch=created['ETag'],DistributionConfig=changed)


def test_header_timeouts_retry_safe_methods_and_fail_over(emulator, backends):
    _, endpoint, _ = emulator(); api = client(endpoint); primary, secondary = backends
    cfg = configuration(primary[0],secondary[0]); origin = cfg['Origins']['Items'][0]
    origin['ConnectionAttempts'] = 2; origin['ConnectionTimeout'] = 1; origin['CustomOriginConfig']['OriginReadTimeout'] = 1
    dist = api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']; primary[1]['*'] = {'delay':1.5}
    start = time.monotonic(); assert request(endpoint,dist)[2].startswith(b'secondary')
    assert 1.8 <= time.monotonic()-start < 4 and len(primary[2]) == 2
    for method in ['OPTIONS','POST','PUT','PATCH','DELETE']:
        before = len(primary[2]); secondary_before = len(secondary[2])
        start = time.monotonic(); status, _, _ = request(endpoint,dist,method=method,body=b'write')
        assert 0.8 <= time.monotonic()-start < 2.5 and len(primary[2]) == before+1
        assert status == (200 if method == 'OPTIONS' else 504)
        assert len(secondary[2]) == secondary_before + int(method == 'OPTIONS')
    # Completion timeout spans all attempts, rather than restarting on each retry.
    origin['ConnectionAttempts'] = 3; origin['ResponseCompletionTimeout'] = 1
    update(api,dist,Origins=cfg['Origins']); before = len(primary[2]); start = time.monotonic()
    assert request(endpoint,dist)[0] == 200
    assert time.monotonic()-start < 2.5 and len(primary[2]) == before+1
    primary[1]['*'] = {'status':200}; assert request(endpoint,dist)[2].startswith(b'primary')


def test_origin_body_timeout_cancels_stream_without_replaying_response(emulator, backends):
    _, endpoint, _ = emulator(); api = client(endpoint); primary, secondary = backends
    cfg = configuration(primary[0],secondary[0]); cfg['Origins']['Items'][0]['CustomOriginConfig']['OriginReadTimeout'] = 1
    dist = api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
    primary[1]['*'] = {'status':200,'length':1000000,'stall':True}
    parsed = urlsplit(endpoint); connection = http.client.HTTPConnection(parsed.hostname,parsed.port,timeout=5)
    start = time.monotonic(); connection.request('GET','/_cloudfront/'+dist+'/stream'); response = connection.getresponse()
    assert response.status == 200
    with pytest.raises((http.client.IncompleteRead, ConnectionResetError)): response.read()
    assert time.monotonic()-start < 3 and primary[3].wait(3)
    connection.close()
    assert not secondary[2]  # Headers were already sent; a second origin must not replace them.
    primary[1]['*'] = {'status':200}; assert request(endpoint,dist)[0] == 200


def test_completion_budget_spans_frames_but_excludes_slow_viewer(emulator, backends):
    _, endpoint, _ = emulator(); api = client(endpoint); primary, secondary = backends
    cfg = configuration(primary[0],secondary[0]); origin = cfg['Origins']['Items'][0]
    origin['CustomOriginConfig']['OriginReadTimeout'] = 1
    dist = api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
    primary[1]['*'] = {'chunks':[(.3,b'frame')]*5}
    assert request(endpoint,dist)[2] == b'frame'*5
    origin['ResponseCompletionTimeout'] = 1; update(api,dist,Origins=cfg['Origins'])
    with pytest.raises((http.client.IncompleteRead,ConnectionResetError)): request(endpoint,dist)
    assert not secondary[2]
    primary[1]['*'] = {'body': b'x'*(4*1024*1024)}
    parsed = urlsplit(endpoint); connection = http.client.HTTPConnection(parsed.hostname,parsed.port,timeout=10)
    connection.request('GET','/_cloudfront/'+dist+'/slow-viewer'); response = connection.getresponse()
    assert response.status == 200
    time.sleep(2)
    assert response.read() == b'x'*(4*1024*1024)
    connection.close()


def test_s3_failover_and_error_pages_with_independent_owners(services, backends):
    import sqlite3
    from test_cloudfront_s3 import s3, oac, grant, policy
    owner, s3_endpoint, _ = services('s3'); front, endpoint, database = services('cloudfront')
    api = client(endpoint); objects = s3(s3_endpoint); primary, secondary = backends
    bucket = 'error-pages'; objects.create_bucket(Bucket=bucket)
    objects.put_object(Bucket=bucket,Key='errors/index.html',Body=b'private fallback page',ContentType='text/html')
    control = oac(api)['OriginAccessControl']['Id']
    cfg = configuration(primary[0],secondary[0],statuses=[404,502,503])
    cfg['Origins']['Items'][1] = {'Id':'secondary','DomainName':bucket+'.s3.amazonaws.com','S3OriginConfig':{'OriginAccessIdentity':''},'OriginAccessControlId':control}
    cfg['CustomErrorResponses'] = {'Quantity':2,'Items':[{'ErrorCode':404,'ResponseCode':'200','ResponsePagePath':'/errors/index.html'},{'ErrorCode':403,'ResponseCode':'200','ResponsePagePath':'/errors/index.html'}]}
    created = api.create_distribution(DistributionConfig=cfg); dist = created['Distribution']['Id']
    policy(objects,bucket,grant(bucket,{'Service':'cloudfront.amazonaws.com'},created['Distribution']['ARN']))
    primary[1]['*'] = {'status':404}
    assert request(endpoint,dist,'/private',headers={'Range':'bytes=0-1'})[::2] == (200,b'private fallback page')
    # A page denied by S3's own policy is returned as 403, without a recursive custom page.
    policy(objects,bucket,grant(bucket,'*',effect='Deny'))
    assert request(endpoint,dist,'/private')[0] == 403
    policy(objects,bucket,grant(bucket,{'Service':'cloudfront.amazonaws.com'},created['Distribution']['ARN']))
    owner.kill(); owner.wait(timeout=10)
    assert request(endpoint,dist,'/private')[0] == 502
    owner, _, _ = services('s3'); front.kill(); front.wait(timeout=10); services('cloudfront')
    assert request(endpoint,dist,'/private')[2] == b'private fallback page'
    # Reverse the group: an unavailable independent S3 can fail over to a live HTTP origin.
    cfg['OriginGroups']['Items'][0]['Members']['Items'].reverse()
    update(api,dist,OriginGroups=cfg['OriginGroups'],CustomErrorResponses={'Quantity':0})
    primary[1]['*'] = {'status':200}
    assert request(endpoint,dist,'/missing')[2] == b'primary/missing'
    owner.kill(); owner.wait(timeout=10)
    assert request(endpoint,dist,'/errors/index.html')[2] == b'primary/errors/index.html'
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='s3_buckets'").fetchone()


def test_root_error_page_does_not_apply_default_root_object(emulator, backends):
    _, endpoint, _ = emulator(); api = client(endpoint); primary, secondary = backends
    cfg = configuration(primary[0],secondary[0]); cfg['DefaultCacheBehavior']['TargetOriginId'] = 'primary'
    cfg['DefaultRootObject'] = 'home.html'
    cfg['CustomErrorResponses'] = {'Quantity':1,'Items':[{'ErrorCode':404,'ResponseCode':'200','ResponsePagePath':'/'}]}
    primary[1].update({'*':{'status':404},'/':{'body':b'root error page'},'/home.html':{'body':b'default home'}})
    dist = api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
    assert request(endpoint,dist,'/missing')[::2] == (200,b'root error page')
    assert request(endpoint,dist,'/')[2] == b'default home'


def test_invalid_timeouts_preserve_saved_configuration(emulator, backends):
    _, endpoint, _ = emulator(); api = client(endpoint); primary, secondary = backends
    cfg = configuration(primary[0],secondary[0]); created = api.create_distribution(DistributionConfig=cfg); dist = created['Distribution']['Id']
    for field, value, nested in [('ConnectionAttempts',0,False),('ConnectionAttempts',4,False),('ConnectionTimeout',0,False),('ConnectionTimeout',11,False),('OriginReadTimeout',0,True),('OriginReadTimeout',121,True),('OriginKeepaliveTimeout',301,True),('ResponseCompletionTimeout',1,False)]:
        changed = copy.deepcopy(cfg); origin = changed['Origins']['Items'][0]
        (origin['CustomOriginConfig'] if nested else origin)[field] = value
        failure('InvalidArgument',api.update_distribution,Id=dist,IfMatch=created['ETag'],DistributionConfig=changed)
        assert api.get_distribution(Id=dist)['ETag'] == created['ETag']
    cfg['Origins']['Items'][0]['ResponseCompletionTimeout'] = 0
    api.update_distribution(Id=dist,IfMatch=created['ETag'],DistributionConfig=cfg)
    assert request(endpoint,dist)[0] == 200


def test_vpc_origin_follows_endpoint_port_and_fails_over(emulator, backends):
    _, endpoint, _ = emulator()
    api = client(endpoint, key='111111111111')
    primary, secondary = backends
    target = dict(Name='local-app', Arn='arn:aws:ec2:us-east-1:111111111111:instance/i-0123456789abcdef0',
                  HTTPPort=primary[0], HTTPSPort=443, OriginProtocolPolicy='http-only')
    created = api.create_vpc_origin(VpcOriginEndpointConfig=target)
    origin_id = created['VpcOrigin']['Id']
    cfg = configuration(primary[0], secondary[0])
    origin = cfg['Origins']['Items'][0]
    del origin['CustomOriginConfig']
    origin['VpcOriginConfig'] = dict(VpcOriginId=origin_id, OriginReadTimeout=5)
    dist = api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
    assert request(endpoint, dist, '/before')[2] == b'primary/before'
    primary[1]['/failover'] = {'status': 503}
    assert request(endpoint, dist, '/failover')[2] == b'secondary/failover'
    target['HTTPPort'] = secondary[0]
    api.update_vpc_origin(Id=origin_id, IfMatch=created['ETag'], VpcOriginEndpointConfig=target)
    assert request(endpoint, dist, '/after')[2] == b'secondary/after'
    assert [row[1] for row in primary[2]] == ['/before', '/failover']
