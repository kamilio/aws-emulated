import concurrent.futures
import copy
import sqlite3

import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError


def client(endpoint, region='us-east-1', key='test'):
    return boto3.client('cloudfront', endpoint_url=endpoint, region_name=region,
                        aws_access_key_id=key, aws_secret_access_key='test',
                        config=Config(retries={'max_attempts': 0}))


def config(reference='first', domain='127.0.0.1', port=8080):
    return {'CallerReference': reference, 'Comment': 'local & <persistent>', 'Enabled': True,
            'Origins': {'Quantity': 1, 'Items': [{'Id': 'app', 'DomainName': domain,
                'CustomOriginConfig': {'HTTPPort': port, 'HTTPSPort': 443,
                                      'OriginProtocolPolicy': 'http-only'}}]},
            'DefaultCacheBehavior': {'TargetOriginId': 'app', 'ViewerProtocolPolicy': 'allow-all',
                'ForwardedValues': {'QueryString': True, 'Cookies': {'Forward': 'all'}},
                'MinTTL': 0}}


def failure(code, call, **kwargs):
    with pytest.raises(ClientError) as caught:
        call(**kwargs)
    assert caught.value.response['Error']['Code'] == code, caught.value.response
    return caught.value.response


def test_distribution_lifecycle_tags_scope_and_restart(emulator):
    process, endpoint, _ = emulator(); api = client(endpoint)
    created = api.create_distribution_with_tags(DistributionConfigWithTags={
        'DistributionConfig': config(), 'Tags': {'Items': [{'Key': 'environment', 'Value': 'local & 🦀'}]}})
    doc = created['Distribution']; identifier = doc['Id']; arn = doc['ARN']
    assert created['ResponseMetadata']['HTTPStatusCode'] == 201
    assert doc['Status'] == 'Deployed' and doc['DomainName'] == identifier.lower() + '.cloudfront.net'
    assert doc['DistributionConfig']['Comment'] == 'local & <persistent>'
    assert api.get_distribution(Id=identifier)['ETag'] == created['ETag']
    assert client(endpoint, region='eu-west-1').get_distribution(Id=identifier)['Distribution'] == doc
    failure('NoSuchDistribution', client(endpoint, key='222222222222').get_distribution, Id=identifier)
    # CloudFront uses a global signing region. Explicitly choose a China signing region for partition isolation.
    china = client(endpoint, region='cn-north-1')
    china.meta.events.register('before-sign.cloudfront', lambda request, **kw: request.context.update(signing={'region': 'cn-north-1'}))
    failure('NoSuchDistribution', china.get_distribution, Id=identifier)
    tags = api.list_tags_for_resource(Resource=arn)['Tags']['Items']
    assert tags == [{'Key': 'environment', 'Value': 'local & 🦀'}]
    api.tag_resource(Resource=arn, Tags={'Items': [{'Key': 'new', 'Value': 'tag'}]})
    api.untag_resource(Resource=arn, TagKeys={'Items': ['environment']})
    assert api.list_tags_for_resource(Resource=arn)['Tags']['Items'] == [{'Key': 'new', 'Value': 'tag'}]
    assert api.get_distribution(Id=identifier)['ETag'] == created['ETag']
    failure('DistributionNotDisabled', api.delete_distribution, Id=identifier, IfMatch=created['ETag'])
    failure('InvalidIfMatchVersion', api.update_distribution, Id=identifier, IfMatch='stale', DistributionConfig=config())
    current = api.get_distribution_config(Id=identifier)
    current['DistributionConfig']['Enabled'] = False
    updated = api.update_distribution(Id=identifier, IfMatch=current['ETag'], DistributionConfig=current['DistributionConfig'])
    assert updated['ETag'] != created['ETag']
    process.kill(); process.wait(timeout=10); emulator()
    assert api.get_distribution(Id=identifier)['Distribution'] == updated['Distribution']
    assert api.list_tags_for_resource(Resource=arn)['Tags']['Items'] == [{'Key': 'new', 'Value': 'tag'}]
    failure('InvalidIfMatchVersion', api.delete_distribution, Id=identifier, IfMatch=created['ETag'])
    api.delete_distribution(Id=identifier, IfMatch=updated['ETag'])
    failure('NoSuchDistribution', api.get_distribution, Id=identifier)
    failure('NoSuchResource', api.list_tags_for_resource, Resource=arn)


def test_distribution_pagination_aliases_and_failed_update(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    initial = config(); initial['Aliases'] = {'Quantity': 1, 'Items': ['app.example.test']}
    first = api.create_distribution(DistributionConfig=initial)
    failure('DistributionAlreadyExists', api.create_distribution, DistributionConfig=config())
    conflict = config('another'); conflict['Aliases'] = {'Quantity': 1, 'Items': ['APP.EXAMPLE.TEST']}
    failure('CNAMEAlreadyExists', api.create_distribution, DistributionConfig=conflict)
    ids = [first['Distribution']['Id']]
    for n in range(4): ids.append(api.create_distribution(DistributionConfig=config(str(n)))['Distribution']['Id'])
    rows = [d for page in api.get_paginator('list_distributions').paginate(PaginationConfig={'PageSize': '2'}) for d in page['DistributionList'].get('Items', [])]
    assert [r['Id'] for r in rows] == sorted(ids)
    failure('InvalidArgument', api.list_distributions, Marker='unknown')
    for modify in [lambda c: c['Origins'].update(Quantity=2),
                   lambda c: c['DefaultCacheBehavior'].update(TargetOriginId='missing'),
                   lambda c: c.update(CallerReference='changed')]:
        changed = copy.deepcopy(initial); modify(changed)
        with pytest.raises(ClientError): api.update_distribution(Id=ids[0], IfMatch=first['ETag'], DistributionConfig=changed)
        assert api.get_distribution(Id=ids[0])['Distribution'] == first['Distribution']
        assert api.get_distribution(Id=ids[0])['ETag'] == first['ETag']


def test_invalidations_idempotency_pagination_restart_and_delete(emulator):
    process, endpoint, _ = emulator(); api = client(endpoint)
    dist = api.create_distribution(DistributionConfig=config()); identifier = dist['Distribution']['Id']
    batch = {'CallerReference': 'deploy-1', 'Paths': {'Quantity': 2, 'Items': ['/index.html', '/assets/*']}}
    first = api.create_invalidation(DistributionId=identifier, InvalidationBatch=batch)['Invalidation']
    assert first['Status'] == 'Completed'
    assert api.create_invalidation(DistributionId=identifier, InvalidationBatch=batch)['Invalidation'] == first
    changed = copy.deepcopy(batch); changed['Paths']['Items'][0] = '/other'
    failure('InvalidationBatchAlreadyExists', api.create_invalidation, DistributionId=identifier, InvalidationBatch=changed)
    second = api.create_invalidation(DistributionId=identifier, InvalidationBatch={**batch, 'CallerReference': 'deploy-2'})['Invalidation']
    rows = [r for page in api.get_paginator('list_invalidations').paginate(DistributionId=identifier, PaginationConfig={'PageSize': '1'}) for r in page['InvalidationList']['Items']]
    assert {r['Id'] for r in rows} == {first['Id'], second['Id']}
    process.kill(); process.wait(timeout=10); emulator()
    assert api.get_invalidation(DistributionId=identifier, Id=first['Id'])['Invalidation'] == first
    cfg = api.get_distribution_config(Id=identifier); cfg['DistributionConfig']['Enabled'] = False
    update = api.update_distribution(Id=identifier, IfMatch=cfg['ETag'], DistributionConfig=cfg['DistributionConfig'])
    api.delete_distribution(Id=identifier, IfMatch=update['ETag'])
    failure('NoSuchDistribution', api.get_invalidation, DistributionId=identifier, Id=first['Id'])


def test_distribution_concurrent_writers_and_transaction_rollback(emulator):
    _, endpoint, database = emulator(); api = client(endpoint)
    original = api.create_distribution(DistributionConfig=config()); identifier = original['Distribution']['Id']
    def update(comment):
        try:
            return api.update_distribution(Id=identifier, IfMatch=original['ETag'], DistributionConfig={**config(), 'Comment': comment})['ETag']
        except ClientError as e:
            assert e.response['Error']['Code'] == 'InvalidIfMatchVersion'
            return None
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(update, ['first writer', 'second writer']))
    assert len([r for r in results if r]) == 1
    current = api.get_distribution(Id=identifier)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER cloudfront_fail BEFORE UPDATE ON cloudfront_distributions BEGIN SELECT RAISE(ABORT,'injected write failure'); END")
    with pytest.raises(ClientError): api.update_distribution(Id=identifier, IfMatch=current['ETag'], DistributionConfig={**config(), 'Comment': 'must roll back'})
    assert api.get_distribution(Id=identifier)['Distribution'] == current['Distribution']
    assert api.get_distribution(Id=identifier)['ETag'] == current['ETag']


def test_distribution_rejects_malformed_xml_without_writes(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    for body in ['<DistributionConfig><CallerReference>x</CallerReference><CallerReference>y</CallerReference></DistributionConfig>',
                 '<DistributionConfig><Origins><Quantity>1</Quantity><Items><Wrong/></Items></Origins></DistributionConfig>',
                 '<DistributionConfig>' + '<x>' * 40 + '</x>' * 40 + '</DistributionConfig>']:
        response = requests.post(endpoint + '/2020-05-31/distribution', data=body, timeout=10)
        assert response.status_code == 400 and '<Code>InvalidArgument</Code>' in response.text
    assert api.list_distributions()['DistributionList']['Quantity'] == 0


def cache_policy(api, name='cache'):
    return api.create_cache_policy(CachePolicyConfig={
        'Name': name, 'MinTTL': 0, 'DefaultTTL': 0, 'MaxTTL': 0,
        'ParametersInCacheKeyAndForwardedToOrigin': {
            'EnableAcceptEncodingGzip': False,
            'HeadersConfig': {'HeaderBehavior': 'whitelist', 'Headers': {'Quantity': 1, 'Items': ['X-Cache']}},
            'CookiesConfig': {'CookieBehavior': 'whitelist', 'Cookies': {'Quantity': 1, 'Items': ['cache']}},
            'QueryStringsConfig': {'QueryStringBehavior': 'whitelist', 'QueryStrings': {'Quantity': 1, 'Items': ['cache']}}}})


def test_policy_lifecycle_references_pagination_scope_and_restart(emulator):
    process, endpoint, _ = emulator(); api = client(endpoint)
    created = [cache_policy(api, 'cache-' + str(n)) for n in range(3)]
    policy = created[0]['CachePolicy']; identifier = policy['Id']
    rows = []; marker = ''
    while True:
        page = api.list_cache_policies(Type='custom', MaxItems='1', Marker=marker)['CachePolicyList']
        rows += page.get('Items', [])
        marker = page.get('NextMarker')
        if not marker: break
    assert {r['CachePolicy']['Id'] for r in rows} == {p['CachePolicy']['Id'] for p in created}
    failure('CachePolicyAlreadyExists', cache_policy, api=api, name='cache-0')
    failure('NoSuchCachePolicy', client(endpoint, key='222222222222').get_cache_policy, Id=identifier)
    c = config(); c['DefaultCacheBehavior']['CachePolicyId'] = identifier; c['DefaultCacheBehavior'].pop('ForwardedValues')
    dist = api.create_distribution(DistributionConfig=c)
    failure('CachePolicyInUse', api.delete_cache_policy, Id=identifier, IfMatch=created[0]['ETag'])
    current = api.get_cache_policy_config(Id=identifier)
    assert current['CachePolicyConfig'] == policy['CachePolicyConfig']
    current['CachePolicyConfig']['Comment'] = 'updated & persisted'
    updated = api.update_cache_policy(Id=identifier, IfMatch=current['ETag'], CachePolicyConfig=current['CachePolicyConfig'])
    failure('InvalidIfMatchVersion', api.delete_cache_policy, Id=identifier, IfMatch=current['ETag'])
    process.kill(); process.wait(timeout=10); emulator()
    assert api.get_cache_policy(Id=identifier)['CachePolicy'] == updated['CachePolicy']
    c['Enabled'] = False; c['DefaultCacheBehavior'].pop('CachePolicyId'); c['DefaultCacheBehavior']['ForwardedValues'] = config()['DefaultCacheBehavior']['ForwardedValues']
    revised = api.update_distribution(Id=dist['Distribution']['Id'], IfMatch=dist['ETag'], DistributionConfig=c)
    api.delete_distribution(Id=dist['Distribution']['Id'], IfMatch=revised['ETag'])
    api.delete_cache_policy(Id=identifier, IfMatch=updated['ETag'])
    failure('NoSuchCachePolicy', api.get_cache_policy, Id=identifier)


@pytest.fixture
def origin():
    import http.server
    import threading
    seen = []
    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'
        def do_GET(self):
            body = self.rfile.read(int(self.headers.get('Content-Length', 0)))
            seen.append((self.command, self.path, dict(self.headers), body))
            payload = b'origin\x00\xff' + self.path.encode() + body
            redirect = self.path.startswith('/redirect')
            self.send_response(302 if redirect else 206 if 'Range' in self.headers else 200)
            self.send_header('Content-Type', 'application/octet-stream')
            self.send_header('Content-Length', str(len(payload)))
            self.send_header('X-Origin', 'present')
            if self.path.startswith('/managed-origin-headers'):
                self.send_header('Access-Control-Allow-Origin','https://backend.test')
                self.send_header('X-Frame-Options','DENY')
                self.send_header('X-Content-Type-Options','backend')
            self.send_header('X-Remove', 'gone')
            self.send_header('Set-Cookie', 'one=1')
            self.send_header('Set-Cookie', 'two=2')
            self.send_header('Connection', 'X-Hop')
            self.send_header('X-Hop', 'must not escape')
            if redirect: self.send_header('Location', '/must-not-follow')
            self.end_headers()
            if self.command != 'HEAD': self.wfile.write(payload)
        do_HEAD = do_POST = do_PUT = do_PATCH = do_DELETE = do_OPTIONS = do_GET
        def log_message(self, *args): pass
    server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
    yield server.server_port, seen
    server.shutdown(); server.server_close(); thread.join(timeout=5)


def test_real_origin_binary_methods_raw_paths_headers_and_restart(emulator, origin):
    import http.client
    port, seen = origin
    process, endpoint, _ = emulator(); api = client(endpoint)
    c = config(port=port); c['DefaultRootObject'] = 'index.html'
    c['Aliases'] = {'Quantity': 1, 'Items': ['app.example.test']}
    c['DefaultCacheBehavior']['AllowedMethods'] = {'Quantity': 7, 'Items': ['GET', 'HEAD', 'OPTIONS', 'POST', 'PUT', 'PATCH', 'DELETE']}
    c['Origins']['Items'][0]['CustomHeaders'] = {'Quantity': 1, 'Items': [{'HeaderName': 'X-Override', 'HeaderValue': 'origin value'}]}
    created = api.create_distribution(DistributionConfig=c); doc = created['Distribution']
    base = endpoint + '/_cloudfront/' + doc['Id']
    assert requests.get(base + '/', timeout=10).content == b'origin\x00\xff/index.html'
    for path in ['/asset', '/health', '/2020-05-31/distribution']:
        assert requests.get(endpoint + path, headers={'Host': doc['DomainName']}, timeout=10).content.endswith(path.encode())
    response = requests.post(base + '/upload?x=1&x=two%2Fthree', data=b'\x00\xffpayload', headers={'Authorization': 'Bearer app-token', 'Cookie': 'a=1; b=2', 'X-Override': 'viewer', 'Content-Type': 'application/custom', 'Connection': 'X-Secret-Hop', 'X-Secret-Hop': 'secret'}, timeout=10)
    assert response.content == b'origin\x00\xff/upload?x=1&x=two%2Fthree\x00\xffpayload'
    method, path, headers, body = seen[-1]; headers = {k.lower(): v for k,v in headers.items()}
    assert method == 'POST' and headers['authorization'] == 'Bearer app-token'
    assert headers['cookie'] == 'a=1; b=2' and headers['x-override'] == 'origin value'
    assert headers['user-agent'] == 'Amazon CloudFront' and 'x-secret-hop' not in headers
    assert headers['content-type'] == 'application/custom' and body == b'\x00\xffpayload'
    assert 'X-Hop' not in response.headers and response.raw.headers.getlist('Set-Cookie') == ['one=1', 'two=2']
    # http.client preserves literal dot segments, unlike requests' URL normalization.
    conn = http.client.HTTPConnection(endpoint.removeprefix('http://'))
    conn.request('GET', '/a//b/../c%2Fd?raw=%2b', headers={'Host': 'app.example.test'})
    response = conn.getresponse(); assert response.status == 200 and response.read().endswith(b'/a//b/../c%2Fd?raw=%2b'); conn.close()
    redirect = requests.get(base + '/redirect', allow_redirects=False, timeout=10)
    assert redirect.status_code == 302 and redirect.headers['Location'] == '/must-not-follow'
    assert requests.get(base + '/range', headers={'Range': 'bytes=0-3'}, timeout=10).status_code == 206
    head = requests.head(base + '/head', timeout=10); assert head.status_code == 200 and head.content == b'' and int(head.headers['Content-Length']) > 0
    process.kill(); process.wait(timeout=10); emulator()
    assert requests.get(base + '/after', timeout=10).content.endswith(b'/after')


def test_policy_union_origin_routing_and_response_headers(emulator, origin):
    port, seen = origin
    _, endpoint, _ = emulator(); api = client(endpoint)
    cache = cache_policy(api)['CachePolicy']['Id']
    origin_policy = api.create_origin_request_policy(OriginRequestPolicyConfig={'Name': 'origin',
        'HeadersConfig': {'HeaderBehavior': 'whitelist', 'Headers': {'Quantity': 1, 'Items': ['X-Origin']}},
        'CookiesConfig': {'CookieBehavior': 'whitelist', 'Cookies': {'Quantity': 1, 'Items': ['origin']}},
        'QueryStringsConfig': {'QueryStringBehavior': 'whitelist', 'QueryStrings': {'Quantity': 1, 'Items': ['origin']}}})['OriginRequestPolicy']['Id']
    response_policy = api.create_response_headers_policy(ResponseHeadersPolicyConfig={'Name': 'response',
        'CustomHeadersConfig': {'Quantity': 2, 'Items': [{'Header': 'X-Policy', 'Value': 'applied', 'Override': True}, {'Header': 'X-Origin', 'Value': 'preserved', 'Override': False}]},
        'RemoveHeadersConfig': {'Quantity': 1, 'Items': [{'Header': 'X-Remove'}]},
        'SecurityHeadersConfig': {'ContentTypeOptions': {'Override': True}}})['ResponseHeadersPolicy']['Id']
    c = config(port=port); second = copy.deepcopy(c['Origins']['Items'][0]); second.update(Id='assets', OriginPath='/static')
    c['Origins'] = {'Quantity': 2, 'Items': [c['Origins']['Items'][0], second]}
    behavior = {'PathPattern': '/assets/*', 'TargetOriginId': 'assets', 'ViewerProtocolPolicy': 'allow-all', 'CachePolicyId': cache,
                'OriginRequestPolicyId': origin_policy, 'ResponseHeadersPolicyId': response_policy}
    c['CacheBehaviors'] = {'Quantity': 1, 'Items': [behavior]}
    dist = api.create_distribution(DistributionConfig=c)['Distribution']
    response = requests.get(endpoint + '/_cloudfront/' + dist['Id'] + '/assets/a?cache=one%2Ftwo&drop=secret&origin=2&cache=3', headers={'X-Cache': 'cache', 'X-Origin': 'origin', 'X-Drop': 'secret', 'Cookie': 'cache=1; drop=secret; origin=2'}, timeout=10)
    assert response.content.endswith(b'/static/assets/a?cache=one%2Ftwo&origin=2&cache=3')
    headers = {k.lower(): v for k,v in seen[-1][2].items()}
    assert headers['x-cache'] == 'cache' and headers['x-origin'] == 'origin' and 'x-drop' not in headers
    assert headers['cookie'] == 'cache=1; origin=2'
    assert response.headers['X-Policy'] == 'applied' and response.headers['X-Origin'] == 'present'
    assert 'X-Remove' not in response.headers and response.headers['X-Content-Type-Options'] == 'nosniff'
    failure('OriginRequestPolicyInUse', api.delete_origin_request_policy, Id=origin_policy, IfMatch=api.get_origin_request_policy(Id=origin_policy)['ETag'])
    failure('ResponseHeadersPolicyInUse', api.delete_response_headers_policy, Id=response_policy, IfMatch=api.get_response_headers_policy(Id=response_policy)['ETag'])


def test_viewer_restrictions_alias_precedence_and_origin_failure(emulator, origin):
    port, seen = origin
    _, endpoint, _ = emulator(); api = client(endpoint)
    wild = config('wild', port=port); wild['Aliases'] = {'Quantity': 1, 'Items': ['*.example.test']}; wild['DefaultRootObject'] = 'wild.html'
    exact = config('exact', port=port); exact['Aliases'] = {'Quantity': 1, 'Items': ['app.example.test']}; exact['DefaultRootObject'] = 'exact.html'
    api.create_distribution(DistributionConfig=wild)
    dist = api.create_distribution(DistributionConfig=exact)
    assert requests.get(endpoint + '/', headers={'Host': 'app.example.test'}, timeout=10).content.endswith(b'/exact.html')
    assert requests.get(endpoint + '/', headers={'Host': 'other.example.test'}, timeout=10).content.endswith(b'/wild.html')
    base = endpoint + '/_cloudfront/' + dist['Distribution']['Id']
    assert requests.post(base + '/', data=b'no', timeout=10).status_code == 403
    for policy, status in [('redirect-to-https', 301), ('https-only', 403)]:
        current = api.get_distribution_config(Id=dist['Distribution']['Id']); current['DistributionConfig']['DefaultCacheBehavior']['ViewerProtocolPolicy'] = policy
        api.update_distribution(Id=dist['Distribution']['Id'], IfMatch=current['ETag'], DistributionConfig=current['DistributionConfig'])
        response = requests.get(base + '/a?b=c', allow_redirects=False, timeout=10)
        assert response.status_code == status
    assert len(seen) == 2
    current = api.get_distribution_config(Id=dist['Distribution']['Id']); current['DistributionConfig']['Enabled'] = False
    api.update_distribution(Id=dist['Distribution']['Id'], IfMatch=current['ETag'], DistributionConfig=current['DistributionConfig'])
    assert requests.get(base + '/', timeout=10).status_code == 403
    failed = config('failed', port=1)
    failed = api.create_distribution(DistributionConfig=failed)['Distribution']['Id']
    assert requests.get(endpoint + '/_cloudfront/' + failed + '/', timeout=10).status_code == 502


def test_forwarding_encoding_and_rejected_header_changes(emulator, origin):
    port, seen = origin
    _, endpoint, _ = emulator(); api = client(endpoint)
    policy = cache_policy(api)
    settings = policy['CachePolicy']['CachePolicyConfig']
    settings['ParametersInCacheKeyAndForwardedToOrigin'].update(EnableAcceptEncodingGzip=True, EnableAcceptEncodingBrotli=True)
    api.update_cache_policy(Id=policy['CachePolicy']['Id'], IfMatch=policy['ETag'], CachePolicyConfig=settings)
    c = config(port=port); c['DefaultCacheBehavior']['CachePolicyId'] = policy['CachePolicy']['Id']
    dist = api.create_distribution(DistributionConfig=c)
    base = endpoint + '/_cloudfront/' + dist['Distribution']['Id']
    for offered, expected in [('deflate, gzip, br', 'br,gzip'), ('deflate', 'identity')]:
        assert requests.get(base + '/', headers={'Accept-Encoding': offered}, timeout=10).status_code == 200
        assert {k.lower():v for k,v in seen[-1][2].items()}['accept-encoding'] == expected
    bad = copy.deepcopy(c)
    bad['Origins']['Items'][0]['CustomHeaders'] = {'Quantity':1, 'Items':[{'HeaderName':'Transfer-Encoding','HeaderValue':'chunked'}]}
    failure('InvalidArgument', api.update_distribution, Id=dist['Distribution']['Id'], IfMatch=dist['ETag'], DistributionConfig=bad)
    assert api.get_distribution(Id=dist['Distribution']['Id'])['ETag'] == dist['ETag']
    signed = copy.deepcopy(c); signed['DefaultCacheBehavior']['TrustedKeyGroups'] = {'Enabled':True,'Quantity':1,'Items':['unimplemented-key-group']}
    failure('TrustedKeyGroupDoesNotExist', api.update_distribution, Id=dist['Distribution']['Id'], IfMatch=dist['ETag'], DistributionConfig=signed)
    signed['DefaultCacheBehavior'].pop('TrustedKeyGroups')
    signed['DefaultCacheBehavior']['TrustedSigners'] = {'Enabled': True, 'Quantity': 1, 'Items': ['self']}
    api.update_distribution(Id=dist['Distribution']['Id'], IfMatch=dist['ETag'], DistributionConfig=signed)
    count = len(seen)
    assert requests.get(base + '/', timeout=10).status_code == 403 and len(seen) == count


def test_native_launcher_publishes_cloudfront_and_preserves_ports(tmp_path, origin):
    import json
    import os
    import subprocess
    import time
    from pathlib import Path
    metadata = json.loads(subprocess.check_output(['cargo', 'metadata', '--no-deps', '--format-version', '1']))
    binary = os.environ.get('AWS_MOCK_BINARY', str(Path(metadata['target_directory']) / 'debug' / 'aws-mock'))
    port, _ = origin; previous = None; identifier = None
    for restart in [False, True]:
        log = (tmp_path / ('restart.log' if restart else 'start.log')).open('w')
        process = subprocess.Popen([binary, 'stack', '--data-dir', str(tmp_path / 'stack'), '--service', 'cloudfront=' + binary], stdout=log, stderr=log, env={**os.environ, 'AWS_MOCK_DOCKER':'/nonexistent/cloudfront-docker'})
        try:
            path = tmp_path / 'stack' / 'endpoints.json'
            deadline = time.monotonic() + 20
            while True:
                assert process.poll() is None
                if path.exists():
                    doc = json.loads(path.read_text())
                    if doc['pid'] == process.pid: break
                assert time.monotonic() < deadline
                time.sleep(.02)
            endpoint = doc['services']['cloudfront']; api = client(endpoint)
            assert requests.get(endpoint + '/health', timeout=5).json()['services'] == {'cloudfront':'running'}
            if restart: assert endpoint == previous
            else:
                previous = endpoint; identifier = api.create_distribution(DistributionConfig=config(port=port))['Distribution']['Id']
            assert requests.get(endpoint + '/_cloudfront/' + identifier + '/native', timeout=10).content.endswith(b'/native')
        finally:
            process.terminate(); process.wait(timeout=15); log.close()


def test_cloudfront_state_survives_service_removal(emulator):
    import os
    binary = os.environ.get('AWS_MOCK_S3_ONLY_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_S3_ONLY_BINARY to verify module removal')
    process, endpoint, database = emulator(); api = client(endpoint)
    created = api.create_distribution(DistributionConfig=config())
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='s3_buckets'").fetchall()
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator(executable=binary)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM cloudfront_distributions').fetchone()[0] == 1
    process.kill(); process.wait(timeout=10); emulator()
    assert api.get_distribution(Id=created['Distribution']['Id'])['Distribution'] == created['Distribution']


def test_cloudfront_does_not_capture_signed_s3_paths(emulator):
    import os
    binary = os.environ.get('AWS_MOCK_CLOUDFRONT_S3_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_CLOUDFRONT_S3_BINARY to verify mixed routing')
    _, endpoint, _ = emulator(executable=binary)
    api = client(endpoint); api.create_distribution(DistributionConfig=config())
    s3 = boto3.client('s3', endpoint_url=endpoint, region_name='us-east-1', aws_access_key_id='test', aws_secret_access_key='test', config=Config(signature_version='s3v4', s3={'addressing_style':'path'}, retries={'max_attempts':0}))
    for bucket, key in [('2020-05-31','distribution'), ('viewer-assets','_cloudfront/example/object')]:
        s3.create_bucket(Bucket=bucket)
        s3.put_object(Bucket=bucket, Key=key, Body=b'preserve-s3-routing')
        assert s3.get_object(Bucket=bucket, Key=key)['Body'].read() == b'preserve-s3-routing'
        presigned = s3.generate_presigned_url('get_object', Params={'Bucket':bucket,'Key':key})
        assert requests.get(presigned, timeout=10).content == b'preserve-s3-routing'
