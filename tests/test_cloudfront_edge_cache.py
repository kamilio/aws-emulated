"""Native viewer cache behavior, checked against actual origin request counts."""
import http.client
import time

import pytest

from test_cloudfront import client, config
from test_cloudfront_failover import backend, request


def test_hits_age_and_expiry(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    with backend('cache') as (port, routes, seen, _):
        cfg = config(port=port)
        cfg['DefaultCacheBehavior'].update(DefaultTTL=3, MaxTTL=60)
        routes['/asset'] = {'body': b'first', 'headers': {'Cache-Control': 'max-age=3'}}
        dist = api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
        status, headers, body = request(endpoint, dist, '/asset')
        assert status == 200 and body == b'first' and len(seen) == 1
        assert {k.lower(): v for k, v in headers.items()}['x-cache'] == 'Miss from cloudfront'
        routes['/asset']['body'] = b'next'
        time.sleep(1.1)
        status, headers, body = request(endpoint, dist, '/asset')
        headers = {k.lower(): v for k, v in headers.items()}
        assert status == 200 and body == b'first' and len(seen) == 1
        assert headers['x-cache'] == 'Hit from cloudfront' and int(headers['age']) >= 1
        time.sleep(2.1)
        assert request(endpoint, dist, '/asset')[2] == b'next' and len(seen) == 2
        assert request(endpoint, dist, '/asset')[2] == b'next' and len(seen) == 2


@pytest.mark.parametrize('directive', ['private, max-age=60', 'no-store, max-age=60', 'no-cache, max-age=60'])
@pytest.mark.parametrize('minimum', [0, 60])
def test_private_directives_and_minimum_ttl(emulator, directive, minimum):
    _, endpoint, _ = emulator(); api = client(endpoint)
    with backend('cache') as (port, routes, seen, _):
        cfg = config(port=port)
        cfg['DefaultCacheBehavior'].update(MinTTL=minimum, DefaultTTL=60, MaxTTL=120)
        routes['/asset'] = {'body': b'first', 'headers': {'Cache-Control': directive}}
        dist = api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
        assert request(endpoint, dist, '/asset')[2] == b'first'
        routes['/asset']['body'] = b'next'
        assert request(endpoint, dist, '/asset')[2] == (b'first' if minimum else b'next')
        assert len(seen) == (1 if minimum else 2)


@pytest.mark.parametrize('dimension', ['query', 'cookie', 'header'])
def test_legacy_selected_cache_key_dimensions(emulator, dimension):
    _, endpoint, _ = emulator(); api = client(endpoint)
    with backend('cache') as (port, routes, seen, _):
        cfg = config(port=port)
        behavior = cfg['DefaultCacheBehavior']; behavior.update(DefaultTTL=60, MaxTTL=120)
        forwarded = {'QueryString': False, 'Cookies': {'Forward': 'none'}, 'Headers': {'Quantity': 0}}
        behavior['ForwardedValues'] = forwarded
        if dimension == 'query':
            forwarded.update(QueryString=True, QueryStringCacheKeys={'Quantity': 1, 'Items': ['selected']})
        elif dimension == 'cookie':
            forwarded['Cookies'] = {'Forward': 'whitelist', 'WhitelistedNames': {'Quantity': 1, 'Items': ['selected']}}
        else:
            forwarded['Headers'] = {'Quantity': 1, 'Items': ['X-Selected']}
        dist = api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
        routes['*'] = {'body': b'first'}
        for selected, ignored, expected, hits in [('one', 'a', b'first', 1), ('one', 'b', b'first', 1), ('two', 'b', b'next', 2), ('one', 'c', b'first', 2)]:
            path = '/asset'; headers = {}
            if dimension == 'query': path += '?selected=' + selected + '&ignored=' + ignored
            elif dimension == 'cookie': headers['Cookie'] = 'selected=' + selected + '; ignored=' + ignored
            else: headers = {'X-Selected': selected, 'X-Ignored': ignored}
            assert request(endpoint, dist, path, headers=headers)[2] == expected
            assert len(seen) == hits
            routes['*']['body'] = b'next'


def test_exact_wildcard_invalidation_and_idempotent_replay(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    with backend('cache') as (port, routes, seen, _):
        cfg = config(port=port); cfg['DefaultCacheBehavior'].update(DefaultTTL=60, MaxTTL=120)
        dist = api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
        routes['*'] = {'body': b'old'}
        paths = ['/assets/a', '/assets/ab', '/outside']
        for path in paths: assert request(endpoint, dist, path)[2] == b'old'
        assert len(seen) == 3
        routes['*']['body'] = b'new'
        exact = {'CallerReference': 'exact', 'Paths': {'Quantity': 1, 'Items': ['/assets/a']}}
        first = api.create_invalidation(DistributionId=dist, InvalidationBatch=exact)['Invalidation']
        assert request(endpoint, dist, paths[0])[2] == b'new'
        for path in paths[1:]: assert request(endpoint, dist, path)[2] == b'old'
        assert len(seen) == 4
        routes['*']['body'] = b'latest'
        replay = api.create_invalidation(DistributionId=dist, InvalidationBatch=exact)['Invalidation']
        assert replay['Id'] == first['Id']
        assert request(endpoint, dist, paths[0])[2] == b'new' and len(seen) == 4
        wildcard = {'CallerReference': 'wildcard', 'Paths': {'Quantity': 1, 'Items': ['/assets/*']}}
        api.create_invalidation(DistributionId=dist, InvalidationBatch=wildcard)
        for path in paths[:2]: assert request(endpoint, dist, path)[2] == b'latest'
        assert request(endpoint, dist, paths[2])[2] == b'old' and len(seen) == 6


def test_managed_disabled_policy_bypasses_cache(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    with backend('cache') as (port, routes, seen, _):
        cfg = config(port=port)
        behavior = cfg['DefaultCacheBehavior']
        del behavior['ForwardedValues']; del behavior['MinTTL']
        behavior['CachePolicyId'] = '4135ea2d-6df8-44a3-9df3-4b5a84be39ad'
        routes['*'] = {'body': b'first', 'headers': {'Cache-Control': 'public, max-age=3600'}}
        dist = api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
        assert request(endpoint, dist, '/asset')[2] == b'first'
        routes['*']['body'] = b'next'
        assert request(endpoint, dist, '/asset')[2] == b'next' and len(seen) == 2


def test_parallel_fill_and_head_reuse(emulator):
    from concurrent.futures import ThreadPoolExecutor

    _, endpoint, _ = emulator()
    with backend('cache') as (port, routes, seen, _):
        dist = client(endpoint).create_distribution(DistributionConfig=config(port=port))['Distribution']['Id']
        routes['/asset'] = {'delay': .2, 'body': b'shared'}
        with ThreadPoolExecutor(max_workers=12) as pool:
            responses = list(pool.map(lambda _: request(endpoint, dist, '/asset'), range(12)))
        assert len(seen) == 1
        assert all(status == 200 and body == b'shared' for status, _, body in responses)
        headers = [{k.lower(): v for k, v in h.items()} for _, h, _ in responses]
        assert sum(h['x-cache'] == 'Miss from cloudfront' for h in headers) == 1
        assert len({h['x-amz-cf-id'] for h in headers}) == 12
        status, headers, body = request(endpoint, dist, '/asset', method='HEAD')
        assert status == 200 and body == b'' and len(seen) == 1
        assert {k.lower(): v for k, v in headers.items()}['content-length'] == '6'


def test_invalidation_while_origin_streams(emulator):
    import requests

    _, endpoint, _ = emulator()
    api = client(endpoint)
    with backend('cache') as (port, routes, seen, _):
        dist = api.create_distribution(DistributionConfig=config(port=port))['Distribution']['Id']
        routes['/asset'] = {'chunks': [(0, b'first'), (1, b'second')]}
        with requests.get(f'{endpoint}/_cloudfront/{dist}/asset', stream=True, timeout=5) as result:
            assert result.raw.read(5) == b'first'
            api.create_invalidation(DistributionId=dist, InvalidationBatch={
                'CallerReference': 'in-flight', 'Paths': {'Quantity': 1, 'Items': ['/asset']}})
            assert result.raw.read() == b'second'
        routes['/asset'] = {'body': b'fresh'}
        assert request(endpoint, dist, '/asset')[2] == b'fresh'
        assert request(endpoint, dist, '/asset')[2] == b'fresh'
        assert len(seen) == 2


def test_s_maxage_expires_and_origin_age(emulator):
    _, endpoint, _ = emulator()
    with backend('cache') as (port, routes, seen, _):
        cfg = config(port=port)
        cfg['DefaultCacheBehavior'].update(DefaultTTL=0, MaxTTL=120)
        dist = client(endpoint).create_distribution(DistributionConfig=cfg)['Distribution']['Id']
        routes['/shared'] = {'headers': {'Cache-Control': 'max-age=0, s-maxage=90', 'Age': '42'}}
        routes['/expires'] = {'headers': {'Expires': 'Wed, 21 Oct 2099 07:28:00 GMT'}}
        routes['/old'] = {'headers': {'Cache-Control': 's-maxage=30', 'Age': '31'}}
        for path in ['/shared', '/expires', '/old']:
            request(endpoint, dist, path)
            _, headers, _ = request(endpoint, dist, path)
            headers = {k.lower(): v for k, v in headers.items()}
            assert headers['x-cache'] == ('Miss from cloudfront' if path == '/old' else 'Hit from cloudfront')
            if path == '/shared':
                assert int(headers['age']) >= 42
        assert len(seen) == 4


def test_oversized_and_incomplete_streams_are_never_reused(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    with backend('cache') as (port, routes, seen, _):
        cfg = config(port=port)
        cfg['DefaultCacheBehavior'].update(DefaultTTL=60, MaxTTL=120)
        dist = api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
        large = b'x' * (4 * 1024 * 1024 + 1)
        routes['/large'] = {'body': large}
        assert request(endpoint, dist, '/large')[2] == large
        routes['/short'] = {'chunks': [(0, b'partial'), (.1, b'end')],
                            'length': 100, 'headers': {'Connection': 'close'}}
        with pytest.raises(http.client.IncompleteRead):
            request(endpoint, dist, '/short')
        for path in ('/large', '/short'):
            routes[path] = {'body': b'fresh'}
            assert request(endpoint, dist, path)[2] == b'fresh'
            assert request(endpoint, dist, path)[2] == b'fresh'
        assert len(seen) == 4


def test_origin_date_counts_toward_age_without_age_header(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    with backend('origin') as (port, routes, seen, _):
        dist = api.create_distribution(DistributionConfig=config(port=port))['Distribution']['Id']
        for path, directive in [('/expires', {'Expires': 'Wed, 21 Oct 2015 07:30:00 GMT'}),
                                ('/max-age', {'Cache-Control': 'max-age=60'})]:
            routes[path] = {'headers': {'Date': 'Wed, 21 Oct 2015 07:00:00 GMT', **directive}}
            assert request(endpoint, dist, path)[0] == 200
            routes[path] = {'body': b'new'}
            assert request(endpoint, dist, path)[2] == b'new'
        assert len(seen) == 4


@pytest.mark.parametrize('cached', [False, True])
def test_options_cached_separately_only_when_enabled(emulator, cached):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    with backend('origin') as (port, routes, seen, _):
        cfg = config(port=port)
        methods = ['GET', 'HEAD', 'OPTIONS']
        allowed = {'Quantity': 3, 'Items': methods,
                   'CachedMethods': {'Quantity': 3 if cached else 2,
                                     'Items': methods if cached else methods[:2]}}
        cfg['DefaultCacheBehavior'].update(AllowedMethods=allowed, DefaultTTL=60, MaxTTL=120)
        dist = api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
        routes['/asset'] = {'body': b'get'}
        assert request(endpoint, dist, '/asset')[2] == b'get'
        routes['/asset'] = {'body': b'options'}
        assert request(endpoint, dist, '/asset', method='OPTIONS')[2] == b'options'
        routes['/asset'] = {'body': b'changed'}
        assert request(endpoint, dist, '/asset', method='OPTIONS')[2] == (b'options' if cached else b'changed')
        assert request(endpoint, dist, '/asset')[2] == b'get'
        assert len(seen) == (2 if cached else 3)
