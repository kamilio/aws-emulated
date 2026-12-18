"""Conditional and range viewer requests served from the native edge cache."""

from test_cloudfront import client, config
from test_cloudfront_failover import backend, request


def test_warm_get_and_head_conditions(emulator):
    _, endpoint, _ = emulator()
    with backend('cache') as (port, routes, seen, _):
        cfg = config(port=port)
        cfg['DefaultCacheBehavior'].update(DefaultTTL=60, MaxTTL=120)
        dist = client(endpoint).create_distribution(DistributionConfig=cfg)['Distribution']['Id']
        modified = 'Wed, 21 Oct 2015 07:28:00 GMT'
        routes['/asset'] = {'body': b'0123456789', 'headers': {
            'ETag': '"version-one"', 'Last-Modified': modified}}
        assert request(endpoint, dist, '/asset')[2] == b'0123456789'
        routes['/asset']['body'] = b'changed'
        conditions = [
            ({'If-None-Match': '"version-one"'}, 304),
            ({'If-None-Match': 'W/"version-one"'}, 304),
            ({'If-None-Match': '"other", W/"version-one"'}, 304),
            ({'If-None-Match': '*'}, 304),
            ({'If-None-Match': '"other"'}, 200),
            ({'If-Modified-Since': modified}, 304),
            ({'If-Modified-Since': 'Wed, 21 Oct 2015 07:29:00 GMT'}, 304),
            ({'If-Modified-Since': 'Wed, 21 Oct 2015 07:27:00 GMT'}, 200),
            ({'If-Modified-Since': 'invalid'}, 200),
            ({'If-None-Match': '"other"', 'If-Modified-Since': modified}, 200),
            ({'If-None-Match': '"version-one"',
              'If-Modified-Since': 'Wed, 21 Oct 2015 07:27:00 GMT'}, 304),
        ]
        for method in ['GET', 'HEAD']:
            for conditions_headers, expected_status in conditions:
                status, headers, body = request(endpoint, dist, '/asset', method=method,
                                                headers=conditions_headers)
                headers = {k.lower(): v for k, v in headers.items()}
                assert status == expected_status, (method, conditions_headers)
                assert body == (b'0123456789' if method == 'GET' and status == 200 else b'')
                assert headers['etag'] == '"version-one"'
                assert headers['last-modified'] == modified
                assert headers['x-cache'] == 'Hit from cloudfront'
                assert len(seen) == 1
        assert request(endpoint, dist, '/asset')[2] == b'0123456789'
        assert len(seen) == 1


def test_warm_ranges_and_if_range(emulator):
    _, endpoint, _ = emulator()
    with backend('cache') as (port, routes, seen, _):
        cfg = config(port=port)
        cfg['DefaultCacheBehavior'].update(DefaultTTL=60, MaxTTL=120)
        dist = client(endpoint).create_distribution(DistributionConfig=cfg)['Distribution']['Id']
        modified = 'Wed, 21 Oct 2015 07:28:00 GMT'
        payload = b'0123456789'
        routes['/asset'] = {'body': payload, 'headers': {
            'ETag': '"version-one"', 'Last-Modified': modified}}
        assert request(endpoint, dist, '/asset')[2] == payload
        routes['/asset']['body'] = b'changed'
        cases = [
            ('bytes=2-4', None, 206, b'234', 'bytes 2-4/10'),
            ('bytes=-3', None, 206, b'789', 'bytes 7-9/10'),
            ('bytes=7-', None, 206, b'789', 'bytes 7-9/10'),
            ('bytes=8-99', None, 206, b'89', 'bytes 8-9/10'),
            ('bytes=0-9', None, 206, payload, 'bytes 0-9/10'),
            ('bytes=-99', None, 206, payload, 'bytes 0-9/10'),
            ('bytes=2-4', '"version-one"', 206, b'234', 'bytes 2-4/10'),
            ('bytes=2-4', modified, 206, b'234', 'bytes 2-4/10'),
            ('bytes=2-4', '"other"', 200, payload, None),
            ('bytes=2-4', 'W/"version-one"', 200, payload, None),
            ('bytes=2-4', 'Wed, 21 Oct 2015 07:27:00 GMT', 200, payload, None),
            ('bytes=2-4', 'invalid', 200, payload, None),
            ('bytes=oops', None, 200, payload, None),
            ('items=2-4', None, 200, payload, None),
            ('bytes=4-2', None, 200, payload, None),
            ('bytes=0-4,3-7', None, 200, payload, None),
            ('bytes=10-', None, 416, b'', 'bytes */10'),
            ('bytes=100-200', None, 416, b'', 'bytes */10'),
            ('bytes=-0', None, 416, b'', 'bytes */10'),
        ]
        for byte_range, validator, expected_status, expected_body, content_range in cases:
            viewer_headers = {'Range': byte_range}
            if validator is not None: viewer_headers['If-Range'] = validator
            status, headers, body = request(endpoint, dist, '/asset', headers=viewer_headers)
            headers = {k.lower(): v for k, v in headers.items()}
            assert status == expected_status, viewer_headers
            assert body == expected_body, viewer_headers
            assert headers.get('content-range') == content_range, viewer_headers
            assert int(headers['content-length']) == len(expected_body)
            assert headers['x-cache'] == 'Hit from cloudfront'
            assert len(seen) == 1
        assert request(endpoint, dist, '/asset')[2] == payload
        assert len(seen) == 1


def test_conditions_precede_cached_ranges(emulator):
    _, endpoint, _ = emulator()
    with backend('cache') as (port, routes, seen, _):
        cfg = config(port=port)
        cfg['DefaultCacheBehavior'].update(DefaultTTL=60, MaxTTL=120)
        dist = client(endpoint).create_distribution(DistributionConfig=cfg)['Distribution']['Id']
        modified = 'Wed, 21 Oct 2015 07:28:00 GMT'
        routes['/asset'] = {'body': b'0123456789', 'headers': {
            'ETag': '"version-one"', 'Last-Modified': modified}}
        assert request(endpoint, dist, '/asset')[2] == b'0123456789'
        for byte_range in ['bytes=2-4', 'bytes=100-200']:
            for condition in [{'If-None-Match': 'W/"version-one"'},
                              {'If-Modified-Since': modified}]:
                status, headers, body = request(endpoint, dist, '/asset',
                                                headers={'Range': byte_range, **condition})
                headers = {k.lower(): v for k, v in headers.items()}
                assert status == 304 and body == b''
                assert 'content-range' not in headers
                assert headers['x-cache'] == 'Hit from cloudfront'
                assert len(seen) == 1
        status, headers, body = request(endpoint, dist, '/asset', headers={
            'Range': 'bytes=2-4', 'If-None-Match': '"other"', 'If-Modified-Since': modified})
        assert status == 206 and body == b'234'
        assert len(seen) == 1


def test_cold_ranges_forward_without_populating_full_cache(emulator):
    _, endpoint, _ = emulator()
    with backend('cache') as (port, routes, seen, _):
        cfg = config(port=port)
        cfg['DefaultCacheBehavior'].update(DefaultTTL=60, MaxTTL=120)
        dist = client(endpoint).create_distribution(DistributionConfig=cfg)['Distribution']['Id']
        for index, origin_status in enumerate([206, 200]):
            path = '/asset-' + str(origin_status)
            routes[path] = {'status': origin_status, 'body': b'234',
                            'headers': {'ETag': '"version-one"'}}
            if origin_status == 206:
                routes[path]['headers']['Content-Range'] = 'bytes 2-4/10'
            status, _, body = request(endpoint, dist, path, headers={
                'Range': 'bytes=2-4', 'If-Range': '"version-one"'})
            assert status == origin_status and body == b'234'
            assert len(seen) == index * 2 + 1
            assert seen[-1][2]['range'] == 'bytes=2-4'
            assert seen[-1][2]['if-range'] == '"version-one"'
            routes[path] = {'body': b'0123456789'}
            assert request(endpoint, dist, path)[2] == b'0123456789'
            assert len(seen) == index * 2 + 2
            routes[path]['body'] = b'changed'
            assert request(endpoint, dist, path)[2] == b'0123456789'
            assert len(seen) == index * 2 + 2


def test_partial_cache_requires_matching_interval_and_invalidation(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    with backend('cache') as (port, routes, seen, _):
        dist = api.create_distribution(DistributionConfig=config(port=port))['Distribution']['Id']
        for i, spec in enumerate(['bytes=7-9', 'bytes=-3', 'bytes=7-', 'bytes=7-99']):
            path = f'/part-{i}'
            def fetch():
                return request(endpoint, dist, path, headers={'Range': spec})
            for bad in ['bytes 6-8/10', 'bytes 7-8/10', 'bytes 7-9/9', 'invalid']:
                routes[path] = {'status': 206, 'body': b'bad', 'headers': {'Content-Range': bad}}
                assert fetch()[2] == b'bad'
            routes[path] = {'status': 206, 'body': b'789', 'headers': {'Content-Range': 'bytes 7-9/10'}}
            assert fetch()[2] == b'789'
            routes[path]['body'] = b'new'
            status, headers, body = fetch()
            assert status == 206 and body == b'789'
            assert {k.lower(): v for k, v in headers.items()}['x-cache'] == 'Hit from cloudfront'
            assert len(seen) == i * 7 + 5
            api.create_invalidation(DistributionId=dist, InvalidationBatch={
                'CallerReference': path, 'Paths': {'Quantity': 1, 'Items': [path]}})
            assert fetch()[2] == b'new'
            routes[path] = {'body': b'0123456new'}
            assert request(endpoint, dist, path)[2] == b'0123456new'
            assert len(seen) == (i + 1) * 7


def test_multipart_from_cached_object(emulator):
    _, endpoint, _ = emulator()
    with backend('cache') as (port, routes, seen, _):
        dist = client(endpoint).create_distribution(DistributionConfig=config(port=port))['Distribution']['Id']
        routes['/asset'] = {'body': b'0123456789'}
        assert request(endpoint, dist, '/asset')[0] == 200
        status, headers, body = request(endpoint, dist, '/asset', headers={'Range': 'bytes=0-1, 6-8'})
        headers = {k.lower(): v for k, v in headers.items()}
        assert status == 206 and len(seen) == 1
        assert 'content-range' not in headers and int(headers['content-length']) == len(body)
        kind, boundary = headers['content-type'].split('; boundary=')
        assert kind == 'multipart/byteranges'
        assert body.split(b'--' + boundary.encode()) == [
            b'', b'\r\nContent-Type: text/plain\r\nContent-Range: bytes 0-1/10\r\n\r\n01\r\n',
            b'\r\nContent-Type: text/plain\r\nContent-Range: bytes 6-8/10\r\n\r\n678\r\n', b'--\r\n']


def test_cold_conditional_forwards_validators_without_caching_304(emulator):
    _, endpoint, _ = emulator()
    with backend('cache') as (port, routes, seen, _):
        dist = client(endpoint).create_distribution(DistributionConfig=config(port=port))['Distribution']['Id']
        routes['/asset'] = {'status': 304, 'body': b''}
        validators = {'If-None-Match': '"prior"', 'If-Modified-Since': 'Wed, 21 Oct 2015 07:28:00 GMT'}
        assert request(endpoint, dist, '/asset', headers=validators)[0] == 304
        for name, value in validators.items():
            assert seen[0][2][name.lower()] == value
        routes['/asset'] = {'body': b'fresh', 'headers': {'ETag': '"new,tag"'}}
        assert request(endpoint, dist, '/asset')[2] == b'fresh'
        assert request(endpoint, dist, '/asset', headers={'If-None-Match': '"old", W/"new,tag"'})[0] == 304
        assert len(seen) == 2
