"""Default viewer records through real requests and independently owned CloudWatch Logs."""
import concurrent.futures
import http.client
import json
import os
import sqlite3
import time
from urllib.parse import urlsplit

import pytest
import requests

from test_cloudfront import client, config
from test_cloudfront_failover import backend, request, update, configuration
from test_cloudfront_https import details, fetch
from test_discovered_logs import services, events, pending, until
from test_elbv2_websocket import backend as ws_backend, ws
from test_logs_cli import cli
from test_sns import client as aws


def records(logs, dist):
    return [json.loads(event['message']) for event in events(logs, '/aws/cloudfront/' + dist)]


def test_default_records_cli_privacy_and_response_status(services):
    _, log_endpoint, _ = services('logs'); logs = aws(log_endpoint, 'logs')
    _, endpoint, database = services('cloudfront'); api = client(endpoint)
    with backend('primary') as primary, backend('secondary') as secondary:
        cfg = configuration(primary[0], secondary[0]); primary[1]['*'] = {'status': 503}
        dist = api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
        secret = 'never-store-this-credential'
        status, headers, _ = request(endpoint, dist, '/raw%2Fpath?token=' + secret,
            headers={'Cookie': 'session=' + secret, 'Authorization': 'Bearer ' + secret,
                     'Referer': 'https://app/?token=' + secret, 'X-Forwarded-For': '203.0.113.55'}, body=secret)
        assert status == 200
        row = until(lambda: records(logs, dist))[0]
        assert row['eventType'] == 'viewer-response' and row['requestId'] == headers['x-amz-cf-id']
        assert row['distributionId'] == dist and row['status'] == 200 and row['method'] == 'GET'
        assert row['path'] == '/raw%2Fpath' and not row['pathTruncated']
        assert row['clientIp'] == '127.0.0.1' and row['scheme'] == 'http' and row['responseReadyMs'] >= 0
        assert secret not in json.dumps(row) and '203.0.113.55' not in json.dumps(row)
        assert 'bytesSent' not in row
        tail = cli(log_endpoint, 'logs', 'tail', '/aws/cloudfront/' + dist, '--since', '1h')
        assert headers['x-amz-cf-id'] in tail and secret not in tail
        update(api, dist, Enabled=False)
        assert request(endpoint, dist, '/disabled')[0] == 403
        assert until(lambda: [r for r in records(logs, dist) if r['path'] == '/disabled'])[0]['status'] == 403
        # Neither AWS API requests nor health checks are viewer traffic.
        api.list_distributions(); requests.get(endpoint + '/health', timeout=3)
        until(lambda: pending(database) == 0)
        assert len(records(logs, dist)) == 2
        with sqlite3.connect(database) as db:
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='logs_groups'").fetchone()


@pytest.mark.parametrize('region,logging_region', [('eu-west-1','us-east-1'), ('cn-north-1','cn-north-1'), ('us-gov-west-1','us-gov-west-1')])
def test_global_scope_and_destination_recreation(services, region, logging_region):
    _, log_endpoint, _ = services('logs'); logs = aws(log_endpoint, 'logs', account='111122223333', region=logging_region)
    _, endpoint, database = services('cloudfront'); api = client(endpoint, region=region, key='111122223333')
    if region != 'eu-west-1':
        api.meta.events.register('before-sign.cloudfront', lambda request, **kw: request.context.update(signing={'region': region}))
    with backend('origin') as (port, _, _, _):
        dist = api.create_distribution(DistributionConfig=config(port=port))['Distribution']['Id']
        assert request(endpoint, dist, '/scoped')[0] == 200
        assert len(until(lambda: records(logs, dist))) == 1
        assert not aws(log_endpoint,'logs').describe_log_groups()['logGroups']
        assert not aws(log_endpoint,'logs',account='111122223333',region='ap-south-1').describe_log_groups()['logGroups']
        until(lambda: pending(database) == 0)
        logs.delete_log_group(logGroupName='/aws/cloudfront/' + dist)
        assert request(endpoint, dist, '/recreated')[0] == 200
        assert until(lambda: records(logs, dist))[0]['path'] == '/recreated'


def test_outage_deletion_crash_and_capture_without_discovery(services):
    target, log_endpoint, _ = services('logs'); logs = aws(log_endpoint, 'logs')
    source, endpoint, database = services('cloudfront'); api = client(endpoint)
    with backend('origin') as (port, _, _, _):
        dist = api.create_distribution(DistributionConfig=config(port=port))['Distribution']['Id']
        target.kill(); target.wait(timeout=10)
        before = time.monotonic()
        assert request(endpoint, dist, '/outage')[0] == 200
        assert time.monotonic() - before < 2
        assert pending(database) == 1
        source.kill(); source.wait(timeout=10); source, _, _ = services('cloudfront', discovery=False)
        assert request(endpoint, dist, '/without-discovery')[0] == 200 and pending(database) == 2
        changed = update(api, dist, Enabled=False)
        api.delete_distribution(Id=dist, IfMatch=changed['ETag'])
        services('logs')
        time.sleep(.4); assert pending(database) == 2 and not records(logs, dist)
        source.kill(); source.wait(timeout=10); services('cloudfront')
        assert len(until(lambda: records(logs, dist))) == 1
        until(lambda: len(records(logs, dist)) == 2 and pending(database) == 0)
        assert [r['path'] for r in records(logs, dist)] == ['/outage', '/without-discovery']


def test_concurrent_capture_failed_ack_and_failed_storage(services):
    _, log_endpoint, _ = services('logs'); logs = aws(log_endpoint, 'logs')
    _, endpoint, database = services('cloudfront'); api = client(endpoint)
    with backend('origin') as (port, _, _, _):
        dist = api.create_distribution(DistributionConfig=config(port=port))['Distribution']['Id']
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            result = list(pool.map(lambda n: request(endpoint,dist,'/parallel/' + str(n)),range(24)))
        assert all(row[0] == 200 for row in result)
        until(lambda: len(records(logs, dist)) == 24 and pending(database) == 0)
        assert len({row['requestId'] for row in records(logs, dist)}) == 24
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER fail_ack BEFORE DELETE ON native_log_deliveries BEGIN SELECT RAISE(FAIL,'failed acknowledgement'); END")
        assert request(endpoint, dist, '/replayed')[0] == 200
        until(lambda: len([r for r in records(logs, dist) if r['path'] == '/replayed']) >= 2)
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_ack')
        until(lambda: pending(database) == 0)
        assert len({r['requestId'] for r in records(logs, dist) if r['path'] == '/replayed'}) == 1
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER fail_capture BEFORE INSERT ON native_log_deliveries BEGIN SELECT RAISE(FAIL,'failed capture'); END")
        assert request(endpoint, dist, '/storage-failure')[0] == 200
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_capture')
        assert not [r for r in records(logs, dist) if r['path'] == '/storage-failure']
        assert request(endpoint, dist, '/storage-restored')[0] == 200
        until(lambda: any(r['path'] == '/storage-restored' for r in records(logs,dist)))
        assert 'CloudFront viewer log capture failed' in database.with_name('server.log').read_text()


def test_https_websocket_rejections_and_bounded_paths(services):
    _, log_endpoint, _ = services('logs'); logs = aws(log_endpoint, 'logs')
    _, endpoint, database = services('cloudfront'); api = client(endpoint)
    with ws_backend('origin') as (port, _):
        dist = api.create_distribution(DistributionConfig=config(port=port))['Distribution']['Id']
        tls_port, root = details(endpoint)
        assert fetch(tls_port, dist.lower() + '.cloudfront.localhost', root, '/normal?secret=hidden')[0] == 200
        with ws(endpoint + '/_cloudfront/' + dist, '/socket?token=hidden') as connection:
            connection.recv(timeout=5); connection.send('hello'); assert connection.recv(timeout=5) == 'hello'
        assert request(endpoint,dist,'/bad-upgrade',headers={'Connection':'upgrade','Upgrade':'unsupported'})[0] == 400
        long_path = '/' + 'x' * 5000
        request(endpoint, dist, long_path)
        until(lambda: len(records(logs, dist)) == 4 and pending(database) == 0)
        found = {r['path']: r for r in records(logs, dist)}
        assert found['/normal']['scheme'] == 'https'
        assert found['/socket']['status'] == 101
        assert found['/bad-upgrade']['status'] == 400
        assert found[long_path[:4096]]['pathTruncated']
        assert 'hidden' not in json.dumps(found)


def test_stream_log_does_not_wait_for_or_claim_complete_body(services):
    _, log_endpoint, _ = services('logs'); logs = aws(log_endpoint, 'logs')
    _, endpoint, _ = services('cloudfront'); api = client(endpoint)
    with backend('origin') as (port, routes, _, _):
        cfg = config(port=port); cfg['Origins']['Items'][0]['CustomOriginConfig']['OriginReadTimeout'] = 1
        dist = api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
        routes['*'] = {'length': 50, 'chunks': [(0,b'first'),(2,b'last')]}
        parsed = urlsplit(endpoint); conn = http.client.HTTPConnection(parsed.hostname,parsed.port,timeout=5)
        conn.request('GET','/_cloudfront/' + dist + '/stream'); response = conn.getresponse()
        assert response.status == 200
        row = until(lambda: records(logs, dist),timeout=.9)[0]
        assert row['status'] == 200 and row['responseReadyMs'] < 1000
        assert not {'bytesSent','complete','durationMs'} & row.keys()
        with pytest.raises(http.client.IncompleteRead): response.read()
        conn.close()
        assert len(records(logs,dist)) == 1


def test_colocated_capture_is_atomic_and_remote_pending_keeps_ownership(emulator):
    binary = os.environ.get('AWS_MOCK_CLOUDFRONT_LOGS_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_CLOUDFRONT_LOGS_BINARY to a combined executable')
    source, endpoint, database = emulator(); api = client(endpoint)
    with backend('origin') as (port, _, _, _):
        dist = api.create_distribution(DistributionConfig=config(port=port))['Distribution']['Id']
        assert request(endpoint,dist,'/pending-remote')[0] == 200 and pending(database) == 1
        source.kill(); source.wait(timeout=10); emulator(executable=binary)
        logs = aws(endpoint,'logs')
        assert not records(logs,dist) and pending(database) == 1
        assert request(endpoint,dist,'/local')[0] == 200
        assert [r['path'] for r in records(logs,dist)] == ['/local'] and pending(database) == 1
        other = api.create_distribution(DistributionConfig=config(reference='other',port=port))['Distribution']['Id']
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER fail_logs BEFORE INSERT ON logs_events BEGIN SELECT RAISE(FAIL,'failed event'); END")
        assert request(endpoint,other,'/atomic-failure')[0] == 200
        assert not records(logs,other)
        assert all(g['logGroupName'] != '/aws/cloudfront/' + other for g in logs.describe_log_groups()['logGroups'])
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_logs')
        assert request(endpoint,other,'/restored')[0] == 200
        assert records(logs,other)[0]['path'] == '/restored'
