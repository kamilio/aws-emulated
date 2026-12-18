"""CloudFront ACCESS_LOGS deliveries from local viewer traffic to CloudWatch Logs."""
import json
import time
from datetime import datetime, timezone

from test_cloudfront import client, config
from test_cloudfront_failover import backend, request, update
from test_cloudfront_standard_logs import until
from test_logs_templates import client as aws


def destination(logs, name, output='json'):
    return logs.put_delivery_destination(
        name=name, outputFormat=output,
        deliveryDestinationConfiguration={
            'destinationResourceArn': 'arn:aws:logs:us-east-1:000000000000:log-group:' + name,
        },
    )['deliveryDestination']


def events(logs, group):
    return [event for page in logs.get_paginator('filter_log_events').paginate(logGroupName=group)
            for event in page['events']]


def test_selected_json_fields_timestamp_bytes_and_viewer_status(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint); logs = aws(endpoint, 'logs')
    logs.create_log_group(logGroupName='viewer-json')
    target = destination(logs, 'viewer-json')
    fields = ['date', 'time', 'cs-method', 'cs-uri-stem', 'cs-uri-query', 'sc-status',
              'sc-bytes', 'x-edge-request-id', 'cs(User-Agent)', 'time-taken']
    with backend('origin') as (port, routes, _, _):
        distribution = api.create_distribution(DistributionConfig=config(port=port))['Distribution']
        assert not distribution['DistributionConfig'].get('Logging', {}).get('Enabled', False)
        dist = distribution['Id']
        logs.put_delivery_source(name='viewer', resourceArn=distribution['ARN'], logType='ACCESS_LOGS')
        logs.create_delivery(deliverySourceName='viewer', deliveryDestinationArn=target['arn'], recordFields=fields)
        routes['/missing?key=value'] = {'status': 404, 'body': b'not found'}
        before = int(time.time() * 1000)
        status, headers, body = request(endpoint, dist, '/missing?key=value', headers={'User-Agent': 'local viewer'})
        after = int(time.time() * 1000)
        assert status == 404 and body == b'not found'
        event = until(lambda: events(logs, 'viewer-json'))[0]
        row = json.loads(event['message'])
        assert set(row) == set(fields) and all(isinstance(value, str) for value in row.values())
        assert row['cs-uri-stem'] == '/missing' and row['cs-uri-query'] == 'key=value'
        assert row['sc-status'] == '404' and row['sc-bytes'] == str(len(body))
        assert row['cs-method'] == 'GET' and row['cs(User-Agent)'] == 'local viewer'
        assert row['x-edge-request-id'] == headers['x-amz-cf-id'] and float(row['time-taken']) >= 0
        assert before <= event['timestamp'] <= after
        recorded = datetime.strptime(row['date'] + ' ' + row['time'], '%Y-%m-%d %H:%M:%S').replace(tzinfo=timezone.utc)
        assert int(recorded.timestamp()) == event['timestamp'] // 1000
        assert request(endpoint, dist, '/head', method='HEAD')[2] == b''
        update(api, dist, Enabled=False)
        assert request(endpoint, dist, '/disabled')[0] == 403
        until(lambda: len(events(logs, 'viewer-json')) == 3)
        rows = {row['cs-uri-stem']: row for row in map(json.loads, [e['message'] for e in events(logs, 'viewer-json')])}
        assert rows['/head']['cs-method'] == 'HEAD' and rows['/head']['sc-bytes'] == '0'
        assert rows['/disabled']['sc-status'] == '403'


def test_fanout_plain_delimiter_updates_and_delivery_deletion(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint); logs = aws(endpoint, 'logs')
    for group in ['json-copy', 'plain-copy']:
        logs.create_log_group(logGroupName=group)
    json_target = destination(logs, 'json-copy'); plain_target = destination(logs, 'plain-copy', 'plain')
    with backend('origin') as (port, _, _, _):
        distribution = api.create_distribution(DistributionConfig=config(port=port))['Distribution']; dist = distribution['Id']
        logs.put_delivery_source(name='viewer', resourceArn=distribution['ARN'], logType='ACCESS_LOGS')
        fields = ['cs-uri-stem', 'sc-status', 'sc-bytes']
        logs.create_delivery(deliverySourceName='viewer', deliveryDestinationArn=json_target['arn'], recordFields=fields)
        delivery = logs.create_delivery(deliverySourceName='viewer', deliveryDestinationArn=plain_target['arn'],
                                        recordFields=fields, fieldDelimiter='|')['delivery']
        _, _, body = request(endpoint, dist, '/first')
        until(lambda: events(logs, 'json-copy') and events(logs, 'plain-copy'))
        assert events(logs, 'plain-copy')[0]['message'].rstrip('\n') == '/first|200|' + str(len(body))
        assert json.loads(events(logs, 'json-copy')[0]['message']) == dict(zip(fields, ['/first', '200', str(len(body))]))
        logs.update_delivery_configuration(id=delivery['id'], recordFields=['sc-status', 'cs-uri-stem'], fieldDelimiter=',')
        request(endpoint, dist, '/updated')
        until(lambda: len(events(logs, 'json-copy')) == len(events(logs, 'plain-copy')) == 2)
        assert any(e['message'].rstrip('\n') == '200,/updated' for e in events(logs, 'plain-copy'))
        destination(logs, 'plain-copy', 'json')
        request(endpoint, dist, '/format')
        until(lambda: len(events(logs, 'json-copy')) == len(events(logs, 'plain-copy')) == 3)
        assert any(e['message'].startswith('{') and json.loads(e['message']) == {'sc-status': '200', 'cs-uri-stem': '/format'}
                   for e in events(logs, 'plain-copy'))
        logs.delete_delivery(id=delivery['id'])
        request(endpoint, dist, '/after-delete')
        until(lambda: len(events(logs, 'json-copy')) == 4)
        time.sleep(.3)
        assert len(events(logs, 'plain-copy')) == 3


def test_distribution_isolation_and_source_update(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint); logs = aws(endpoint, 'logs')
    logs.create_log_group(logGroupName='selected-distribution'); target = destination(logs, 'selected-distribution')
    with backend('origin') as (port, _, _, _):
        first = api.create_distribution(DistributionConfig=config(reference='first', port=port))['Distribution']
        second = api.create_distribution(DistributionConfig=config(reference='second', port=port))['Distribution']
        logs.put_delivery_source(name='selected', resourceArn=first['ARN'], logType='ACCESS_LOGS')
        logs.create_delivery(deliverySourceName='selected', deliveryDestinationArn=target['arn'], recordFields=['cs-uri-stem'])
        request(endpoint, second['Id'], '/unselected')
        request(endpoint, first['Id'], '/first-selected')
        until(lambda: events(logs, 'selected-distribution'))
        logs.put_delivery_source(name='selected', resourceArn=second['ARN'], logType='ACCESS_LOGS')
        request(endpoint, first['Id'], '/no-longer-selected')
        request(endpoint, second['Id'], '/second-selected')
        until(lambda: len(events(logs, 'selected-distribution')) >= 2)
        time.sleep(.3)
        assert {json.loads(e['message'])['cs-uri-stem'] for e in events(logs, 'selected-distribution')} == {
            '/first-selected', '/second-selected',
        }


def test_missing_group_retries_after_emulator_restart(emulator):
    process, endpoint, _ = emulator(); api = client(endpoint); logs = aws(endpoint, 'logs')
    target = destination(logs, 'created-later')
    with backend('origin') as (port, _, _, _):
        distribution = api.create_distribution(DistributionConfig=config(port=port))['Distribution']; dist = distribution['Id']
        logs.put_delivery_source(name='viewer', resourceArn=distribution['ARN'], logType='ACCESS_LOGS')
        delivery = logs.create_delivery(deliverySourceName='viewer', deliveryDestinationArn=target['arn'],
                                        recordFields=['cs-uri-stem', 'sc-status'])['delivery']
        start = time.monotonic()
        assert request(endpoint, dist, '/queued')[0] == 200
        assert time.monotonic() - start < 2
        time.sleep(1.2)
        assert logs.describe_log_groups(logGroupNamePrefix='created-later')['logGroups'] == []
        process.kill(); process.wait(timeout=10); emulator()
        assert logs.get_delivery(id=delivery['id'])['delivery']['recordFields'] == ['cs-uri-stem', 'sc-status']
        logs.create_log_group(logGroupName='created-later')
        until(lambda: events(logs, 'created-later'))
        assert [json.loads(e['message']) for e in events(logs, 'created-later')] == [{'cs-uri-stem': '/queued', 'sc-status': '200'}]
        assert request(endpoint, dist, '/after-restart')[0] == 200
        until(lambda: len(events(logs, 'created-later')) == 2)
        assert {json.loads(e['message'])['cs-uri-stem'] for e in events(logs, 'created-later')} == {'/queued', '/after-restart'}


def test_failed_destination_keeps_original_fields_while_other_group_advances(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    logs = aws(endpoint, 'logs')
    logs.create_log_group(logGroupName='healthy')
    with backend('origin') as (port, _, _, _):
        distribution = api.create_distribution(DistributionConfig=config(port=port))['Distribution']
        logs.put_delivery_source(name='viewer', resourceArn=distribution['ARN'], logType='ACCESS_LOGS')
        delayed = logs.create_delivery(deliverySourceName='viewer',
            deliveryDestinationArn=destination(logs, 'delayed')['arn'], recordFields=['cs-uri-stem'])['delivery']
        logs.create_delivery(deliverySourceName='viewer',
            deliveryDestinationArn=destination(logs, 'healthy')['arn'],
            recordFields=['cs-uri-stem', 'cache-behavior-path-pattern', 'timestamp(ms)'])
        assert request(endpoint, distribution['Id'], '/before')[0] == 200
        first = until(lambda: events(logs, 'healthy'))[0]
        assert json.loads(first['message']) == {
            'cs-uri-stem': '/before', 'timestamp(ms)': str(first['timestamp']), 'cache-behavior-path-pattern': '*'}
        logs.update_delivery_configuration(id=delayed['id'], recordFields=['cs-method'])
        assert request(endpoint, distribution['Id'], '/after')[0] == 200
        until(lambda: len(events(logs, 'healthy')) == 2)
        logs.create_log_group(logGroupName='delayed')
        until(lambda: len(events(logs, 'delayed')) == 2)
        assert [json.loads(event['message']) for event in events(logs, 'delayed')] == [
            {'cs-uri-stem': '/before'}, {'cs-method': 'GET'}]
        assert len(events(logs, 'healthy')) == 2


def test_legacy_and_v2_share_completed_response_and_retry_atomically(emulator):
    import sqlite3
    from test_cloudfront_standard_logs import files, logging, pending

    _, endpoint, database = emulator()
    api = client(endpoint)
    logs = aws(endpoint, 'logs')
    s3 = aws(endpoint, 's3')
    s3.create_bucket(Bucket='edge-logs', ObjectOwnership='ObjectWriter')
    logs.create_log_group(logGroupName='mirror')
    with backend('origin') as (port, _, _, _), sqlite3.connect(database) as db:
        cfg = config(port=port)
        cfg['Logging'] = logging()
        distribution = api.create_distribution(DistributionConfig=cfg)['Distribution']
        logs.put_delivery_source(name='viewer', resourceArn=distribution['ARN'], logType='ACCESS_LOGS')
        logs.create_delivery(deliverySourceName='viewer',
            deliveryDestinationArn=destination(logs, 'mirror')['arn'])
        db.execute("""CREATE TRIGGER fail_checkpoint BEFORE DELETE ON cloudfront_log_deliveries
                      WHEN json_extract(OLD.input,'$.Operation')='V2'
                      BEGIN SELECT RAISE(FAIL,'checkpoint'); END""")
        _, headers, body = request(endpoint, distribution['Id'], '/both')
        _, legacy = until(lambda: files(s3))[0]
        until(lambda: db.execute('SELECT max(attempts) FROM cloudfront_log_deliveries').fetchone()[0])
        assert not events(logs, 'mirror')
        db.execute('DROP TRIGGER fail_checkpoint')
        until(lambda: pending(database) == 0)
        event, = events(logs, 'mirror')
        row = json.loads(event['message'])
        assert len(row) == 35
        assert row['x-edge-request-id'] == legacy['x-edge-request-id'] == headers['x-amz-cf-id']
        assert row['sc-bytes'] == legacy['sc-bytes'] == str(len(body))
        assert len(files(s3)) == 1
