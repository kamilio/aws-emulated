import sqlite3
import time
import base64
import json
import queue as queues
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

import pytest
from botocore.exceptions import ClientError
from test_discovered_logs import services
from test_eventbridge import client, event, pending, rule
from test_sns import client as service, messages, queue


@pytest.fixture
def receiver():
    requests = queues.Queue()
    responses = queues.Queue()

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers.get('Content-Length', 0)))
            requests.put((self.path, dict(self.headers), body))
            try:
                status = responses.get_nowait()
            except queues.Empty:
                status = 200
            status, delay = status if isinstance(status, tuple) else (status, None)
            self.send_response(status)
            if delay is not None:
                self.send_header('Retry-After', str(delay))
            self.send_header('Content-Length', '0')
            self.end_headers()

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f'http://127.0.0.1:{server.server_port}', requests, responses
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def connection(api, name='connection', **parameters):
    return api.create_connection(Name=name, AuthorizationType='API_KEY', AuthParameters={
        'ApiKeyAuthParameters': {'ApiKeyName': 'X-Api-Key', 'ApiKeyValue': 'dummy-key'},
        **parameters,
    })['ConnectionArn']


def destination(api, connection_arn, endpoint, name='destination'):
    return api.create_api_destination(Name=name, ConnectionArn=connection_arn,
        InvocationEndpoint=endpoint, HttpMethod='POST', InvocationRateLimitPerSecond=100)['ApiDestinationArn']


def target(api, arn, **parameters):
    result = api.put_targets(Rule='orders', Targets=[{
        'Id': 'http', 'Arn': arn,
        'RoleArn': 'arn:aws:iam::000000000000:role/eventbridge-invoke', **parameters,
    }])
    assert result['FailedEntryCount'] == 0, result


def test_connections_destinations_crud_pagination_scope_and_restart(emulator, receiver):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    url, _, _ = receiver
    arns = {name: connection(api, name) for name in ['conn-a', 'conn-b', 'conn-c']}
    destinations = {name: destination(api, arns['conn-a'], url, name) for name in ['dest-a', 'dest-b', 'dest-c']}
    with pytest.raises(ClientError, match='ResourceAlreadyExistsException'):
        connection(api, 'conn-a')
    with pytest.raises(ClientError, match='ResourceAlreadyExistsException'):
        destination(api, arns['conn-a'], url, 'dest-a')
    def paginate(method, **filters):
        pages = [method(Limit=1, **filters)]
        while 'NextToken' in pages[-1]:
            assert len(pages) < 3
            pages.append(method(Limit=1, NextToken=pages[-1]['NextToken'], **filters))
        assert len(pages) == 3
        return pages

    pages = paginate(api.list_connections, NamePrefix='conn-')
    assert [item['Name'] for page in pages for item in page['Connections']] == ['conn-a', 'conn-b', 'conn-c']
    dest_pages = paginate(api.list_api_destinations, ConnectionArn=arns['conn-a'])
    assert [item['Name'] for page in dest_pages for item in page['ApiDestinations']] == ['dest-a', 'dest-b', 'dest-c']
    assert api.list_api_destinations(ConnectionArn=arns['conn-b'])['ApiDestinations'] == []
    assert [item['Name'] for item in api.list_api_destinations(NamePrefix='dest-b')['ApiDestinations']] == ['dest-b']
    api.update_connection(Name='conn-a', Description='updated', AuthorizationType='BASIC',
        AuthParameters={'BasicAuthParameters': {'Username': 'dummy-user', 'Password': 'dummy-password'}})
    api.update_api_destination(Name='dest-a', Description='updated', InvocationEndpoint=url+'/updated', InvocationRateLimitPerSecond=7)
    process.kill()
    process.wait(timeout=10)
    emulator()
    described = api.describe_connection(Name='conn-a')
    assert described['ConnectionArn'] == arns['conn-a']
    assert described['Description'] == 'updated'
    assert described['AuthorizationType'] == 'BASIC'
    assert described['ConnectionState'] == 'AUTHORIZED'
    assert described['AuthParameters']['BasicAuthParameters']['Username'] == 'dummy-user'
    assert 'dummy-password' not in json.dumps(described, default=str)
    described = api.describe_api_destination(Name='dest-a')
    assert described['ApiDestinationArn'] == destinations['dest-a']
    assert described['InvocationEndpoint'] == url+'/updated'
    assert described['InvocationRateLimitPerSecond'] == 7
    assert described['Description'] == 'updated'
    for other in [client(endpoint, account='123456789012'), client(endpoint, region='eu-west-1')]:
        assert other.list_connections()['Connections'] == []
        assert other.list_api_destinations()['ApiDestinations'] == []
        with pytest.raises(ClientError):
            other.describe_connection(Name='conn-a')
        with pytest.raises(ClientError):
            other.describe_api_destination(Name='dest-a')
        with pytest.raises(ClientError):
            other.list_connections(NextToken=pages[0]['NextToken'])
    for name in destinations:
        api.delete_api_destination(Name=name)
        with pytest.raises(ClientError, match='ResourceNotFoundException'):
            api.describe_api_destination(Name=name)
    for name in arns:
        api.delete_connection(Name=name)
        with pytest.raises(ClientError, match='ResourceNotFoundException'):
            api.describe_connection(Name=name)


def test_api_key_delivery_path_headers_query_precedence_and_input_path(emulator, receiver):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    url, requests, _ = receiver
    conn = connection(api, InvocationHttpParameters={
        'HeaderParameters': [{'Key': 'X-Shared', 'Value': 'connection', 'IsValueSecret': False}],
        'QueryStringParameters': [{'Key': 'shared', 'Value': 'connection', 'IsValueSecret': False}],
    })
    arn = destination(api, conn, url+'/orders/*')
    rule(api)
    target(api, arn, InputPath='$.detail', HttpParameters={
        'PathParameterValues': ['$.detail.order'],
        'HeaderParameters': {'X-Shared': 'target', 'X-Target': 'present'},
        'QueryStringParameters': {'shared': 'target', 'target': 'a b'},
    })
    event(api, detail={'order': 42, 'message': 'quoted " value'})
    path, headers, body = requests.get(timeout=5)
    headers = {key.lower(): value for key, value in headers.items()}
    assert urlsplit(path).path == '/orders/42'
    assert parse_qs(urlsplit(path).query) == {'shared': ['connection'], 'target': ['a b']}
    assert headers['x-api-key'] == 'dummy-key'
    assert headers['x-shared'] == 'connection'
    assert headers['x-target'] == 'present'
    assert json.loads(body) == {'order': 42, 'message': 'quoted " value'}


def test_basic_delivery_deauthorize_and_reactivate(emulator, receiver):
    _, endpoint, _ = emulator()
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, requests, _ = receiver
    auth = {'BasicAuthParameters': {'Username': 'dummy-user', 'Password': 'dummy-password'}}
    conn = api.create_connection(Name='basic', AuthorizationType='BASIC', AuthParameters=auth)['ConnectionArn']
    arn = destination(api, conn, url)
    rule(api)
    dlq_url, dlq_arn = queue(sqs, 'deauthorized')
    target(api, arn, RetryPolicy={'MaximumRetryAttempts': 0}, DeadLetterConfig={'Arn': dlq_arn})
    event(api)
    _, headers, _ = requests.get(timeout=5)
    headers = {key.lower(): value for key, value in headers.items()}
    assert headers['authorization'] == 'Basic '+base64.b64encode(b'dummy-user:dummy-password').decode()
    api.deauthorize_connection(Name='basic')
    assert api.describe_connection(Name='basic')['ConnectionState'] == 'DEAUTHORIZED'
    eid = event(api)
    received = messages(sqs, dlq_url, wait=5)
    assert len(received) == 1 and json.loads(received[0]['Body'])['id'] == eid
    assert requests.empty()
    api.update_connection(Name='basic', AuthorizationType='BASIC', AuthParameters=auth)
    assert api.describe_connection(Name='basic')['ConnectionState'] == 'AUTHORIZED'
    event(api, detail={'reactivated': True})
    assert json.loads(requests.get(timeout=5)[2])['detail'] == {'reactivated': True}


@pytest.mark.parametrize('status', [401, 407, 409, 429, 500])
def test_retryable_http_status_delivers_again(emulator, receiver, status):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    url, requests, responses = receiver
    arn = destination(api, connection(api), url)
    rule(api)
    target(api, arn, RetryPolicy={'MaximumRetryAttempts': 2})
    responses.put(status)
    responses.put(200)
    eid = event(api)
    first = requests.get(timeout=5)
    second = requests.get(timeout=10)
    assert json.loads(first[2])['id'] == eid
    assert first[2] == second[2]


@pytest.mark.parametrize('response', [400, (503, -1)])
def test_non_retryable_http_status_dead_letters_original_event(emulator, receiver, response):
    _, endpoint, _ = emulator()
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, requests, responses = receiver
    arn = destination(api, connection(api), url)
    rule_arn = rule(api)
    dlq_url, dlq_arn = queue(sqs, 'http-dead-letters')
    target(api, arn, InputPath='$.detail', RetryPolicy={'MaximumRetryAttempts': 5}, DeadLetterConfig={'Arn': dlq_arn})
    responses.put(response)
    eid = event(api)
    assert json.loads(requests.get(timeout=5)[2]) == {'order': 42}
    received = messages(sqs, dlq_url, wait=5)
    assert len(received) == 1
    assert json.loads(received[0]['Body'])['id'] == eid
    attrs = {key: value['StringValue'] for key, value in received[0]['MessageAttributes'].items()}
    assert attrs['RULE_ARN'] == rule_arn
    assert attrs['TARGET_ARN'] == arn
    assert attrs['RETRY_ATTEMPTS'] == '0'
    assert attrs['ERROR_CODE']
    assert requests.empty()


def test_delayed_retry_survives_restart(emulator, receiver):
    process, endpoint, state = emulator()
    api = client(endpoint)
    url, requests, responses = receiver
    arn = destination(api, connection(api), url)
    rule(api)
    target(api, arn)
    responses.put((503, 30))
    before = time.time()
    eid = event(api)
    body = requests.get(timeout=5)[2]
    assert json.loads(body)['id'] == eid
    pending(state, lambda rows: rows and rows[0][1] == 1)
    process.kill()
    process.wait(timeout=10)
    with sqlite3.connect(state) as db:
        available, = db.execute('SELECT available FROM eventbridge_deliveries').fetchone()
        assert before + 30 <= available <= time.time() + 30
        db.execute('UPDATE eventbridge_deliveries SET available=0')
    emulator()
    assert requests.get(timeout=5)[2] == body
    pending(state, lambda rows: not rows)


def test_rate_limit_defers_without_spending_retries(emulator, receiver):
    _, endpoint, state = emulator()
    api = client(endpoint)
    url, requests, _ = receiver
    conn = connection(api, InvocationHttpParameters={
        'BodyParameters': [{'Key': 'order', 'Value': 'fixed', 'IsValueSecret': True}],
    })
    assert 'fixed' not in json.dumps(api.describe_connection(Name='connection'), default=str)
    arn = destination(api, conn, url)
    api.update_api_destination(Name='destination', InvocationRateLimitPerSecond=1)
    rule(api)
    target(api, arn, InputPath='$.detail', RetryPolicy={'MaximumRetryAttempts': 0},
           HttpParameters={'HeaderParameters': {'X-Order': '$.detail.order'}})
    for n in range(3):
        event(api, detail={'order': n})
    start = time.monotonic()
    orders = set()
    for _ in range(3):
        _, headers, body = requests.get(timeout=5)
        orders.add({k.lower(): v for k, v in headers.items()}['x-order'])
        assert json.loads(body) == {'order': 'fixed'}
    assert orders == {'0', '1', '2'}
    assert time.monotonic() - start >= .8
    pending(state, lambda rows: not rows)


def test_http_failure_reaches_independent_queue(services, receiver):
    _, endpoint, _ = services('events')
    api = client(endpoint)
    _, queue_endpoint, _ = services('sqs')
    sqs = service(queue_endpoint, 'sqs')
    dlq_url, dlq_arn = queue(sqs, 'independent')
    url, requests, responses = receiver
    arn = destination(api, connection(api), url)
    rule(api)
    target(api, arn, DeadLetterConfig={'Arn': dlq_arn})
    responses.put(400)
    eid = event(api)
    assert json.loads(requests.get(timeout=5)[2])['id'] == eid
    row, = messages(sqs, dlq_url, wait=5)
    assert json.loads(row['Body'])['id'] == eid
    assert row['MessageAttributes']['TARGET_ARN']['StringValue'] == arn
