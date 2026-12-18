"""Historical imports read Lake records from an independent CloudTrail service."""
import json
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError

from test_discovered_logs import services
from test_logs import client as logs_client
from test_logs_imports import DAY, create, logs, record, store, wait
from test_sns import client


def test_remote_history_snapshot_and_destination_restart(services, name):
    _, source, _ = services('cloudtrail')
    destination, endpoint, database = services('logs')
    api = logs_client(endpoint)
    arn = store(source, name)
    at = int(time.time() * 1000) - 30 * DAY
    original = record(source, [at - 1] + [at + i for i in range(220)] + [at + 220])
    # Hold the checkpoint so restart and late arrival happen before delivery.
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='cloudtrail_stores'").fetchone()
        db.execute("""CREATE TRIGGER hold_import BEFORE UPDATE OF cursor_id ON logs_imports
            BEGIN SELECT RAISE(ABORT, 'checkpoint unavailable'); END""")
    selection = {'startEventTime': at, 'endEventTime': at + 219}
    created = create(api, arn, importFilter=selection)
    record(source, [at + 1])
    destination.kill()
    destination.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER hold_import')
    _, endpoint, _ = services('logs')
    api = logs_client(endpoint)
    detail = wait(api, created['importId'])
    received = logs(api, created['importDestinationArn'].split(':log-group:')[1])
    assert len(received) == 220
    assert [json.loads(event['message']) for event in received] == original[1:-1]
    assert detail['importSourceArn'] == arn
    assert detail['importFilter'] == selection
    assert detail['creationTime'] == created['creationTime']
    assert detail['importStatistics']['bytesImported'] == sum(len(event['message'].encode()) for event in received)
    batches = api.describe_import_task_batches(importId=created['importId'])['importBatches']
    assert len(batches) == 3
    assert all(batch['status'] == 'COMPLETED' for batch in batches)
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='cloudtrail_stores'").fetchone()


@pytest.mark.parametrize('cancel', [False, True])
def test_source_outage_restart_and_cancellation(services, name, cancel):
    source_process, source, _ = services('cloudtrail')
    destination, endpoint, database = services('logs')
    api = logs_client(endpoint)
    arn = store(source, name)
    at = int(time.time() * 1000) - 30 * DAY
    original = record(source, [at + i for i in range(201)])
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TRIGGER hold_import BEFORE UPDATE OF cursor_id ON logs_imports
            BEGIN SELECT RAISE(ABORT, 'checkpoint unavailable'); END""")
    created = create(api, arn, importFilter={'startEventTime': at, 'endEventTime': at + 200})
    source_process.kill()
    source_process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER hold_import')
    time.sleep(1)
    detail = api.describe_import_tasks(importId=created['importId'])['imports'][0]
    assert detail['importStatus'] == 'IN_PROGRESS'
    assert detail['importStatistics']['bytesImported'] == 0
    group = created['importDestinationArn'].split(':log-group:')[1]
    assert logs(api, group) == []
    if cancel:
        assert api.cancel_import_task(importId=created['importId'])['importStatus'] == 'CANCELLED'
    destination.kill()
    destination.wait(timeout=10)
    _, endpoint, _ = services('logs')
    api = logs_client(endpoint)
    _, replacement, _ = services('cloudtrail', bind='127.0.0.2')
    assert replacement != source
    detail = wait(api, created['importId'], 'CANCELLED' if cancel else 'COMPLETED')
    if cancel:
        time.sleep(1)
        assert logs(api, group) == []
        assert detail['importStatistics']['bytesImported'] == 0
        batches = api.describe_import_task_batches(importId=created['importId'])['importBatches']
        assert batches and all(batch['status'] == 'CANCELLED' for batch in batches)
    else:
        received = logs(api, group)
        assert [json.loads(event['message']) for event in received] == original
        assert detail['importStatistics']['bytesImported'] == sum(len(event['message'].encode()) for event in received)


def test_remote_source_scope_and_deletion(services, name):
    _, source, _ = services('cloudtrail')
    _, endpoint, database = services('logs')
    api = logs_client(endpoint)
    arn = store(source, name)
    for other in [client(endpoint, 'logs', account='111122223333'),
                  client(endpoint, 'logs', region='us-west-2')]:
        with pytest.raises(ClientError):
            create(other, arn)
        assert other.describe_import_tasks()['imports'] == []
        assert other.describe_log_groups()['logGroups'] == []
    assert api.describe_import_tasks()['imports'] == []
    at = int(time.time() * 1000) - 30 * DAY
    record(source, [at])
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TRIGGER hold_import BEFORE UPDATE OF cursor_id ON logs_imports
            BEGIN SELECT RAISE(ABORT, 'checkpoint unavailable'); END""")
    created = create(api, arn, importFilter={'startEventTime': at, 'endEventTime': at})
    client(source, 'cloudtrail').delete_event_data_store(EventDataStore=arn)
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER hold_import')
    detail = wait(api, created['importId'], 'FAILED')
    assert detail['errorMessage']
    assert detail['importStatistics']['bytesImported'] == 0
    assert logs(api, created['importDestinationArn'].split(':log-group:')[1]) == []
    batch, = api.describe_import_task_batches(importId=created['importId'])['importBatches']
    assert batch['status'] == 'FAILED'
    assert batch['errorMessage'] == detail['errorMessage']


def test_remote_equal_timestamps_and_missing_publication(services, name, tmp_path):
    from test_service_discovery import publish

    _, source, _ = services('cloudtrail')
    _, endpoint, _ = services('logs')
    api = logs_client(endpoint)
    arn = store(source, name)
    at = int(time.time() * 1000) - 21 * DAY
    original = record(source, [at] * 205)
    task = create(api, arn, importFilter={'startEventTime': at, 'endEventTime': at})
    publish(tmp_path, {'logs': endpoint})
    time.sleep(.85)
    assert api.describe_import_tasks(importId=task['importId'])['imports'][0]['importStatus'] == 'IN_PROGRESS'
    publish(tmp_path, {'logs': endpoint, 'cloudtrail': source})
    wait(api, task['importId'])
    received = logs(api, task['importDestinationArn'].split(':log-group:')[1])
    assert len(received) == len(original)
    assert {json.loads(e['message'])['eventID'] for e in received} == {e['eventID'] for e in original}


def test_cancel_during_remote_batch_read(services, name, tmp_path):
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    import requests
    from test_service_discovery import publish

    _, source, _ = services('cloudtrail')
    _, endpoint, _ = services('logs')
    api = logs_client(endpoint)
    arn = store(source, name)
    at = int(time.time() * 1000) - 30 * DAY
    record(source, [at])
    pending, release, sent = threading.Event(), threading.Event(), threading.Event()

    class DelayedBatch(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers['content-length']))
            action = self.headers['x-amz-target']
            reply = requests.post(source, data=body, headers={'x-amz-target': action}, timeout=5)
            batch = action.endswith('.ReadImport') and 'cursor' in json.loads(body)
            if batch:
                pending.set()
                release.wait(5)
            self.send_response(reply.status_code)
            self.send_header('Content-Length', str(len(reply.content)))
            self.end_headers()
            self.wfile.write(reply.content)
            if batch:
                sent.set()

    with ThreadingHTTPServer(('127.0.0.1', 0), DelayedBatch) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        publish(tmp_path, {'logs': endpoint, 'cloudtrail': f'http://127.0.0.1:{server.server_port}'})
        try:
            task = create(api, arn, importFilter={'startEventTime': at, 'endEventTime': at})
            assert pending.wait(5)
            assert api.cancel_import_task(importId=task['importId'])['importStatus'] == 'CANCELLED'
            release.set()
            assert sent.wait(5)
        finally:
            release.set()
            publish(tmp_path, {'logs': endpoint, 'cloudtrail': source})
            server.shutdown()
            thread.join(timeout=5)
    assert wait(api, task['importId'], 'CANCELLED')['importStatistics']['bytesImported'] == 0
    assert logs(api, task['importDestinationArn'].split(':log-group:')[1]) == []
